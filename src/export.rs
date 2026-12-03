use std::{
    collections::{BTreeMap, BTreeSet},
    sync::atomic::AtomicBool,
};

use anyhow::{Context, Result};
use matrix_sdk::{
    Client, Error as SdkError,
    deserialized_responses::TimelineEvent,
    room::{IncludeRelations, Messages, Relations, RelationsOptions, Room},
    ruma::{OwnedEventId, OwnedRoomId, events::relation::RelationType, uint},
};

use crate::{
    Args,
    archive::{
        Archive, RoomProgress, Run, ScanState, SyncCheckpoint, ThreadPageEnd, private_dir,
        require_archive_file,
    },
    auth::Auth,
    event::{Event, ThreadBackfill},
    matrix::{self, Inventory, RoomInfo},
    search,
};

pub async fn run(args: &Args, interrupted: &AtomicBool) -> Result<bool> {
    private_dir(&args.output).context("opening archive directory")?;
    require_archive_file(&args.output)?;
    if args
        .output
        .join(crate::archive::storage::FILE)
        .try_exists()?
    {
        crate::archive::storage::preflight(
            &args.output,
            Some(args.user.as_str()),
            args.homeserver.as_ref().map(|url| url.as_str()),
        )?;
    }
    let auth = Auth::open(args)?;
    run_with_auth(args, &auth, interrupted).await
}

pub(crate) async fn run_with_auth(
    args: &Args,
    auth: &Auth,
    interrupted: &AtomicBool,
) -> Result<bool> {
    let client = auth.connect_for_sync(false).await?;
    match export(args, auth, &client, interrupted).await {
        Err(error)
            if error
                .downcast_ref::<SdkError>()
                .is_some_and(matrix::unknown_token) =>
        {
            drop(client);
            let client = auth.connect_for_sync(true).await?;
            export(args, auth, &client, interrupted)
                .await
                .map_err(|error| {
                    if error
                        .downcast_ref::<SdkError>()
                        .is_some_and(matrix::unknown_token)
                    {
                        anyhow::anyhow!(
                            "Matrix authentication expired again; committed pages were retained"
                        )
                    } else {
                        error
                    }
                })
        }
        result => result,
    }
}

async fn export(
    args: &Args,
    auth: &Auth,
    client: &Client,
    interrupted: &AtomicBool,
) -> Result<bool> {
    let mut archive = Archive::open(
        &args.output,
        args.user.as_str(),
        client.homeserver().as_str(),
    )?;
    let (published_token, previous_rooms) = archive.published_inventory()?;
    let since = if args.full {
        None
    } else {
        published_token.as_deref()
    };
    let sync = fetch_inventory(since, |since| matrix::inventory(client, since)).await?;
    let timeline = sync
        .timeline
        .into_iter()
        .map(|(id, timeline)| {
            let records = normalize(&id, &timeline)?;
            Ok((id, records))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
    let prior_inventory = previous_rooms.iter().cloned();
    let RoomSelection { mut rooms, omitted } =
        select_rooms(prior_inventory, sync.rooms, sync.fresh)?;
    matrix::update_space_children(client, &mut rooms, &omitted).await;
    let rooms = rooms.into_values().collect::<Vec<_>>();
    let run = archive.start(
        &rooms,
        args.full,
        Some(SyncCheckpoint {
            token: &sync.next_batch,
            fresh: sync.fresh,
            timeline: &timeline,
            omitted: &omitted,
        }),
    )?;
    let pending = archive.rooms(&run)?;
    let encrypted = |room: &Room| room.encryption_state().is_encrypted();
    let needs_keys = pending
        .iter()
        .filter(|room| room.state.active())
        .filter_map(|room| client.get_room(&room.info.id))
        .any(|room| encrypted(&room) || room.state() == matrix_sdk::RoomState::Left);
    let encryption = client.encryption();
    if needs_keys || args.recover_keys {
        encryption.wait_for_e2ee_initialization_tasks().await;
    }
    let mut recovery_error = if args.recover_keys {
        auth.recover(client)
            .await
            .err()
            .map(|_| "Could not recover or import room keys".to_owned())
    } else {
        None
    };
    let backups = encryption.backups();
    let use_backup = needs_keys && backups.are_enabled().await;
    let previous_names: BTreeMap<_, _> = previous_rooms
        .iter()
        .map(|room| (&room.id, &room.member_names))
        .collect();
    for progress in pending {
        let id = &progress.info.id;
        if progress.state.active() {
            if let Some(room) = client.get_room(id) {
                if use_backup
                    && (encrypted(&room) || room.state() == matrix_sdk::RoomState::Left)
                    && backups.download_room_keys_for_room(id).await.is_err()
                {
                    recovery_error.get_or_insert_with(|| {
                        "Some room keys could not be downloaded from backup".into()
                    });
                }
                process_room(&mut archive, &run, &progress, &room).await?;
            } else {
                archive.room_error(&run, id, "room state is unavailable")?;
            }
        }
        let mut info = progress.info;
        if info.membership.accessible() && !omitted.contains(&info.id) {
            let mut names = previous_names
                .get(&info.id)
                .copied()
                .unwrap_or(&info.member_names)
                .clone();
            matrix::update_member_names(client.state_store(), &info.id, &mut names).await;
            if info.member_names != names {
                info.member_names = names;
                archive.update_room_info(&run, &info)?;
            }
        }
    }
    let publication = archive.publish(&run, recovery_error)?;
    let current = archive
        .published_snapshot()?
        .context("published archive is missing")?;
    search::advance_to(&archive, &publication, &current, Some(interrupted))
        .context("archive published, but Xapian indexing failed; rerun sync or ./matrix-export index rebuild")?;
    drop(current);
    archive
        .collect_after_index()
        .context("archive and search index are current, but archive cleanup failed")?;
    let failed_rooms = publication
        .rooms
        .iter()
        .filter(|room| matches!(room.status.as_str(), "inaccessible" | "partial"))
        .count();
    let skipped = publication
        .rooms
        .iter()
        .filter(|room| room.status == "skipped")
        .count();
    let undecryptable: u64 = publication
        .rooms
        .iter()
        .map(|room| room.undecryptable)
        .sum();
    let messages: u64 = publication.rooms.iter().map(|room| room.messages).sum();
    for entry in &publication.rooms {
        if let Some(error) = &entry.error {
            eprintln!("{}: {error}", entry.room.id);
        }
    }
    if let Some(error) = &publication.recovery_error {
        eprintln!("{error}");
    }
    if undecryptable > 0 && !args.recover_keys {
        eprintln!(
            "To unlock a Matrix key backup or import room keys, rerun interactively with --recover-keys --full."
        );
    }
    println!(
        "{} · {messages} messages across {} rooms, {failed_rooms} partial or inaccessible, {skipped} skipped, {undecryptable} undecryptable events",
        args.output.join("archive.sqlite3").display(),
        publication.rooms.len(),
    );
    Ok(publication.partial())
}

pub(crate) async fn fetch_inventory<'a, F, Fut>(
    since: Option<&'a str>,
    mut fetch: F,
) -> Result<Inventory>
where
    F: FnMut(Option<&'a str>) -> Fut,
    Fut: Future<Output = Result<Inventory, SdkError>>,
{
    let mut response = matrix::retry(|| fetch(since)).await;
    if since.is_some()
        && response
            .as_ref()
            .is_err_and(|error| matrix::status(error) == Some(400))
    {
        eprintln!("Saved Matrix sync token was rejected. Refreshing the room inventory.");
        response = matrix::retry(|| fetch(None)).await;
    }
    response.map_err(|error| {
        if matrix::unknown_token(&error) {
            anyhow::Error::new(error)
        } else {
            anyhow::anyhow!("discovering rooms: {}", matrix::safe_error(&error))
        }
    })
}

pub(crate) struct RoomSelection {
    pub rooms: BTreeMap<OwnedRoomId, RoomInfo>,
    pub omitted: BTreeSet<OwnedRoomId>,
}

pub(crate) fn select_rooms(
    previous: impl IntoIterator<Item = RoomInfo>,
    reported: Vec<RoomInfo>,
    fresh: bool,
) -> Result<RoomSelection> {
    let mut rooms = reported
        .into_iter()
        .map(|room| (room.id.clone(), room))
        .collect::<BTreeMap<_, _>>();
    let mut previous = previous.into_iter().peekable();
    anyhow::ensure!(
        !fresh || !rooms.is_empty() || previous.peek().is_none(),
        "Matrix returned an empty room inventory for an existing archive"
    );
    let mut omitted = BTreeSet::new();
    for room in previous {
        match rooms.entry(room.id.clone()) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                if fresh {
                    omitted.insert(room.id.clone());
                }
                entry.insert(room);
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                let reported = entry.get_mut();
                if !reported.membership.accessible() {
                    reported.name = reported.name.take().or(room.name);
                    reported.member_names = room.member_names;
                    reported.space_children = room.space_children;
                    reported.via = room.via;
                }
            }
        }
    }
    Ok(RoomSelection { rooms, omitted })
}

async fn process_room(
    archive: &mut Archive,
    run: &Run,
    progress: &RoomProgress,
    room: &Room,
) -> Result<()> {
    let id = &progress.info.id;
    eprintln!("Exporting {id}");
    let state = match &progress.state {
        ScanState::History { .. } => {
            scan_room(archive, run, progress, |cursor, limit| async move {
                matrix::messages(room, cursor.as_deref(), limit).await
            })
            .await?
        }
        state => state.clone(),
    };
    if matches!(state, ScanState::Threads { .. }) {
        complete_threads(archive, run, room, id).await?;
    }
    Ok(())
}

pub(crate) async fn scan_room<F, Fut>(
    archive: &mut Archive,
    run: &Run,
    progress: &RoomProgress,
    mut fetch: F,
) -> Result<ScanState>
where
    F: FnMut(Option<String>, u32) -> Fut,
    Fut: Future<Output = Result<Messages, SdkError>>,
{
    let id = &progress.info.id;
    let mut state = progress.state.clone();
    while let ScanState::History { cursor, .. } = &state {
        let limit = if progress.plan.boundary().is_some() && cursor.is_none() {
            20
        } else {
            100
        };
        let page = match matrix::retry(|| fetch(cursor.clone(), limit)).await {
            Ok(page) => page,
            Err(error) if matrix::unknown_token(&error) => return Err(error.into()),
            Err(error) if matrix::status(&error) == Some(400) && state.can_restart() => {
                state = archive.reset_room(run, id)?;
                continue;
            }
            Err(error) => {
                let error = matrix::safe_error(&error);
                archive.room_error(run, id, &error)?;
                return Ok(ScanState::Failed(error));
            }
        };
        let records = match normalize(id, &page.chunk) {
            Ok(records) => records,
            Err(_) => {
                let error = "response contained an invalid timeline event";
                archive.room_error(run, id, error)?;
                return Ok(ScanState::Failed(error.into()));
            }
        };
        state = archive.commit_page(run, id, &records, page.end.as_deref())?;
        tokio::task::yield_now().await;
    }
    Ok(state)
}

fn normalize(id: &OwnedRoomId, events: &[TimelineEvent]) -> Result<Vec<Event>> {
    events
        .iter()
        .filter_map(|event| Event::from_timeline(id, event).transpose())
        .collect()
}

async fn complete_threads(
    archive: &mut Archive,
    run: &Run,
    room: &Room,
    id: &OwnedRoomId,
) -> Result<()> {
    scan_threads(archive, run, id, |root, cursor| {
        room.relations(
            root,
            RelationsOptions {
                from: cursor,
                limit: Some(uint!(100)),
                include_relations: IncludeRelations::RelationsOfType(RelationType::Thread),
                ..Default::default()
            },
        )
    })
    .await
}

pub(crate) async fn scan_threads<F, Fut>(
    archive: &mut Archive,
    run: &Run,
    id: &OwnedRoomId,
    mut fetch: F,
) -> Result<()>
where
    F: FnMut(OwnedEventId, Option<String>) -> Fut,
    Fut: Future<Output = Result<Relations, SdkError>>,
{
    archive.room_progress(run, id)?.state.require_threads()?;
    let roots = archive.threads_to_backfill(run, id)?;
    for root in roots {
        let mut cursor = None;
        let mut seen = BTreeSet::new();
        let mut evidence = ThreadBackfill::default();
        loop {
            let page = match matrix::retry(|| fetch(root.clone(), cursor.clone())).await {
                Ok(page) => page,
                Err(error) if matrix::unknown_token(&error) => return Err(error.into()),
                Err(error) => {
                    return archive.room_error(
                        run,
                        id,
                        &format!("fetching thread replies: {}", matrix::safe_error(&error)),
                    );
                }
            };
            let records = match normalize(id, &page.chunk) {
                Ok(records) => records,
                Err(_) => {
                    return archive.room_error(
                        run,
                        id,
                        "response contained an invalid thread event",
                    );
                }
            };
            evidence.observe_page(&records, page.chunk.len());
            let end = match &page.next_batch_token {
                None => ThreadPageEnd::Exhausted {
                    empty: evidence.confirms_empty(),
                },
                Some(next) if !seen.insert(next.clone()) => ThreadPageEnd::Cycle,
                Some(_) => ThreadPageEnd::More,
            };
            archive.commit_thread(run, id, &root, &records, end)?;
            if end == ThreadPageEnd::Cycle {
                return Ok(());
            }
            let Some(next) = page.next_batch_token else {
                break;
            };
            cursor = Some(next);
            tokio::task::yield_now().await;
        }
    }
    archive.finish_threads(run, id)
}
