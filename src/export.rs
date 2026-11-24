use std::{
    collections::{BTreeMap, BTreeSet},
    sync::atomic::AtomicBool,
    time::Duration,
};

use anyhow::{Context, Result};
use matrix_sdk::{
    Client, Error as SdkError,
    deserialized_responses::TimelineEvent,
    media::{MediaFormat, MediaRequestParameters},
    room::{IncludeRelations, Messages, RelationsOptions, Room},
    ruma::{
        OwnedRoomId,
        api::MatrixVersion,
        events::{relation::RelationType, room::MediaSource},
        uint,
    },
};
use serde_json::Value;

use crate::{
    Args,
    archive::{
        Archive, Attachment, RoomProgress, Run, SyncCheckpoint, private_dir, require_staging_file,
    },
    auth::Auth,
    matrix::{self, Event, Inventory, RoomInfo},
    search,
};

const MAX_MEDIA_BYTES: usize = 32 * 1024 * 1024;

pub async fn run(args: &Args, interrupted: &AtomicBool) -> Result<bool> {
    private_dir(&args.output).context("opening archive directory")?;
    if !args.full {
        require_staging_file(&args.output)?;
    }
    crate::archive::maintenance::recover_prepared(&args.output, Some(args.user.as_str()))?;
    let auth = Auth::open(args)?;
    run_with_auth(args, &auth, interrupted).await
}

pub(crate) async fn run_with_auth(
    args: &Args,
    auth: &Auth,
    interrupted: &AtomicBool,
) -> Result<bool> {
    let client = auth.connect(false).await?;
    match export(args, auth, &client, interrupted).await {
        Err(error)
            if error
                .downcast_ref::<SdkError>()
                .is_some_and(matrix::unknown_token) =>
        {
            drop(client);
            let client = auth.connect(true).await?;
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
    let previous = archive.published_snapshot()?;
    if let Some(previous) = &previous {
        if !args.full {
            archive.require_incremental_base(previous)?;
        }
        search::ensure_current(&archive, previous, Some(interrupted))
            .context("indexing the existing archive")?;
    }
    let published_token = archive.published_token()?;
    let since = if args.full {
        None
    } else {
        published_token.as_deref()
    };
    let sync = fetch_inventory(since, |since| matrix::inventory(client, since)).await?;
    let changes = sync
        .changes
        .map(|changes| {
            changes
                .into_iter()
                .map(|(id, timeline)| {
                    let records = normalize(&id, &timeline)?;
                    Ok((id, records))
                })
                .collect::<Result<BTreeMap<_, _>>>()
        })
        .transpose()?;
    let previous_rooms = previous
        .iter()
        .flat_map(|snapshot| &snapshot.rooms)
        .map(|room| room.room.clone());
    let RoomSelection { mut rooms, omitted } =
        select_rooms(previous_rooms, sync.rooms, changes.is_none())?;
    matrix::update_space_children(client, &mut rooms, &omitted).await;
    let rooms = rooms.into_values().collect::<Vec<_>>();
    let run = archive.start(
        &rooms,
        args.include_media,
        args.full,
        Some(SyncCheckpoint {
            token: &sync.next_batch,
            changes: changes.as_ref(),
            omitted: &omitted,
        }),
    )?;
    let old_server =
        matrix::retry(|| async { client.supported_versions().await.map_err(SdkError::from) })
            .await
            .map_err(|error| {
                anyhow::anyhow!(
                    "checking Matrix server version: {}",
                    matrix::safe_error(&error)
                )
            })?
            .versions
            .iter()
            .all(|version| *version < MatrixVersion::V1_3);
    let starting_token =
        old_server.then_some(run.sync_token.as_deref().unwrap_or(&sync.next_batch));
    let inventory: BTreeMap<_, _> = rooms
        .iter()
        .map(|room| (&room.id, room.membership))
        .collect();
    let pending = archive.rooms(&run)?;
    let encrypted = |room: &Room| room.encryption_state().is_encrypted();
    let needs_keys = pending
        .iter()
        .filter(|room| room.info.membership.accessible() && !room.done && room.error.is_none())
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
    for mut progress in pending {
        let id = progress.info.id.clone();
        if progress.done || progress.error.is_some() || !progress.info.membership.accessible() {
            continue;
        }
        let Some(membership) = inventory.get(&id) else {
            archive.room_error(
                &run,
                &id,
                "room is no longer in the account's room inventory",
            )?;
            continue;
        };
        if *membership != progress.info.membership {
            eprintln!(
                "{id}: membership changed from {:?} to {:?}",
                progress.info.membership, membership
            );
        }
        if !membership.accessible() {
            archive.room_error(&run, &id, "room history is no longer accessible")?;
            continue;
        }
        let Some(room) = client.get_room(&id) else {
            archive.room_error(&run, &id, "room state is unavailable")?;
            continue;
        };
        if use_backup
            && (encrypted(&room) || *membership == matrix::Membership::Left)
            && backups.download_room_keys_for_room(&id).await.is_err()
        {
            recovery_error
                .get_or_insert_with(|| "Some room keys could not be downloaded from backup".into());
        }
        eprintln!("Exporting {id}");
        scan_room(
            &mut archive,
            &run,
            &mut progress,
            starting_token,
            |cursor, limit| {
                let room = &room;
                async move { matrix::messages(room, cursor.as_deref(), limit).await }
            },
        )
        .await?;
    }

    let previous_names: BTreeMap<_, _> = previous
        .iter()
        .flat_map(|snapshot| &snapshot.rooms)
        .map(|room| (&room.room.id, &room.room.member_names))
        .collect();
    for progress in archive.rooms(&run)? {
        let mut info = progress.info;
        if !info.membership.accessible() {
            continue;
        }
        if omitted.contains(&info.id) {
            continue;
        }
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
        if progress.check_history
            && progress.done
            && progress.error.is_none()
            && let Some(room) = client.get_room(&info.id)
        {
            complete_threads(&mut archive, &run, &room, &info.id).await?;
        }
    }
    archive.retain_failed_full_room_history(&run)?;
    if run.include_media {
        download_media(&archive, &run, client).await?;
    }
    let manifest = archive.publish(&run, recovery_error)?;
    let current = archive
        .published_snapshot()?
        .context("published archive is missing")?;
    search::advance_to(&archive, previous.as_ref(), &current, Some(interrupted))
        .context("archive published, but Xapian indexing failed; rerun sync or ./matrix-export index rebuild")?;
    archive
        .collect_after_index(&current)
        .context("archive and search index are current, but archive cleanup failed")?;
    let failed_rooms = manifest
        .rooms
        .iter()
        .filter(|room| matches!(room.status.as_str(), "inaccessible" | "partial"))
        .count();
    let skipped = manifest
        .rooms
        .iter()
        .filter(|room| room.status == "skipped")
        .count();
    let undecryptable: u64 = manifest.rooms.iter().map(|room| room.undecryptable).sum();
    let media_failures: u64 = manifest.rooms.iter().map(|room| room.media_failures).sum();
    let messages: u64 = manifest.rooms.iter().map(|room| room.messages).sum();
    for entry in &manifest.rooms {
        if let Some(error) = &entry.error {
            eprintln!("{}: {error}", entry.room.id);
        }
    }
    if let Some(error) = &manifest.recovery_error {
        eprintln!("{error}");
    }
    if undecryptable > 0 && !args.recover_keys {
        eprintln!(
            "To unlock a Matrix key backup or import room keys, rerun interactively with --recover-keys --full."
        );
    }
    println!(
        "{} · {messages} messages across {} rooms, {failed_rooms} partial or inaccessible, {skipped} skipped, {undecryptable} undecryptable events, {media_failures} attachment failures",
        args.output.join("manifest.json").display(),
        manifest.rooms.len(),
    );
    Ok(manifest.partial())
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
        if let std::collections::btree_map::Entry::Vacant(entry) = rooms.entry(room.id.clone()) {
            if fresh {
                omitted.insert(room.id.clone());
            }
            entry.insert(room);
        }
    }
    Ok(RoomSelection { rooms, omitted })
}

pub(crate) async fn scan_room<F, Fut>(
    archive: &mut Archive,
    run: &Run,
    progress: &mut RoomProgress,
    starting_token: Option<&str>,
    mut fetch: F,
) -> Result<()>
where
    F: FnMut(Option<String>, u32) -> Fut,
    Fut: Future<Output = Result<Messages, SdkError>>,
{
    let id = &progress.info.id;
    let boundary = archive.previous_boundary(run, &progress.info)?;
    loop {
        let cursor = progress.cursor.as_deref().or(starting_token);
        let limit = if boundary.is_some() && progress.cursor.is_none() {
            20
        } else {
            100
        };
        let page = match matrix::retry(|| fetch(cursor.map(str::to_owned), limit)).await {
            Ok(page) => page,
            Err(error) if matrix::unknown_token(&error) => return Err(error.into()),
            Err(error)
                if matrix::status(&error) == Some(400)
                    && progress.cursor.is_some()
                    && !progress.restarted =>
            {
                archive.reset_room(run, id)?;
                progress.cursor = None;
                progress.restarted = true;
                continue;
            }
            Err(error) => return archive.room_error(run, id, &matrix::safe_error(&error)),
        };
        let records = match normalize(id, &page.chunk) {
            Ok(records) => records,
            Err(_) => {
                return archive.room_error(run, id, "response contained an invalid timeline event");
            }
        };
        let reached_boundary = boundary.as_deref().is_some_and(|boundary| {
            records
                .iter()
                .any(|record| record.event_id.as_str() == boundary)
        });
        let next = if reached_boundary { None } else { page.end };
        if next.as_deref().is_some_and(|end| Some(end) == cursor)
            || !archive.commit_page(run, id, &records, next.as_deref())?
        {
            return archive.room_error(run, id, "homeserver repeated a pagination cursor");
        }
        progress.cursor = next;
        if progress.cursor.is_none() {
            return Ok(());
        }
        tokio::task::yield_now().await;
    }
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
    let roots = archive.missing_threads(run, id)?;
    if roots.is_empty() {
        return Ok(());
    }
    for root in roots {
        let mut cursor = None;
        let mut seen = BTreeSet::new();
        loop {
            let page = match matrix::retry(|| {
                room.relations(
                    root.clone(),
                    RelationsOptions {
                        from: cursor.clone(),
                        limit: Some(uint!(100)),
                        include_relations: IncludeRelations::RelationsOfType(RelationType::Thread),
                        ..Default::default()
                    },
                )
            })
            .await
            {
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
            archive.commit_thread(run, id, &records)?;
            let Some(next) = page.next_batch_token else {
                break;
            };
            if !seen.insert(next.clone()) {
                return archive.room_error(run, id, "homeserver repeated a thread cursor");
            }
            cursor = Some(next);
            tokio::task::yield_now().await;
        }
    }
    if !archive.missing_threads(run, id)?.is_empty() {
        archive.room_error(
            run,
            id,
            "homeserver advertised additional thread replies it did not return",
        )?;
    }
    Ok(())
}

async fn download_media(archive: &Archive, run: &Run, client: &Client) -> Result<()> {
    let mut after = None;
    loop {
        let events = archive.media_candidates(
            run,
            after
                .as_ref()
                .map(|(room, event): &(String, String)| (room.as_str(), event.as_str())),
        )?;
        if events.is_empty() {
            return Ok(());
        }
        for event in events {
            after = Some((event.room_id.to_string(), event.event_id.to_string()));
            if let Some(attachment) = fetch_attachment(&event, archive, run, |request| async move {
                matrix::retry(|| async { client.media().get_media_content(&request, false).await })
                    .await
            })
            .await?
            {
                archive.save_attachment(run, &attachment)?;
            }
            tokio::task::yield_now().await;
        }
    }
}

pub(crate) async fn fetch_attachment<F, Fut>(
    event: &Event,
    archive: &Archive,
    run: &Run,
    fetch: F,
) -> Result<Option<Attachment>>
where
    F: FnOnce(MediaRequestParameters) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, SdkError>>,
{
    let Some(mut attachment) = attachment(event) else {
        return Ok(None);
    };
    let content = &event.raw["content"];
    const TOO_LARGE: &str = "attachment exceeds the 32 MiB limit";
    if content
        .pointer("/info/size")
        .and_then(Value::as_u64)
        .is_some_and(|size| size > MAX_MEDIA_BYTES as u64)
    {
        attachment.error = Some(TOO_LARGE.into());
    } else if let Ok(source) = serde_json::from_value::<MediaSource>(content.clone()) {
        let request = MediaRequestParameters {
            source,
            format: MediaFormat::File,
        };
        match tokio::time::timeout(Duration::from_secs(120), fetch(request)).await {
            Ok(Ok(bytes)) if bytes.len() <= MAX_MEDIA_BYTES => {
                attachment.path = Some(archive.write_attachment(run, &bytes)?);
            }
            Ok(Ok(_)) => attachment.error = Some(TOO_LARGE.into()),
            Ok(Err(error)) if matrix::unknown_token(&error) => return Err(error.into()),
            Ok(Err(error)) => attachment.error = Some(matrix::safe_error(&error)),
            Err(_) => attachment.error = Some("attachment download timed out".into()),
        }
    } else {
        attachment.error = Some("invalid Matrix media descriptor".into());
    }
    Ok(Some(attachment))
}

fn attachment(event: &Event) -> Option<Attachment> {
    let content = &event.raw["content"];
    if event.event_type != "m.sticker"
        && (event.event_type != "m.room.message"
            || !matches!(
                content["msgtype"].as_str(),
                Some("m.image" | "m.video" | "m.audio" | "m.file")
            ))
    {
        return None;
    }
    let source = content
        .pointer("/file/url")
        .or_else(|| content.get("url"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    Some(Attachment {
        room_id: event.room_id.clone(),
        event_id: event.event_id.to_string(),
        source: source.into(),
        display_name: content
            .get("filename")
            .or_else(|| content.get("body"))
            .and_then(Value::as_str)
            .map(str::to_owned),
        path: None,
        error: None,
    })
}
