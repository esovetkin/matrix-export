use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, BufWriter, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use matrix_sdk::ruma::{OwnedEventId, OwnedRoomId, OwnedUserId};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{event::Event, matrix::RoomInfo};

pub mod maintenance;
mod scan;
pub(crate) mod storage;
pub(crate) use scan::{RoomProgress, ScanPlan, ScanState, ThreadPageEnd};
#[cfg(test)]
mod tests;

pub(crate) use storage::{PublishedSnapshot, writer_lock};

pub fn private_dir(path: &Path) -> Result<()> {
    DirBuilder::new().recursive(true).mode(0o700).create(path)?;
    verify_private_dir(path)
}

pub fn verify_private_dir(path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    ensure!(
        metadata.is_dir() && metadata.permissions().mode() & 0o077 == 0,
        "{} must be a private directory (chmod 700)",
        path.display()
    );
    Ok(())
}

pub(crate) fn open_lock(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .mode(0o600)
        .open(path)
}

pub(crate) fn try_lock(file: &File) -> Result<()> {
    fs2::FileExt::try_lock_exclusive(file)
        .context("another export is using this directory or account")
}

pub fn atomic_write(
    path: &Path,
    write: impl FnOnce(&mut BufWriter<&mut File>) -> Result<()>,
) -> Result<()> {
    let parent = path.parent().context("output file has no parent")?;
    let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
    {
        let mut buffer = BufWriter::new(temporary.as_file_mut());
        write(&mut buffer)?;
        buffer.flush()?;
    }
    temporary.as_file().sync_all()?;
    temporary
        .persist(path)
        .with_context(|| format!("publishing {}", path.display()))?;
    File::open(parent)?.sync_all()?;
    Ok(())
}

pub fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

const OMITTED_ROOM: &str = "room was absent from the refreshed Matrix inventory";

fn now() -> Result<i64> {
    Ok(std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis()
        .try_into()?)
}

#[derive(Debug)]
pub struct Run {
    pub id: Uuid,
    full_scan: bool,
    pub sync_token: Option<String>,
}

pub struct SyncCheckpoint<'a> {
    pub token: &'a str,
    pub fresh: bool,
    pub timeline: &'a BTreeMap<OwnedRoomId, Vec<Event>>,
    pub omitted: &'a BTreeSet<OwnedRoomId>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ArchiveIdentity {
    pub archive_id: Uuid,
    pub account: OwnedUserId,
    pub homeserver: String,
}

impl ArchiveIdentity {
    pub fn inspect(root: &Path, account: Option<&str>) -> Result<(Self, Option<Uuid>)> {
        let db = storage::open_read(root)?;
        storage::identity(&db, account, None)
    }

    pub fn require_account(&self, account: Option<&str>, homeserver: Option<&str>) -> Result<()> {
        ensure!(
            account.is_none_or(|account| account == self.account.as_str())
                && homeserver.is_none_or(|homeserver| homeserver == self.homeserver),
            "archive belongs to a different account or homeserver"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PublishedStamp {
    #[serde(flatten)]
    pub identity: ArchiveIdentity,
    #[serde(rename = "source")]
    pub revision: Uuid,
}

impl PublishedStamp {
    pub fn load(root: &Path, account: Option<&str>) -> Result<Option<Self>> {
        require_archive_file(root)?;
        if !root.join(storage::FILE).try_exists()? {
            return Ok(None);
        }
        let (identity, revision) = ArchiveIdentity::inspect(root, account)?;
        Ok(revision.map(|revision| Self { identity, revision }))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct PublishedRoom {
    pub room: RoomInfo,
    pub status: String,
    pub error: Option<String>,
    pub undecryptable: u64,
    pub events: u64,
    pub messages: u64,
    pub oldest_event_ts: Option<i64>,
    pub newest_event_ts: Option<i64>,
}

#[derive(Debug)]
pub struct Publication {
    pub stamp: PublishedStamp,
    pub previous_revision: Option<Uuid>,
    pub changed_rooms: Vec<OwnedRoomId>,
    pub event_rooms: Vec<OwnedRoomId>,
    pub recovery_error: Option<String>,
    pub rooms: Vec<PublishedRoom>,
}

impl Publication {
    pub fn previous_stamp(&self) -> Option<PublishedStamp> {
        self.previous_revision.map(|revision| PublishedStamp {
            identity: self.stamp.identity.clone(),
            revision,
        })
    }

    pub fn partial(&self) -> bool {
        self.recovery_error.is_some()
            || self
                .rooms
                .iter()
                .any(|room| room.error.is_some() || room.undecryptable > 0)
    }
}

pub fn require_archive_file(root: &Path) -> Result<()> {
    if !root.join(storage::FILE).try_exists()? {
        for path in ["manifest.json", ".export", "objects", "snapshots"] {
            match fs::symlink_metadata(root.join(path)) {
                Ok(_) => anyhow::bail!("unsupported legacy archive format"),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
    Ok(())
}

pub struct Archive {
    root: PathBuf,
    db: Connection,
    _lock: File,
}

impl Archive {
    pub fn open(root: &Path, account: &str, homeserver: &str) -> Result<Self> {
        let lock = writer_lock(root)?;
        require_archive_file(root)?;
        let db = if root.join(storage::FILE).try_exists()? {
            storage::open_writer(root, Some(account), Some(homeserver))?
        } else {
            storage::initialize(root, account, homeserver)?
        };
        Ok(Self {
            root: root.to_owned(),
            db,
            _lock: lock,
        })
    }
    pub fn root(&self) -> &Path {
        &self.root
    }
    pub fn published_snapshot(&self) -> Result<Option<PublishedSnapshot>> {
        PublishedSnapshot::load(&self.root, None)
    }

    pub fn published_token(&self) -> Result<Option<String>> {
        Ok(self
            .db
            .query_row("SELECT sync_token FROM archive_state", [], |r| r.get(0))?)
    }
    pub fn published_inventory(&self) -> Result<(Option<String>, Vec<RoomInfo>)> {
        let rooms = storage::rooms(&self.db)?
            .into_iter()
            .map(|room| room.room)
            .collect();
        Ok((self.published_token()?, rooms))
    }
    pub fn start(
        &mut self,
        inventory: &[RoomInfo],
        full_scan: bool,
        sync: Option<SyncCheckpoint<'_>>,
    ) -> Result<Run> {
        let base = storage::identity(&self.db, None, None)?
            .1
            .map(|id| id.to_string());
        let pending = self
            .db
            .query_row(
                "SELECT run_id,full_scan,sync_token,base_revision FROM pending_run",
                [],
                |r| {
                    Ok((
                        Run {
                            id: r.get::<_, String>(0)?.parse().map_err(|error| {
                                rusqlite::Error::FromSqlConversionFailure(
                                    0,
                                    rusqlite::types::Type::Text,
                                    Box::new(error),
                                )
                            })?,
                            full_scan: r.get(1)?,
                            sync_token: r.get(2)?,
                        },
                        r.get::<_, Option<String>>(3)?,
                    ))
                },
            )
            .optional()?;
        if let Some((run, pending_base)) = pending {
            ensure!(
                run.full_scan == full_scan,
                "rerun with the original --full setting to resume"
            );
            ensure!(
                pending_base == base,
                "pending sync belongs to a different archive revision"
            );
            if let Some(sync) = sync {
                self.resume_inventory(&run, inventory, sync)?;
            }
            return Ok(run);
        }
        self.create_run(inventory, full_scan, sync, base.as_deref())
    }
    fn create_run(
        &mut self,
        inventory: &[RoomInfo],
        full_scan: bool,
        sync: Option<SyncCheckpoint<'_>>,
        base: Option<&str>,
    ) -> Result<Run> {
        let run = Run {
            id: Uuid::new_v4(),
            full_scan,
            sync_token: sync.as_ref().map(|s| s.token.to_owned()),
        };
        let tx = self.db.transaction()?;
        tx.execute("INSERT INTO pending_run(singleton,run_id,base_revision,started_at_ms,full_scan,sync_token) VALUES(1,?1,?2,?3,?4,?5)", params![run.id.to_string(),base,now()?,full_scan,run.sync_token])?;
        let changes = sync
            .as_ref()
            .filter(|s| !s.fresh && !full_scan)
            .map(|s| s.timeline);
        for room in inventory {
            let delta = changes.and_then(|c| c.get(&room.id));
            let omitted = sync.as_ref().is_some_and(|s| s.omitted.contains(&room.id));
            let previous_complete = !full_scan
                && room.membership.accessible()
                && !omitted
                && storage::previous_complete(&tx, room)?;
            let unchanged = changes.is_some() && delta.is_none() && previous_complete;
            let (mut plan, state) =
                ScanPlan::for_room(room.membership.accessible(), omitted, full_scan, unchanged);
            if let ScanPlan::Incremental { boundary } = &mut plan
                && previous_complete
            {
                *boundary = storage::latest_event(&tx, &room.id)?;
            }
            let events = delta.map_or(&[][..], Vec::as_slice);
            let checkpoint: Vec<_> = events.iter().cloned().map(Event::normalized).collect();
            storage::insert_room(&tx, run.id, room, &plan, &state, &checkpoint)?;
            storage::stage_events(&tx, room.id.as_str(), events)?;
        }
        if let Some(sync) = sync {
            stage_sync_redactions(&tx, sync.timeline)?;
        }
        tx.commit()?;
        Ok(run)
    }
    fn resume_inventory(
        &mut self,
        run: &Run,
        inventory: &[RoomInfo],
        sync: SyncCheckpoint<'_>,
    ) -> Result<()> {
        let tx = self.db.transaction()?;
        let current: BTreeMap<_, _> = inventory.iter().map(|room| (&room.id, room)).collect();
        // The original run and checkpoint remain authoritative. Refreshed inventory
        // may invalidate a scan, but never adds new history to that checkpoint.
        for room in storage::unplanned_rooms(&tx, run.id)? {
            let (plan, state) =
                ScanPlan::for_room(room.membership.accessible(), true, run.full_scan, false);
            storage::insert_room(&tx, run.id, &room, &plan, &state, &[])?;
        }
        for progress in storage::pending_rooms(&tx, run.id)? {
            let id = &progress.info.id;
            if !progress.info.membership.accessible() {
                continue;
            }
            let error = if sync.omitted.contains(id) {
                Some(OMITTED_ROOM)
            } else if let Some(room) = current.get(id) {
                (room.membership != progress.info.membership)
                    .then_some("room membership changed during the pending scan")
            } else if sync.fresh {
                Some("room is no longer in the account's room inventory")
            } else {
                None
            };
            if let Some(error) = error {
                storage::set_state(&tx, run.id, id.as_str(), &ScanState::Failed(error.into()))?;
            }
        }
        stage_sync_redactions(&tx, sync.timeline)?;
        // A later redaction may make a previously completed thread incomplete.
        for (id, events) in sync.timeline {
            if events
                .iter()
                .any(|event| event.redaction_target().is_some())
            {
                let progress = storage::pending_room(&tx, run.id, id.as_str())?;
                if let Some(progress) = progress
                    && progress.plan != ScanPlan::Preserve
                    && progress.state == ScanState::Finished
                    && !storage::thread_gaps(
                        &tx,
                        id.as_str(),
                        run.id,
                        progress.plan == ScanPlan::Full,
                    )?
                    .is_empty()
                {
                    storage::set_state(
                        &tx,
                        run.id,
                        id.as_str(),
                        &ScanState::Threads { root: None },
                    )?;
                }
            }
        }
        tx.commit()?;
        Ok(())
    }
    pub fn rooms(&self, run: &Run) -> Result<Vec<RoomProgress>> {
        storage::pending_rooms(&self.db, run.id)
    }
    pub fn room_progress(&self, run: &Run, id: &OwnedRoomId) -> Result<RoomProgress> {
        storage::pending_room(&self.db, run.id, id.as_str())?.context("unknown pending room or run")
    }
    pub fn room_error(&self, run: &Run, id: &OwnedRoomId, error: &str) -> Result<()> {
        ensure!(
            storage::pending_scan(&self.db, run.id, id.as_str())?
                .1
                .active(),
            "room scan is not active"
        );
        storage::set_state(
            &self.db,
            run.id,
            id.as_str(),
            &ScanState::Failed(error.into()),
        )
    }
    pub fn update_room_info(&self, run: &Run, info: &RoomInfo) -> Result<()> {
        ensure!(self.db.execute(
            "UPDATE pending_rooms SET info=?3 WHERE run_id=?1 AND room_id=?2 AND json_extract(info,'$.membership')=?4",
            params![run.id.to_string(),info.id.as_str(),serde_json::to_string(info)?,info.membership.as_str()],
        )? == 1, "unknown pending room or membership changed");
        Ok(())
    }
    pub fn reset_room(&mut self, run: &Run, id: &OwnedRoomId) -> Result<ScanState> {
        storage::reset_room(&mut self.db, run.id, id.as_str())
    }
    pub fn commit_page(
        &mut self,
        run: &Run,
        id: &OwnedRoomId,
        events: &[Event],
        end: Option<&str>,
    ) -> Result<ScanState> {
        storage::commit_page(&mut self.db, run.id, id.as_str(), events, end)
    }
    pub fn commit_thread(
        &mut self,
        run: &Run,
        id: &OwnedRoomId,
        root: &matrix_sdk::ruma::EventId,
        events: &[Event],
        end: ThreadPageEnd,
    ) -> Result<()> {
        let tx = self.db.transaction()?;
        let (plan, state) = storage::pending_scan(&tx, run.id, id.as_str())?;
        let next = state.after_thread_page(root, end)?;
        storage::stage_events(&tx, id.as_str(), events)?;
        if end == (ThreadPageEnd::Exhausted { empty: true })
            && storage::thread_gaps(&tx, id.as_str(), run.id, plan == ScanPlan::Full)?
                .iter()
                .any(|gap| gap.root == root && gap.can_reconcile_empty())
        {
            tx.execute(
                "UPDATE pending_events SET thread_count=0 WHERE room_id=?1 AND event_id=?2",
                params![id.as_str(), root.as_str()],
            )?;
        }
        storage::set_state(&tx, run.id, id.as_str(), &next)?;
        tx.commit()?;
        Ok(())
    }
    pub fn finish_threads(&mut self, run: &Run, id: &OwnedRoomId) -> Result<()> {
        let tx = self.db.transaction()?;
        let (plan, state) = storage::pending_scan(&tx, run.id, id.as_str())?;
        ensure!(
            state == (ScanState::Threads { root: None }),
            "room has not exhausted its thread queries"
        );
        let state =
            if storage::thread_gaps(&tx, id.as_str(), run.id, plan == ScanPlan::Full)?.is_empty() {
                ScanState::Finished
            } else {
                ScanState::Failed(
                    "homeserver advertised additional thread replies it did not return".into(),
                )
            };
        storage::set_state(&tx, run.id, id.as_str(), &state)?;
        tx.commit()?;
        Ok(())
    }
    pub fn threads_to_backfill(&self, run: &Run, id: &OwnedRoomId) -> Result<Vec<OwnedEventId>> {
        let (plan, state) = storage::pending_scan(&self.db, run.id, id.as_str())?;
        let mut roots: Vec<_> =
            storage::thread_gaps(&self.db, id.as_str(), run.id, plan == ScanPlan::Full)?
                .into_iter()
                .map(|gap| gap.root)
                .collect();
        if let ScanState::Threads { root: Some(root) } = state {
            roots.retain(|id| *id != root);
            roots.insert(0, root);
        }
        Ok(roots)
    }
    pub fn publish(&mut self, run: &Run, recovery_error: Option<String>) -> Result<Publication> {
        storage::publish(&mut self.db, run.id, recovery_error)
    }
    #[cfg(test)]
    pub(crate) fn publish_fixture(&mut self, run: &Run) -> Result<Publication> {
        for progress in self.rooms(run)? {
            if progress.state == (ScanState::Threads { root: None }) {
                self.finish_threads(run, &progress.info.id)?;
            }
        }
        self.publish(run, None)
    }
    pub fn collect_after_index(&self) -> Result<()> {
        self.db.execute_batch("PRAGMA wal_checkpoint(PASSIVE)")?;
        Ok(())
    }
}

fn stage_sync_redactions(
    db: &Connection,
    timeline: &BTreeMap<OwnedRoomId, Vec<Event>>,
) -> Result<()> {
    for (room, events) in timeline {
        if db.query_row(
            "SELECT EXISTS(SELECT 1 FROM pending_rooms WHERE room_id=?1)",
            [room.as_str()],
            |r| r.get::<_, bool>(0),
        )? {
            for target in events.iter().filter_map(Event::redaction_target) {
                storage::stage_redaction(db, room.as_str(), target)?;
            }
        }
    }
    Ok(())
}
