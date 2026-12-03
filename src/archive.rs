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

use crate::{
    event::{Event, ThreadGap},
    matrix::RoomInfo,
};

pub mod maintenance;
pub(crate) mod storage;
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

pub struct RoomProgress {
    pub info: RoomInfo,
    pub cursor: Option<String>,
    pub done: bool,
    pub restarted: bool,
    pub error: Option<String>,
    pub check_history: bool,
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
                let tx = self.db.transaction()?;
                tx.execute("INSERT OR IGNORE INTO pending_rooms(room_id,run_id,info,check_history,error)
                    SELECT room_id,?1,info,0,CASE WHEN json_extract(info,'$.membership') IN ('joined','left') THEN ?2 ELSE NULL END FROM rooms", params![run.id.to_string(), OMITTED_ROOM])?;
                for room in sync.omitted {
                    tx.execute("UPDATE pending_rooms SET check_history=0,error=?2 WHERE room_id=?1 AND json_extract(info,'$.membership') IN ('joined','left')", params![room.as_str(),OMITTED_ROOM])?;
                }
                stage_sync_redactions(&tx, sync.timeline)?;
                tx.commit()?;
            }
            return Ok(run);
        }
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
            let error = (omitted && room.membership.accessible()).then_some(OMITTED_ROOM);
            let check_history = room.membership.accessible() && !omitted && (changes.is_none() || delta.is_some() ||
                !tx.query_row("SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id=?1 AND done=1 AND error IS NULL AND json_extract(info,'$.membership')=?2)", params![room.id.as_str(),room.membership.as_str()], |r| r.get::<_,bool>(0))?);
            let events = delta.map_or(&[][..], Vec::as_slice);
            let checkpoint: Vec<_> = events.iter().cloned().map(Event::normalized).collect();
            tx.execute("INSERT INTO pending_rooms(room_id,run_id,info,done,check_history,sync_events,error) VALUES(?1,?2,?3,?4,?5,?6,?7)", params![room.id.as_str(),run.id.to_string(),serde_json::to_string(room)?,room.membership.accessible() && !check_history && !omitted,check_history,serde_json::to_string(&checkpoint)?,error])?;
            storage::stage_events(&tx, room.id.as_str(), events)?;
        }
        if let Some(sync) = sync {
            stage_sync_redactions(&tx, sync.timeline)?;
        }
        tx.commit()?;
        Ok(run)
    }
    pub fn rooms(&self, run: &Run) -> Result<Vec<RoomProgress>> {
        let mut stmt = self.db.prepare("SELECT info,cursor,done,restarted,error,check_history FROM pending_rooms WHERE run_id=?1 ORDER BY room_id")?;
        let mut rows = stmt.query([run.id.to_string()])?;
        let mut result = Vec::new();
        while let Some(row) = rows.next()? {
            result.push(RoomProgress {
                info: serde_json::from_str(&row.get::<_, String>(0)?)?,
                cursor: row.get(1)?,
                done: row.get(2)?,
                restarted: row.get(3)?,
                error: row.get(4)?,
                check_history: row.get(5)?,
            });
        }
        Ok(result)
    }
    pub fn room_error(&self, run: &Run, id: &OwnedRoomId, error: &str) -> Result<()> {
        self.db.execute(
            "UPDATE pending_rooms SET error=?3 WHERE run_id=?1 AND room_id=?2",
            params![run.id.to_string(), id.as_str(), error],
        )?;
        Ok(())
    }
    pub fn update_room_info(&self, run: &Run, info: &RoomInfo) -> Result<()> {
        self.db.execute(
            "UPDATE pending_rooms SET info=?3 WHERE run_id=?1 AND room_id=?2",
            params![
                run.id.to_string(),
                info.id.as_str(),
                serde_json::to_string(info)?
            ],
        )?;
        Ok(())
    }
    pub fn previous_boundary(&self, run: &Run, room: &RoomInfo) -> Result<Option<String>> {
        if run.full_scan {
            return Ok(None);
        }
        Ok(self.db.query_row("SELECT e.event_id FROM events e JOIN rooms r USING(room_id) WHERE e.room_id=?1 AND r.done=1 AND r.error IS NULL AND json_extract(r.info,'$.membership')=?2 ORDER BY e.timestamp DESC,e.event_id DESC LIMIT 1",params![room.id.as_str(),room.membership.as_str()], |r| r.get(0)).optional()?)
    }
    pub fn reset_room(&mut self, run: &Run, id: &OwnedRoomId) -> Result<()> {
        storage::reset_room(&mut self.db, run.id, id.as_str())
    }
    pub fn commit_page(
        &mut self,
        run: &Run,
        id: &OwnedRoomId,
        events: &[Event],
        end: Option<&str>,
    ) -> Result<bool> {
        storage::commit_page(&mut self.db, run.id, id.as_str(), events, end)
    }
    pub fn commit_thread(&mut self, run: &Run, id: &OwnedRoomId, events: &[Event]) -> Result<()> {
        let tx = self.db.transaction()?;
        ensure!(
            tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pending_rooms WHERE run_id=?1 AND room_id=?2)",
                params![run.id.to_string(), id.as_str()],
                |r| r.get::<_, bool>(0)
            )?,
            "unknown pending room"
        );
        storage::stage_events(&tx, id.as_str(), events)?;
        tx.commit()?;
        Ok(())
    }
    pub fn missing_threads(&self, run: &Run, id: &OwnedRoomId) -> Result<Vec<OwnedEventId>> {
        Ok(self
            .thread_gaps(run, id)?
            .into_iter()
            .map(|gap| gap.root)
            .collect())
    }
    fn thread_gaps(&self, run: &Run, id: &OwnedRoomId) -> Result<Vec<ThreadGap>> {
        storage::thread_gaps(&self.db, id.as_str(), run.id, run.full_scan)
    }
    pub fn reconcile_empty_thread(
        &self,
        run: &Run,
        id: &OwnedRoomId,
        root: &OwnedEventId,
    ) -> Result<()> {
        if self
            .thread_gaps(run, id)?
            .iter()
            .any(|gap| gap.root == *root && gap.can_reconcile_empty())
        {
            self.db.execute(
                "UPDATE pending_events SET thread_count=0 WHERE room_id=?1 AND event_id=?2",
                params![id.as_str(), root.as_str()],
            )?;
        }
        Ok(())
    }
    pub fn publish(&mut self, run: &Run, recovery_error: Option<String>) -> Result<Publication> {
        storage::publish(&mut self.db, run.id, recovery_error)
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
