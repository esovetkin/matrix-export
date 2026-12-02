use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, BufWriter, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use matrix_sdk::ruma::{OwnedEventId, OwnedRoomId};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::matrix::{Event, RoomInfo};

pub mod maintenance;
pub(crate) mod storage;
#[cfg(test)]
mod tests;

pub(crate) use storage::writer_lock;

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
    pub id: String,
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

pub struct PublishedArchive {
    pub archive_id: Uuid,
    pub run_id: Uuid,
    pub account: String,
    pub homeserver: String,
    pub rooms: Vec<PublishedRoom>,
    reader: Option<storage::PublishedRead>,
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

impl From<storage::PublishedRoom> for PublishedRoom {
    fn from(room: storage::PublishedRoom) -> Self {
        Self {
            room: room.info,
            status: room.status,
            error: room.error,
            undecryptable: room.undecryptable,
            events: room.events,
            messages: room.messages,
            oldest_event_ts: room.oldest_event_ts,
            newest_event_ts: room.newest_event_ts,
        }
    }
}

impl PublishedArchive {
    pub fn load(root: &Path, account: Option<&str>) -> Result<Option<Self>> {
        if !root.join(storage::FILE).try_exists()? {
            require_archive_file(root)?;
            return Ok(None);
        }
        let reader = storage::PublishedRead::open(root, account)?;
        let Some(run_id) = reader.identity.revision else {
            return Ok(None);
        };
        Ok(Some(Self {
            archive_id: reader.identity.archive_id,
            run_id,
            account: reader.identity.account.clone(),
            homeserver: reader.identity.homeserver.clone(),
            rooms: reader.rooms()?.into_iter().map(Into::into).collect(),
            reader: Some(reader),
        }))
    }

    pub(crate) fn reader(&self) -> &storage::PublishedRead {
        self.reader.as_ref().expect("published reader was released")
    }

    pub(crate) fn release_reader(&mut self) {
        self.reader = None;
    }

    pub fn same_source(&self, other: &Self) -> bool {
        self.archive_id == other.archive_id
            && self.run_id == other.run_id
            && self.account == other.account
            && self.homeserver == other.homeserver
    }
}

#[derive(Serialize)]
pub struct Publication {
    pub run_id: String,
    pub recovery_error: Option<String>,
    pub rooms: Vec<PublishedRoom>,
}

impl Publication {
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
    changed_rooms: Vec<String>,
    event_rooms: Vec<String>,
    previous_revision: Option<Uuid>,
}

impl Archive {
    pub fn open(root: &Path, account: &str, homeserver: &str) -> Result<Self> {
        let lock = writer_lock(root)?;
        require_archive_file(root)?;
        let db = if root.join(storage::FILE).try_exists()? {
            storage::open(root, true)?
        } else {
            storage::initialize(root, account, homeserver)?
        };
        storage::identity(&db, Some(account), Some(homeserver))?;
        Ok(Self {
            root: root.to_owned(),
            db,
            _lock: lock,
            changed_rooms: Vec::new(),
            event_rooms: Vec::new(),
            previous_revision: None,
        })
    }
    pub fn root(&self) -> &Path {
        &self.root
    }
    pub fn changed_rooms(&self) -> &[String] {
        &self.changed_rooms
    }
    pub fn previous_revision(&self) -> Option<Uuid> {
        self.previous_revision
    }
    pub fn event_rooms(&self) -> &[String] {
        &self.event_rooms
    }
    pub fn published_snapshot(&self) -> Result<Option<PublishedArchive>> {
        PublishedArchive::load(&self.root, None)
    }
    pub fn require_incremental_base(&self, snapshot: &PublishedArchive) -> Result<()> {
        ensure!(
            storage::identity(&self.db, None, None)?.revision == Some(snapshot.run_id),
            "archive revision changed"
        );
        Ok(())
    }
    pub fn published_token(&self) -> Result<Option<String>> {
        Ok(self
            .db
            .query_row("SELECT sync_token FROM archive_state", [], |r| r.get(0))?)
    }
    #[cfg(test)]
    pub fn published_inventory(&self) -> Result<(Option<String>, Vec<RoomInfo>)> {
        let rooms = self
            .published_snapshot()?
            .into_iter()
            .flat_map(|snapshot| snapshot.rooms)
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
            .revision
            .map(|id| id.to_string());
        let pending = self
            .db
            .query_row(
                "SELECT run_id,full_scan,sync_token,base_revision FROM pending_run",
                [],
                |r| {
                    Ok((
                        Run {
                            id: r.get(0)?,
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
                    SELECT room_id,?1,info,0,CASE WHEN json_extract(info,'$.membership') IN ('joined','left') THEN ?2 ELSE NULL END FROM rooms", params![run.id, OMITTED_ROOM])?;
                for room in sync.omitted {
                    tx.execute("UPDATE pending_rooms SET check_history=0,error=?2 WHERE room_id=?1 AND json_extract(info,'$.membership') IN ('joined','left')", params![room.as_str(),OMITTED_ROOM])?;
                }
                stage_sync_redactions(&tx, sync.timeline)?;
                tx.commit()?;
            }
            return Ok(run);
        }
        let run = Run {
            id: Uuid::new_v4().to_string(),
            full_scan,
            sync_token: sync.as_ref().map(|s| s.token.to_owned()),
        };
        let tx = self.db.transaction()?;
        tx.execute("INSERT INTO pending_run(singleton,run_id,base_revision,started_at_ms,full_scan,sync_token) VALUES(1,?1,?2,?3,?4,?5)", params![run.id,base,now()?,full_scan,run.sync_token])?;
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
            tx.execute(&format!("INSERT INTO pending_rooms(room_id,run_id,info,done,check_history,sync_events,error) VALUES(?1,?2,?3,?4,?5,(SELECT json_group_array(json({})) FROM json_each(?6)),?7)",
                storage::normalize_thread_bundle("value")), params![room.id.as_str(),run.id,serde_json::to_string(room)?,room.membership.accessible() && !check_history && !omitted,check_history,serde_json::to_string(events)?,error])?;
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
        let mut rows = stmt.query([&run.id])?;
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
            params![run.id, id.as_str(), error],
        )?;
        Ok(())
    }
    pub fn update_room_info(&self, run: &Run, info: &RoomInfo) -> Result<()> {
        self.db.execute(
            "UPDATE pending_rooms SET info=?3 WHERE run_id=?1 AND room_id=?2",
            params![run.id, info.id.as_str(), serde_json::to_string(info)?],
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
        storage::reset_room(&mut self.db, Uuid::parse_str(&run.id)?, id.as_str())
    }
    pub fn commit_page(
        &mut self,
        run: &Run,
        id: &OwnedRoomId,
        events: &[Event],
        end: Option<&str>,
    ) -> Result<bool> {
        storage::commit_page(
            &mut self.db,
            Uuid::parse_str(&run.id)?,
            id.as_str(),
            events,
            end,
        )
    }
    pub fn commit_thread(&mut self, run: &Run, id: &OwnedRoomId, events: &[Event]) -> Result<()> {
        let tx = self.db.transaction()?;
        ensure!(
            tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pending_rooms WHERE run_id=?1 AND room_id=?2)",
                params![run.id, id.as_str()],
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
            .map(|(root, _)| root)
            .collect())
    }
    fn thread_gaps(&self, run: &Run, id: &OwnedRoomId) -> Result<Vec<(OwnedEventId, bool)>> {
        let mut stmt = self.db.prepare(&format!(r#"WITH effective AS (
            SELECT p.event_id,CASE WHEN e.rank>p.rank THEN e.record ELSE p.record END AS record,
                coalesce(({pending_count}),({published_count})) AS thread_count,
                ({pending_count}) IS NULL AS historical_count
                FROM pending_events p LEFT JOIN events e USING(room_id,event_id) WHERE p.room_id=?2
            UNION ALL SELECT e.event_id,e.record,({published_count}),0 FROM events e LEFT JOIN pending_events p USING(room_id,event_id)
                WHERE e.room_id=?2 AND NOT ?3 AND p.event_id IS NULL
            ), visible AS (
                SELECT event_id,record,thread_count,historical_count FROM effective e WHERE NOT EXISTS(SELECT 1 FROM pending_redactions WHERE room_id=?2 AND target=e.event_id)
                AND NOT EXISTS(SELECT 1 FROM redactions WHERE room_id=?2 AND target=e.event_id)
            ), replies AS (
                SELECT json_extract(record,'$.raw.content."m.relates_to".event_id') root,count(*) total FROM visible
                WHERE json_extract(record,'$.raw.content."m.relates_to".rel_type')='m.thread' GROUP BY root
            ) SELECT e.event_id,e.historical_count AND coalesce(r.total,0)=0 FROM visible e LEFT JOIN replies r ON e.event_id=r.root
            WHERE EXISTS(SELECT 1 FROM pending_rooms WHERE run_id=?1 AND room_id=?2)
                AND e.thread_count>coalesce(r.total,0) ORDER BY e.event_id"#,
            pending_count=storage::thread_count("p.record"),
            published_count=storage::thread_count("e.record")))?;
        let mut rows = stmt.query(params![run.id, id.as_str(), run.full_scan])?;
        let mut roots = Vec::new();
        while let Some(row) = rows.next()? {
            roots.push((row.get::<_, String>(0)?.try_into()?, row.get(1)?));
        }
        Ok(roots)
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
            .any(|(event, historical)| event == root && *historical)
        {
            self.db.execute(
                r#"UPDATE pending_events SET record=json_patch(record,json_object('raw',json_object('unsigned',json_object('m.relations',json_object('m.thread',json_object('count',0))))))
                    WHERE room_id=?1 AND event_id=?2"#,
                params![id.as_str(), root.as_str()],
            )?;
        }
        Ok(())
    }
    pub fn publish(&mut self, run: &Run, recovery_error: Option<String>) -> Result<Publication> {
        let publication = storage::publish(
            &mut self.db,
            Uuid::parse_str(&run.id)?,
            recovery_error.as_deref(),
        )?;
        self.changed_rooms = publication.changed_rooms;
        self.event_rooms = publication.event_rooms;
        self.previous_revision = publication.previous_revision;
        let snapshot = self
            .published_snapshot()?
            .context("missing published archive")?;
        Ok(Publication {
            run_id: publication.revision.to_string(),
            recovery_error,
            rooms: snapshot.rooms,
        })
    }
    pub fn collect_after_index(&self, _snapshot: &PublishedArchive) -> Result<()> {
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
