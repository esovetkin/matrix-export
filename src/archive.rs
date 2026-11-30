use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, BufRead, BufReader, BufWriter, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Component, Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, ensure};
use matrix_sdk::ruma::OwnedRoomId;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::matrix::{Event, EventStatus, RoomInfo};

mod delta;
pub mod maintenance;
#[cfg(test)]
mod tests;

const STAGING_DB: &str = ".export/staging.sqlite3";
const MISSING_INCREMENTAL_BASE: &str = "sync requires the staging baseline for the published archive; restore the matching .export/staging.sqlite3 from the original archive";
const OMITTED_ROOM: &str = "room was absent from the refreshed Matrix inventory";

const SCHEMA: &str = "
CREATE TABLE runs (
    id TEXT PRIMARY KEY, account TEXT NOT NULL, homeserver TEXT NOT NULL,
    started INTEGER NOT NULL, published INTEGER NOT NULL DEFAULT 0,
    base_run_id TEXT, full_scan INTEGER NOT NULL DEFAULT 0, sync_token TEXT
);
CREATE TABLE rooms (
    run_id TEXT NOT NULL, room_id TEXT NOT NULL, info TEXT NOT NULL,
    cursor TEXT, done INTEGER NOT NULL DEFAULT 0, restarted INTEGER NOT NULL DEFAULT 0,
    error TEXT, check_history INTEGER NOT NULL DEFAULT 1, sync_events TEXT NOT NULL DEFAULT '[]',
    PRIMARY KEY(run_id, room_id)
);
CREATE TABLE seen_cursors (
    run_id TEXT NOT NULL, room_id TEXT NOT NULL, token TEXT NOT NULL,
    PRIMARY KEY(run_id, room_id, token)
);
CREATE TABLE events (
    run_id TEXT NOT NULL, room_id TEXT NOT NULL, event_id TEXT NOT NULL,
    timestamp INTEGER NOT NULL, rank INTEGER NOT NULL, record TEXT NOT NULL,
    PRIMARY KEY(run_id, room_id, event_id)
);
CREATE INDEX event_order ON events(run_id, room_id, timestamp, event_id);
CREATE TABLE redactions (
    run_id TEXT NOT NULL, room_id TEXT NOT NULL, target TEXT NOT NULL,
    PRIMARY KEY(run_id, room_id, target)
);
";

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

pub fn require_staging_file(root: &Path) -> Result<()> {
    ensure!(
        !root.join("manifest.json").try_exists()? || root.join(STAGING_DB).try_exists()?,
        "{MISSING_INCREMENTAL_BASE}"
    );
    Ok(())
}

const STAGING_VERSION: i64 = 5;

fn require_staging_version(version: i64) -> Result<()> {
    ensure!(
        version == STAGING_VERSION,
        "unsupported staging database version {version}; expected version {STAGING_VERSION}"
    );
    Ok(())
}

pub fn lock(path: &Path) -> Result<File> {
    let file = open_lock(path)?;
    try_lock(&file)?;
    Ok(file)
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

fn file_hash(path: &Path) -> Result<String> {
    let mut digest = Sha256::new();
    std::io::copy(&mut File::open(path)?, &mut digest)?;
    Ok(format!("{:x}", digest.finalize()))
}

fn now() -> Result<i64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis()
        .try_into()
        .context("invalid system time")
}

#[derive(Debug)]
pub struct Run {
    pub id: String,
    started: i64,
    base_run_id: Option<String>,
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

#[derive(Clone, Deserialize, Serialize)]
pub struct Manifest {
    format_version: u32,
    pub run_id: String,
    base_run_id: Option<String>,
    account: String,
    homeserver: String,
    started_at_ms: i64,
    finished_at_ms: i64,
    pub recovery_error: Option<String>,
    pub rooms: Vec<RoomSummary>,
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
pub struct RoomSummary {
    pub room: RoomInfo,
    pub status: String,
    pub events: u64,
    pub messages: u64,
    oldest_event_ts: Option<i64>,
    newest_event_ts: Option<i64>,
    pub undecryptable: u64,
    path: Option<String>,
    pub error: Option<String>,
}

impl Manifest {
    fn same_export(&self, old: &Self) -> bool {
        self.recovery_error == old.recovery_error && self.rooms == old.rooms
    }

    pub fn partial(&self) -> bool {
        self.recovery_error.is_some()
            || self
                .rooms
                .iter()
                .any(|room| room.error.is_some() || room.undecryptable > 0)
    }
}

#[derive(Deserialize)]
pub struct PublishedArchive {
    format_version: u32,
    pub run_id: uuid::Uuid,
    pub account: String,
    pub homeserver: String,
    pub rooms: Vec<PublishedRoom>,
}

#[derive(Deserialize)]
pub struct PublishedRoom {
    pub room: RoomInfo,
    pub status: String,
    pub error: Option<String>,
    pub undecryptable: u64,
    events: u64,
    pub path: Option<PathBuf>,
}

impl PublishedArchive {
    pub fn load(root: &Path, account: Option<&str>) -> Result<Option<Self>> {
        Self::load_path(root, Path::new("manifest.json"), account)
    }

    fn load_path(root: &Path, relative: &Path, account: Option<&str>) -> Result<Option<Self>> {
        let file = match File::open(root.join(relative)) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error).context("opening archive manifest"),
        };
        let manifest: Self =
            serde_json::from_reader(BufReader::new(file)).context("reading archive manifest")?;
        manifest.validate(account)?;
        Ok(Some(manifest))
    }

    fn validate(&self, account: Option<&str>) -> Result<()> {
        ensure!(
            self.format_version == 1,
            "unsupported archive manifest version"
        );
        ensure!(
            matrix_sdk::ruma::UserId::parse(&self.account).is_ok(),
            "invalid manifest account"
        );
        let homeserver =
            url::Url::parse(&self.homeserver).context("invalid manifest homeserver")?;
        ensure!(
            matches!(homeserver.scheme(), "http" | "https") && homeserver.has_host(),
            "invalid manifest homeserver"
        );
        ensure!(
            account.is_none_or(|id| id == self.account),
            "archive belongs to a different account"
        );
        let mut seen = BTreeSet::new();
        for entry in &self.rooms {
            ensure!(seen.insert(&entry.room.id), "duplicate room in manifest");
            ensure!(
                entry.events == 0 || entry.path.is_some(),
                "missing room object path in manifest for {} ({} events)",
                entry.room.id,
                entry.events
            );
            if let Some(path) = &entry.path {
                ensure!(
                    maintenance::room_object_path(path),
                    "invalid room path in manifest: expected objects/rooms/<sha256>"
                );
            }
        }
        Ok(())
    }

    pub fn same_source(&self, other: &Self) -> bool {
        self.run_id == other.run_id
            && self.account == other.account
            && self.homeserver == other.homeserver
    }
}

impl PublishedRoom {
    pub fn visit_events(
        &self,
        root: &Path,
        mut visit: impl FnMut(Event) -> Result<()>,
    ) -> Result<()> {
        let Some(path) = &self.path else {
            return Ok(());
        };
        let root = root.canonicalize()?;
        let path = root.join(path);
        let resolved = path
            .canonicalize()
            .with_context(|| format!("opening {}", path.display()))?;
        ensure!(
            resolved.starts_with(&root) && resolved.is_file(),
            "invalid published room file {}",
            path.display()
        );
        let mut reader = BufReader::new(File::open(resolved)?);
        let mut digest = Sha256::new();
        let mut count = 0;
        let mut line = String::new();
        loop {
            line.clear();
            let number = count + 1;
            if reader
                .read_line(&mut line)
                .with_context(|| format!("reading {}:{number}", path.display()))?
                == 0
            {
                break;
            }
            digest.update(line.as_bytes());
            let event: Event = serde_json::from_str(&line)
                .map_err(|_| anyhow::anyhow!("invalid event in {}:{number}", path.display()))?;
            ensure!(
                event.room_id == self.room.id,
                "event has the wrong room in {}:{number}",
                path.display()
            );
            visit(event)?;
            count += 1;
        }
        ensure!(
            count == self.events,
            "event count does not match the manifest for {}",
            path.display()
        );
        let digest = format!("{:x}", digest.finalize());
        ensure!(
            path.file_name().is_some_and(|name| name == digest.as_str()),
            "archive object digest mismatch at {}",
            path.display()
        );
        Ok(())
    }
}

pub struct Archive {
    root: PathBuf,
    account: String,
    homeserver: String,
    db: Connection,
    _lock: File,
    published_run_id: Option<String>,
}

impl Archive {
    pub fn open(root: &Path, account: &str, homeserver: &str) -> Result<Self> {
        private_dir(root).context("opening archive directory")?;
        let stage = root.join(".export");
        private_dir(&stage)?;
        let lock = lock(&stage.join("writer.lock"))?;
        require_staging_file(root)?;
        let mut db = Connection::open(root.join(STAGING_DB))?;
        db.pragma_update(None, "synchronous", "FULL")?;
        let version: i64 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version == 0 && !root.join("manifest.json").try_exists()? {
            let transaction = db.transaction()?;
            transaction.execute_batch(SCHEMA)?;
            delta::install_schema(&transaction)?;
            transaction.commit()?;
        } else {
            require_staging_version(version)?;
        }
        let previous: Option<(String, String)> = db
            .query_row("SELECT account, homeserver FROM runs LIMIT 1", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .optional()?;
        let published = PublishedArchive::load(root, Some(account))?;
        if let Some(previous) = previous {
            ensure!(
                previous.0 == account && previous.1 == homeserver,
                "archive belongs to a different account or homeserver"
            );
        }
        if let Some(published) = &published {
            ensure!(
                published.homeserver == homeserver,
                "manifest belongs to a different homeserver"
            );
        }
        let active = published.map(|published| published.run_id.to_string());
        delta::open_views(&db)?;
        let published_run_id = delta::checkpoint(&db)?.revision;
        let mut archive = Self {
            root: root.to_owned(),
            account: account.into(),
            homeserver: homeserver.into(),
            db,
            _lock: lock,
            published_run_id,
        };
        archive.finish_prepared(active.as_deref())?;
        Ok(archive)
    }

    pub fn collect_after_index(&self, snapshot: &PublishedArchive) -> Result<()> {
        crate::search::verify_current_for_maintenance(&self.root, snapshot)?;
        delta::live_files(&self.db, &self.root, snapshot)?.collect(&self.root)?;
        Ok(())
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn published_snapshot(&self) -> Result<Option<PublishedArchive>> {
        let snapshot = PublishedArchive::load(&self.root, Some(&self.account))?;
        if let Some(snapshot) = &snapshot {
            ensure!(
                snapshot.homeserver == self.homeserver,
                "archive belongs to a different homeserver"
            );
        }
        Ok(snapshot)
    }

    pub fn require_incremental_base(&self, snapshot: &PublishedArchive) -> Result<()> {
        ensure!(
            self.published_run_id.as_deref() == Some(snapshot.run_id.to_string().as_str()),
            "{MISSING_INCREMENTAL_BASE}"
        );
        Ok(())
    }

    pub fn published_token(&self) -> Result<Option<String>> {
        if self.published_run_id.is_none() {
            return Ok(None);
        }
        Ok(self.db.query_row(
            "SELECT sync_token FROM runs WHERE id = ?1",
            [delta::CURRENT],
            |row| row.get(0),
        )?)
    }

    #[cfg(test)]
    pub fn published_inventory(&self) -> Result<(Option<String>, Vec<RoomInfo>)> {
        if self.published_run_id.is_none() {
            return Ok((None, Vec::new()));
        }
        let mut query = self
            .db
            .prepare("SELECT info FROM rooms WHERE run_id = ?1 ORDER BY room_id")?;
        let mut rows = query.query([delta::CURRENT])?;
        let mut rooms = Vec::new();
        while let Some(row) = rows.next()? {
            rooms.push(serde_json::from_str(&row.get::<_, String>(0)?)?);
        }
        Ok((self.published_token()?, rooms))
    }

    pub fn start(
        &mut self,
        inventory: &[RoomInfo],
        full_scan: bool,
        sync: Option<SyncCheckpoint<'_>>,
    ) -> Result<Run> {
        let pending = self.db.query_row(
            "SELECT id, started, base_run_id, full_scan, sync_token FROM runs WHERE published = 0 ORDER BY started DESC LIMIT 1",
            [], |row| Ok(Run { id: row.get(0)?, started: row.get(1)?, base_run_id: row.get(2)?, full_scan: row.get(3)?, sync_token: row.get(4)? }),
        ).optional()?;
        if let Some(run) = pending {
            ensure!(
                run.full_scan == full_scan,
                "rerun with the original --full setting to resume"
            );
            ensure!(
                run.full_scan || run.base_run_id == self.published_run_id,
                "pending sync belongs to a different archive revision"
            );
            if let Some(sync) = sync {
                self.resume(&run, sync)?;
            }
            return Ok(run);
        }
        let run = Run {
            id: uuid::Uuid::new_v4().to_string(),
            started: now()?,
            base_run_id: if full_scan {
                None
            } else {
                self.published_run_id.clone()
            },
            full_scan,
            sync_token: sync.as_ref().map(|sync| sync.token.to_owned()),
        };
        let base = run.base_run_id.as_ref().map(|_| delta::CURRENT);
        let tx = self.db.transaction()?;
        tx.execute(
            "INSERT INTO runs (id, account, homeserver, started, base_run_id, full_scan, sync_token) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![run.id, self.account, self.homeserver, run.started, run.base_run_id, run.full_scan, run.sync_token],
        )?;
        let changes = sync
            .as_ref()
            .filter(|sync| !sync.fresh)
            .map(|sync| sync.timeline);
        for room in inventory {
            let delta = changes.and_then(|changes| changes.get(&room.id));
            let omitted = sync
                .as_ref()
                .is_some_and(|sync| sync.omitted.contains(&room.id));
            let error = (omitted && room.membership.accessible()).then_some(OMITTED_ROOM);
            let check_history = if room.membership.accessible() && !omitted {
                changes.is_none()
                    || delta.is_some()
                    || !tx.query_row(
                        "SELECT EXISTS(SELECT 1 FROM rooms WHERE run_id = ?1 AND room_id = ?2
                      AND done = 1 AND error IS NULL AND json_extract(info, '$.membership') = ?3)",
                        params![base, room.id.as_str(), room.membership.as_str()],
                        |row| row.get::<_, bool>(0),
                    )?
            } else {
                false
            };
            let events = delta.map_or(&[][..], Vec::as_slice);
            tx.execute(
                "INSERT INTO rooms (run_id, room_id, info, done, check_history, sync_events, error)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    run.id,
                    room.id.as_str(),
                    serde_json::to_string(room)?,
                    room.membership.accessible() && !check_history && !omitted,
                    check_history,
                    serde_json::to_string(events)?,
                    error,
                ],
            )?;
        }
        if let Some(changes) = changes {
            for (room, events) in changes {
                delta::store(&tx, &run, room.as_str(), events)?;
            }
        } else if let Some(sync) = sync {
            stage_sync_redactions(&tx, &run, sync.timeline)?;
        }
        tx.commit()?;
        Ok(run)
    }

    fn resume(&mut self, run: &Run, sync: SyncCheckpoint<'_>) -> Result<()> {
        let previous = self.published_snapshot()?;
        let tx = self.db.transaction()?;
        for entry in previous.iter().flat_map(|snapshot| &snapshot.rooms) {
            let room = &entry.room;
            let error = room.membership.accessible().then_some(OMITTED_ROOM);
            tx.execute(
                "INSERT INTO rooms (run_id, room_id, info, check_history, error)
                 VALUES (?1, ?2, ?3, 0, ?4) ON CONFLICT DO NOTHING",
                params![
                    run.id,
                    room.id.as_str(),
                    serde_json::to_string(room)?,
                    error
                ],
            )?;
        }
        for room in sync.omitted {
            tx.execute(
                "UPDATE rooms SET check_history = 0, error = ?3
                 WHERE run_id = ?1 AND room_id = ?2 AND json_extract(info, '$.membership') IN ('joined','left')",
                params![run.id, room.as_str(), OMITTED_ROOM],
            )?;
        }
        stage_sync_redactions(&tx, run, sync.timeline)?;
        tx.commit()?;
        Ok(())
    }

    pub fn rooms(&self, run: &Run) -> Result<Vec<RoomProgress>> {
        let mut query = self.db.prepare("SELECT info, cursor, done, restarted, error, check_history FROM rooms WHERE run_id = ?1 ORDER BY room_id")?;
        let mut rows = query.query([&run.id])?;
        let mut rooms = Vec::new();
        while let Some(row) = rows.next()? {
            rooms.push(RoomProgress {
                info: serde_json::from_str(&row.get::<_, String>(0)?)?,
                cursor: row.get(1)?,
                done: row.get(2)?,
                restarted: row.get(3)?,
                error: row.get(4)?,
                check_history: row.get(5)?,
            });
        }
        Ok(rooms)
    }

    pub fn room_error(&self, run: &Run, id: &OwnedRoomId, error: &str) -> Result<()> {
        self.db.execute(
            "UPDATE rooms SET error = ?3 WHERE run_id = ?1 AND room_id = ?2",
            params![run.id, id.as_str(), error],
        )?;
        Ok(())
    }

    pub fn update_room_info(&self, run: &Run, info: &RoomInfo) -> Result<()> {
        self.db.execute(
            "UPDATE rooms SET info = ?3 WHERE run_id = ?1 AND room_id = ?2",
            params![run.id, info.id.as_str(), serde_json::to_string(info)?],
        )?;
        Ok(())
    }

    pub fn previous_boundary(&self, run: &Run, room: &RoomInfo) -> Result<Option<String>> {
        if run.base_run_id.is_none() {
            return Ok(None);
        }
        self.db
            .query_row(
                "SELECT e.event_id FROM events e
             JOIN rooms r ON r.run_id = e.run_id AND r.room_id = e.room_id
             WHERE e.run_id = ?1 AND e.room_id = ?2 AND r.done = 1 AND r.error IS NULL
               AND json_extract(r.info, '$.membership') = ?3
             ORDER BY e.timestamp DESC, e.event_id DESC LIMIT 1",
                params![delta::CURRENT, room.id.as_str(), room.membership.as_str()],
                |row| row.get(0),
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn reset_room(&mut self, run: &Run, id: &OwnedRoomId) -> Result<()> {
        let tx = self.db.transaction()?;
        let values = params![run.id, id.as_str()];
        tx.execute(
            "DELETE FROM events WHERE run_id = ?1 AND room_id = ?2",
            values,
        )?;
        tx.execute(
            "DELETE FROM seen_cursors WHERE run_id = ?1 AND room_id = ?2",
            values,
        )?;
        tx.execute("UPDATE rooms SET cursor = NULL, done = 0, restarted = 1 WHERE run_id = ?1 AND room_id = ?2", values)?;
        let events: String = tx.query_row(
            "SELECT sync_events FROM rooms WHERE run_id = ?1 AND room_id = ?2",
            values,
            |row| row.get(0),
        )?;
        let events: Vec<Event> = serde_json::from_str(&events)?;
        delta::store(&tx, run, id.as_str(), &events)?;
        tx.commit()?;
        Ok(())
    }

    pub fn commit_page(
        &mut self,
        run: &Run,
        id: &OwnedRoomId,
        events: &[Event],
        end: Option<&str>,
    ) -> Result<bool> {
        let tx = self.db.transaction()?;
        if let Some(token) = end {
            let inserted = tx.execute(
                "INSERT OR IGNORE INTO seen_cursors VALUES (?1, ?2, ?3)",
                params![run.id, id.as_str(), token],
            )?;
            if inserted == 0 {
                return Ok(false);
            }
        }
        delta::store(&tx, run, id.as_str(), events)?;
        tx.execute(
            "UPDATE rooms SET cursor = ?3, done = ?4 WHERE run_id = ?1 AND room_id = ?2",
            params![run.id, id.as_str(), end, end.is_none()],
        )?;
        tx.commit()?;
        Ok(true)
    }

    pub fn missing_threads(
        &self,
        run: &Run,
        id: &OwnedRoomId,
    ) -> Result<Vec<matrix_sdk::ruma::OwnedEventId>> {
        let mut query = self.db.prepare(
            r#"WITH replies AS (
                SELECT json_extract(record, '$.raw.content."m.relates_to".event_id') AS root, COUNT(*) AS total
                FROM effective_events WHERE run_id = ?1 AND room_id = ?2
                AND json_extract(record, '$.raw.content."m.relates_to".rel_type') = 'm.thread'
                GROUP BY root
             )
             SELECT e.event_id FROM effective_events e LEFT JOIN replies r ON e.event_id = r.root
             WHERE e.run_id = ?1 AND e.room_id = ?2
             AND json_extract(e.record, '$.raw.unsigned."m.relations"."m.thread".count') > COALESCE(r.total, 0)
             ORDER BY e.event_id"#,
        )?;
        let mut rows = query.query(params![run.id, id.as_str()])?;
        let mut roots = Vec::new();
        while let Some(row) = rows.next()? {
            roots.push(row.get::<_, String>(0)?.try_into()?);
        }
        Ok(roots)
    }

    pub fn commit_thread(&mut self, run: &Run, id: &OwnedRoomId, events: &[Event]) -> Result<()> {
        let tx = self.db.transaction()?;
        delta::store(&tx, run, id.as_str(), events)?;
        tx.commit()?;
        Ok(())
    }

    pub fn publish(&mut self, run: &Run, recovery_error: Option<String>) -> Result<Manifest> {
        if run.full_scan {
            self.db.execute(
                "INSERT OR IGNORE INTO redactions
                 SELECT run_id, room_id, event_id FROM events WHERE run_id = ?1 AND rank = ?2",
                params![delta::CURRENT, EventStatus::Redacted as i32],
            )?;
        }
        let previous: Option<Manifest> = if self.published_run_id.is_some() {
            Some(serde_json::from_reader(File::open(
                self.root.join("manifest.json"),
            )?)?)
        } else {
            None
        };
        let old_rooms: BTreeMap<_, _> = previous
            .iter()
            .flat_map(|manifest| &manifest.rooms)
            .map(|room| (&room.room.id, room))
            .collect();
        let mut summaries = Vec::new();
        for progress in self.rooms(run)? {
            let info = progress.info;
            let key = params![run.id, info.id.as_str()];
            let old = old_rooms.get(&info.id).copied();
            let reuse = old.is_some() && !delta::room_changed(&self.db, run, &info.id)?;
            let (events, messages, undecryptable, oldest, newest) = if let Some(old) =
                old.filter(|_| reuse)
            {
                (
                    old.events,
                    old.messages,
                    old.undecryptable,
                    old.oldest_event_ts,
                    old.newest_event_ts,
                )
            } else {
                self.db.query_row(
                    "SELECT COUNT(*),
                     COUNT(CASE WHEN json_extract(record, '$.type') IN ('m.room.message','m.sticker') THEN 1 END),
                     COUNT(CASE WHEN rank = 0 THEN 1 END), MIN(timestamp), MAX(timestamp)
                     FROM effective_events WHERE run_id = ?1 AND room_id = ?2", key,
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )?
            };
            let status = match (
                info.membership.accessible(),
                progress.error.as_ref(),
                events,
                undecryptable,
            ) {
                (false, _, _, _) => "skipped",
                (_, Some(_), 0, _) => "inaccessible",
                (_, Some(_), _, _) => "partial",
                (_, _, _, keys) if keys > 0 => "partial",
                (_, _, 0, _) => "empty",
                _ => "complete",
            };
            let path = if events > 0 || (info.membership.accessible() && progress.done) {
                let old_path = old.and_then(|room| room.path.as_deref());
                if let Some(path) = old_path.filter(|_| reuse) {
                    Some(path.to_owned())
                } else {
                    let statement = "SELECT record FROM effective_events WHERE run_id = ?1 AND room_id = ?2 ORDER BY timestamp, event_id";
                    Some(delta::room_object(&self.root, |file| {
                        self.write_rows(file, statement, key)
                    })?)
                }
            } else {
                None
            };
            summaries.push(RoomSummary {
                room: info,
                status: status.into(),
                events,
                messages,
                oldest_event_ts: oldest,
                newest_event_ts: newest,
                undecryptable,
                path,
                error: progress.error,
            });
        }
        let manifest = Manifest {
            format_version: 1,
            run_id: run.id.clone(),
            base_run_id: run.base_run_id.clone(),
            account: self.account.clone(),
            homeserver: self.homeserver.clone(),
            started_at_ms: run.started,
            finished_at_ms: now()?,
            recovery_error,
            rooms: summaries,
        };
        self.publish_delta(run, manifest, previous)
    }

    fn write_rows(
        &self,
        file: &mut dyn Write,
        statement: &str,
        params: impl rusqlite::Params,
    ) -> Result<()> {
        let mut statement = self.db.prepare(statement)?;
        let mut rows = statement.query(params)?;
        while let Some(row) = rows.next()? {
            writeln!(file, "{}", row.get::<_, String>(0)?)?;
        }
        Ok(())
    }
}

fn stage_sync_redactions(
    tx: &rusqlite::Transaction<'_>,
    run: &Run,
    timeline: &BTreeMap<OwnedRoomId, Vec<Event>>,
) -> Result<()> {
    let mut has_room =
        tx.prepare("SELECT EXISTS(SELECT 1 FROM rooms WHERE run_id = ?1 AND room_id = ?2)")?;
    for (room, events) in timeline {
        let mut targets = events.iter().filter_map(Event::redaction_target).peekable();
        if targets.peek().is_some()
            && has_room.query_row(params![run.id, room.as_str()], |row| row.get::<_, bool>(0))?
        {
            for target in targets {
                record_redaction(tx, &run.id, room.as_str(), target)?;
            }
        }
    }
    Ok(())
}

fn store_event(tx: &rusqlite::Transaction<'_>, run: &str, room: &str, event: &Event) -> Result<()> {
    let id = event.event_id.as_str();
    tx.execute(
        "INSERT INTO events VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT DO UPDATE SET rank = excluded.rank, record = excluded.record
         WHERE excluded.rank >= events.rank",
        params![
            run,
            room,
            id,
            event.origin_server_ts,
            event.status as i32,
            serde_json::to_string(event)?,
        ],
    )?;
    if let Some(target) = event.redaction_target() {
        record_redaction(tx, run, room, target)?;
        if target == id {
            return Ok(());
        }
    }
    let redacted = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM redactions WHERE run_id = ?1 AND room_id = ?2 AND target = ?3)",
        params![run, room, id],
        |row| row.get::<_, bool>(0),
    )?;
    if redacted {
        redact(tx, run, room, id)?;
    }
    Ok(())
}

fn record_redaction(
    tx: &rusqlite::Transaction<'_>,
    run: &str,
    room: &str,
    target: &str,
) -> Result<()> {
    tx.execute(
        "INSERT OR IGNORE INTO redactions VALUES (?1, ?2, ?3)",
        params![run, room, target],
    )?;
    redact(tx, run, room, target)
}

fn redact(tx: &rusqlite::Transaction<'_>, run: &str, room: &str, target: &str) -> Result<()> {
    tx.execute(
        "UPDATE events SET rank = ?4,
           record = json_set(record, '$.status', 'redacted', '$.raw.content', json('{}'))
         WHERE run_id = ?1 AND room_id = ?2 AND event_id = ?3 AND rank < ?4",
        params![run, room, target, EventStatus::Redacted as i32],
    )?;
    Ok(())
}
