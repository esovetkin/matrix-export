use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, DirBuilder, File, OpenOptions},
    io::{self, BufRead, BufReader, BufWriter, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Component, Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, bail, ensure};
use matrix_sdk::ruma::{OwnedRoomId, events::room::MediaSource};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::matrix::{Event, EventStatus, RoomInfo};

mod delta;
pub mod maintenance;
#[cfg(test)]
mod tests;

const STAGING_DB: &str = ".export/staging.sqlite3";
pub(crate) const MAX_MEDIA_BYTES: usize = 32 * 1024 * 1024;
const MISSING_INCREMENTAL_BASE: &str = "incremental sync requires the staging baseline for the published archive; restore the matching .export/staging.sqlite3 from the original archive";
const OMITTED_ROOM: &str = "room was absent from the refreshed Matrix inventory";

#[cfg(test)]
const ATTACHMENT_EVENT: &str = "rank = 1 AND (
    json_extract(record, '$.type') = 'm.sticker'
    OR (json_extract(record, '$.type') = 'm.room.message'
        AND CASE WHEN json_extract(record, '$.raw.content.\"m.relates_to\".rel_type') = 'm.replace'
            THEN json_extract(record, '$.raw.content.\"m.new_content\".msgtype')
            ELSE json_extract(record, '$.raw.content.msgtype')
        END IN ('m.image', 'm.video', 'm.audio', 'm.file'))
)";

#[cfg(test)]
fn attachment_page_sql() -> String {
    format!(
        "SELECT room_id, event_id FROM events INDEXED BY event_attachments_v2
         WHERE run_id = ?1 AND (room_id, event_id) > (?2, ?3) AND {ATTACHMENT_EVENT}
         UNION
         SELECT room_id, event_id FROM events INDEXED BY event_attachments_v2
         WHERE run_id = ?4 AND (room_id, event_id) > (?2, ?3) AND {ATTACHMENT_EVENT}
         ORDER BY room_id, event_id LIMIT 128"
    )
}

const SCHEMA: &str = "
CREATE TABLE runs (
    id TEXT PRIMARY KEY, account TEXT NOT NULL, homeserver TEXT NOT NULL,
    include_media INTEGER NOT NULL, started INTEGER NOT NULL, published INTEGER NOT NULL DEFAULT 0,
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
CREATE TABLE media (
    run_id TEXT NOT NULL, room_id TEXT NOT NULL, event_id TEXT NOT NULL, record TEXT NOT NULL,
    PRIMARY KEY(run_id, room_id, event_id)
);
PRAGMA user_version = 3;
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
    pub include_media: bool,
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
    pub changes: Option<&'a BTreeMap<OwnedRoomId, Vec<Event>>>,
    pub omitted: &'a BTreeSet<OwnedRoomId>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Attachment {
    pub room_id: OwnedRoomId,
    pub event_id: String,
    pub source: String,
    pub display_name: Option<String>,
    pub path: Option<String>,
    pub error: Option<String>,
}

impl Attachment {
    pub(crate) fn content(event: &Event) -> &serde_json::Value {
        let content = &event.raw["content"];
        if event.event_type == "m.room.message"
            && content
                .pointer("/m.relates_to/rel_type")
                .and_then(serde_json::Value::as_str)
                == Some("m.replace")
        {
            &content["m.new_content"]
        } else {
            content
        }
    }

    pub(crate) fn same_media_source(first: &Event, second: &Event) -> bool {
        fn descriptor(event: &Event) -> Option<serde_json::Value> {
            let source = MediaSource::deserialize(Attachment::content(event)).ok()?;
            serde_json::to_value(source).ok()
        }

        descriptor(first).is_some_and(|source| descriptor(second).as_ref() == Some(&source))
    }

    fn source_url(content: &serde_json::Value) -> &str {
        content
            .pointer("/file/url")
            .or_else(|| content.get("url"))
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
    }

    pub(crate) fn display_name(content: &serde_json::Value) -> Option<&str> {
        content
            .get("filename")
            .or_else(|| content.get("body"))
            .and_then(serde_json::Value::as_str)
    }

    pub fn from_event(event: &Event) -> Option<Self> {
        let content = Self::content(event);
        if event.event_type != "m.sticker"
            && (event.event_type != "m.room.message"
                || !matches!(
                    content["msgtype"].as_str(),
                    Some("m.image" | "m.video" | "m.audio" | "m.file")
                ))
        {
            return None;
        }
        Some(Self {
            room_id: event.room_id.clone(),
            event_id: event.event_id.to_string(),
            source: Self::source_url(content).into(),
            display_name: Self::display_name(content).map(str::to_owned),
            path: None,
            error: None,
        })
    }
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
    include_media: bool,
    pub recovery_error: Option<String>,
    pub rooms: Vec<RoomSummary>,
    pub media_index: Option<String>,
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
    pub media_failures: u64,
    path: Option<String>,
    pub error: Option<String>,
}

impl Manifest {
    fn same_export(&self, old: &Self) -> bool {
        self.include_media == old.include_media
            && self.recovery_error == old.recovery_error
            && self.rooms == old.rooms
            && self.media_index == old.media_index
    }

    pub fn partial(&self) -> bool {
        self.recovery_error.is_some()
            || self.rooms.iter().any(|room| {
                room.error.is_some() || room.undecryptable > 0 || room.media_failures > 0
            })
    }
}

#[derive(Deserialize)]
pub struct PublishedArchive {
    format_version: u32,
    pub run_id: uuid::Uuid,
    pub account: String,
    pub homeserver: String,
    pub rooms: Vec<PublishedRoom>,
    media_index: Option<PathBuf>,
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
        ensure!(
            manifest.format_version == 1,
            "unsupported archive manifest version"
        );
        ensure!(
            matrix_sdk::ruma::UserId::parse(&manifest.account).is_ok(),
            "invalid manifest account"
        );
        let homeserver =
            url::Url::parse(&manifest.homeserver).context("invalid manifest homeserver")?;
        ensure!(
            matches!(homeserver.scheme(), "http" | "https") && homeserver.has_host(),
            "invalid manifest homeserver"
        );
        ensure!(
            account.is_none_or(|id| id == manifest.account),
            "archive belongs to a different account"
        );
        let mut seen = BTreeSet::new();
        for entry in &manifest.rooms {
            ensure!(seen.insert(&entry.room.id), "duplicate room in manifest");
            if let Some(path) = &entry.path {
                ensure!(
                    !path.as_os_str().is_empty()
                        && path
                            .components()
                            .all(|part| matches!(part, Component::Normal(_))),
                    "invalid room path in manifest"
                );
            }
        }
        Ok(Some(manifest))
    }

    pub fn same_source(&self, other: &Self) -> bool {
        self.run_id == other.run_id
            && self.account == other.account
            && self.homeserver == other.homeserver
    }

    pub fn retained_attachment(&self, root: &Path, attachment: &Attachment) -> Option<Vec<u8>> {
        maintenance::retained_attachment(root, self, attachment)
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
        let mut count = 0;
        for (index, line) in BufReader::new(File::open(resolved)?).lines().enumerate() {
            let line = line.with_context(|| format!("reading {}:{}", path.display(), index + 1))?;
            let event: Event = serde_json::from_str(&line).map_err(|_| {
                anyhow::anyhow!("invalid event in {}:{}", path.display(), index + 1)
            })?;
            ensure!(
                event.room_id == self.room.id,
                "event has the wrong room in {}:{}",
                path.display(),
                index + 1
            );
            visit(event)?;
            count += 1;
        }
        ensure!(
            count == self.events,
            "event count does not match the manifest for {}",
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
    managed: bool,
}

impl Archive {
    pub fn open(root: &Path, account: &str, homeserver: &str) -> Result<Self> {
        Self::open_with_layout(root, account, homeserver, true)
    }

    #[cfg(test)]
    pub(crate) fn open_legacy(root: &Path, account: &str, homeserver: &str) -> Result<Self> {
        Self::open_with_layout(root, account, homeserver, false)
    }

    fn open_with_layout(
        root: &Path,
        account: &str,
        homeserver: &str,
        new_layout: bool,
    ) -> Result<Self> {
        private_dir(root).context("opening archive directory")?;
        let stage = root.join(".export");
        private_dir(&stage)?;
        let lock = lock(&stage.join("writer.lock"))?;
        let mut db = Connection::open(root.join(STAGING_DB))?;
        db.pragma_update(None, "synchronous", "FULL")?;
        let version: i64 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
        let mut managed = version == 4;
        match version {
            0 => {
                let transaction = db.transaction()?;
                transaction.execute_batch(SCHEMA)?;
                if new_layout && !root.join("manifest.json").try_exists()? {
                    delta::install_schema(&transaction)?;
                    managed = true;
                }
                transaction.commit()?;
            }
            1 | 2 => {
                let transaction = db.transaction()?;
                if version == 1 {
                    transaction.execute_batch(
                        "ALTER TABLE runs ADD COLUMN base_run_id TEXT;
                         ALTER TABLE runs ADD COLUMN full_scan INTEGER NOT NULL DEFAULT 0;",
                    )?;
                }
                transaction.execute_batch(
                    "ALTER TABLE runs ADD COLUMN sync_token TEXT;
                     ALTER TABLE rooms ADD COLUMN check_history INTEGER NOT NULL DEFAULT 1;
                     ALTER TABLE rooms ADD COLUMN sync_events TEXT NOT NULL DEFAULT '[]';
                     PRAGMA user_version = 3;",
                )?;
                transaction.commit()?;
            }
            3 | 4 => {}
            _ => bail!("unsupported staging database version {version}"),
        }
        let previous: Option<(String, String)> = db
            .query_row("SELECT account, homeserver FROM runs LIMIT 1", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .optional()?;
        let published = match File::open(root.join("manifest.json")) {
            Ok(file) => Some(serde_json::from_reader::<_, serde_json::Value>(file)?),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(error.into()),
        };
        if let Some(previous) = previous {
            ensure!(
                previous.0 == account && previous.1 == homeserver,
                "archive belongs to a different account or homeserver"
            );
        }
        let active = if let Some(published) = &published {
            ensure!(
                published["account"] == account && published["homeserver"] == homeserver,
                "manifest belongs to a different account or homeserver"
            );
            let id = published["run_id"]
                .as_str()
                .context("manifest is missing its run ID")?;
            Some(id)
        } else {
            None
        };
        let published_run_id = if managed {
            delta::open_views(&db)?;
            delta::checkpoint(&db)?.revision
        } else if let Some(id) = active {
            let updated = db.execute("UPDATE runs SET published = 1 WHERE id = ?1", [id])?;
            (updated > 0).then(|| id.to_owned())
        } else {
            None
        };
        #[cfg(test)]
        db.execute_batch(&format!(
            "CREATE INDEX IF NOT EXISTS event_attachments_v2 ON events(run_id, room_id, event_id)
             WHERE {ATTACHMENT_EVENT};
             DROP INDEX IF EXISTS event_attachments"
        ))?;
        #[cfg(not(test))]
        db.execute_batch(
            "DROP INDEX IF EXISTS event_attachments; DROP INDEX IF EXISTS event_attachments_v2",
        )?;
        let mut archive = Self {
            root: root.to_owned(),
            account: account.into(),
            homeserver: homeserver.into(),
            db,
            _lock: lock,
            published_run_id,
            managed,
        };
        if managed {
            archive.finish_prepared(active)?;
        }
        Ok(archive)
    }

    fn storage_id<'a>(&self, revision: &'a str) -> &'a str {
        if self.managed {
            delta::CURRENT
        } else {
            revision
        }
    }

    fn event_table(&self) -> &'static str {
        if self.managed {
            "effective_events"
        } else {
            "events"
        }
    }

    fn media_table(&self) -> &'static str {
        if self.managed {
            "effective_media"
        } else {
            "media"
        }
    }

    pub fn managed(&self) -> bool {
        self.managed
    }

    pub fn collect_after_index(&self, snapshot: &PublishedArchive) -> Result<()> {
        if self.managed {
            crate::search::verify_current_for_maintenance(&self.root, snapshot)?;
            delta::live_files(&self.db, &self.root, snapshot)?.collect(&self.root)?;
        }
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

    pub fn has_index_base(&self, snapshot: &PublishedArchive) -> Result<bool> {
        let revision = snapshot.run_id.to_string();
        if self.managed && self.published_run_id.as_deref() != Some(&revision) {
            return Ok(false);
        }
        let id = self.storage_id(&revision);
        let exists: bool = self.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM runs WHERE id = ?1 AND account = ?2 AND homeserver = ?3 AND published = 1)",
            params![id, snapshot.account, snapshot.homeserver], |row| row.get(0)
        )?;
        if !exists {
            return Ok(false);
        }
        let mut counts = self
            .db
            .prepare("SELECT room_id, COUNT(*) FROM events WHERE run_id = ?1 GROUP BY room_id")?;
        let counts = counts
            .query_map([id], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, u64>(1)?))
            })?
            .collect::<rusqlite::Result<BTreeMap<_, _>>>()?;
        Ok(snapshot
            .rooms
            .iter()
            .filter(|room| room.path.is_some())
            .all(|room| counts.get(room.room.id.as_str()).copied().unwrap_or(0) == room.events))
    }

    pub fn index_changes(
        &self,
        old: &PublishedArchive,
        new: &PublishedArchive,
    ) -> Result<BTreeSet<String>> {
        if self.managed {
            let previous: BTreeMap<_, _> = old
                .rooms
                .iter()
                .map(|room| (&room.room.id, &room.path))
                .collect();
            return Ok(new
                .rooms
                .iter()
                .filter(|room| {
                    previous
                        .get(&room.room.id)
                        .is_none_or(|path| *path != &room.path)
                })
                .map(|room| room.room.id.to_string())
                .collect());
        }
        let mut changed = BTreeSet::new();
        let old_id = old.run_id.to_string();
        let new_id = new.run_id.to_string();
        let mut query = self.db.prepare(
            "SELECT DISTINCT n.room_id FROM events AS n
             LEFT JOIN events AS o ON o.run_id = ?1 AND o.room_id = n.room_id AND o.event_id = n.event_id
             WHERE n.run_id = ?2 AND (o.event_id IS NULL OR n.record <> o.record OR n.rank <> o.rank)"
        )?;
        for (base, next) in [(&old_id, &new_id), (&new_id, &old_id)] {
            for room in query.query_map([base, next], |row| row.get(0))? {
                changed.insert(room?);
            }
        }
        Ok(changed)
    }

    pub fn published_token(&self) -> Result<Option<String>> {
        let Some(id) = &self.published_run_id else {
            return Ok(None);
        };
        Ok(self.db.query_row(
            "SELECT sync_token FROM runs WHERE id = ?1",
            [self.storage_id(id)],
            |row| row.get(0),
        )?)
    }

    #[cfg(test)]
    pub fn published_inventory(&self) -> Result<(Option<String>, Vec<RoomInfo>)> {
        let Some(id) = &self.published_run_id else {
            return Ok((None, Vec::new()));
        };
        let id = self.storage_id(id);
        let mut query = self
            .db
            .prepare("SELECT info FROM rooms WHERE run_id = ?1 ORDER BY room_id")?;
        let mut rows = query.query([id])?;
        let mut rooms = Vec::new();
        while let Some(row) = rows.next()? {
            rooms.push(serde_json::from_str(&row.get::<_, String>(0)?)?);
        }
        Ok((self.published_token()?, rooms))
    }

    pub fn start(
        &mut self,
        inventory: &[RoomInfo],
        include_media: bool,
        full_scan: bool,
        sync: Option<SyncCheckpoint<'_>>,
    ) -> Result<Run> {
        let pending = self.db.query_row(
            "SELECT id, include_media, started, base_run_id, full_scan, sync_token FROM runs WHERE published = 0 ORDER BY started DESC LIMIT 1",
            [], |row| Ok(Run { id: row.get(0)?, include_media: row.get(1)?, started: row.get(2)?, base_run_id: row.get(3)?, full_scan: row.get(4)?, sync_token: row.get(5)? }),
        ).optional()?;
        if let Some(mut run) = pending {
            ensure!(
                run.include_media || !include_media,
                "rerun with the original --include-media setting to resume"
            );
            ensure!(
                run.full_scan == full_scan,
                "rerun with the original --full setting to resume"
            );
            ensure!(
                !self.managed || run.full_scan || run.base_run_id == self.published_run_id,
                "pending sync belongs to a different archive revision"
            );
            if run.include_media && !include_media {
                self.db
                    .execute("UPDATE runs SET include_media = 0 WHERE id = ?1", [&run.id])?;
                run.include_media = false;
            }
            if let Some(sync) = sync {
                self.retain_rooms_on_resume(&run, sync.omitted)?;
            }
            return Ok(run);
        }
        let run = Run {
            id: uuid::Uuid::new_v4().to_string(),
            include_media,
            started: now()?,
            base_run_id: if full_scan {
                None
            } else {
                self.published_run_id.clone()
            },
            full_scan,
            sync_token: sync.as_ref().map(|sync| sync.token.to_owned()),
        };
        let base = run.base_run_id.as_deref().map(|id| self.storage_id(id));
        let tx = self.db.transaction()?;
        tx.execute(
            "INSERT INTO runs (id, account, homeserver, include_media, started, base_run_id, full_scan, sync_token) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![run.id, self.account, self.homeserver, run.include_media, run.started, run.base_run_id, run.full_scan, run.sync_token],
        )?;
        let changes = sync.as_ref().and_then(|sync| sync.changes);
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
        if !self.managed {
            seed_history(&tx, &run, None)?;
        }
        if let Some(changes) = changes {
            for (room, events) in changes {
                Self::stage_events(self.managed, &tx, &run, room.as_str(), events)?;
            }
        }
        tx.commit()?;
        Ok(run)
    }

    fn retain_rooms_on_resume(&mut self, run: &Run, omitted: &BTreeSet<OwnedRoomId>) -> Result<()> {
        let previous = self.published_snapshot()?;
        let tx = self.db.transaction()?;
        for entry in previous.iter().flat_map(|snapshot| &snapshot.rooms) {
            let room = &entry.room;
            let error = room.membership.accessible().then_some(OMITTED_ROOM);
            let added = tx.execute(
                "INSERT INTO rooms (run_id, room_id, info, check_history, error)
                 VALUES (?1, ?2, ?3, 0, ?4) ON CONFLICT DO NOTHING",
                params![
                    run.id,
                    room.id.as_str(),
                    serde_json::to_string(room)?,
                    error
                ],
            )?;
            if added > 0 && !self.managed {
                seed_history(&tx, run, Some(room.id.as_str()))?;
            }
        }
        for room in omitted {
            tx.execute(
                "UPDATE rooms SET check_history = 0, error = ?3
                 WHERE run_id = ?1 AND room_id = ?2 AND json_extract(info, '$.membership') IN ('joined','left')",
                params![run.id, room.as_str(), OMITTED_ROOM],
            )?;
        }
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
        let Some(base) = &run.base_run_id else {
            return Ok(None);
        };
        let base = self.storage_id(base);
        self.db
            .query_row(
                "SELECT e.event_id FROM events e
             JOIN rooms r ON r.run_id = e.run_id AND r.room_id = e.room_id
             WHERE e.run_id = ?1 AND e.room_id = ?2 AND r.done = 1 AND r.error IS NULL
               AND json_extract(r.info, '$.membership') = ?3
             ORDER BY e.timestamp DESC, e.event_id DESC LIMIT 1",
                params![base, room.id.as_str(), room.membership.as_str()],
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
            "DELETE FROM redactions WHERE run_id = ?1 AND room_id = ?2",
            values,
        )?;
        tx.execute(
            "DELETE FROM seen_cursors WHERE run_id = ?1 AND room_id = ?2",
            values,
        )?;
        tx.execute(
            "DELETE FROM media WHERE run_id = ?1 AND room_id = ?2",
            values,
        )?;
        tx.execute("UPDATE rooms SET cursor = NULL, done = 0, restarted = 1 WHERE run_id = ?1 AND room_id = ?2", values)?;
        if !self.managed {
            seed_history(&tx, run, Some(id.as_str()))?;
        }
        let events: String = tx.query_row(
            "SELECT sync_events FROM rooms WHERE run_id = ?1 AND room_id = ?2",
            values,
            |row| row.get(0),
        )?;
        let events: Vec<Event> = serde_json::from_str(&events)?;
        Self::stage_events(self.managed, &tx, run, id.as_str(), &events)?;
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
        Self::stage_events(self.managed, &tx, run, id.as_str(), events)?;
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
        let table = self.event_table();
        let mut query = self.db.prepare(&format!(
            r#"WITH replies AS (
                SELECT json_extract(record, '$.raw.content."m.relates_to".event_id') AS root, COUNT(*) AS total
                FROM {table} WHERE run_id = ?1 AND room_id = ?2
                AND json_extract(record, '$.raw.content."m.relates_to".rel_type') = 'm.thread'
                GROUP BY root
             )
             SELECT e.event_id FROM {table} e LEFT JOIN replies r ON e.event_id = r.root
             WHERE e.run_id = ?1 AND e.room_id = ?2
             AND json_extract(e.record, '$.raw.unsigned."m.relations"."m.thread".count') > COALESCE(r.total, 0)
             ORDER BY e.event_id"#,
        ))?;
        let mut rows = query.query(params![run.id, id.as_str()])?;
        let mut roots = Vec::new();
        while let Some(row) = rows.next()? {
            roots.push(row.get::<_, String>(0)?.try_into()?);
        }
        Ok(roots)
    }

    pub fn commit_thread(&mut self, run: &Run, id: &OwnedRoomId, events: &[Event]) -> Result<()> {
        let tx = self.db.transaction()?;
        Self::stage_events(self.managed, &tx, run, id.as_str(), events)?;
        tx.commit()?;
        Ok(())
    }

    fn stage_events(
        managed: bool,
        tx: &rusqlite::Transaction<'_>,
        run: &Run,
        room: &str,
        events: &[Event],
    ) -> Result<()> {
        if managed {
            delta::store(tx, run, room, events)
        } else {
            store_events(tx, &run.id, room, events)
        }
    }

    #[cfg(test)]
    pub fn media_candidates(&self, run: &Run, after: Option<(&str, &str)>) -> Result<Vec<Event>> {
        let (room, event) = after.unwrap_or(("", ""));
        let mut cursor = (room.to_owned(), event.to_owned());
        let mut checked_paths = BTreeMap::new();
        let events = self.event_table();
        let media = self.media_table();
        let baseline = self.managed.then_some(delta::CURRENT);
        let mut page = self.db.prepare_cached(&attachment_page_sql())?;
        let mut read_event = self.db.prepare_cached(&format!(
            "SELECT record FROM {events}
             WHERE run_id = ?1 AND room_id = ?2 AND event_id = ?3 AND {ATTACHMENT_EVENT}"
        ))?;
        let mut read_media = self.db.prepare_cached(&format!(
            "SELECT json_extract(record, '$.path') FROM {media}
             WHERE run_id = ?1 AND room_id = ?2 AND event_id = ?3
                AND json_extract(record, '$.source') = ?4"
        ))?;
        loop {
            let mut rows = page.query(params![run.id, cursor.0, cursor.1, baseline])?;
            let mut candidates = Vec::new();
            let mut last = None;
            while let Some(row) = rows.next()? {
                let key: (String, String) = (row.get(0)?, row.get(1)?);
                let values = params![run.id, key.0, key.1];
                if let Some(record) = read_event
                    .query_row(values, |row| row.get::<_, String>(0))
                    .optional()?
                {
                    let event = serde_json::from_str::<Event>(&record)?;
                    let source = Attachment::source_url(Attachment::content(&event));
                    let cached = read_media
                        .query_row(params![run.id, key.0, key.1, source], |row| {
                            row.get::<_, Option<String>>(0)
                        })
                        .optional()?;
                    let needs_download = match cached {
                        None => true,
                        Some(None) => false,
                        Some(Some(path)) => {
                            let valid = match checked_paths.entry(path) {
                                std::collections::btree_map::Entry::Occupied(entry) => *entry.get(),
                                std::collections::btree_map::Entry::Vacant(entry) => {
                                    let valid = maintenance::attachment_valid(
                                        &self.root,
                                        Path::new(entry.key()),
                                    )?;
                                    *entry.insert(valid)
                                }
                            };
                            !valid
                        }
                    };
                    if needs_download {
                        candidates.push(event);
                    }
                }
                last = Some(key);
            }
            let Some(last) = last else {
                return Ok(candidates);
            };
            if !candidates.is_empty() {
                return Ok(candidates);
            }
            cursor = last;
        }
    }

    #[cfg(test)]
    pub fn save_attachment(&self, run: &Run, attachment: &Attachment) -> Result<()> {
        self.db.execute(
            "INSERT OR REPLACE INTO media VALUES (?1, ?2, ?3, ?4)",
            params![
                run.id,
                attachment.room_id.as_str(),
                attachment.event_id,
                serde_json::to_string(attachment)?
            ],
        )?;
        Ok(())
    }

    #[cfg(test)]
    pub fn write_attachment(&self, run: &Run, bytes: &[u8]) -> Result<String> {
        if self.managed {
            return delta::object(&self.root, "media", None, |file| Ok(file.write_all(bytes)?));
        }
        let relative = format!("runs/{}/media/{}", run.id, hash(bytes));
        let path = self.root.join(&relative);
        private_dir(path.parent().context("media directory missing")?)?;
        if !maintenance::attachment_valid(&self.root, Path::new(&relative))? {
            atomic_write(&path, |file| Ok(file.write_all(bytes)?))?;
        }
        Ok(relative)
    }

    pub fn retain_unscanned_full_room_history(&mut self, run: &Run) -> Result<()> {
        if !run.full_scan || self.managed {
            return Ok(());
        }
        let unscanned: BTreeMap<_, _> = self
            .rooms(run)?
            .into_iter()
            .filter(|room| !room.info.membership.accessible() || room.error.is_some())
            .map(|room| (room.info.id, room.info.membership))
            .collect();
        if unscanned.is_empty() {
            return Ok(());
        }
        let Some(previous) = self.published_snapshot()? else {
            return Ok(());
        };
        let previous_id = previous.run_id.to_string();
        let tx = self.db.transaction()?;
        for room in previous
            .rooms
            .iter()
            .filter(|room| room.path.is_some() && unscanned.contains_key(&room.room.id))
        {
            let room_id = room.room.id.as_str();
            let mut redactions =
                tx.prepare("SELECT target FROM redactions WHERE run_id = ?1 AND room_id = ?2")?;
            for target in redactions
                .query_map(params![previous_id, room_id], |row| row.get::<_, String>(0))?
            {
                record_redaction(&tx, &run.id, room_id, &target?)?;
            }
            room.visit_events(&self.root, |event| {
                store_event(&tx, &run.id, room_id, &event, false)
            })
            .with_context(|| format!("retaining previously published history for {room_id}"))?;
            if run.include_media || !unscanned[&room.room.id].accessible() {
                tx.execute(
                    "INSERT OR IGNORE INTO media
                     SELECT ?1, m.room_id, m.event_id, m.record
                     FROM media m JOIN events e ON e.run_id = ?1 AND e.room_id = m.room_id AND e.event_id = m.event_id
                     WHERE m.run_id = ?2 AND m.room_id = ?3
                       AND e.rank = 1 AND json_extract(m.record, '$.path') IS NOT NULL",
                    params![run.id, previous_id, room_id],
                )?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn publish(&mut self, run: &Run, recovery_error: Option<String>) -> Result<Manifest> {
        if !run.include_media {
            self.retain_rescanned_media(run)?;
        }
        let previous: Option<Manifest> = if self.managed && self.published_run_id.is_some() {
            Some(serde_json::from_reader(File::open(
                self.root.join("manifest.json"),
            )?)?)
        } else {
            None
        };
        let run_dir = self.root.join("runs").join(&run.id);
        if !self.managed {
            private_dir(&run_dir.join("rooms"))?;
        }
        let events_table = self.event_table();
        let media_table = self.media_table();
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
                self.db.query_row(&format!(
                    "SELECT COUNT(*),
                     COUNT(CASE WHEN json_extract(record, '$.type') IN ('m.room.message','m.sticker') THEN 1 END),
                     COUNT(CASE WHEN rank = 0 THEN 1 END), MIN(timestamp), MAX(timestamp)
                     FROM {events_table} WHERE run_id = ?1 AND room_id = ?2"), key,
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )?
            };
            let media_failures = if run.include_media {
                self.db.query_row(&format!(
                    "SELECT COUNT(*) FROM {media_table} WHERE run_id = ?1 AND room_id = ?2 AND json_extract(record,'$.error') IS NOT NULL"),
                    key, |r| r.get(0),
                )?
            } else {
                0
            };
            let status = match (
                info.membership.accessible(),
                progress.error.as_ref(),
                events,
                undecryptable,
                media_failures,
            ) {
                (false, _, _, _, _) => "skipped",
                (_, Some(_), 0, _, _) => "inaccessible",
                (_, Some(_), _, _, _) => "partial",
                (_, _, _, keys, media) if keys > 0 || media > 0 => "partial",
                (_, _, 0, _, _) => "empty",
                _ => "complete",
            };
            let path = if events > 0 || (info.membership.accessible() && progress.done) {
                let old_path = old.and_then(|room| room.path.as_deref());
                if let Some(path) = old_path.filter(|_| reuse) {
                    Some(path.to_owned())
                } else {
                    let statement = format!(
                        "SELECT record FROM {events_table} WHERE run_id = ?1 AND room_id = ?2 ORDER BY timestamp, event_id"
                    );
                    let path = if self.managed {
                        delta::object(&self.root, "rooms", old_path, |file| {
                            self.write_rows(file, &statement, key)
                        })?
                    } else {
                        let relative =
                            format!("runs/{}/rooms/{}.jsonl", run.id, hash(info.id.as_bytes()));
                        atomic_write(&self.root.join(&relative), |file| {
                            self.write_rows(file, &statement, key)
                        })?;
                        relative
                    };
                    Some(path)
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
                media_failures,
                path,
                error: progress.error,
            });
        }
        let media_index = if run.include_media {
            let statement = format!(
                "SELECT m.record FROM {media_table} m JOIN {events_table} e USING (run_id, room_id, event_id)
                 WHERE m.run_id = ?1 AND e.rank = 1 ORDER BY m.room_id, m.event_id");
            let key = [&run.id];
            let path = if self.managed {
                let old_path = previous
                    .as_ref()
                    .and_then(|manifest| manifest.media_index.as_deref());
                if let (Some(path), Some(old)) = (old_path, previous.as_ref())
                    && !delta::media_may_change(&self.db, run, old)?
                {
                    path.to_owned()
                } else {
                    delta::object(&self.root, "media-index", old_path, |file| {
                        self.write_rows(file, &statement, key)
                    })?
                }
            } else {
                let relative = format!("runs/{}/media.jsonl", run.id);
                atomic_write(&self.root.join(&relative), |file| {
                    self.write_rows(file, &statement, key)
                })?;
                relative
            };
            Some(path)
        } else {
            None
        };
        let manifest = Manifest {
            format_version: 1,
            run_id: run.id.clone(),
            base_run_id: run.base_run_id.clone(),
            account: self.account.clone(),
            homeserver: self.homeserver.clone(),
            started_at_ms: run.started,
            finished_at_ms: now()?,
            include_media: run.include_media,
            recovery_error,
            rooms: summaries,
            media_index,
        };
        if self.managed {
            return self.publish_delta(run, manifest, previous);
        }
        File::open(&run_dir)?.sync_all()?;
        File::open(self.root.join("runs"))?.sync_all()?;
        atomic_write(&self.root.join("manifest.json"), |file| {
            serde_json::to_writer_pretty(&mut *file, &manifest)?;
            Ok(file.write_all(b"\n")?)
        })?;
        self.db
            .execute("UPDATE runs SET published = 1 WHERE id = ?1", [&run.id])?;
        self.published_run_id = Some(run.id.clone());
        Ok(manifest)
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

fn seed_history(tx: &rusqlite::Transaction<'_>, run: &Run, room: Option<&str>) -> Result<()> {
    let Some(base) = &run.base_run_id else {
        return Ok(());
    };
    let values = params![run.id, base, room];
    tx.execute(
        "INSERT INTO events
         SELECT ?1, e.room_id, e.event_id, e.timestamp, e.rank, e.record
         FROM events e JOIN rooms r ON r.run_id = ?1 AND r.room_id = e.room_id
         WHERE e.run_id = ?2 AND (?3 IS NULL OR e.room_id = ?3)",
        values,
    )?;
    tx.execute(
        "INSERT INTO redactions
         SELECT ?1, d.room_id, d.target
         FROM redactions d JOIN rooms r ON r.run_id = ?1 AND r.room_id = d.room_id
         WHERE d.run_id = ?2 AND (?3 IS NULL OR d.room_id = ?3)",
        values,
    )?;
    tx.execute(
        "INSERT INTO media
         SELECT ?1, m.room_id, m.event_id, m.record
         FROM media m JOIN events e ON e.run_id = ?1 AND e.room_id = m.room_id AND e.event_id = m.event_id
         JOIN rooms r ON r.run_id = e.run_id AND r.room_id = e.room_id
         WHERE m.run_id = ?2 AND (?3 IS NULL OR m.room_id = ?3)
           AND e.rank = 1 AND json_extract(m.record, '$.path') IS NOT NULL
           AND (?4 OR json_extract(r.info, '$.membership') NOT IN ('joined', 'left'))",
        params![run.id, base, room, run.include_media],
    )?;
    Ok(())
}

fn store_events(
    tx: &rusqlite::Transaction<'_>,
    run: &str,
    room: &str,
    events: &[Event],
) -> Result<()> {
    for event in events {
        store_event(tx, run, room, event, true)?;
    }
    Ok(())
}

fn store_event(
    tx: &rusqlite::Transaction<'_>,
    run: &str,
    room: &str,
    event: &Event,
    prefer_incoming: bool,
) -> Result<()> {
    let id = event.event_id.as_str();
    tx.execute(
        "INSERT INTO events VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT DO UPDATE SET rank = excluded.rank, record = excluded.record
         WHERE excluded.rank > events.rank OR (?7 AND excluded.rank = events.rank)",
        params![
            run,
            room,
            id,
            event.origin_server_ts,
            event.status as i32,
            serde_json::to_string(event)?,
            prefer_incoming,
        ],
    )?;
    if let Some(target) = event.redacts() {
        record_redaction(tx, run, room, target)?;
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
