use std::{
    fs::{self, File},
    io,
    os::unix::fs::PermissionsExt,
    path::Path,
    time::Duration,
};

use crate::{
    event::{self, CountEvidence, Event, ThreadGap},
    matrix::RoomInfo,
};
use anyhow::{Context, Result, ensure};
use matrix_sdk::ruma::{EventId, RoomId};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, functions::FunctionFlags, params, types::ValueRef,
};
use uuid::Uuid;

use super::{
    ArchiveIdentity, Publication, PublishedRoom, PublishedStamp, RoomProgress, ScanPlan, ScanState,
    private_dir, require_archive_file, try_lock, verify_private_dir,
};

pub const FILE: &str = "archive.sqlite3";
pub const VERSION: i64 = 8;
pub const APPLICATION_ID: i64 = 0x4d415258;

const SCHEMA: &str = include_str!("schema.sql");

pub fn writer_lock(root: &Path) -> Result<File> {
    private_dir(root)?;
    let file = File::open(root)?;
    try_lock(&file)?;
    Ok(file)
}

fn exists(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn private_file(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            ensure!(
                metadata.is_file() && metadata.permissions().mode() & 0o077 == 0,
                "{} must be a private regular file",
                path.display()
            );
            Ok(true)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn configure(db: &Connection, write: bool) -> Result<()> {
    db.busy_timeout(Duration::from_secs(5))?;
    db.pragma_update(None, "foreign_keys", true)?;
    db.pragma_update(None, "temp_store", "MEMORY")?;
    if write {
        db.pragma_update(None, "synchronous", "FULL")?;
        db.pragma_update(None, "secure_delete", true)?;
        db.create_scalar_function(
            "redact_record",
            1,
            FunctionFlags::SQLITE_UTF8
                | FunctionFlags::SQLITE_DETERMINISTIC
                | FunctionFlags::SQLITE_DIRECTONLY,
            |ctx| {
                let mut event: Event = serde_json::from_str(&ctx.get::<String>(0)?)
                    .map_err(|error| rusqlite::Error::UserFunctionError(Box::new(error)))?;
                event.redact();
                serde_json::to_string(&event)
                    .map_err(|error| rusqlite::Error::UserFunctionError(Box::new(error)))
            },
        )?;
        db.create_scalar_function(
            "event_records_equal",
            2,
            FunctionFlags::SQLITE_UTF8
                | FunctionFlags::SQLITE_DETERMINISTIC
                | FunctionFlags::SQLITE_DIRECTONLY,
            |ctx| {
                let (left, right) = (ctx.get_raw(0), ctx.get_raw(1));
                if left == right {
                    return Ok(true);
                }
                let (ValueRef::Text(left), ValueRef::Text(right)) = (left, right) else {
                    return Ok(false);
                };
                event::records_equal(left, right).map_err(|_| {
                    rusqlite::Error::UserFunctionError(Box::new(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid archived event record",
                    )))
                })
            },
        )?;
    }
    Ok(())
}

fn validate(db: &Connection) -> Result<i64> {
    let application: i64 = db.pragma_query_value(None, "application_id", |r| r.get(0))?;
    let version: i64 = db.pragma_query_value(None, "user_version", |r| r.get(0))?;
    ensure!(
        application == APPLICATION_ID && matches!(version, 6 | 7 | VERSION),
        "unsupported archive database format (application {application}, version {version})"
    );
    let mode: String = db.pragma_query_value(None, "journal_mode", |r| r.get(0))?;
    ensure!(
        matches!(mode.as_str(), "wal" | "delete" | "truncate" | "persist"),
        "unsupported archive journal mode"
    );
    let tables: u32 = db.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN ('archive_state','rooms','events','redactions','pending_run','pending_rooms','pending_events','pending_redactions','pending_cursors')",
        [], |r|r.get(0))?;
    let indexes: u32 = db.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE type='index' AND name IN ('event_order','pending_event_order','event_replacements')",
        [], |r|r.get(0))?;
    ensure!(
        tables == 9 && indexes == if version == 6 { 2 } else { 3 },
        "archive schema is incomplete"
    );
    Ok(version)
}

fn open_database(root: &Path, write: bool) -> Result<(Connection, i64)> {
    verify_private_dir(root)?;
    ensure!(
        private_file(&root.join(FILE))?,
        "archive database does not exist"
    );
    for suffix in ["-wal", "-shm", "-journal"] {
        private_file(&root.join(format!("{FILE}{suffix}")))?;
    }
    let flags = if write {
        OpenFlags::SQLITE_OPEN_READ_WRITE
    } else {
        OpenFlags::SQLITE_OPEN_READ_ONLY
    };
    let db = Connection::open_with_flags(root.join(FILE), flags)?;
    configure(&db, write)?;
    let version = validate(&db)?;
    Ok((db, version))
}

pub fn preflight(root: &Path, account: Option<&str>, homeserver: Option<&str>) -> Result<()> {
    let (db, _) = open_database(root, false)?;
    identity(&db, account, homeserver)?;
    Ok(())
}

pub fn upgrade_if_needed(root: &Path, account: Option<&str>) -> Result<()> {
    let (db, version) = open_database(root, false)?;
    drop(db);
    if version != VERSION {
        drop(open_writer(root, account, None)?);
    }
    Ok(())
}

pub fn open_read(root: &Path) -> Result<Connection> {
    let (db, version) = open_database(root, false)?;
    ensure!(
        version >= 7,
        "archive schema v{version} requires an upgrade; run matrix-export index rebuild or sync"
    );
    Ok(db)
}

pub fn open_writer(
    root: &Path,
    account: Option<&str>,
    homeserver: Option<&str>,
) -> Result<Connection> {
    let (mut db, version) = open_database(root, true)?;
    identity(&db, account, homeserver)?;
    let mode: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
    ensure!(mode.eq_ignore_ascii_case("wal"), "could not enable WAL");
    if version == 6 {
        migrate_v6(&mut db)?;
    }
    if version < 8 {
        migrate_v7(&mut db)?;
    }
    Ok(db)
}

struct EncodedEvent {
    record: String,
    thread_count: Option<i64>,
    thread_root: Option<matrix_sdk::ruma::OwnedEventId>,
    replacement_target: Option<matrix_sdk::ruma::OwnedEventId>,
}

impl EncodedEvent {
    fn new(event: Event) -> Result<Self> {
        let mut event = event.normalized();
        let thread_count = event.thread_count.take();
        Ok(Self {
            thread_count,
            thread_root: event.thread_root(),
            replacement_target: event.replacement().map(|(target, _)| target),
            record: serde_json::to_string(&event)?,
        })
    }
}

fn migrate_v6(db: &mut Connection) -> Result<()> {
    let tx = db.transaction()?;
    for table in ["events", "pending_events"] {
        tx.execute_batch(&format!(
            "ALTER TABLE {table} ADD COLUMN thread_count INTEGER CHECK(thread_count IS NULL OR (rank<2 AND typeof(thread_count)='integer' AND thread_count>=0));
            ALTER TABLE {table} ADD COLUMN thread_root TEXT CHECK(thread_root IS NULL OR (rank<2 AND thread_root<>event_id));
            ALTER TABLE {table} ADD COLUMN replacement_target TEXT CHECK(replacement_target IS NULL OR (rank=1 AND replacement_target<>event_id));"
        ))?;
        let mut after = (String::new(), String::new());
        loop {
            let batch = {
                let mut statement = tx.prepare(&format!(
                    "SELECT room_id,event_id,record,timestamp,rank FROM {table}
                    WHERE (room_id,event_id)>(?1,?2) ORDER BY room_id,event_id LIMIT 256"
                ))?;
                statement
                    .query_map(params![after.0, after.1], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, i64>(3)?,
                            row.get::<_, i32>(4)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?
            };
            if batch.is_empty() {
                break;
            }
            let mut update = tx.prepare(&format!("UPDATE {table} SET record=?3,thread_count=?4,thread_root=?5,replacement_target=?6 WHERE room_id=?1 AND event_id=?2"))?;
            for (room, id, record, timestamp, rank) in batch {
                let event = decode_record(&room, &id, timestamp, rank, &record)?;
                let encoded = EncodedEvent::new(event)?;
                update.execute(params![
                    room,
                    id,
                    encoded.record,
                    encoded.thread_count,
                    encoded.thread_root.as_deref().map(EventId::as_str),
                    encoded.replacement_target.as_deref().map(EventId::as_str)
                ])?;
                after = (room, id);
            }
        }
    }
    let checkpoints = {
        let mut stmt =
            tx.prepare("SELECT room_id,sync_events FROM pending_rooms WHERE sync_events!='[]'")?;
        stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
    };
    for (room, raw) in checkpoints {
        let events: Vec<_> = serde_json::from_str::<Vec<Event>>(&raw)?
            .into_iter()
            .map(Event::normalized)
            .collect();
        tx.execute(
            "UPDATE pending_rooms SET sync_events=?2 WHERE room_id=?1",
            params![room, serde_json::to_string(&events)?],
        )?;
    }
    tx.execute_batch("CREATE INDEX event_replacements ON events(room_id,replacement_target) WHERE replacement_target IS NOT NULL;")?;
    tx.pragma_update(None, "user_version", 7)?;
    tx.commit()?;
    Ok(())
}

fn migrate_v7(db: &mut Connection) -> Result<()> {
    // Rebuild only the pending-room table, retaining its child rows.
    db.pragma_update(None, "foreign_keys", false)?;
    let result = (|| -> Result<()> {
        let tx = db.transaction()?;
        let (_, definition) = SCHEMA
            .split_once("CREATE TABLE pending_rooms (")
            .context("pending room schema missing")?;
        let (definition, _) = definition
            .split_once("CREATE TABLE pending_events")
            .context("pending event schema missing")?;
        tx.execute_batch(&format!("CREATE TABLE migrated_rooms ({definition}"))?;
        tx.execute_batch("
            INSERT INTO migrated_rooms(room_id,run_id,info,plan,boundary,state,cursor,restart_used,error,sync_events)
            WITH legacy AS (
                SELECT p.*,
                    CASE WHEN NOT p.check_history OR json_extract(p.info,'$.membership') NOT IN ('joined','left') THEN 'preserve'
                        WHEN r.full_scan THEN 'full' ELSE 'incremental' END AS plan,
                    CASE WHEN p.error IS NOT NULL THEN 'failed'
                        WHEN json_extract(p.info,'$.membership') NOT IN ('joined','left') THEN 'skipped'
                        WHEN NOT p.check_history THEN 'finished'
                        WHEN p.done THEN 'threads' ELSE 'history' END AS state
                FROM pending_rooms p JOIN pending_run r USING(run_id)
            )
            SELECT p.room_id,p.run_id,p.info,p.plan,
                CASE WHEN p.plan='incremental'
                    THEN (SELECT e.event_id FROM events e JOIN rooms old USING(room_id)
                        WHERE e.room_id=p.room_id AND old.done=1 AND old.error IS NULL
                        AND json_extract(old.info,'$.membership')=json_extract(p.info,'$.membership')
                        ORDER BY e.timestamp DESC,e.event_id DESC LIMIT 1) END,
                p.state,CASE WHEN p.state='history' THEN p.cursor END,
                CASE WHEN p.state='history' THEN p.restarted ELSE 0 END,
                p.error,p.sync_events FROM legacy p;
            DROP TABLE pending_rooms;
            ALTER TABLE migrated_rooms RENAME TO pending_rooms;
        ")?;
        ensure!(
            !tx.prepare("PRAGMA foreign_key_check")?.exists([])?,
            "archive migration violates foreign keys"
        );
        tx.pragma_update(None, "user_version", VERSION)?;
        tx.commit()?;
        Ok(())
    })();
    db.pragma_update(None, "foreign_keys", true)?;
    result
}

pub fn initialize(root: &Path, account: &str, homeserver: &str) -> Result<Connection> {
    private_dir(root)?;
    for path in ["manifest.json", ".export", "objects", "snapshots"] {
        ensure!(
            !exists(&root.join(path))?,
            "unsupported legacy archive format"
        );
    }
    ensure!(
        matrix_sdk::ruma::UserId::parse(account).is_ok(),
        "invalid archive account"
    );
    let server = url::Url::parse(homeserver)?;
    ensure!(
        matches!(server.scheme(), "http" | "https") && server.has_host(),
        "invalid archive homeserver"
    );
    let path = root.join(FILE);
    for suffix in ["", "-wal", "-shm", "-journal"] {
        let existing = root.join(format!("{FILE}{suffix}"));
        ensure!(
            !exists(&existing)?,
            "refusing to initialize over existing archive file {}",
            existing.display()
        );
    }
    let staging = tempfile::Builder::new()
        .prefix(".archive-initializing-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(root)?;
    let temporary = tempfile::Builder::new()
        .prefix("archive-")
        .suffix(".sqlite3")
        .permissions(fs::Permissions::from_mode(0o600))
        .tempfile_in(staging.path())?;
    #[cfg(test)]
    initialization_crash_point("created");
    let mut db = Connection::open_with_flags(temporary.path(), OpenFlags::SQLITE_OPEN_READ_WRITE)?;
    configure(&db, true)?;
    let mode: String = db.query_row("PRAGMA journal_mode=DELETE", [], |r| r.get(0))?;
    ensure!(
        mode.eq_ignore_ascii_case("delete"),
        "could not select rollback journal for archive initialization"
    );
    let tx = db.transaction()?;
    tx.execute_batch(SCHEMA)?;
    tx.pragma_update(None, "application_id", APPLICATION_ID)?;
    tx.pragma_update(None, "user_version", VERSION)?;
    tx.execute(
        "INSERT INTO archive_state(singleton,archive_id,account,homeserver) VALUES(1,?1,?2,?3)",
        params![Uuid::new_v4().to_string(), account, homeserver],
    )?;
    #[cfg(test)]
    initialization_crash_point("before-commit");
    tx.commit()?;
    #[cfg(test)]
    initialization_crash_point("after-commit");
    validate(&db)?;
    identity(&db, Some(account), Some(homeserver))?;
    db.close()
        .map_err(|(_, error)| error)
        .context("closing initialized archive")?;
    temporary.as_file().sync_all()?;
    #[cfg(test)]
    initialization_crash_point("before-install");
    let installed = temporary
        .persist_noclobber(&path)
        .map_err(|error| error.error)
        .context("installing initialized archive without replacing an existing file")?;
    drop(installed);
    #[cfg(test)]
    initialization_crash_point("after-install");
    drop(staging);
    File::open(root)?
        .sync_all()
        .context("syncing archive directory")?;
    open_writer(root, Some(account), Some(homeserver))
}

pub fn identity(
    db: &Connection,
    account: Option<&str>,
    homeserver: Option<&str>,
) -> Result<(ArchiveIdentity, Option<Uuid>)> {
    let (id, user, server, revision): (String, String, String, Option<String>) = db.query_row(
        "SELECT archive_id, account, homeserver, revision FROM archive_state WHERE singleton=1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    let url = url::Url::parse(&server)?;
    ensure!(
        matches!(url.scheme(), "http" | "https") && url.has_host(),
        "invalid archive homeserver"
    );
    let identity = ArchiveIdentity {
        archive_id: Uuid::parse_str(&id)?,
        account: matrix_sdk::ruma::UserId::parse(&user).context("invalid archive account")?,
        homeserver: server,
    };
    identity.require_account(account, homeserver)?;
    Ok((
        identity,
        revision.as_deref().map(Uuid::parse_str).transpose()?,
    ))
}

pub(super) fn rooms(db: &Connection) -> Result<Vec<PublishedRoom>> {
    let mut statement = db.prepare(
        "SELECT room_id,info,status,error,events,messages,undecryptable,oldest_event_ts,newest_event_ts FROM rooms ORDER BY room_id")?;
    let mut rows = statement.query([])?;
    let mut rooms = Vec::new();
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        let room: RoomInfo = serde_json::from_str(&row.get::<_, String>(1)?)?;
        ensure!(room.id.as_str() == id, "published room identity mismatch");
        rooms.push(PublishedRoom {
            room,
            status: row.get(2)?,
            error: row.get(3)?,
            events: row.get(4)?,
            messages: row.get(5)?,
            undecryptable: row.get(6)?,
            oldest_event_ts: row.get(7)?,
            newest_event_ts: row.get(8)?,
        });
    }
    Ok(rooms)
}

pub struct PublishedSnapshot {
    db: Connection,
    stamp: PublishedStamp,
}

impl PublishedSnapshot {
    pub fn load(root: &Path, account: Option<&str>) -> Result<Option<Self>> {
        require_archive_file(root)?;
        if !root.join(FILE).try_exists()? {
            return Ok(None);
        }
        let db = open_read(root)?;
        db.execute_batch("BEGIN")?;
        let (identity, revision) = identity(&db, account, None)?;
        Ok(revision.map(|revision| Self {
            db,
            stamp: PublishedStamp { identity, revision },
        }))
    }

    pub fn stamp(&self) -> &PublishedStamp {
        &self.stamp
    }

    pub fn rooms(&self) -> Result<Vec<PublishedRoom>> {
        rooms(&self.db)
    }

    pub fn visit_events(
        &self,
        room: &RoomId,
        visit: impl FnMut(Event) -> Result<()>,
    ) -> Result<()> {
        visit_events(&self.db, room, visit)
    }

    pub fn event(&self, room: &RoomId, event: &EventId) -> Result<Option<Event>> {
        let mut statement = self.db.prepare(
            "SELECT event_id,timestamp,rank,record,thread_count,thread_root,replacement_target FROM events WHERE room_id=?1 AND event_id=?2",
        )?;
        let mut rows = statement.query(params![room.as_str(), event.as_str()])?;
        rows.next()?.map(|row| decode_event(room, row)).transpose()
    }

    pub fn visit_edits(
        &self,
        room: &RoomId,
        target: &EventId,
        mut visit: impl FnMut(Event) -> Result<()>,
    ) -> Result<()> {
        let mut statement = self.db.prepare(
            r#"SELECT event_id,timestamp,rank,record,thread_count,thread_root,replacement_target FROM events
            WHERE room_id=?1 AND rank=1
            AND replacement_target=?2
            ORDER BY timestamp DESC,event_id DESC"#,
        )?;
        let mut rows = statement.query(params![room.as_str(), target.as_str()])?;
        while let Some(row) = rows.next()? {
            visit(decode_event(room, row)?)?;
        }
        Ok(())
    }

    pub fn validate_rooms(&self, rooms: &[PublishedRoom]) -> Result<()> {
        validate_all(&self.db, rooms)
    }

    #[cfg(test)]
    pub fn validate_all(&self) -> Result<()> {
        self.validate_rooms(&self.rooms()?)
    }

    #[cfg(test)]
    pub fn sync_token(&self) -> Result<Option<String>> {
        Ok(self.db.query_row(
            "SELECT sync_token FROM archive_state WHERE singleton=1",
            [],
            |row| row.get(0),
        )?)
    }
}

fn visit_events(
    db: &Connection,
    room: &RoomId,
    mut visit: impl FnMut(Event) -> Result<()>,
) -> Result<()> {
    let mut statement = db.prepare(
        "SELECT event_id,timestamp,rank,record,thread_count,thread_root,replacement_target FROM events WHERE room_id=?1 ORDER BY timestamp,event_id")?;
    let mut rows = statement.query([room.as_str()])?;
    while let Some(row) = rows.next()? {
        visit(decode_event(room, row)?)?;
    }
    Ok(())
}

pub(super) fn validate_all(db: &Connection, rooms: &[PublishedRoom]) -> Result<()> {
    let result: String = db.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
    ensure!(result == "ok", "archive integrity check failed");
    let mut statement = db.prepare("PRAGMA foreign_key_check")?;
    ensure!(
        statement.query([])?.next()?.is_none(),
        "archive foreign key check failed"
    );
    ensure!(!db.query_row("SELECT EXISTS(SELECT 1 FROM redactions r JOIN events e ON e.room_id=r.room_id AND e.event_id=r.target WHERE e.rank<2)",[],|r|r.get::<_,bool>(0))?,"archive contains an unredacted tombstone target");
    for room in rooms {
        let mut events = 0;
        let mut messages = 0;
        let mut undecryptable = 0;
        let mut oldest = None;
        let mut newest = None;
        visit_events(db, &room.room.id, |event| {
            events += 1;
            messages += u64::from(matches!(
                event.event_type.as_str(),
                "m.room.message" | "m.sticker"
            ));
            undecryptable += u64::from(event.status == crate::event::EventStatus::Undecryptable);
            oldest.get_or_insert(event.origin_server_ts);
            newest = Some(event.origin_server_ts);
            Ok(())
        })?;
        ensure!(
            (events, messages, undecryptable, oldest, newest)
                == (
                    room.events,
                    room.messages,
                    room.undecryptable,
                    room.oldest_event_ts,
                    room.newest_event_ts
                ),
            "archive room summary mismatch for {}",
            room.room.id
        );
    }
    Ok(())
}

fn decode_record(room: &str, id: &str, timestamp: i64, rank: i32, record: &str) -> Result<Event> {
    let event: Event = serde_json::from_str(record)
        .map_err(|_| anyhow::anyhow!("invalid archived event record"))?;
    ensure!(
        event.room_id.as_str() == room
            && event.event_id.as_str() == id
            && event.origin_server_ts == timestamp
            && event.status as i32 == rank,
        "archived event identity, timestamp or rank mismatch"
    );
    Ok(event)
}

fn decode_event(room: &RoomId, row: &rusqlite::Row<'_>) -> Result<Event> {
    let mut event = decode_record(
        room.as_str(),
        row.get_ref(0)?.as_str()?,
        row.get(1)?,
        row.get(2)?,
        row.get_ref(3)?.as_str()?,
    )?;
    ensure!(
        event.thread_count.is_none() && event.raw.pointer("/unsigned/m.relations").is_none(),
        "archived event has unnormalized aggregation metadata"
    );
    event.thread_count = row.get(4)?;
    let thread: Option<String> = row.get(5)?;
    let replacement: Option<String> = row.get(6)?;
    ensure!(
        event.thread_root().as_deref().map(EventId::as_str) == thread.as_deref()
            && event
                .replacement()
                .as_ref()
                .map(|(target, _)| target.as_str())
                == replacement.as_deref(),
        "archived event relationship facts do not match content"
    );
    Ok(event)
}

// Content and its derived facts travel together; counts are independent observations.
const EVENT_COLUMNS: &str = "timestamp,rank,record,thread_count,thread_root,replacement_target";

fn merged_column(previous: &str, latest: &str, column: &str) -> String {
    match column {
        "thread_count" => format!(
            "CASE WHEN max(coalesce({previous}.rank,-1),coalesce({latest}.rank,-1))<2 THEN coalesce({latest}.thread_count,{previous}.thread_count) END"
        ),
        _ => format!(
            "CASE WHEN {latest}.rank>=coalesce({previous}.rank,-1) THEN {latest}.{column} ELSE {previous}.{column} END"
        ),
    }
}

fn merged_fields(previous: &str, latest: &str, columns: &str) -> String {
    columns
        .split(',')
        .map(|column| format!("{} AS {column}", merged_column(previous, latest, column)))
        .collect::<Vec<_>>()
        .join(",")
}

fn redacted_column(column: &str) -> &str {
    match column {
        "rank" => "2",
        "record" => "redact_record(record)",
        "timestamp" => "timestamp",
        _ => "NULL",
    }
}

fn redacted_fields() -> String {
    EVENT_COLUMNS
        .split(',')
        .map(|column| {
            format!(
                "CASE WHEN redact AND rank<2 THEN {} ELSE {column} END AS {column}",
                redacted_column(column)
            )
        })
        .collect::<Vec<_>>()
        .join(",")
}

fn redact_pending(db: &Connection, room: &str, target: &str) -> Result<()> {
    let assignments = EVENT_COLUMNS
        .split(',')
        .filter(|column| *column != "timestamp")
        .map(|column| format!("{column}={}", redacted_column(column)))
        .collect::<Vec<_>>()
        .join(",");
    db.prepare_cached(&format!(
        "UPDATE pending_events SET {assignments} WHERE room_id=?1 AND event_id=?2 AND rank<2
        AND EXISTS(SELECT 1 FROM pending_redactions WHERE room_id=?1 AND target=?2)"
    ))?
    .execute(params![room, target])?;
    Ok(())
}

fn same_event(previous: &str, latest: &str) -> String {
    format!(
        "{previous}.timestamp IS {latest}.timestamp AND {previous}.rank IS {latest}.rank
        AND {previous}.thread_count IS {latest}.thread_count
        AND {previous}.thread_root IS {latest}.thread_root
        AND {previous}.replacement_target IS {latest}.replacement_target
        AND event_records_equal({previous}.record,{latest}.record)"
    )
}

pub(super) fn thread_gaps(
    db: &Connection,
    room: &str,
    run: Uuid,
    full: bool,
) -> Result<Vec<ThreadGap>> {
    let mut stmt = db.prepare(&format!("WITH effective AS (
        SELECT p.event_id,{},p.thread_count IS NOT NULL AS current_count,1 AS root_observed
        FROM pending_events p LEFT JOIN events e USING(room_id,event_id) WHERE p.room_id=?2
        UNION ALL SELECT e.event_id,e.rank,e.thread_root,e.thread_count,0,0
        FROM events e LEFT JOIN pending_events p USING(room_id,event_id)
        WHERE e.room_id=?2 AND NOT ?3 AND p.event_id IS NULL
    ), visible AS (
        SELECT * FROM effective e WHERE rank<2
        AND NOT EXISTS(SELECT 1 FROM pending_redactions WHERE room_id=?2 AND target=e.event_id)
        AND NOT EXISTS(SELECT 1 FROM redactions WHERE room_id=?2 AND target=e.event_id)
    ), replies AS (
        SELECT thread_root,count(*) total FROM visible WHERE thread_root IS NOT NULL GROUP BY thread_root
    ) SELECT e.event_id,e.current_count,e.root_observed,coalesce(r.total,0) FROM visible e LEFT JOIN replies r ON e.event_id=r.thread_root
    WHERE EXISTS(SELECT 1 FROM pending_rooms WHERE run_id=?1 AND room_id=?2)
    AND e.thread_count>coalesce(r.total,0) ORDER BY e.event_id", merged_fields("e","p", "rank,thread_root,thread_count")))?;
    let mut rows = stmt.query(params![run.to_string(), room, full])?;
    let mut roots = Vec::new();
    while let Some(row) = rows.next()? {
        roots.push(ThreadGap {
            root: row.get::<_, String>(0)?.try_into()?,
            evidence: if row.get(1)? {
                CountEvidence::Current
            } else {
                CountEvidence::Historical {
                    root_observed: row.get(2)?,
                }
            },
            known_replies: row.get(3)?,
        });
    }
    Ok(roots)
}

fn prepare_room_outcomes(db: &Connection, run: Uuid) -> Result<()> {
    db.execute_batch("CREATE TEMP TABLE room_outcomes(room_id TEXT PRIMARY KEY,inherit INTEGER NOT NULL,done INTEGER NOT NULL,error TEXT) WITHOUT ROWID;")?;
    let mut stmt = db.prepare(&format!(
        "SELECT {SCAN_COLUMNS},room_id FROM pending_rooms WHERE run_id=?1"
    ))?;
    let mut rows = stmt.query([run.to_string()])?;
    let mut insert = db.prepare("INSERT INTO room_outcomes VALUES(?1,?2,?3,?4)")?;
    while let Some(row) = rows.next()? {
        let (plan, state) = decode_scan(row)?;
        let room: String = row.get(7)?;
        let inherit = plan
            .publication(&state)
            .with_context(|| format!("room {room}"))?
            != super::scan::HistoryPublication::Replace;
        insert.execute(params![
            room,
            inherit,
            state == ScanState::Finished,
            state.error()
        ])?;
    }
    Ok(())
}

pub fn publish(
    db: &mut Connection,
    run_id: Uuid,
    recovery_error: Option<String>,
) -> Result<Publication> {
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let (identity, previous_revision) = identity(&tx, None, None)?;
    let (base, token): (Option<String>, Option<String>) = tx.query_row(
        "SELECT base_revision,sync_token FROM pending_run WHERE run_id=?1",
        [run_id.to_string()],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    ensure!(
        base == previous_revision.map(|id| id.to_string()),
        "pending run has a different base revision"
    );
    prepare_room_outcomes(&tx, run_id)?;
    tx.execute_batch(&format!("
        INSERT OR IGNORE INTO redactions SELECT e.room_id,e.event_id FROM pending_rooms r CROSS JOIN events e ON e.room_id=r.room_id
            WHERE e.rank=2 AND EXISTS(SELECT 1 FROM room_outcomes i WHERE i.room_id=r.room_id AND NOT i.inherit);
        CREATE TEMP TABLE candidate_ids(room_id TEXT,event_id TEXT,PRIMARY KEY(room_id,event_id)) WITHOUT ROWID;
        INSERT OR IGNORE INTO candidate_ids SELECT room_id,event_id FROM pending_events;
        INSERT OR IGNORE INTO candidate_ids SELECT room_id,target FROM pending_redactions;
        INSERT OR IGNORE INTO candidate_ids SELECT e.room_id,e.event_id FROM pending_rooms r CROSS JOIN events e ON e.room_id=r.room_id
            WHERE EXISTS(SELECT 1 FROM room_outcomes i WHERE i.room_id=r.room_id AND NOT i.inherit);
        CREATE TEMP TABLE changed_events(room_id TEXT,event_id TEXT,timestamp INTEGER,rank INTEGER,record TEXT,thread_count INTEGER,thread_root TEXT,replacement_target TEXT,PRIMARY KEY(room_id,event_id)) WITHOUT ROWID;
        INSERT INTO changed_events(room_id,event_id,{columns})
        WITH selected AS (
            SELECT c.room_id,c.event_id,{merged}
            FROM candidate_ids c LEFT JOIN pending_events p USING(room_id,event_id)
            LEFT JOIN room_outcomes i ON i.room_id=c.room_id AND i.inherit
            LEFT JOIN events e ON e.room_id=c.room_id AND e.event_id=c.event_id AND
                (p.event_id IS NOT NULL OR i.room_id IS NOT NULL OR NOT EXISTS(SELECT 1 FROM pending_rooms r WHERE r.room_id=c.room_id))
        ), redacted AS (
            SELECT s.*, EXISTS(SELECT 1 FROM redactions t WHERE t.room_id=s.room_id AND t.target=s.event_id)
                OR EXISTS(SELECT 1 FROM pending_redactions t WHERE t.room_id=s.room_id AND t.target=s.event_id) AS redact
            FROM selected s
        ), effective AS (
            SELECT room_id,event_id,{redacted_fields}
            FROM redacted
        )
        SELECT f.room_id,f.event_id,f.timestamp,f.rank,f.record,f.thread_count,f.thread_root,f.replacement_target
        FROM effective f LEFT JOIN events e USING(room_id,event_id)
        WHERE NOT ({same});
        CREATE TEMP TABLE changed_rooms(room_id TEXT PRIMARY KEY) WITHOUT ROWID;
        INSERT OR IGNORE INTO changed_rooms SELECT room_id FROM changed_events;
        INSERT OR IGNORE INTO changed_rooms SELECT p.room_id FROM pending_rooms p JOIN room_outcomes o USING(room_id) LEFT JOIN rooms r USING(room_id)
            WHERE p.info IS NOT r.info OR o.error IS NOT r.error OR o.done IS NOT r.done;
        INSERT INTO rooms(room_id,info,status,error,done,events,messages,undecryptable)
            SELECT room_id,info,'empty',o.error,o.done,0,0,0 FROM pending_rooms JOIN room_outcomes o USING(room_id) WHERE 1
            ON CONFLICT(room_id) DO UPDATE SET info=excluded.info,error=excluded.error,done=excluded.done
            WHERE rooms.info IS NOT excluded.info OR rooms.error IS NOT excluded.error OR rooms.done IS NOT excluded.done;
        DELETE FROM events WHERE (room_id,event_id) IN (SELECT room_id,event_id FROM changed_events WHERE record IS NULL);
        INSERT INTO events(room_id,event_id,{columns}) SELECT room_id,event_id,{columns} FROM changed_events WHERE record IS NOT NULL
            ON CONFLICT(room_id,event_id) DO UPDATE SET {assign};
        INSERT OR IGNORE INTO redactions SELECT room_id,target FROM pending_redactions;
        INSERT OR IGNORE INTO redactions SELECT room_id,event_id FROM pending_events WHERE rank=2;
        UPDATE rooms SET (events,messages,undecryptable,oldest_event_ts,newest_event_ts) =
            (SELECT count(*),count(CASE WHEN json_extract(record,'$.type') IN ('m.room.message','m.sticker') THEN 1 END),
            count(CASE WHEN rank=0 THEN 1 END),min(timestamp),max(timestamp) FROM events e WHERE e.room_id=rooms.room_id)
            WHERE room_id IN (SELECT room_id FROM changed_events);
        UPDATE rooms SET status=CASE
            WHEN json_extract(info,'$.membership') NOT IN ('joined','left') THEN 'skipped'
            WHEN error IS NOT NULL AND events=0 THEN 'inaccessible'
            WHEN error IS NOT NULL OR undecryptable>0 THEN 'partial'
            WHEN events=0 THEN 'empty'
            ELSE 'complete' END
            WHERE room_id IN (SELECT room_id FROM changed_rooms);
    ", columns=EVENT_COLUMNS, redacted_fields=redacted_fields(), merged=merged_fields("e","p", EVENT_COLUMNS), same=same_event("f","e"), assign=EVENT_COLUMNS.split(',').map(|c|format!("{c}=excluded.{c}")).collect::<Vec<_>>().join(",")))?;
    let changed_rooms = {
        let mut stmt = tx.prepare("SELECT room_id FROM changed_rooms ORDER BY room_id")?;
        stmt.query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?
    };
    let event_rooms = {
        let mut stmt =
            tx.prepare("SELECT DISTINCT room_id FROM changed_events ORDER BY room_id")?;
        stmt.query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<String>>>()?
    };
    let changed_rooms = changed_rooms
        .into_iter()
        .map(matrix_sdk::ruma::RoomId::parse)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let event_rooms = event_rooms
        .into_iter()
        .map(matrix_sdk::ruma::RoomId::parse)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let old_error: Option<String> =
        tx.query_row("SELECT recovery_error FROM archive_state", [], |r| r.get(0))?;
    let revision = match previous_revision {
        Some(id) if changed_rooms.is_empty() && old_error == recovery_error => id,
        _ => run_id,
    };
    tx.execute("UPDATE archive_state SET revision=?1,sync_token=?2,recovery_error=?3,
        published_at_ms=CASE WHEN revision IS NOT ?1 THEN ?4 ELSE published_at_ms END WHERE singleton=1",
        params![revision.to_string(),token,recovery_error,super::now()?])?;
    tx.execute(
        "DELETE FROM pending_run WHERE run_id=?1",
        [run_id.to_string()],
    )?;
    tx.execute_batch("DROP TABLE changed_rooms; DROP TABLE changed_events; DROP TABLE candidate_ids; DROP TABLE room_outcomes;")?;
    let rooms = rooms(&tx)?;
    #[cfg(test)]
    publication_crash_point("before");
    tx.commit()?;
    #[cfg(test)]
    publication_crash_point("after");
    Ok(Publication {
        previous_revision,
        stamp: PublishedStamp { identity, revision },
        recovery_error,
        rooms,
        changed_rooms,
        event_rooms,
    })
}

pub fn stage_events(db: &Connection, room: &str, events: &[Event]) -> Result<()> {
    let assignments = EVENT_COLUMNS
        .split(',')
        .map(|column| {
            format!(
                "{column}={}",
                merged_column("pending_events", "excluded", column)
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    let mut upsert = db.prepare_cached(&format!(
        "INSERT INTO pending_events(room_id,event_id,{EVENT_COLUMNS}) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)
        ON CONFLICT(room_id,event_id) DO UPDATE SET {assignments}"
    ))?;
    let mut discard_unchanged = db.prepare_cached(&format!(
        "DELETE FROM pending_events AS p WHERE room_id=?1 AND event_id=?2
        AND (SELECT plan FROM pending_rooms WHERE room_id=?1)!='full'
        AND EXISTS(SELECT 1 FROM events e WHERE e.room_id=p.room_id AND e.event_id=p.event_id
            AND coalesce(e.thread_count,0)=0
            AND (SELECT {} FROM (SELECT {}) m))",
        same_event("e", "m"),
        merged_fields("e", "p", EVENT_COLUMNS)
    ))?;
    for event in events {
        ensure!(
            event.room_id.as_str() == room,
            "staged event has wrong room"
        );
        let encoded = EncodedEvent::new(event.clone())?;
        upsert.execute(params![
            room,
            event.event_id.as_str(),
            event.origin_server_ts,
            event.status as i32,
            encoded.record,
            encoded.thread_count,
            encoded.thread_root.as_deref().map(EventId::as_str),
            encoded.replacement_target.as_deref().map(EventId::as_str)
        ])?;
        if let Some(target) = event.redaction_target() {
            stage_redaction(db, room, target)?;
        }
        redact_pending(db, room, event.event_id.as_str())?;
        discard_unchanged.execute(params![room, event.event_id.as_str()])?;
    }
    Ok(())
}

pub fn stage_redaction(db: &Connection, room: &str, target: &str) -> Result<()> {
    db.execute(
        "INSERT OR IGNORE INTO pending_redactions VALUES(?1,?2)",
        params![room, target],
    )?;
    redact_pending(db, room, target)?;
    Ok(())
}

pub(super) fn previous_complete(db: &Connection, room: &RoomInfo) -> Result<bool> {
    Ok(db.query_row("SELECT EXISTS(SELECT 1 FROM rooms WHERE room_id=?1 AND done=1 AND error IS NULL AND json_extract(info,'$.membership')=?2)", params![room.id.as_str(),room.membership.as_str()], |r| r.get(0))?)
}

pub(super) fn latest_event(
    db: &Connection,
    room: &matrix_sdk::ruma::RoomId,
) -> Result<Option<matrix_sdk::ruma::OwnedEventId>> {
    let boundary: Option<String> = db.query_row("SELECT event_id FROM events WHERE room_id=?1 ORDER BY timestamp DESC,event_id DESC LIMIT 1",[room.as_str()], |r| r.get(0)).optional()?;
    boundary.map(|id| Ok(id.try_into()?)).transpose()
}

const SCAN_COLUMNS: &str = "plan,boundary,state,cursor,restart_used,error,thread_root";

fn decode_scan(row: &rusqlite::Row<'_>) -> Result<(ScanPlan, ScanState)> {
    let plan = match row.get::<_, String>(0)?.as_str() {
        "preserve" => ScanPlan::Preserve,
        "incremental" => ScanPlan::Incremental {
            boundary: row
                .get::<_, Option<String>>(1)?
                .map(|id| id.try_into())
                .transpose()?,
        },
        "full" => ScanPlan::Full,
        _ => anyhow::bail!("invalid room scan plan"),
    };
    let state = match row.get::<_, String>(2)?.as_str() {
        "history" => ScanState::History {
            cursor: row.get(3)?,
            restart_used: row.get(4)?,
        },
        "threads" => ScanState::Threads {
            root: row
                .get::<_, Option<String>>(6)?
                .map(|id| id.try_into())
                .transpose()?,
        },
        "finished" => ScanState::Finished,
        "skipped" => ScanState::Skipped,
        "failed" => ScanState::Failed(row.get(5)?),
        _ => anyhow::bail!("invalid room scan state"),
    };
    Ok((plan, state))
}

fn decode_progress(row: &rusqlite::Row<'_>) -> Result<RoomProgress> {
    let (plan, state) = decode_scan(row)?;
    let info: RoomInfo = serde_json::from_str(&row.get::<_, String>(7)?)?;
    ensure!(
        info.id.as_str() == row.get::<_, String>(8)?,
        "pending room identity mismatch"
    );
    Ok(RoomProgress { info, plan, state })
}

pub(super) fn unplanned_rooms(db: &Connection, run: Uuid) -> Result<Vec<RoomInfo>> {
    let mut stmt = db.prepare("SELECT info FROM rooms WHERE room_id NOT IN (SELECT room_id FROM pending_rooms WHERE run_id=?1)")?;
    let mut rows = stmt.query([run.to_string()])?;
    let mut result = Vec::new();
    while let Some(row) = rows.next()? {
        result.push(serde_json::from_str(&row.get::<_, String>(0)?)?);
    }
    Ok(result)
}

pub(super) fn pending_rooms(db: &Connection, run: Uuid) -> Result<Vec<RoomProgress>> {
    let mut stmt = db.prepare(&format!(
        "SELECT {SCAN_COLUMNS},info,room_id FROM pending_rooms WHERE run_id=?1 ORDER BY room_id"
    ))?;
    let mut rows = stmt.query([run.to_string()])?;
    let mut result = Vec::new();
    while let Some(row) = rows.next()? {
        result.push(decode_progress(row)?);
    }
    Ok(result)
}

pub(super) fn pending_room(db: &Connection, run: Uuid, room: &str) -> Result<Option<RoomProgress>> {
    let mut stmt = db.prepare_cached(&format!(
        "SELECT {SCAN_COLUMNS},info,room_id FROM pending_rooms WHERE run_id=?1 AND room_id=?2"
    ))?;
    let mut rows = stmt.query(params![run.to_string(), room])?;
    rows.next()?.map(decode_progress).transpose()
}

pub(super) fn pending_scan(
    db: &Connection,
    run: Uuid,
    room: &str,
) -> Result<(ScanPlan, ScanState)> {
    let mut stmt = db.prepare_cached(&format!(
        "SELECT {SCAN_COLUMNS} FROM pending_rooms WHERE run_id=?1 AND room_id=?2"
    ))?;
    let mut rows = stmt.query(params![run.to_string(), room])?;
    decode_scan(rows.next()?.context("unknown pending room or run")?)
}

fn state_fields(state: &ScanState) -> (&str, Option<&str>, bool, Option<&str>, Option<&str>) {
    match state {
        ScanState::History {
            cursor,
            restart_used,
        } => ("history", cursor.as_deref(), *restart_used, None, None),
        ScanState::Threads { root } => (
            "threads",
            None,
            false,
            None,
            root.as_deref().map(EventId::as_str),
        ),
        ScanState::Finished => ("finished", None, false, None, None),
        ScanState::Skipped => ("skipped", None, false, None, None),
        ScanState::Failed(error) => ("failed", None, false, Some(error), None),
    }
}

pub(super) fn insert_room(
    db: &Connection,
    run: Uuid,
    info: &RoomInfo,
    plan: &ScanPlan,
    state: &ScanState,
    checkpoint: &[Event],
) -> Result<()> {
    let plan_name = match plan {
        ScanPlan::Preserve => "preserve",
        ScanPlan::Incremental { .. } => "incremental",
        ScanPlan::Full => "full",
    };
    let (state, cursor, restart_used, error, thread_root) = state_fields(state);
    db.execute("INSERT INTO pending_rooms(room_id,run_id,info,plan,boundary,state,cursor,restart_used,error,thread_root,sync_events) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
        params![info.id.as_str(),run.to_string(),serde_json::to_string(info)?,plan_name,plan.boundary().map(|id| id.as_str()),state,cursor,restart_used,error,thread_root,serde_json::to_string(checkpoint)?])?;
    Ok(())
}

pub(super) fn set_state(db: &Connection, run: Uuid, room: &str, state: &ScanState) -> Result<()> {
    let (state, cursor, restart_used, error, thread_root) = state_fields(state);
    ensure!(db.execute("UPDATE pending_rooms SET state=?3,cursor=?4,restart_used=?5,error=?6,thread_root=?7 WHERE run_id=?1 AND room_id=?2",
        params![run.to_string(),room,state,cursor,restart_used,error,thread_root])? == 1, "unknown pending room or run");
    Ok(())
}

pub(super) fn commit_page(
    db: &mut Connection,
    run_id: Uuid,
    room: &str,
    events: &[Event],
    next: Option<&str>,
) -> Result<ScanState> {
    let tx = db.transaction()?;
    let (plan, state) = pending_scan(&tx, run_id, room)?;
    let next = plan.history_end(events, next);
    let current_cursor = match &state {
        ScanState::History { cursor, .. } => cursor.as_deref(),
        _ => None,
    };
    let mut state = state.after_page(next)?;
    if let Some(cursor) = next
        && (Some(cursor) == current_cursor
            || tx.execute(
                "INSERT OR IGNORE INTO pending_cursors VALUES(?1,?2)",
                params![room, cursor],
            )? == 0)
    {
        state = ScanState::Failed("homeserver repeated a pagination cursor".into());
    } else {
        stage_events(&tx, room, events)?;
    }
    set_state(&tx, run_id, room, &state)?;
    tx.commit()?;
    Ok(state)
}

pub(super) fn reset_room(db: &mut Connection, run_id: Uuid, room: &str) -> Result<ScanState> {
    let tx = db.transaction()?;
    let state = pending_scan(&tx, run_id, room)?.1.restarted()?;
    let timeline: String = tx.query_row(
        "SELECT sync_events FROM pending_rooms WHERE room_id=?1",
        [room],
        |r| r.get(0),
    )?;
    tx.execute("DELETE FROM pending_events WHERE room_id=?1", [room])?;
    tx.execute("DELETE FROM pending_cursors WHERE room_id=?1", [room])?;
    stage_events(&tx, room, &serde_json::from_str::<Vec<Event>>(&timeline)?)?;
    set_state(&tx, run_id, room, &state)?;
    tx.commit()?;
    Ok(state)
}

#[cfg(test)]
fn initialization_crash_point(point: &str) {
    if std::env::var("MATRIX_TEST_INITIALIZATION_CRASH").as_deref() == Ok(point) {
        let marker = std::env::var_os("MATRIX_TEST_INITIALIZATION_MARKER").unwrap();
        std::fs::write(marker, point).unwrap();
        loop {
            std::thread::park();
        }
    }
}

#[cfg(test)]
fn publication_crash_point(point: &str) {
    if std::env::var("MATRIX_TEST_PUBLICATION_CRASH").as_deref() == Ok(point) {
        let marker = std::env::var_os("MATRIX_TEST_PUBLICATION_MARKER").unwrap();
        std::fs::write(marker, point).unwrap();
        loop {
            std::thread::park();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs::OpenOptions, os::unix::fs::OpenOptionsExt};

    #[test]
    fn directory_lock_serializes_writers() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let first = writer_lock(&root).unwrap();
        assert!(writer_lock(&root).is_err());
        drop(first);
        assert!(writer_lock(&root).is_ok());
    }

    #[test]
    fn initialization_and_snapshot_isolation() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let _lock = writer_lock(&root).unwrap();
        let writer = initialize(&root, "@alice:example.test", "https://example.test/").unwrap();
        assert!(initialize(&root, "@alice:example.test", "https://example.test/").is_err());
        let mut reader = open_read(&root).unwrap();
        let snapshot = reader.transaction().unwrap();
        let token = |db: &Connection| {
            db.query_row("SELECT sync_token FROM archive_state", [], |r| {
                r.get::<_, Option<String>>(0)
            })
            .unwrap()
        };
        assert_eq!(token(&snapshot), None);
        writer
            .execute("UPDATE archive_state SET sync_token='next'", [])
            .unwrap();
        assert_eq!(token(&snapshot), None);
        snapshot.commit().unwrap();
        assert_eq!(token(&reader).as_deref(), Some("next"));
        assert!(reader.execute("DELETE FROM archive_state", []).is_err());
    }

    #[test]
    fn rejects_wrong_identity_version_and_nonprivate_files() {
        use std::os::unix::fs::symlink;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let _lock = writer_lock(&root).unwrap();
        let db = initialize(&root, "@alice:example.test", "https://example.test/").unwrap();
        assert!(identity(&db, Some("@bob:example.test"), None).is_err());
        assert!(identity(&db, None, Some("https://other.test/")).is_err());
        db.pragma_update(None, "user_version", VERSION + 1).unwrap();
        assert!(open_read(&root).is_err());
        db.pragma_update(None, "user_version", VERSION).unwrap();
        drop(db);
        let path = root.join(FILE);
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(open_read(&root).is_err());
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        symlink(&path, root.join(format!("{FILE}-wal"))).unwrap();
        assert!(open_read(&root).is_err());
    }

    #[test]
    fn pending_rows_are_invisible_to_published_reader() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let _lock = writer_lock(&root).unwrap();
        let db = initialize(&root, "@alice:example.test", "https://example.test/").unwrap();
        let id = "!main:example.test";
        let info = serde_json::json!({"id":id,"name":null,"membership":"joined","via":[],"space_children":[],"member_names":{}});
        db.execute("INSERT INTO pending_run(singleton,run_id,started_at_ms,full_scan) VALUES(1,'pending',0,0)", []).unwrap();
        db.execute(
            "INSERT INTO pending_rooms(room_id,run_id,info,plan,state) VALUES(?1,'pending',?2,'incremental','history')",
            params![id, info.to_string()],
        )
        .unwrap();
        db.execute(
            "UPDATE archive_state SET revision=?1",
            [Uuid::new_v4().to_string()],
        )
        .unwrap();
        let before = PublishedSnapshot::load(&root, None).unwrap().unwrap();
        assert!(before.rooms().unwrap().is_empty());
        db.execute("INSERT INTO rooms SELECT room_id,info,'empty',NULL,1,0,0,0,NULL,NULL FROM pending_rooms", []).unwrap();
        assert!(before.rooms().unwrap().is_empty());
        let after = PublishedSnapshot::load(&root, None).unwrap().unwrap();
        assert_eq!(after.rooms().unwrap().len(), 1);
        after.validate_all().unwrap();
        assert_eq!(after.sync_token().unwrap(), None);
        assert!(
            after
                .event(
                    matrix_sdk::ruma::room_id!("!main:example.test"),
                    matrix_sdk::ruma::event_id!("$missing")
                )
                .unwrap()
                .is_none()
        );
        after
            .visit_events(matrix_sdk::ruma::room_id!("!main:example.test"), |_| {
                panic!("unexpected event")
            })
            .unwrap();
        db.execute("DELETE FROM pending_run", []).unwrap();
        let pending: i64 = db
            .query_row("SELECT count(*) FROM pending_rooms", [], |r| r.get(0))
            .unwrap();
        assert_eq!(pending, 0);
    }

    #[test]
    fn publication_commits_revision_and_token_together() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let _lock = writer_lock(&root).unwrap();
        let mut db = initialize(&root, "@alice:example.test", "https://example.test/").unwrap();
        let room = "!main:example.test";
        let info = serde_json::json!({"id":room,"name":null,"membership":"joined","via":[],"space_children":[],"member_names":{}});
        let first = Uuid::new_v4();
        db.execute("INSERT INTO pending_run(singleton,run_id,started_at_ms,full_scan,sync_token) VALUES(1,?1,0,0,'first')", [first.to_string()]).unwrap();
        db.execute(
            "INSERT INTO pending_rooms(room_id,run_id,info,plan,state) VALUES(?1,?2,?3,'incremental','finished')",
            params![room, first.to_string(), info.to_string()],
        )
        .unwrap();
        let event = Event::from_raw(&matrix_sdk::ruma::RoomId::parse(room).unwrap(), serde_json::json!({
            "event_id":"$one","sender":"@alice:example.test","origin_server_ts":1,"type":"m.room.message","content":{"body":"one","msgtype":"m.text"}
        })).unwrap().unwrap();
        db.execute(
            "INSERT INTO pending_events(room_id,event_id,timestamp,rank,record) VALUES(?1,'$one',1,1,?2)",
            params![room, serde_json::to_string(&event).unwrap()],
        )
        .unwrap();
        let result = publish(&mut db, first, None).unwrap();
        assert_eq!(result.previous_revision, None);
        assert_eq!(result.stamp.revision, first);
        assert_eq!(
            result.changed_rooms,
            vec![matrix_sdk::ruma::RoomId::parse(room).unwrap()]
        );
        let reader = PublishedSnapshot::load(&root, None).unwrap().unwrap();
        reader.validate_all().unwrap();
        assert_eq!(reader.sync_token().unwrap().as_deref(), Some("first"));
        let second = Uuid::new_v4();
        db.execute("INSERT INTO pending_run(singleton,run_id,base_revision,started_at_ms,full_scan,sync_token) VALUES(1,?1,?2,0,0,'second')", params![second.to_string(),first.to_string()]).unwrap();
        let result = publish(&mut db, second, None).unwrap();
        assert_eq!(result.stamp.revision, first);
        assert!(result.changed_rooms.is_empty());
        assert_eq!(reader.sync_token().unwrap().as_deref(), Some("first"));
        let next = PublishedSnapshot::load(&root, None).unwrap().unwrap();
        assert_eq!(next.sync_token().unwrap().as_deref(), Some("second"));
    }

    #[test]
    fn pagination_reset_preserves_redactions_and_clears_cursor_history() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let _lock = writer_lock(&root).unwrap();
        let mut db = initialize(&root, "@alice:example.test", "https://example.test/").unwrap();
        let room = matrix_sdk::ruma::RoomId::parse("!main:example.test").unwrap();
        let info = serde_json::json!({"id":room,"name":null,"membership":"joined","via":[],"space_children":[],"member_names":{}});
        let run = Uuid::new_v4();
        db.execute(
            "INSERT INTO pending_run(singleton,run_id,started_at_ms,full_scan) VALUES(1,?1,0,0)",
            [run.to_string()],
        )
        .unwrap();
        let event = Event::from_raw(&room, serde_json::json!({
            "event_id":"$one","sender":"@alice:example.test","origin_server_ts":1,"type":"m.room.message","content":{"body":"one","msgtype":"m.text"}
        })).unwrap().unwrap();
        db.execute(
            "INSERT INTO pending_rooms(room_id,run_id,info,sync_events,plan,state) VALUES(?1,?2,?3,?4,'incremental','history')",
            params![
                room.as_str(),
                run.to_string(),
                info.to_string(),
                serde_json::to_string(&[&event]).unwrap()
            ],
        )
        .unwrap();
        assert!(
            commit_page(&mut db, run, room.as_str(), &[event], Some("cursor"))
                .unwrap()
                .active()
        );
        let tx = db.transaction().unwrap();
        stage_redaction(&tx, room.as_str(), "$one").unwrap();
        tx.commit().unwrap();
        reset_room(&mut db, run, room.as_str()).unwrap();
        assert!(reset_room(&mut db, run, room.as_str()).is_err());
        assert!(
            commit_page(&mut db, run, room.as_str(), &[], Some("cursor"))
                .unwrap()
                .active()
        );
        assert!(
            commit_page(&mut db, run, room.as_str(), &[], Some("next"))
                .unwrap()
                .active()
        );
        let rejected = Event::from_raw(
            &room,
            serde_json::json!({
                "event_id":"$discarded","sender":"@alice:example.test","origin_server_ts":2,
                "type":"m.room.message","content":{"body":"discarded","msgtype":"m.text"}
            }),
        )
        .unwrap()
        .unwrap();
        assert!(matches!(
            commit_page(&mut db, run, room.as_str(), &[rejected], Some("cursor")).unwrap(),
            ScanState::Failed(_)
        ));
        assert!(commit_page(&mut db, run, room.as_str(), &[], None).is_err());
        publish(&mut db, run, None).unwrap();
        let reader = PublishedSnapshot::load(&root, None).unwrap().unwrap();
        let event = reader
            .event(&room, matrix_sdk::ruma::event_id!("$one"))
            .unwrap()
            .unwrap();
        assert_eq!(event.status, crate::event::EventStatus::Redacted);
        assert_eq!(event.raw["content"], serde_json::json!({}));
        assert!(
            reader
                .event(&room, matrix_sdk::ruma::event_id!("$discarded"))
                .unwrap()
                .is_none()
        );
        reader.validate_all().unwrap();
    }

    #[test]
    fn initialization_crash_worker() {
        let Some(root) = std::env::var_os("MATRIX_TEST_INITIALIZATION_ROOT") else {
            return;
        };
        let root = std::path::PathBuf::from(root);
        let _archive =
            crate::archive::Archive::open(&root, "@alice:example.test", "https://example.test/")
                .unwrap();
    }

    #[test]
    fn initialization_process_interruption_is_atomic_and_resumable() {
        use std::{
            process::{Command, Stdio},
            time::{Duration, Instant},
        };
        const ACCOUNT: &str = "@alice:example.test";
        const SERVER: &str = "https://example.test/";
        for point in [
            "created",
            "before-commit",
            "after-commit",
            "before-install",
            "after-install",
        ] {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().join("archive");
            let marker = temp.path().join("marker");
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "archive::storage::tests::initialization_crash_worker",
                    "--nocapture",
                ])
                .env("MATRIX_TEST_INITIALIZATION_ROOT", &root)
                .env("MATRIX_TEST_INITIALIZATION_MARKER", &marker)
                .env("MATRIX_TEST_INITIALIZATION_CRASH", point)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let start = Instant::now();
            while !marker.exists() {
                if child.try_wait().unwrap().is_some() || start.elapsed() > Duration::from_secs(10)
                {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("initialization worker did not reach {point}");
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            child.kill().unwrap();
            child.wait().unwrap();

            let installed = point == "after-install";
            assert_eq!(root.join(FILE).exists(), installed, "{point}");
            for suffix in ["-wal", "-shm", "-journal"] {
                assert!(!root.join(format!("{FILE}{suffix}")).exists(), "{point}");
            }
            let previous = if installed {
                let db = open_read(&root).unwrap();
                let mode: String = db
                    .pragma_query_value(None, "journal_mode", |r| r.get(0))
                    .unwrap();
                assert_eq!(mode, "delete");
                let (identity, revision) = identity(&db, Some(ACCOUNT), None).unwrap();
                validate_all(&db, &rooms(&db).unwrap()).unwrap();
                assert_eq!(revision, None);
                Some(identity.archive_id)
            } else {
                None
            };
            let orphaned = fs::read_dir(&root)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| {
                    path.file_name()
                        .unwrap()
                        .as_encoded_bytes()
                        .starts_with(b".archive-initializing-")
                })
                .collect::<Vec<_>>();
            assert_eq!(orphaned.len(), 1, "{point}");
            assert_eq!(
                fs::metadata(&orphaned[0]).unwrap().permissions().mode() & 0o077,
                0
            );

            let mut archive = crate::archive::Archive::open(&root, ACCOUNT, SERVER).unwrap();
            let db = open_read(&root).unwrap();
            let (identity, revision) = identity(&db, Some(ACCOUNT), None).unwrap();
            validate_all(&db, &rooms(&db).unwrap()).unwrap();
            assert_eq!(identity.homeserver, SERVER);
            assert_eq!(revision, None);
            assert!(
                PublishedSnapshot::load(&root, Some(ACCOUNT))
                    .unwrap()
                    .is_none()
            );
            assert!(rooms(&db).unwrap().is_empty());
            assert_eq!(archive.published_token().unwrap(), None);
            if let Some(previous) = previous {
                assert_eq!(identity.archive_id, previous);
            }
            let archive_id = identity.archive_id;
            drop(db);
            assert_eq!(
                fs::metadata(root.join(FILE)).unwrap().permissions().mode() & 0o077,
                0
            );
            let db = open_read(&root).unwrap();
            let mode: String = db
                .pragma_query_value(None, "journal_mode", |r| r.get(0))
                .unwrap();
            assert_eq!(mode, "wal");
            drop(db);

            let rooms = [serde_json::from_value::<RoomInfo>(serde_json::json!({
                "id":"!main:example.test","name":null,"membership":"joined",
                "via":[],"space_children":[],"member_names":{}
            }))
            .unwrap()];
            let run = archive.start(&rooms, false, None).unwrap();
            archive.commit_page(&run, &rooms[0].id, &[], None).unwrap();
            archive.publish_fixture(&run).unwrap();
            drop(archive);
            let reader = PublishedSnapshot::load(&root, Some(ACCOUNT))
                .unwrap()
                .unwrap();
            reader.validate_all().unwrap();
            assert_eq!(reader.stamp().identity.archive_id, archive_id);
            assert_eq!(reader.stamp().revision, run.id);
            assert_eq!(reader.rooms().unwrap().len(), 1);
        }
    }

    #[test]
    fn publication_crash_worker() {
        let Some(root) = std::env::var_os("MATRIX_TEST_PUBLICATION_ROOT") else {
            return;
        };
        let root = std::path::PathBuf::from(root);
        let _lock = writer_lock(&root).unwrap();
        let mut db = open_writer(&root, None, None).unwrap();
        let run: String = db
            .query_row("SELECT run_id FROM pending_run", [], |r| r.get(0))
            .unwrap();
        publish(&mut db, Uuid::parse_str(&run).unwrap(), None).unwrap();
    }

    #[test]
    fn publication_process_interruption_is_atomic() {
        use std::{
            process::{Command, Stdio},
            time::{Duration, Instant},
        };
        for point in ["before", "after"] {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().join("archive");
            let run = Uuid::new_v4();
            let db = initialize(&root, "@alice:example.test", "https://example.test/").unwrap();
            db.execute("INSERT INTO pending_run(singleton,run_id,started_at_ms,full_scan,sync_token) VALUES(1,?1,0,0,'next')",[run.to_string()]).unwrap();
            drop(db);
            let marker = temp.path().join("marker");
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "archive::storage::tests::publication_crash_worker",
                    "--nocapture",
                ])
                .env("MATRIX_TEST_PUBLICATION_ROOT", &root)
                .env("MATRIX_TEST_PUBLICATION_MARKER", &marker)
                .env("MATRIX_TEST_PUBLICATION_CRASH", point)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap();
            let start = Instant::now();
            while !marker.exists() {
                if child.try_wait().unwrap().is_some() || start.elapsed() > Duration::from_secs(10)
                {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("publication worker did not reach crash point");
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            child.kill().unwrap();
            child.wait().unwrap();
            let db = open_writer(&root, None, None).unwrap();
            let (_, revision) = identity(&db, None, None).unwrap();
            let token: Option<String> = db
                .query_row("SELECT sync_token FROM archive_state", [], |row| row.get(0))
                .unwrap();
            let pending: bool = db
                .query_row("SELECT EXISTS(SELECT 1 FROM pending_run)", [], |r| r.get(0))
                .unwrap();
            if point == "before" {
                assert!(pending);
                assert_eq!(revision, None);
                assert_eq!(token, None);
            } else {
                assert!(!pending);
                assert_eq!(revision, Some(run));
                assert_eq!(token.as_deref(), Some("next"));
            }
        }
    }

    #[test]
    fn existing_empty_file_is_not_initialized() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let _lock = writer_lock(&root).unwrap();
        let path = root.join(FILE);
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .unwrap();
        assert!(open_writer(&root, None, None).is_err());
        assert!(initialize(&root, "@alice:example.test", "https://example.test/").is_err());
        assert_eq!(fs::metadata(path).unwrap().len(), 0);
    }

    #[test]
    fn orphaned_archive_journals_are_not_replaced() {
        for suffix in ["-wal", "-shm", "-journal"] {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().join("archive");
            let _lock = writer_lock(&root).unwrap();
            let journal = root.join(format!("{FILE}{suffix}"));
            fs::write(&journal, b"existing journal").unwrap();
            fs::set_permissions(&journal, fs::Permissions::from_mode(0o600)).unwrap();
            assert!(initialize(&root, "@alice:example.test", "https://example.test/").is_err());
            assert!(!root.join(FILE).exists());
            assert_eq!(fs::read(journal).unwrap(), b"existing journal");
        }
    }
    #[test]
    fn event_record_comparison_preserves_json_value_distinctions() {
        let db = Connection::open_in_memory().unwrap();
        configure(&db, true).unwrap();
        for (left, right, equal) in [
            (
                Some(r#"{"outer":[{"a":1,"b":2},3]}"#),
                Some(r#"{"outer":[{"b":2,"a":1},3]}"#),
                true,
            ),
            (
                Some(r#"{"outer":[1,2]}"#),
                Some(r#"{"outer":[2,1]}"#),
                false,
            ),
            (Some(r#"{"count":1}"#), Some(r#"{"count":2}"#), false),
            (Some(r#"{"count":1}"#), Some(r#"{"count":1.0}"#), false),
            (Some(r#"{"count":0}"#), Some(r#"{"count":false}"#), false),
            (Some(r#"{"value":null}"#), Some(r#"{}"#), false),
            (Some("null"), None, false),
            (None, None, true),
        ] {
            assert_eq!(
                db.query_row(
                    "SELECT event_records_equal(?1,?2)",
                    params![left, right],
                    |r| r.get::<_, bool>(0)
                )
                .unwrap(),
                equal
            );
        }
    }
}
