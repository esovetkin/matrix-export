mod date;
pub(crate) mod presentation;
mod project;
mod query;
mod xapian;

use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, BufWriter, ErrorKind, Seek, Write},
    ops::ControlFlow,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::atomic::{AtomicBool, Ordering},
};

use anyhow::{Context, Result, bail, ensure};
use fs2::FileExt;
use matrix_sdk::ruma::{EventId, OwnedRoomId, RoomId};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use uuid::Uuid;

use crate::{
    archive::{self, Archive, Publication, PublishedRoom, PublishedSnapshot, PublishedStamp},
    event::EventStatus,
};

use project::{MESSAGE, REPLY, ROOM, key, message_key, room_key, thread_key};
pub use project::{Message, Room};
pub(crate) use query::SearchQuery;
pub(crate) use xapian::UnsupportedNgramWildcard;
use xapian::{Order, Query, Transaction};

const VERSION: u32 = 7;
const METADATA: &str = "matrix_export";
const PAGE_SIZE: u32 = 50;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Catalog {
    version: u32,
    #[serde(flatten)]
    stamp: PublishedStamp,
}

impl From<&PublishedStamp> for Catalog {
    fn from(stamp: &PublishedStamp) -> Self {
        Self {
            version: VERSION,
            stamp: stamp.clone(),
        }
    }
}

impl Catalog {
    fn matches(&self, stamp: &PublishedStamp) -> bool {
        self.version == VERSION && self.stamp == *stamp
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Pointer {
    generation: Uuid,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Revision {
    generation: Uuid,
    native: u64,
}

#[cfg(test)]
impl Revision {
    pub fn same_generation(self, other: Self) -> bool {
        self.generation == other.generation
    }
}

#[derive(Default, Debug, PartialEq, Eq)]
pub struct Stats {
    pub messages: u64,
    pub rooms: u64,
}

fn checkpoint(interrupted: Option<&AtomicBool>) -> Result<()> {
    ensure!(
        !interrupted.is_some_and(|flag| flag.load(Ordering::Relaxed)),
        "index update interrupted"
    );
    Ok(())
}

fn index_root(root: &Path) -> PathBuf {
    root.join("search")
}

fn writer_root(root: &Path) -> Result<PathBuf> {
    archive::private_dir(root)?;
    let path = index_root(root);
    archive::private_dir(&path)?;
    Ok(path)
}

fn generation(path: &Path, id: Uuid) -> PathBuf {
    path.join(format!("generation-{id}"))
}

fn pointer(path: &Path) -> Result<Option<Pointer>> {
    let file = match File::open(path.join("current.json")) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("opening Xapian index pointer"),
    };
    serde_json::from_reader(file).context("reading Xapian index pointer")
}

fn require_snapshot(root: &Path, account: Option<&str>) -> Result<PublishedSnapshot> {
    PublishedSnapshot::load(root, account)?
        .context("no published Matrix archive; run ./matrix-export sync")
}

fn require_stamp(root: &Path, account: Option<&str>) -> Result<PublishedStamp> {
    PublishedStamp::load(root, account)?
        .context("no published Matrix archive; run ./matrix-export sync")
}

fn validated_source(root: &Path, expected: &PublishedStamp) -> Result<()> {
    ensure!(
        require_stamp(root, Some(expected.identity.account.as_str()))? == *expected,
        "published archive changed while indexing"
    );
    Ok(())
}

fn room_document_key(id: &RoomId) -> String {
    key("U", &[id.as_str()])
}

fn upsert_room(tx: &Transaction<'_>, room: &Room) -> Result<()> {
    let term = room_key(&room.info.id);
    let unique = room_document_key(&room.info.id);
    tx.replace(
        &[&unique, ROOM, &term],
        room.info.id.as_bytes(),
        "",
        &serde_json::to_vec(room)?,
    )
}

fn upsert_message(tx: &Transaction<'_>, message: &Message, data: &[u8]) -> Result<()> {
    let unique = message_key(&message.room_id, &message.event_id);
    let room = room_key(&message.room_id);
    let status = match message.status {
        EventStatus::Readable => "Zreadable",
        EventStatus::Redacted => "Zredacted",
        EventStatus::Undecryptable => "Zencrypted",
    };
    let thread = message
        .thread
        .as_ref()
        .map(|root| thread_key(&message.room_id, root));
    let mut terms = vec![&*unique, MESSAGE, &*room, status];
    if let Some(thread) = &thread {
        terms.push(thread);
        if message.thread.as_ref() != Some(&message.event_id) {
            terms.push(REPLY);
        }
    }
    tx.replace(&terms, &message.sort_key(), &message.body, data)
}

pub fn rebuild_local(root: &Path, account: Option<&str>) -> Result<Stats> {
    archive::require_archive_file(root)?;
    ensure!(
        root.join(archive::storage::FILE).try_exists()?,
        "no published Matrix archive; run ./matrix-export sync"
    );
    let _lock = archive::writer_lock(root)?;
    archive::storage::upgrade_if_needed(root, account)?;
    let path = writer_root(root)?;
    let snapshot = require_snapshot(root, account)?;
    rebuild(root, &path, &snapshot, &snapshot.rooms()?, None)
}

fn rebuild(
    root: &Path,
    path: &Path,
    snapshot: &PublishedSnapshot,
    rooms: &[PublishedRoom],
    interrupted: Option<&AtomicBool>,
) -> Result<Stats> {
    let active = Pointer {
        generation: Uuid::new_v4(),
    };
    let directory = generation(path, active.generation);
    archive::private_dir(&directory)?;
    let result = build_generation(root, path, active, snapshot, rooms, interrupted);
    if result.is_ok() {
        retire_generations(path, active);
    } else if pointer(path).is_ok_and(|current| current != Some(active)) {
        let _ = fs::remove_dir_all(&directory);
    }
    result
}

fn build_generation(
    root: &Path,
    path: &Path,
    active: Pointer,
    snapshot: &PublishedSnapshot,
    rooms: &[PublishedRoom],
    interrupted: Option<&AtomicBool>,
) -> Result<Stats> {
    let directory = generation(path, active.generation);
    let lease = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(directory.join("lease"))?;
    lease.sync_all()?;
    snapshot.validate_rooms(rooms)?;
    let mut stats = Stats::default();
    let db = directory.join("db");
    archive::private_dir(&db)?;
    let mut writer = xapian::Writer::open(&db, true)?;
    let transaction = writer.begin()?;
    for room in rooms {
        checkpoint(interrupted)?;
        upsert_room(&transaction, &Room::from(room))?;
        stats.rooms += 1;
        project::visit(
            snapshot,
            path,
            room,
            || checkpoint(interrupted),
            |message| {
                upsert_message(&transaction, &message, &serde_json::to_vec(&message)?)?;
                stats.messages += 1;
                Ok(())
            },
        )?;
    }
    transaction.metadata(
        METADATA,
        &serde_json::to_vec(&Catalog::from(snapshot.stamp()))?,
    )?;
    transaction.commit()?;
    drop(writer);

    let reader = xapian::Reader::open(&db)?;
    let state = reader.state(METADATA)?;
    ensure!(
        state.count == stats.rooms + stats.messages
            && serde_json::from_slice::<Catalog>(&state.value)? == Catalog::from(snapshot.stamp()),
        "rebuilt index does not match its source archive"
    );
    for room in rooms {
        let term = room_key(&room.room.id);
        ensure!(
            reader
                .query(Query {
                    terms: &[ROOM, &term],
                    limit: 1,
                    ..Query::default()
                })?
                .len()
                == 1,
            "rebuilt index is missing a room"
        );
    }

    checkpoint(interrupted)?;
    validated_source(root, snapshot.stamp())?;
    File::open(&db)?.sync_all()?;
    File::open(directory)?.sync_all()?;
    File::open(path)?.sync_all()?;
    archive::atomic_write(&path.join("current.json"), |file| {
        serde_json::to_writer(file, &active)?;
        Ok(())
    })?;
    Ok(stats)
}

pub(crate) fn cleanup_local(root: &Path) -> Result<()> {
    let path = index_root(root);
    if let Some(active) = pointer(&path)? {
        cleanup(&path, active)?;
    }
    Ok(())
}

fn cleanup(path: &Path, active: Pointer) -> Result<()> {
    for entry in fs::read_dir(path).with_context(|| format!("listing {}", path.display()))? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(id) = name
            .to_str()
            .and_then(|name| name.strip_prefix("generation-"))
            .and_then(|name| Uuid::parse_str(name).ok())
        else {
            continue;
        };
        if id == active.generation || !entry.file_type()?.is_dir() {
            continue;
        }
        let directory = entry.path();
        let remove = || {
            fs::remove_dir_all(&directory)
                .with_context(|| format!("removing retired generation {}", directory.display()))
        };
        match File::open(directory.join("lease")) {
            Ok(lease) if FileExt::try_lock_exclusive(&lease).is_ok() => remove()?,
            Err(error) if error.kind() == ErrorKind::NotFound => remove()?,
            _ => {}
        }
    }
    Ok(())
}

fn retire_generations(path: &Path, active: Pointer) {
    if let Err(error) = cleanup(path, active) {
        eprintln!(
            "Warning: search index is current, but retired generation cleanup could not be completed: {error:#}"
        );
    }
}

fn index_for(root: &Path, expected: &PublishedStamp) -> Result<Option<Pointer>> {
    let path = index_root(root);
    let Some(current) = pointer(&path).unwrap_or(None) else {
        return Ok(None);
    };
    let Ok(reader) = xapian::Reader::open(&generation(&path, current.generation).join("db")) else {
        return Ok(None);
    };
    let Ok(state) = reader.state(METADATA) else {
        return Ok(None);
    };
    let Ok(catalog) = serde_json::from_slice::<Catalog>(&state.value) else {
        return Ok(None);
    };
    catalog
        .stamp
        .identity
        .require_account(
            Some(expected.identity.account.as_str()),
            Some(&expected.identity.homeserver),
        )
        .context("Xapian index belongs to a different account or homeserver")?;
    Ok(catalog.matches(expected).then_some(current))
}

#[cfg(test)]
pub fn verify_current_for_maintenance(root: &Path, snapshot: &PublishedSnapshot) -> Result<()> {
    ensure!(
        index_for(root, snapshot.stamp())?.is_some(),
        "search index is missing or stale; run ./matrix-export index rebuild before archive compaction"
    );
    Ok(())
}

pub fn ensure_current(
    archive: &Archive,
    snapshot: &PublishedSnapshot,
    rooms: &[PublishedRoom],
    interrupted: Option<&AtomicBool>,
) -> Result<()> {
    let path = writer_root(archive.root())?;
    match index_for(archive.root(), snapshot.stamp())? {
        Some(active) => {
            retire_generations(&path, active);
            Ok(())
        }
        None => rebuild(archive.root(), &path, snapshot, rooms, interrupted).map(|_| ()),
    }
}

pub fn advance_to(
    archive: &Archive,
    publication: &Publication,
    current: &PublishedSnapshot,
    interrupted: Option<&AtomicBool>,
) -> Result<()> {
    ensure!(
        current.stamp() == &publication.stamp,
        "publication does not match current snapshot"
    );
    validated_source(archive.root(), current.stamp())?;
    let previous = publication.previous_stamp();
    if previous.as_ref() == Some(current.stamp()) {
        return ensure_current(archive, current, &publication.rooms, interrupted);
    }
    let root = archive.root();
    let path = writer_root(root)?;
    if let Some(previous) = previous.as_ref()
        && let Some(active) = index_for(root, previous)?
    {
        let db = generation(&path, active.generation).join("db");
        let reader = xapian::Reader::open(&db)?;
        let mut spool = BufWriter::new(tempfile::tempfile_in(&path)?);
        for room in &publication.rooms {
            if publication
                .changed_rooms
                .binary_search(&room.room.id)
                .is_ok()
            {
                checkpoint(interrupted)?;
                let info = Room::from(room);
                let term = room_document_key(&room.room.id);
                let before = reader
                    .query(Query {
                        terms: &[ROOM, &term],
                        limit: 1,
                        ..Query::default()
                    })?
                    .into_iter()
                    .next()
                    .map(|data| serde_json::from_slice::<Room>(&data))
                    .transpose()?;
                if before.as_ref() != Some(&info) {
                    write_operation(&mut spool, &IndexOperation::Room(info))?;
                }
                if publication.event_rooms.binary_search(&room.room.id).is_ok() {
                    delta_room(current, &path, &reader, &mut spool, room, interrupted)?;
                }
            }
        }
        drop(reader);
        spool.flush()?;
        let mut spool = spool.into_inner()?;
        spool.rewind()?;
        let mut writer = xapian::Writer::open(&db, false)?;
        let state = writer.state(METADATA)?;
        ensure!(
            serde_json::from_slice::<Catalog>(&state.value)? == Catalog::from(previous),
            "Xapian index base changed while opening the writer"
        );
        let transaction = writer.begin()?;
        for line in BufReader::new(spool).lines() {
            checkpoint(interrupted)?;
            match serde_json::from_str::<IndexOperation>(&line?)? {
                IndexOperation::Room(room) => upsert_room(&transaction, &room)?,
                IndexOperation::Message(message) => {
                    upsert_message(&transaction, &message, &serde_json::to_vec(&message)?)?
                }
                IndexOperation::Delete(key) => transaction.delete(&key)?,
            }
        }
        checkpoint(interrupted)?;
        validated_source(root, current.stamp())?;
        transaction.metadata(
            METADATA,
            &serde_json::to_vec(&Catalog::from(current.stamp()))?,
        )?;
        transaction.commit()?;
        retire_generations(&path, active);
        Ok(())
    } else {
        ensure_current(archive, current, &publication.rooms, interrupted)
    }
}

#[derive(Serialize, Deserialize)]
enum IndexOperation {
    Room(Room),
    Message(Message),
    Delete(String),
}

fn write_operation(output: &mut impl Write, operation: &IndexOperation) -> Result<()> {
    serde_json::to_writer(&mut *output, operation)?;
    output.write_all(b"\n")?;
    Ok(())
}

fn delta_room(
    source: &PublishedSnapshot,
    path: &Path,
    reader: &xapian::Reader,
    spool: &mut impl Write,
    room: &PublishedRoom,
    interrupted: Option<&AtomicBool>,
) -> Result<()> {
    let mut existing = BTreeMap::new();
    let term = room_key(&room.room.id);
    let mut after = 0;
    const BATCH: u32 = 1024;
    loop {
        checkpoint(interrupted)?;
        let (last, rows) = reader.term_documents(&term, MESSAGE, after, BATCH)?;
        let len = rows.len() as u32;
        for data in rows {
            let message: Message = serde_json::from_slice(&data)?;
            existing.insert(
                message_key(&message.room_id, &message.event_id),
                archive::hash(&data),
            );
        }
        if len < BATCH {
            break;
        }
        ensure!(last > after, "Xapian document scan did not advance");
        after = last;
    }
    project::visit(
        source,
        path,
        room,
        || checkpoint(interrupted),
        |message| {
            let key = message_key(&message.room_id, &message.event_id);
            let data = serde_json::to_vec(&message)?;
            if existing.remove(&key).as_deref() != Some(&archive::hash(&data)) {
                write_operation(spool, &IndexOperation::Message(message))?;
            }
            Ok(())
        },
    )?;
    for key in existing.into_keys() {
        write_operation(spool, &IndexOperation::Delete(key))?;
    }
    Ok(())
}

pub struct Reader {
    db: xapian::Reader,
    _lease: File,
    pub revision: Revision,
}

impl Reader {
    pub fn open(root: &Path, account: Option<&str>) -> Result<Self> {
        let stamp = require_stamp(root, account)?;
        Self::open_stamp(root, stamp)
            .context("local index unavailable; run ./matrix-export index rebuild")
    }

    fn open_stamp(root: &Path, stamp: PublishedStamp) -> Result<Self> {
        archive::verify_private_dir(root)?;
        let path = index_root(root);
        archive::verify_private_dir(&path)?;
        for _ in 0..3 {
            let current = pointer(&path)?.context("no search index")?;
            let directory = generation(&path, current.generation);
            let lease = match File::open(directory.join("lease")) {
                Ok(lease) => lease,
                Err(error)
                    if error.kind() == ErrorKind::NotFound && pointer(&path)? != Some(current) =>
                {
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            FileExt::lock_shared(&lease)?;
            if pointer(&path)? != Some(current) {
                continue;
            }
            archive::verify_private_dir(&directory)?;
            let db_path = directory.join("db");
            archive::verify_private_dir(&db_path)?;
            let db = xapian::Reader::open(&db_path)?;
            let state = db.state(METADATA)?;
            let catalog: Catalog = serde_json::from_slice(&state.value)?;
            ensure!(
                catalog.matches(&stamp),
                "search index is stale, incompatible, or belongs to another archive"
            );
            validated_source(root, &stamp)?;
            return Ok(Self {
                db,
                _lease: lease,
                revision: Revision {
                    generation: current.generation,
                    native: state.revision,
                },
            });
        }
        bail!("search index is changing")
    }

    pub fn is_modified(error: &anyhow::Error) -> bool {
        error.downcast_ref::<xapian::Modified>().is_some()
    }

    pub fn is_current(&self, root: &Path, account: Option<&str>) -> Result<bool> {
        Ok(Self::open(root, account)?.revision == self.revision)
    }

    pub fn is_invalid_query(error: &anyhow::Error) -> bool {
        error.downcast_ref::<xapian::InvalidQuery>().is_some()
    }

    pub fn is_wildcard_too_broad(error: &anyhow::Error) -> bool {
        error.downcast_ref::<xapian::WildcardTooBroad>().is_some()
    }

    fn query<T: DeserializeOwned>(&self, query: Query<'_>) -> Result<Vec<T>> {
        self.db
            .query(query)?
            .into_iter()
            .map(|row| serde_json::from_slice(&row).context("reading Xapian document"))
            .collect()
    }

    pub fn rooms(&self) -> Result<Vec<Room>> {
        self.rooms_with_checkpoint(|| Ok(()))
    }

    pub fn rooms_with_checkpoint(
        &self,
        mut checkpoint: impl FnMut() -> Result<()>,
    ) -> Result<Vec<Room>> {
        let mut rooms = Vec::new();
        loop {
            checkpoint()?;
            let batch = self.query::<Room>(Query {
                terms: &[ROOM],
                offset: rooms.len().try_into()?,
                limit: PAGE_SIZE,
                ..Query::default()
            })?;
            let last = batch.len() < PAGE_SIZE as usize;
            rooms.extend(batch);
            if last {
                break;
            }
        }
        rooms.sort_by_cached_key(|room| (room.label().to_lowercase(), room.info.id.clone()));
        Ok(rooms)
    }

    pub fn message(&self, room: &RoomId, event: &EventId) -> Result<Option<Message>> {
        let key = message_key(room, event);
        let rows = self.query(Query {
            terms: &[MESSAGE, &key],
            limit: 1,
            ..Query::default()
        })?;
        Ok(rows.into_iter().next())
    }

    pub fn message_count(&self) -> Result<u64> {
        self.db.term_count(MESSAGE)
    }

    pub fn latest_thread_timestamp(&self, room: &RoomId, root: &EventId) -> Result<i64> {
        let thread = thread_key(room, root);
        self.query::<Message>(Query {
            terms: &[MESSAGE, &thread],
            order: Order::Newest,
            limit: 1,
            ..Query::default()
        })?
        .into_iter()
        .next()
        .map(|message| message.timestamp)
        .context("matched thread is unavailable in the local index")
    }

    pub fn visit_newest(
        &self,
        query: &SearchQuery<'_>,
        mut visit: impl FnMut(Message) -> Result<()>,
    ) -> Result<()> {
        self.scan_newest(
            query,
            None,
            || Ok(()),
            |message| {
                visit(message)?;
                Ok(ControlFlow::Continue(()))
            },
        )
    }

    pub fn scan_newest(
        &self,
        query: &SearchQuery<'_>,
        before: Option<&[u8]>,
        mut checkpoint: impl FnMut() -> Result<()>,
        mut visit: impl FnMut(Message) -> Result<ControlFlow<()>>,
    ) -> Result<()> {
        if let Some(text) = &query.text_with_filter_operands {
            checkpoint()?;
            self.db.validate_query(text)?;
        }
        let prepared = if query.text.is_empty() {
            None
        } else {
            checkpoint()?;
            Some(self.db.prepare_query(&query.text)?)
        };
        if matches!((query.lower, query.upper), (Some(lower), Some(upper)) if lower >= upper) {
            return Ok(());
        }
        let rooms = self.query_rooms(query, &mut checkpoint)?;
        let room_filter = query.has_room_filter();
        if room_filter && rooms.is_empty() {
            return Ok(());
        }
        let room_term = if room_filter && rooms.len() == 1 {
            rooms.keys().next().map(|id| room_key(id))
        } else {
            None
        };
        let mut terms = vec![MESSAGE];
        terms.extend(room_term.as_deref());
        const BATCH: u32 = 512;
        let mut upper = query
            .upper
            .as_ref()
            .map(|key| key.as_slice())
            .into_iter()
            .chain(before)
            .min()
            .unwrap_or_default()
            .to_vec();
        loop {
            checkpoint()?;
            let batch = self.query::<Message>(Query {
                prepared: prepared.as_ref(),
                terms: &terms,
                lower: query.lower.as_ref().map_or(&[], |key| &key[..]),
                upper: &upper,
                order: Order::Newest,
                limit: BATCH,
                ..Query::default()
            })?;
            let last = batch.len() < BATCH as usize;
            for message in batch {
                let key = message.sort_key();
                if key == upper {
                    continue;
                }
                upper = key;
                if (room_filter && !rooms.contains_key(&message.room_id))
                    || (query.attachments_only && !message.attachment)
                    || !query.matches_sender(&message, &rooms)
                    || !query.matches_attachment_name(message.attachment_name.as_deref())
                {
                    continue;
                }
                if visit(message)?.is_break() {
                    return Ok(());
                }
            }
            if last {
                return Ok(());
            }
        }
    }

    fn query_rooms(
        &self,
        query: &SearchQuery<'_>,
        checkpoint: impl FnMut() -> Result<()>,
    ) -> Result<BTreeMap<OwnedRoomId, Room>> {
        if !query.needs_sender_names() && !query.has_room_filter() {
            return Ok(BTreeMap::new());
        }
        Ok(query
            .filter_rooms(self.rooms_with_checkpoint(checkpoint)?)
            .into_iter()
            .map(|room| (room.info.id.clone(), room))
            .collect())
    }

    pub fn thread_size(&self, room: &RoomId, root: &EventId) -> Result<u64> {
        self.db.term_count(&thread_key(room, root))
    }

    pub fn room_context(
        &self,
        room: &RoomId,
        older_from: &EventId,
        newer_from: &EventId,
    ) -> Result<(Option<Message>, Option<Message>)> {
        let boundary = |event| {
            self.message(room, event)?
                .map(|message| message.sort_key())
                .context("context message is unavailable in the local index")
        };
        let upper = boundary(older_from)?;
        let mut lower = if older_from == newer_from {
            upper.clone()
        } else {
            boundary(newer_from)?
        };
        lower.push(0);
        let room = room_key(room);
        let terms = &[MESSAGE, &room];
        let older = self
            .query::<Message>(Query {
                terms,
                upper: &upper,
                order: Order::Newest,
                limit: 2,
                ..Query::default()
            })?
            .into_iter()
            .find(|message| message.event_id != older_from);
        let newer = self
            .query(Query {
                terms,
                lower: &lower,
                limit: 1,
                ..Query::default()
            })?
            .into_iter()
            .next();
        Ok((older, newer))
    }

    pub fn timeline(
        &self,
        room: &RoomId,
        thread: Option<&EventId>,
        after: Option<&Message>,
    ) -> Result<(Vec<Message>, bool)> {
        let room_term = room_key(room);
        let thread_term = thread.map(|thread| thread_key(room, thread));
        let mut terms = vec![MESSAGE, &room_term];
        if let Some(thread) = &thread_term {
            terms.extend([REPLY, thread]);
        }
        let lower = after.map_or_else(Vec::new, |message| {
            let mut key = message.sort_key();
            key.push(0);
            key
        });
        let mut rows: Vec<Message> = self.query(Query {
            terms: &terms,
            lower: &lower,
            limit: PAGE_SIZE + 1,
            ..Query::default()
        })?;
        let more = rows.len() > PAGE_SIZE as usize;
        rows.truncate(PAGE_SIZE as usize);
        Ok((rows, more))
    }
}

#[cfg(test)]
mod tests;
