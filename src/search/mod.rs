mod date;
mod project;
mod query;
mod xapian;

use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::ErrorKind,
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
    archive::{self, Archive, PublishedArchive, PublishedRoom},
    matrix::EventStatus,
};

use project::{MESSAGE, REPLY, ROOM, key, message_key, room_key, thread_key};
pub use project::{Message, Room, member_name, sanitize};
use query::SearchQuery;
use xapian::{Order, Query, Transaction};

const VERSION: u32 = 1;
const METADATA: &str = "matrix_export";
pub const PAGE_SIZE: u32 = 50;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Catalog {
    version: u32,
    source: Uuid,
    account: String,
    homeserver: String,
}

impl From<&PublishedArchive> for Catalog {
    fn from(snapshot: &PublishedArchive) -> Self {
        Self {
            version: VERSION,
            source: snapshot.run_id,
            account: snapshot.account.clone(),
            homeserver: snapshot.homeserver.clone(),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Pointer {
    generation: Uuid,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Revision {
    generation: Uuid,
    native: u64,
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
    root.join(".export/search")
}

fn writer_root(root: &Path) -> Result<PathBuf> {
    archive::private_dir(root)?;
    archive::private_dir(&root.join(".export"))?;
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

fn require_snapshot(root: &Path, account: Option<&str>) -> Result<PublishedArchive> {
    PublishedArchive::load(root, account)?
        .context("no published Matrix archive; run ./matrix-export sync")
}

fn validated_source(root: &Path, expected: &PublishedArchive) -> Result<()> {
    let snapshot = require_snapshot(root, Some(&expected.account))?;
    ensure!(
        snapshot.same_source(expected),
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
    let sender = key("S", &[&message.sender]);
    let status = match message.status {
        EventStatus::Readable => "Zreadable",
        EventStatus::Redacted => "Zredacted",
        EventStatus::Undecryptable => "Zencrypted",
    };
    let thread = message
        .thread
        .as_ref()
        .map(|root| thread_key(&message.room_id, root));
    let mut terms = vec![&*unique, MESSAGE, &*room, &*sender, status];
    if let Some(thread) = &thread {
        terms.push(thread);
        if message.thread.as_ref() != Some(&message.event_id) {
            terms.push(REPLY);
        }
    }
    tx.replace(&terms, &message.sort_key(), &message.body, data)
}

pub fn rebuild_local(root: &Path, account: Option<&str>) -> Result<Stats> {
    require_snapshot(root, account)?;
    let path = writer_root(root)?;
    let _lock = archive::lock(&root.join(".export/writer.lock"))?;
    let snapshot = require_snapshot(root, account)?;
    rebuild(root, &path, &snapshot, None)
}

fn rebuild(
    root: &Path,
    path: &Path,
    snapshot: &PublishedArchive,
    interrupted: Option<&AtomicBool>,
) -> Result<Stats> {
    let active = Pointer {
        generation: Uuid::new_v4(),
    };
    let directory = generation(path, active.generation);
    archive::private_dir(&directory)?;
    let result = build_generation(root, path, &directory, active, snapshot, interrupted);
    if result.is_ok() {
        cleanup(path, active)?;
    } else if pointer(path).is_ok_and(|current| current != Some(active)) {
        let _ = fs::remove_dir_all(&directory);
    }
    result
}

fn build_generation(
    root: &Path,
    path: &Path,
    directory: &Path,
    active: Pointer,
    snapshot: &PublishedArchive,
    interrupted: Option<&AtomicBool>,
) -> Result<Stats> {
    let lease = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(directory.join("lease"))?;
    lease.sync_all()?;
    let mut stats = Stats::default();
    let db = directory.join("db");
    archive::private_dir(&db)?;
    let mut writer = xapian::Writer::open(&db, true)?;
    let transaction = writer.begin()?;
    for room in &snapshot.rooms {
        checkpoint(interrupted)?;
        upsert_room(&transaction, &Room::from(room))?;
        stats.rooms += 1;
        project::visit(
            root,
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
    transaction.metadata(METADATA, &serde_json::to_vec(&Catalog::from(snapshot))?)?;
    transaction.commit()?;
    drop(writer);

    let reader = xapian::Reader::open(&db)?;
    let state = reader.state(METADATA)?;
    ensure!(
        state.count == stats.rooms + stats.messages
            && serde_json::from_slice::<Catalog>(&state.value)? == Catalog::from(snapshot),
        "rebuilt index does not match its source archive"
    );
    for room in &snapshot.rooms {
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
    validated_source(root, snapshot)?;
    File::open(&db)?.sync_all()?;
    File::open(directory)?.sync_all()?;
    File::open(path)?.sync_all()?;
    archive::atomic_write(&path.join("current.json"), |file| {
        serde_json::to_writer(file, &active)?;
        Ok(())
    })?;
    Ok(stats)
}

fn cleanup(path: &Path, active: Pointer) -> Result<()> {
    for entry in fs::read_dir(path)? {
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
        match File::open(entry.path().join("lease")) {
            Ok(lease) if FileExt::try_lock_exclusive(&lease).is_ok() => {
                fs::remove_dir_all(entry.path())?
            }
            Err(error) if error.kind() == ErrorKind::NotFound => fs::remove_dir_all(entry.path())?,
            _ => {}
        }
    }
    Ok(())
}

fn index_for(root: &Path, expected: &PublishedArchive) -> Result<Option<Pointer>> {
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
    ensure!(
        catalog.account == expected.account && catalog.homeserver == expected.homeserver,
        "Xapian index belongs to a different account or homeserver"
    );
    Ok((catalog == Catalog::from(expected)).then_some(current))
}

pub fn ensure_current(
    archive: &Archive,
    snapshot: &PublishedArchive,
    interrupted: Option<&AtomicBool>,
) -> Result<()> {
    let path = writer_root(archive.root())?;
    match index_for(archive.root(), snapshot)? {
        Some(active) => cleanup(&path, active),
        None => rebuild(archive.root(), &path, snapshot, interrupted).map(|_| ()),
    }
}

pub fn advance_to(
    archive: &Archive,
    previous: Option<&PublishedArchive>,
    current: &PublishedArchive,
    interrupted: Option<&AtomicBool>,
) -> Result<()> {
    let root = archive.root();
    let path = writer_root(root)?;
    if let Some(previous) = previous
        && let Some(active) = index_for(root, previous)?
        && archive.has_index_base(previous)?
        && archive.has_index_base(current)?
    {
        let changed = archive.index_changes(previous, current)?;
        let old: BTreeMap<_, _> = previous
            .rooms
            .iter()
            .map(|room| (&room.room.id, room))
            .collect();
        let new: BTreeMap<_, _> = current
            .rooms
            .iter()
            .map(|room| (&room.room.id, room))
            .collect();
        let mut writer =
            xapian::Writer::open(&generation(&path, active.generation).join("db"), false)?;
        let state = writer.state(METADATA)?;
        ensure!(
            serde_json::from_slice::<Catalog>(&state.value)? == Catalog::from(previous),
            "Xapian index base changed while opening the writer"
        );
        let transaction = writer.begin()?;
        for (id, &room) in &new {
            let before = old.get(id).copied();
            let info = Room::from(room);
            if before.map(Room::from).as_ref() != Some(&info) {
                upsert_room(&transaction, &info)?;
            }
            if before.and_then(|entry| entry.path.as_ref()).is_some() != room.path.is_some()
                || (room.path.is_some() && changed.contains(id.as_str()))
            {
                delta_room(root, &path, &transaction, before, Some(room), interrupted)?;
            }
        }
        for (id, &room) in old.iter().filter(|(id, _)| !new.contains_key(*id)) {
            delta_room(root, &path, &transaction, Some(room), None, interrupted)?;
            transaction.delete(&room_document_key(id))?;
        }
        checkpoint(interrupted)?;
        validated_source(root, current)?;
        transaction.metadata(METADATA, &serde_json::to_vec(&Catalog::from(current))?)?;
        transaction.commit()?;
        cleanup(&path, active)
    } else {
        ensure_current(archive, current, interrupted)
    }
}

fn delta_room(
    root: &Path,
    path: &Path,
    tx: &Transaction<'_>,
    old: Option<&PublishedRoom>,
    new: Option<&PublishedRoom>,
    interrupted: Option<&AtomicBool>,
) -> Result<()> {
    let mut existing = BTreeMap::new();
    if let Some(old) = old {
        project::visit(
            root,
            path,
            old,
            || checkpoint(interrupted),
            |message| {
                let key = message_key(&message.room_id, &message.event_id);
                let fingerprint = archive::hash(&serde_json::to_vec(&message)?);
                existing.insert(key, fingerprint);
                Ok(())
            },
        )?;
    }
    if let Some(new) = new {
        project::visit(
            root,
            path,
            new,
            || checkpoint(interrupted),
            |message| {
                let key = message_key(&message.room_id, &message.event_id);
                let data = serde_json::to_vec(&message)?;
                if existing.remove(&key).as_deref() != Some(&archive::hash(&data)) {
                    upsert_message(tx, &message, &data)?;
                }
                Ok(())
            },
        )?;
    }
    for key in existing.keys() {
        tx.delete(key)?;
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
        let snapshot = require_snapshot(root, account)?;
        Self::open_snapshot(root, &snapshot)
            .context("local index unavailable; run ./matrix-export index rebuild")
    }

    fn open_snapshot(root: &Path, snapshot: &PublishedArchive) -> Result<Self> {
        archive::verify_private_dir(root)?;
        archive::verify_private_dir(&root.join(".export"))?;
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
                catalog == Catalog::from(snapshot),
                "search index is stale, incompatible, or belongs to another archive"
            );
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

    fn query<T: DeserializeOwned>(&self, query: Query<'_>) -> Result<Vec<T>> {
        self.db
            .query(query)?
            .into_iter()
            .map(|row| serde_json::from_slice(&row).context("reading Xapian document"))
            .collect()
    }

    pub fn rooms(&self) -> Result<Vec<Room>> {
        let mut rooms = Vec::new();
        loop {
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

    pub fn search(
        &self,
        text: &str,
        room: Option<&RoomId>,
        sender: Option<&str>,
        offset: u32,
    ) -> Result<(Vec<Message>, bool)> {
        let query = SearchQuery::parse(text)?;
        let rooms = self.sender_rooms(&query)?;
        let room = room.map(room_key);
        let sender = sender.map(|sender| key("S", &[sender]));
        let mut terms = vec![MESSAGE];
        terms.extend(room.as_deref());
        terms.extend(sender.as_deref());
        let (mut index, mut skip, limit) = if query.has_sender_filter() {
            (0, offset, 512)
        } else {
            (offset, 0, PAGE_SIZE + 1)
        };
        let mut rows = Vec::new();
        'pages: loop {
            let candidates = self.query::<Message>(Query {
                text: &query.text,
                terms: &terms,
                lower: query.lower.as_ref().map_or(&[], |key| &key[..]),
                upper: query.upper.as_ref().map_or(&[], |key| &key[..]),
                offset: index,
                limit,
                order: Order::Relevance,
            })?;
            let count = candidates.len() as u32;
            for message in candidates
                .into_iter()
                .filter(|message| query.matches_sender(message, &rooms))
            {
                if skip > 0 {
                    skip -= 1;
                } else {
                    rows.push(message);
                    if rows.len() > PAGE_SIZE as usize {
                        break 'pages;
                    }
                }
            }
            if count < limit {
                break;
            }
            index = index
                .checked_add(count)
                .context("search offset is too large")?;
        }
        let more = rows.len() > PAGE_SIZE as usize;
        rows.truncate(PAGE_SIZE as usize);
        Ok((rows, more))
    }

    pub fn visit_newest(
        &self,
        text: &str,
        mut visit: impl FnMut(Message) -> Result<()>,
    ) -> Result<()> {
        let query = SearchQuery::parse(text)?;
        let rooms = self.sender_rooms(&query)?;
        const BATCH: u32 = 512;
        let mut upper = query.upper.map_or_else(Vec::new, |key| key.to_vec());
        loop {
            let batch = self.query::<Message>(Query {
                text: &query.text,
                terms: &[MESSAGE],
                lower: query.lower.as_ref().map_or(&[], |key| &key[..]),
                upper: &upper,
                order: Order::Newest,
                limit: BATCH,
                ..Query::default()
            })?;
            let last = batch.len() < BATCH as usize;
            for message in batch {
                let key = message.sort_key();
                if key != upper {
                    upper = key;
                    if query.matches_sender(&message, &rooms) {
                        visit(message)?;
                    }
                }
            }
            if last {
                return Ok(());
            }
        }
    }

    fn sender_rooms(&self, query: &SearchQuery<'_>) -> Result<BTreeMap<OwnedRoomId, Room>> {
        if !query.has_sender_filter() {
            return Ok(BTreeMap::new());
        }
        Ok(self
            .rooms()?
            .into_iter()
            .map(|room| (room.info.id.clone(), room))
            .collect())
    }

    pub fn thread_size(&self, room: &RoomId, root: &EventId) -> Result<u64> {
        self.db.term_count(&thread_key(room, root))
    }

    pub fn timeline(
        &self,
        room: &RoomId,
        thread: Option<&EventId>,
        page: Page<'_>,
    ) -> Result<(Vec<Message>, bool)> {
        let room_term = room_key(room);
        let thread_term = thread.map(|thread| thread_key(room, thread));
        let mut terms = vec![MESSAGE, &room_term];
        if let Some(thread) = &thread_term {
            terms.extend([REPLY, thread]);
        }
        let mut key = match page {
            Page::Before(anchor) | Page::After(anchor) => anchor.sort_key(),
            _ => Vec::new(),
        };
        let after = matches!(page, Page::After(_) | Page::First);
        if matches!(page, Page::After(_)) {
            key.push(0);
        }
        let (lower, upper) = if after {
            (&key[..], &[][..])
        } else {
            (&[][..], &key[..])
        };
        let boundary = matches!(page, Page::Before(_));
        let mut rows: Vec<Message> = self.query(Query {
            terms: &terms,
            lower,
            upper,
            limit: PAGE_SIZE + 1 + u32::from(boundary),
            order: if after { Order::Oldest } else { Order::Newest },
            ..Query::default()
        })?;
        if let Page::Before(anchor) = page {
            rows.retain(|message| message.event_id != anchor.event_id);
        }
        let more = rows.len() > PAGE_SIZE as usize;
        rows.truncate(PAGE_SIZE as usize);
        if !after {
            rows.reverse();
        }
        Ok((rows, more))
    }
}

#[derive(Clone, Copy)]
pub enum Page<'a> {
    First,
    Last,
    Before(&'a Message),
    After(&'a Message),
}

#[cfg(test)]
mod tests;
