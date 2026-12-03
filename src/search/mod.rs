mod date;
pub(crate) mod groups;
mod lifecycle;
pub(crate) mod presentation;
mod project;
mod query;
mod read;
mod select;
mod xapian;

use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::{BufRead, BufReader, BufWriter, Seek, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};

use anyhow::{Context, Result, ensure};
use matrix_sdk::ruma::RoomId;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    archive::{self, Archive, Publication, PublishedRoom, PublishedSnapshot, PublishedStamp},
    event::EventStatus,
};

pub use lifecycle::Revision;
pub(crate) use lifecycle::cleanup_local;
use lifecycle::{
    Catalog, IndexState, METADATA, OpenedIndex, Pointer, generation, inspect_index,
    install_generation, pointer, retire_generations, validated_source, writer_root,
};
#[cfg(test)]
use lifecycle::{VERSION, index_root};
use project::{MESSAGE, REPLY, ROOM, key, message_key, room_key, thread_key};
pub use project::{Message, Room};
pub(crate) use query::SearchQuery;
pub use read::{ReadFailure, ReadMode, Reader, consistent_read, stream_read};
pub(crate) use xapian::UnsupportedNgramWildcard;
use xapian::{Query, Transaction};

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

fn require_snapshot(root: &Path, account: Option<&str>) -> Result<PublishedSnapshot> {
    PublishedSnapshot::load(root, account)?
        .context("no published Matrix archive; run ./matrix-export sync")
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
    commit_catalog(transaction, snapshot.stamp())?;
    drop(writer);

    let reader = xapian::Reader::open(&db)?;
    let state = reader.state(METADATA)?;
    ensure!(
        state.count == stats.rooms + stats.messages
            && Catalog::decode(&state)? == Catalog::from(snapshot.stamp()),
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
    install_generation(path, active)?;
    Ok(stats)
}

#[cfg(test)]
pub fn ensure_current(
    archive: &Archive,
    snapshot: &PublishedSnapshot,
    rooms: &[PublishedRoom],
    interrupted: Option<&AtomicBool>,
) -> Result<()> {
    maintain(archive, snapshot, rooms, None, interrupted)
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
    maintain(
        archive,
        current,
        &publication.rooms,
        Some(publication),
        interrupted,
    )
}

enum UpdatePlan<'a> {
    Current(Pointer),
    Incremental(OpenedIndex, &'a Publication),
    Rebuild,
}

fn update_plan(state: IndexState, publication: Option<&Publication>) -> Result<UpdatePlan<'_>> {
    Ok(match state {
        IndexState::Current(index) => UpdatePlan::Current(index.pointer()),
        IndexState::Stale(index) => match publication {
            Some(publication)
                if publication.previous_stamp().as_ref() == Some(&index.catalog.stamp) =>
            {
                UpdatePlan::Incremental(index, publication)
            }
            _ => UpdatePlan::Rebuild,
        },
        IndexState::ForeignAccount(error) => return Err(error),
        _ => UpdatePlan::Rebuild,
    })
}

fn maintain(
    archive: &Archive,
    current: &PublishedSnapshot,
    rooms: &[PublishedRoom],
    publication: Option<&Publication>,
    interrupted: Option<&AtomicBool>,
) -> Result<()> {
    let root = archive.root();
    validated_source(root, current.stamp())?;
    let path = writer_root(root)?;
    match update_plan(inspect_index(root, current.stamp())?, publication)? {
        UpdatePlan::Current(active) => retire_generations(&path, active),
        UpdatePlan::Incremental(index, publication) => {
            apply_delta(root, &path, current, publication, index, interrupted)?;
        }
        UpdatePlan::Rebuild => {
            rebuild(root, &path, current, rooms, interrupted)?;
        }
    }
    Ok(())
}

fn apply_delta(
    root: &Path,
    path: &Path,
    current: &PublishedSnapshot,
    publication: &Publication,
    index: OpenedIndex,
    interrupted: Option<&AtomicBool>,
) -> Result<()> {
    let active = index.pointer();
    let db = generation(path, active.generation).join("db");
    let reader = &index.db;
    let mut spool = BufWriter::new(tempfile::tempfile_in(path)?);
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
                delta_room(current, path, reader, &mut spool, room, interrupted)?;
            }
        }
    }
    spool.flush()?;
    let mut spool = spool.into_inner()?;
    spool.rewind()?;
    let mut writer = xapian::Writer::open(&db, false)?;
    let state = writer.state(METADATA)?;
    ensure!(
        state.revision == index.revision.native
            && Catalog::decode(&state)? == index.catalog
            && pointer(path)? == Some(active),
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
    commit_catalog(transaction, current.stamp())?;
    retire_generations(path, active);
    Ok(())
}

fn commit_catalog(transaction: Transaction<'_>, stamp: &PublishedStamp) -> Result<()> {
    transaction.metadata(METADATA, &serde_json::to_vec(&Catalog::from(stamp))?)?;
    transaction.commit()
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

#[cfg(test)]
mod tests;
