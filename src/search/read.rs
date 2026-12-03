use std::{cell::OnceCell, collections::BTreeMap, ops::ControlFlow, path::Path};

use anyhow::{Context, Result, ensure};
use matrix_sdk::ruma::{EventId, RoomId};
use serde::de::DeserializeOwned;

use super::{
    Message, Revision, Room, SearchQuery,
    lifecycle::{IndexState, OpenedIndex, inspect_index, require_stamp},
    presentation::RoomCatalog,
    project::{MESSAGE, REPLY, ROOM, message_key, room_key, thread_key},
    xapian::{self, Order, Query},
};

const PAGE_SIZE: u32 = 50;

pub struct Reader {
    index: OpenedIndex,
    rooms: OnceCell<RoomCatalog>,
}

impl Reader {
    pub fn open(root: &Path, account: Option<&str>) -> Result<Self> {
        Self::acquire(root, account, ReadMode::Latest)
    }

    fn acquire(root: &Path, account: Option<&str>, mode: ReadMode) -> Result<Self> {
        let stamp = require_stamp(root, account).context(ReadFailure::Unavailable)?;
        let state = inspect_stable(root, account, &stamp)?;
        if matches!(state, IndexState::Stale(_)) && matches!(mode, ReadMode::Continuation(_)) {
            return Err(ReadFailure::StaleContinuation.into());
        }
        let index = state.into_current().context(ReadFailure::Unavailable)?;
        if let ReadMode::Continuation(expected) = mode {
            ensure!(expected == index.revision, ReadFailure::StaleContinuation);
        }
        Ok(Self {
            index,
            rooms: OnceCell::new(),
        })
    }

    fn current(&self, root: &Path, account: Option<&str>) -> Result<bool> {
        let stamp = require_stamp(root, account).context(ReadFailure::Unavailable)?;
        if stamp != self.index.catalog.stamp {
            return Ok(false);
        }
        let state = inspect_stable(root, account, &stamp)?;
        if matches!(state, IndexState::Stale(_)) {
            return Ok(false);
        }
        let index = state.into_current().context(ReadFailure::Unavailable)?;
        Ok(index.revision == self.revision())
    }

    pub fn revision(&self) -> Revision {
        self.index.revision
    }

    pub fn is_invalid_query(error: &anyhow::Error) -> bool {
        error.downcast_ref::<xapian::InvalidQuery>().is_some()
    }

    pub fn is_wildcard_too_broad(error: &anyhow::Error) -> bool {
        error.downcast_ref::<xapian::WildcardTooBroad>().is_some()
    }

    fn query<T: DeserializeOwned>(&self, query: Query<'_>) -> Result<Vec<T>> {
        self.index
            .db
            .query(query)?
            .into_iter()
            .map(|row| serde_json::from_slice(&row).context("reading Xapian document"))
            .collect()
    }

    #[cfg(test)]
    pub fn rooms(&self) -> Result<Vec<Room>> {
        Ok(self.room_catalog(|| Ok(()))?.rooms().to_vec())
    }

    pub fn room_catalog(&self, mut checkpoint: impl FnMut() -> Result<()>) -> Result<&RoomCatalog> {
        checkpoint()?;
        if let Some(rooms) = self.rooms.get() {
            return Ok(rooms);
        }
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
        Ok(self.rooms.get_or_init(|| RoomCatalog::new(rooms)))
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
        self.index.db.term_count(MESSAGE)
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
            self.index.db.validate_query(text)?;
        }
        let prepared = if query.text.is_empty() {
            None
        } else {
            checkpoint()?;
            Some(self.index.db.prepare_query(&query.text)?)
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
                if (room_filter && !rooms.contains_key(&*message.room_id))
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
    ) -> Result<BTreeMap<&RoomId, &Room>> {
        if !query.needs_sender_names() && !query.has_room_filter() {
            return Ok(BTreeMap::new());
        }
        Ok(query
            .filter_rooms(self.room_catalog(checkpoint)?.rooms())
            .into_iter()
            .map(|room| (&*room.info.id, room))
            .collect())
    }

    pub fn thread_size(&self, room: &RoomId, root: &EventId) -> Result<u64> {
        self.index.db.term_count(&thread_key(room, root))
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

fn inspect_stable(
    root: &Path,
    account: Option<&str>,
    stamp: &crate::archive::PublishedStamp,
) -> Result<IndexState> {
    let state = inspect_index(root, stamp)?;
    ensure!(
        require_stamp(root, account).context(ReadFailure::Unavailable)? == *stamp,
        ReadFailure::Changed
    );
    Ok(state)
}

#[derive(Clone, Copy)]
pub enum ReadMode {
    Latest,
    Continuation(Revision),
}

#[derive(Clone, Copy, Debug)]
pub enum ReadFailure {
    Unavailable,
    Changed,
    StaleContinuation,
}

impl std::fmt::Display for ReadFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Unavailable => "local index unavailable; run ./matrix-export index rebuild",
            Self::Changed => "search index changed while reading it; retry the command",
            Self::StaleContinuation => "search continuation is stale; restart the query",
        })
    }
}

impl std::error::Error for ReadFailure {}

fn changed(error: &anyhow::Error) -> bool {
    error.is::<xapian::Modified>()
        || matches!(
            error.downcast_ref::<ReadFailure>(),
            Some(ReadFailure::Changed)
        )
}

pub fn consistent_read<T>(
    root: &Path,
    account: Option<&str>,
    mode: ReadMode,
    mut checkpoint: impl FnMut() -> Result<()>,
    mut operation: impl FnMut(&Reader) -> Result<T>,
) -> Result<T> {
    for _ in 0..3 {
        checkpoint()?;
        let reader = match Reader::acquire(root, account, mode) {
            Ok(reader) => reader,
            Err(error) if changed(&error) => continue,
            Err(error) => return Err(error),
        };
        let result = operation(&reader);
        checkpoint()?;
        if result.as_ref().is_err_and(changed) {
            if matches!(mode, ReadMode::Continuation(_)) {
                return Err(ReadFailure::StaleContinuation.into());
            }
            continue;
        }
        match reader.current(root, account) {
            Ok(true) => {
                checkpoint()?;
                return result;
            }
            Ok(false) => {}
            Err(error) if changed(&error) => {}
            Err(error) => return Err(error),
        }
        if matches!(mode, ReadMode::Continuation(_)) {
            return Err(ReadFailure::StaleContinuation.into());
        }
    }
    Err(match mode {
        ReadMode::Latest => ReadFailure::Changed,
        ReadMode::Continuation(_) => ReadFailure::StaleContinuation,
    }
    .into())
}

pub fn stream_read<T>(
    root: &Path,
    account: Option<&str>,
    produce: impl FnOnce(&Reader, &mut dyn FnMut(&T) -> Result<()>) -> Result<Option<T>>,
    mut emit: impl FnMut(&T) -> Result<()>,
) -> Result<()> {
    let reader = Reader::open(root, account).map_err(stream_error)?;
    let verify = || {
        ensure!(reader.current(root, account)?, ReadFailure::Changed);
        Ok(())
    };
    let mut started = false;
    let tail = produce(&reader, &mut |batch| {
        if !started {
            verify()?;
            started = true;
        }
        emit(batch)
    })
    .map_err(stream_error)?;
    verify().map_err(stream_error)?;
    if let Some(batch) = tail {
        emit(&batch)?;
    }
    Ok(())
}

fn stream_error(error: anyhow::Error) -> anyhow::Error {
    if changed(&error) {
        error.context(ReadFailure::Changed)
    } else {
        error
    }
}
