use std::{collections::BTreeSet, ops::ControlFlow};

use anyhow::{Context, Result};
use matrix_sdk::ruma::RoomId;

use super::{
    Message, Reader, SearchQuery,
    presentation::RoomCatalog,
    project::{MESSAGE, member_name, room_key, timestamp_key},
    query::{Filters, RoomFilter, SenderFilter, normalize_name},
    xapian::{Order, PreparedQuery, Query},
};

const BATCH: u32 = 512;

struct QueryPlan<'r, 'q> {
    prepared: Option<PreparedQuery<'r>>,
    filters: &'q Filters,
    rooms: RoomScope<'r, 'q>,
    sender_catalog: Option<&'r RoomCatalog>,
    room_term: Option<String>,
    lower: Option<[u8; 8]>,
    upper: Option<[u8; 8]>,
}

enum RoomScope<'r, 'q> {
    All,
    Exact(&'q RoomId),
    Selected(BTreeSet<&'r RoomId>),
}

impl RoomScope<'_, '_> {
    fn native_term(&self) -> Option<String> {
        match self {
            Self::Exact(id) => Some(room_key(id)),
            Self::Selected(ids) if ids.len() == 1 => ids.first().map(|id| room_key(id)),
            _ => None,
        }
    }

    fn contains(&self, id: &RoomId) -> bool {
        match self {
            Self::All => true,
            Self::Exact(room) => *room == id,
            Self::Selected(rooms) => rooms.contains(id),
        }
    }
}

impl<'r, 'q> QueryPlan<'r, 'q> {
    fn prepare(
        reader: &'r Reader,
        query: &'q SearchQuery<'_>,
        mut checkpoint: impl FnMut() -> Result<()>,
    ) -> Result<Option<Self>> {
        if let Some(text) = &query.body.validate {
            checkpoint()?;
            reader.native().validate_query(text)?;
        }
        let prepared = if query.body.text.is_empty() {
            None
        } else {
            checkpoint()?;
            Some(reader.native().prepare_query(&query.body.text)?)
        };
        // Validate body syntax even for filters which cannot match anything.
        let filters = &query.filters;
        if filters.dates.is_empty() {
            return Ok(None);
        }
        let exact = match filters.rooms.as_slice() {
            [
                RoomFilter::Id {
                    id,
                    name_fallback: None,
                },
            ] => Some(id.as_str()),
            _ => None,
        };
        let needs_sender_names = filters.needs_sender_names();
        let catalog = if needs_sender_names || (!filters.rooms.is_empty() && exact.is_none()) {
            Some(reader.room_catalog(checkpoint)?)
        } else {
            None
        };
        let rooms = if let Some(id) = exact {
            let Ok(id) = <&RoomId>::try_from(id) else {
                return Ok(None);
            };
            RoomScope::Exact(id)
        } else if filters.rooms.is_empty() {
            RoomScope::All
        } else {
            let selected =
                filters.filter_rooms(catalog.context("room catalog required for room filters")?);
            if selected.is_empty() {
                return Ok(None);
            }
            RoomScope::Selected(selected)
        };
        let room_term = rooms.native_term();
        Ok(Some(Self {
            prepared,
            filters,
            rooms,
            sender_catalog: catalog.filter(|_| needs_sender_names),
            room_term,
            lower: filters.dates.start.map(timestamp_key),
            upper: filters.dates.end.map(timestamp_key),
        }))
    }

    fn matches(&self, message: &Message) -> bool {
        self.rooms.contains(&message.room_id)
            && self.filters.matches_attachment(message)
            && self.filters.matches_sender(message, self.sender_catalog)
    }

    fn scan(
        &self,
        reader: &Reader,
        before: Option<&[u8]>,
        mut checkpoint: impl FnMut() -> Result<()>,
        mut visit: impl FnMut(Message) -> Result<ControlFlow<()>>,
    ) -> Result<()> {
        let mut terms = vec![MESSAGE];
        terms.extend(self.room_term.as_deref());
        let mut upper = self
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
            let batch = reader.query::<Message>(Query {
                prepared: self.prepared.as_ref(),
                terms: &terms,
                lower: self.lower.as_ref().map_or(&[], |key| &key[..]),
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
                if self.matches(&message) && visit(message)?.is_break() {
                    return Ok(());
                }
            }
            if last {
                return Ok(());
            }
        }
    }
}

impl Reader {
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
        visit: impl FnMut(Message) -> Result<ControlFlow<()>>,
    ) -> Result<()> {
        if let Some(plan) = QueryPlan::prepare(self, query, &mut checkpoint)? {
            plan.scan(self, before, checkpoint, visit)?;
        }
        Ok(())
    }
}

impl Filters {
    fn needs_sender_names(&self) -> bool {
        self.senders
            .iter()
            .any(|filter| matches!(filter, SenderFilter::Name(_)))
    }

    fn filter_rooms<'r>(&self, catalog: &'r RoomCatalog) -> BTreeSet<&'r RoomId> {
        let rooms = catalog.rooms();
        let exact_ids: BTreeSet<_> = self
            .rooms
            .iter()
            .filter_map(|filter| match filter {
                RoomFilter::Id {
                    id,
                    name_fallback: Some(_),
                } if <&RoomId>::try_from(id.as_str()).is_ok_and(|id| catalog.get(id).is_some()) => {
                    Some(id.as_str())
                }
                _ => None,
            })
            .collect();
        rooms
            .iter()
            .filter(|room| {
                self.rooms.iter().all(|filter| match filter {
                    RoomFilter::Id {
                        id,
                        name_fallback: Some(name),
                    } if !exact_ids.contains(id.as_str()) => {
                        normalize_name(room.label()).contains(name)
                    }
                    RoomFilter::Id { id, .. } => room.info.id.as_str() == id,
                    RoomFilter::Name(name) => normalize_name(room.label()).contains(name),
                })
            })
            .map(|room| &*room.info.id)
            .collect()
    }

    fn matches_sender(&self, message: &Message, rooms: Option<&RoomCatalog>) -> bool {
        let mut identity = None;
        self.senders.iter().all(|filter| match filter {
            SenderFilter::Id(id) => message.sender == id.as_str(),
            SenderFilter::Name(term) => identity
                .get_or_insert_with(|| {
                    let sender = message.sender.to_lowercase();
                    rooms
                        .and_then(|rooms| rooms.get(&message.room_id))
                        .and_then(|room| member_name(room, &message.sender))
                        .map(|name| format!("{} ({sender})", normalize_name(name)))
                        .unwrap_or(sender)
                })
                .contains(term),
        })
    }

    fn matches_attachment(&self, message: &Message) -> bool {
        self.attachments.as_ref().is_none_or(|names| {
            message.attachment
                && (names.is_empty()
                    || message.attachment_name.as_deref().is_some_and(|name| {
                        let name = normalize_name(name);
                        names.iter().all(|term| name.contains(term))
                    }))
        })
    }
}
