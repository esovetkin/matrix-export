use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
};

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Local};
use matrix_sdk::ruma::{OwnedUserId, RoomId};

use super::{
    Message, Room,
    date::DateRange,
    project::{member_name, sanitize, timestamp_key},
};

pub(crate) struct SearchQuery<'a> {
    pub text: Cow<'a, str>,
    pub text_with_filter_operands: Option<String>,
    pub lower: Option<[u8; 8]>,
    pub upper: Option<[u8; 8]>,
    pub attachments_only: bool,
    pub attachment_names: Vec<String>,
    senders: Vec<SenderFilter>,
    rooms: Vec<RoomFilter>,
}

enum RoomFilter {
    Id {
        id: String,
        name_fallback: Option<String>,
    },
    Name(String),
}

enum SenderFilter {
    Id(OwnedUserId),
    Name(String),
}

impl<'a> SearchQuery<'a> {
    pub fn parse(text: &'a str) -> Result<Self> {
        Self::parse_with_clock(text, Local::now)
    }

    pub fn parse_at(text: &'a str, now: DateTime<Local>) -> Result<Self> {
        Self::parse_with_clock(text, || now)
    }

    fn parse_with_clock(text: &'a str, clock: impl Fn() -> DateTime<Local>) -> Result<Self> {
        ensure!(
            text.len() <= 4096,
            "search query is too long (limit 4096 bytes)"
        );
        let mut senders = Vec::new();
        let mut rooms = Vec::new();
        let mut dates = DateRange::default();
        let mut attachments_only = false;
        let mut attachment_names = Vec::new();
        let mut words = Vec::new();
        let mut rest = text;
        let mut depth = 0;
        let mut now = None;
        while !rest.trim_start().is_empty() {
            rest = rest.trim_start();
            let start = text.len() - rest.len();
            let head = rest.trim_start_matches(['-', '+']);
            let field = head.split_once(':').and_then(|(prefix, value)| {
                let name = ["from", "date", "room", "attachment"]
                    .into_iter()
                    .find(|name| prefix.eq_ignore_ascii_case(name))?;
                Some((name, value))
            });
            if let Some((prefix, value)) = field {
                ensure!(
                    depth == 0 && head == rest,
                    "{prefix}: must be a top-level filter"
                );
                let (value, remaining) = value.split_at(word_end(value, true));
                rest = remaining;
                let quoted = value.starts_with('"');
                let value = if quoted {
                    unquote(value).with_context(|| format!("invalid quoted {prefix}: value"))?
                } else {
                    value.to_owned()
                };
                let value = value.trim();
                ensure!(
                    prefix == "attachment" || !value.is_empty(),
                    "{prefix}: needs a value"
                );
                match prefix {
                    "attachment" => {
                        attachments_only = true;
                        if !value.is_empty() {
                            let name = normalize_name(value);
                            ensure!(!name.is_empty(), "attachment: needs a visible name");
                            attachment_names.push(name);
                        }
                    }
                    "date" => {
                        let reference = now.get_or_insert_with(&clock);
                        dates.intersect(DateRange::parse(value, reference)?);
                    }
                    "from" => {
                        let filter = match OwnedUserId::try_from(value) {
                            Ok(id) => SenderFilter::Id(id),
                            Err(_) => {
                                let name = normalize_name(value);
                                ensure!(!name.is_empty(), "from: needs a visible value");
                                SenderFilter::Name(name)
                            }
                        };
                        senders.push(filter);
                    }
                    "room" if value.starts_with('!') && !value.contains(char::is_whitespace) => {
                        rooms.push(RoomFilter::Id {
                            id: value.to_owned(),
                            name_fallback: quoted.then(|| normalize_name(value)),
                        });
                    }
                    _ => {
                        let value = normalize_name(value);
                        ensure!(!value.is_empty(), "{prefix}: needs a visible value");
                        rooms.push(RoomFilter::Name(value));
                    }
                }
                words.push((start..text.len() - rest.len(), None));
            } else {
                let (word, remaining) = rest.split_at(word_end(rest, false));
                rest = remaining;
                depth += i32::from(word == "(") - i32::from(word == ")");
                words.push((start..start + word.len(), Some(word)));
            }
        }
        let (body, text_with_filter_operands) = if words.iter().any(|(_, word)| word.is_none()) {
            let mut body = text.to_owned();
            let mut with_operands = text.to_owned();
            let mut removed_conjunction = false;
            for (i, (span, word)) in words.iter().enumerate().rev() {
                let Some(word) = word else {
                    body.replace_range(span.clone(), " ");
                    with_operands.replace_range(span.clone(), "filter");
                    continue;
                };
                let joins_filter = i.checked_sub(1).is_some_and(|i| words[i].1.is_none())
                    || words.get(i + 1).is_some_and(|(_, word)| word.is_none());
                if !joins_filter || text[span.end..].starts_with('(') {
                    continue;
                }
                if word.eq_ignore_ascii_case("AND") {
                    body.replace_range(span.clone(), " ");
                    removed_conjunction = true;
                    continue;
                }
                if is_boolean_operator(word) {
                    bail!("combine search filters with AND");
                }
            }
            (
                Cow::Owned(body.trim().to_owned()),
                removed_conjunction.then_some(with_operands),
            )
        } else {
            (Cow::Borrowed(text), None)
        };
        Ok(Self {
            text: body,
            text_with_filter_operands,
            lower: dates.start.map(timestamp_key),
            upper: dates.end.map(timestamp_key),
            attachments_only,
            attachment_names,
            senders,
            rooms,
        })
    }

    pub fn needs_sender_names(&self) -> bool {
        self.senders
            .iter()
            .any(|filter| matches!(filter, SenderFilter::Name(_)))
    }

    pub fn has_room_filter(&self) -> bool {
        !self.rooms.is_empty()
    }

    pub fn is_room_id_only(&self) -> bool {
        matches!(self.rooms.as_slice(), [RoomFilter::Id { .. }])
            && self.text.is_empty()
            && self.lower.is_none()
            && self.upper.is_none()
            && self.senders.is_empty()
            && !self.attachments_only
    }

    pub fn matches_attachment_name(&self, name: Option<&str>) -> bool {
        self.attachment_names.is_empty()
            || name.is_some_and(|name| {
                let name = normalize_name(name);
                self.attachment_names.iter().all(|term| name.contains(term))
            })
    }

    pub fn filter_rooms<'r>(&self, rooms: &'r [Room]) -> Vec<&'r Room> {
        let exact_ids: BTreeSet<_> = self
            .rooms
            .iter()
            .filter_map(|filter| match filter {
                RoomFilter::Id {
                    id,
                    name_fallback: Some(_),
                } if rooms.iter().any(|room| room.info.id.as_str() == id) => Some(id.as_str()),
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
            .collect()
    }

    pub fn matches_sender(&self, message: &Message, rooms: &BTreeMap<&RoomId, &Room>) -> bool {
        let mut identity = None;
        self.senders.iter().all(|filter| match filter {
            SenderFilter::Id(id) => message.sender == id.as_str(),
            SenderFilter::Name(term) => identity
                .get_or_insert_with(|| {
                    let sender = message.sender.to_lowercase();
                    rooms
                        .get(&*message.room_id)
                        .and_then(|room| member_name(room, &message.sender))
                        .map(|name| format!("{} ({sender})", normalize_name(name)))
                        .unwrap_or(sender)
                })
                .contains(term),
        })
    }
}

fn normalize_name(name: &str) -> String {
    sanitize(name)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

fn is_boolean_operator(word: &str) -> bool {
    ["AND", "OR", "NOT", "XOR"]
        .iter()
        .any(|operator| word.eq_ignore_ascii_case(operator))
}

fn word_end(text: &str, filter_value: bool) -> usize {
    if !filter_value && text.starts_with(['(', ')']) {
        return 1;
    }
    let mut quoted = false;
    let mut chars = text.char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            '"' | '“' | '”' if !filter_value || c == '"' => {
                if !filter_value && !quoted && is_boolean_operator(&text[..i]) {
                    return i;
                }
                quoted = !quoted;
            }
            '\\' if quoted && filter_value => {
                chars.next();
            }
            c if !quoted && (c.is_whitespace() || c == '(' || c == ')') => return i,
            _ => {}
        }
    }
    text.len()
}

fn unquote(value: &str) -> Result<String> {
    let mut result = String::new();
    let mut chars = value[1..].chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' if chars.next_if_eq(&'"').is_some() => result.push('"'),
            '"' if chars.peek().is_none() => return Ok(result),
            '"' => bail!("unexpected text after closing quote"),
            '\\' if matches!(chars.peek(), Some('"' | '\\')) => result.push(chars.next().unwrap()),
            c => result.push(c),
        }
    }
    bail!("missing closing quote")
}
