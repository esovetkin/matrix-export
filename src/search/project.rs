use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};

use anyhow::{Result, ensure};
use matrix_sdk::ruma::{EventId, OwnedEventId, OwnedRoomId, RoomId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    archive::{PublishedRoom, hash},
    matrix::{Event, EventStatus, RoomInfo},
};

pub const MESSAGE: &str = "Kmessage";
pub const ROOM: &str = "Kroom";
pub const REPLY: &str = "Kreply";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Room {
    pub info: RoomInfo,
    pub status: String,
    pub incomplete: bool,
}

impl From<&PublishedRoom> for Room {
    fn from(room: &PublishedRoom) -> Self {
        Self {
            info: room.room.clone(),
            status: room.status.clone(),
            incomplete: room.error.is_some()
                || room.undecryptable > 0
                || matches!(room.status.as_str(), "partial" | "inaccessible"),
        }
    }
}

impl Room {
    pub fn label(&self) -> &str {
        self.info
            .name
            .as_deref()
            .filter(|name| !name.trim().is_empty())
            .unwrap_or(self.info.id.as_str())
    }

    pub fn permalink(&self, event: &EventId) -> String {
        self.info
            .id
            .matrix_to_event_uri_via(
                event.to_owned(),
                self.info.via.iter().map(|server| &**server),
            )
            .to_string()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    pub room_id: OwnedRoomId,
    pub event_id: OwnedEventId,
    pub sender: String,
    pub timestamp: i64,
    pub body: String,
    pub status: EventStatus,
    pub thread: Option<OwnedEventId>,
    pub reply_to: Option<OwnedEventId>,
    pub edited: bool,
    pub attachment: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attachment_name: Option<String>,
}

impl Message {
    pub fn sort_key(&self) -> Vec<u8> {
        let mut key =
            Vec::with_capacity(9 + self.room_id.as_str().len() + self.event_id.as_str().len());
        key.extend_from_slice(&timestamp_key(self.timestamp));
        key.extend_from_slice(self.event_id.as_bytes());
        key.push(0);
        key.extend_from_slice(self.room_id.as_bytes());
        key
    }

    pub fn description(&self) -> &str {
        match self.status {
            EventStatus::Redacted => "[Redacted message]",
            EventStatus::Undecryptable => "[Encrypted event · no local key]",
            EventStatus::Readable if self.attachment && self.body.trim().is_empty() => {
                "[Attachment]"
            }
            EventStatus::Readable => &self.body,
        }
    }
}

pub fn timestamp_key(timestamp: i64) -> [u8; 8] {
    let mut key = timestamp.to_be_bytes();
    key[0] ^= 0x80;
    key
}

pub fn member_name<'a>(room: &'a Room, sender: &str) -> Option<&'a str> {
    let sender = <&matrix_sdk::ruma::UserId>::try_from(sender).ok()?;
    room.info.member_names.get(sender).map(String::as_str)
}

pub fn key(prefix: &str, fields: &[&str]) -> String {
    let mut bytes = Vec::new();
    for field in fields {
        bytes.extend_from_slice(&(field.len() as u64).to_be_bytes());
        bytes.extend_from_slice(field.as_bytes());
    }
    format!("{prefix}{}", hash(&bytes))
}

pub fn message_key(room: &RoomId, event: &EventId) -> String {
    key("Q", &[room.as_str(), event.as_str()])
}

pub fn room_key(room: &RoomId) -> String {
    key("R", &[room.as_str()])
}

pub fn thread_key(room: &RoomId, root: &EventId) -> String {
    key("T", &[room.as_str(), root.as_str()])
}

struct Relation<'a> {
    kind: &'a str,
    target: OwnedEventId,
}

fn event_id(value: Option<&Value>) -> Option<OwnedEventId> {
    value?.as_str()?.try_into().ok()
}

fn relation(content: &Value) -> Option<Relation<'_>> {
    let value = content.get("m.relates_to")?;
    Some(Relation {
        kind: value.get("rel_type")?.as_str()?,
        target: event_id(value.get("event_id"))?,
    })
}

fn thread_root(event: &Event) -> Option<OwnedEventId> {
    if event.status != EventStatus::Readable
        && !(event.status == EventStatus::Undecryptable && event.event_type == "m.room.encrypted")
    {
        return None;
    }
    let relation = relation(&event.raw["content"])?;
    (relation.kind == "m.thread" && relation.target != event.event_id).then_some(relation.target)
}

fn explicit_reply_to(content: &Value) -> Option<OwnedEventId> {
    let relation = content.get("m.relates_to")?;
    if relation["rel_type"].as_str() == Some("m.thread")
        && relation["is_falling_back"].as_bool() == Some(true)
    {
        return None;
    }
    event_id(relation.pointer("/m.in_reply_to/event_id"))
}

#[derive(Default)]
struct RoomRelations {
    originals: BTreeMap<OwnedEventId, Original>,
    roots: BTreeSet<OwnedEventId>,
    replacements: BTreeMap<OwnedEventId, Vec<Replacement>>,
    spool: Option<File>,
}

struct Original {
    sender: String,
    kind: String,
    replaceable: bool,
}

struct Replacement {
    id: OwnedEventId,
    time: i64,
    sender: String,
    kind: String,
    offset: u64,
    size: usize,
    attachment: bool,
    attachment_name: Option<String>,
}

fn is_message(event: &Event) -> bool {
    matches!(event.event_type.as_str(), "m.room.message" | "m.sticker")
        || event.status == EventStatus::Undecryptable
        || (event.event_type == "m.room.encrypted" && event.status == EventStatus::Redacted)
}

fn is_attachment(kind: &str, content: &Value) -> bool {
    kind == "m.sticker"
        || matches!(
            content["msgtype"].as_str(),
            Some("m.image" | "m.audio" | "m.video" | "m.file")
        )
}

fn body(content: &Value) -> &str {
    let text = content["body"].as_str().unwrap_or_default();
    let has_reply = content
        .pointer("/m.relates_to/m.in_reply_to/event_id")
        .is_some();
    if has_reply
        && text.starts_with("> <")
        && let Some((quoted, reply)) = text.split_once("\n\n")
        && quoted.lines().all(|line| line.starts_with("> "))
    {
        return reply;
    }
    text
}

impl RoomRelations {
    fn collect(&mut self, event: Event, scratch: &Path) -> Result<()> {
        if !is_message(&event) {
            return Ok(());
        }
        let content = &event.raw["content"];
        let relation = (event.status == EventStatus::Readable)
            .then(|| relation(content))
            .flatten();
        if let Some(root) = thread_root(&event) {
            self.roots.insert(root);
        }
        if event.status == EventStatus::Readable
            && event
                .raw
                .pointer("/unsigned/m.relations/m.thread/count")
                .and_then(Value::as_u64)
                .is_some_and(|count| count > 0)
        {
            self.roots.insert(event.event_id.clone());
        }

        let replaceable = relation.as_ref().is_none_or(|rel| rel.kind != "m.replace");
        ensure!(
            self.originals
                .insert(
                    event.event_id.clone(),
                    Original {
                        sender: event.sender.clone(),
                        kind: event.event_type.clone(),
                        replaceable,
                    }
                )
                .is_none(),
            "duplicate message event in published room"
        );
        if let Some((target, replacement)) = event.replacement() {
            if self.spool.is_none() {
                self.spool = Some(tempfile::tempfile_in(scratch)?);
            }
            let spool = self.spool.as_mut().unwrap();
            let text = sanitize(body(replacement));
            let attachment = is_attachment(&event.event_type, replacement);
            let attachment_name = attachment
                .then(|| crate::attachment::display_name(replacement))
                .flatten()
                .map(str::to_owned);
            let offset = spool.stream_position()?;
            spool.write_all(text.as_bytes())?;
            self.replacements
                .entry(target)
                .or_default()
                .push(Replacement {
                    id: event.event_id,
                    time: event.origin_server_ts,
                    sender: event.sender,
                    attachment,
                    attachment_name,
                    kind: event.event_type,
                    offset,
                    size: text.len(),
                });
        }
        Ok(())
    }
}

pub fn visit(
    archive: &crate::archive::storage::PublishedRead,
    scratch: &Path,
    room: &PublishedRoom,
    mut check: impl FnMut() -> Result<()>,
    mut document: impl FnMut(Message) -> Result<()>,
) -> Result<()> {
    let mut relations = RoomRelations::default();
    archive.visit_events(&room.room.id, |event| {
        check()?;
        relations.collect(event, scratch)
    })?;
    let mut applied = BTreeSet::new();
    let mut latest = BTreeMap::new();
    for (target, candidates) in relations.replacements {
        if let Some(original) = relations
            .originals
            .get(&target)
            .filter(|event| event.replaceable)
        {
            for candidate in candidates
                .into_iter()
                .filter(|edit| edit.sender == original.sender && edit.kind == original.kind)
            {
                applied.insert(candidate.id.clone());
                if latest.get(&target).is_none_or(|edit: &Replacement| {
                    (candidate.time, &candidate.id) > (edit.time, &edit.id)
                }) {
                    latest.insert(target.clone(), candidate);
                }
            }
        }
    }

    archive.visit_events(&room.room.id, |event| {
        check()?;
        if !is_message(&event) || applied.contains(&event.event_id) {
            return Ok(());
        }
        let mut text = String::new();
        let thread = thread_root(&event).or_else(|| {
            relations
                .roots
                .contains(&event.event_id)
                .then(|| event.event_id.clone())
        });
        let mut reply_to = None;
        let mut edited = false;
        let mut attachment = false;
        let mut attachment_name = None;
        if event.status == EventStatus::Readable {
            let content = &event.raw["content"];
            reply_to = explicit_reply_to(content);
            if let Some(replacement) = latest.remove(&event.event_id) {
                let spool = relations.spool.as_mut().unwrap();
                spool.seek(SeekFrom::Start(replacement.offset))?;
                let mut bytes = vec![0; replacement.size];
                spool.read_exact(&mut bytes)?;
                text = String::from_utf8(bytes)?;
                edited = true;
                attachment = replacement.attachment;
                attachment_name = replacement.attachment_name;
            } else {
                text = sanitize(body(content));
                attachment = is_attachment(&event.event_type, content);
                if attachment {
                    attachment_name = crate::attachment::display_name(content).map(str::to_owned);
                }
            }
        }
        document(Message {
            room_id: event.room_id,
            event_id: event.event_id,
            sender: event.sender,
            timestamp: event.origin_server_ts,
            body: text,
            status: event.status,
            thread,
            reply_to,
            edited,
            attachment,
            attachment_name,
        })
    })
}

pub fn sanitize(text: &str) -> String {
    text.chars().filter(|c| {
        matches!(c, '\n' | '\t') || (!c.is_control() && !matches!(*c,
            '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'))
    }).collect()
}
