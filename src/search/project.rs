use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    path::Path,
};

use anyhow::{Result, ensure};
use matrix_sdk::ruma::{EventId, OwnedEventId, OwnedRoomId, RoomId};
use serde::{Deserialize, Serialize};

use crate::{
    archive::{PublishedRoom, hash},
    event::{EditIdentity, Event, EventStatus, ReplacementDecision},
    matrix::RoomInfo,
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

#[derive(Default)]
struct RoomRelations {
    originals: BTreeMap<OwnedEventId, EditIdentity>,
    roots: BTreeSet<OwnedEventId>,
    replacements: BTreeMap<OwnedEventId, Vec<Replacement>>,
    spool: Option<File>,
}

struct Replacement {
    identity: EditIdentity,
    offset: u64,
    size: usize,
    attachment: bool,
    attachment_name: Option<String>,
}

impl RoomRelations {
    fn collect(&mut self, event: Event, scratch: &Path) -> Result<()> {
        if !event.is_message() {
            return Ok(());
        }
        if let Some(root) = event.thread_root() {
            self.roots.insert(root);
        }
        if event.status != EventStatus::Redacted
            && event.thread_count.is_some_and(|count| count > 0)
        {
            self.roots.insert(event.event_id.clone());
        }
        ensure!(
            self.originals
                .insert(event.event_id.clone(), event.edit_identity())
                .is_none(),
            "duplicate message event in published room"
        );
        if let Some((target, replacement)) = event.replacement() {
            if self.spool.is_none() {
                self.spool = Some(tempfile::tempfile_in(scratch)?);
            }
            let spool = self.spool.as_mut().unwrap();
            let content = replacement;
            let text = sanitize(content.body());
            let attachment = content.attachment();
            let attachment_name = content.attachment_name().map(str::to_owned);
            let offset = spool.stream_position()?;
            spool.write_all(text.as_bytes())?;
            self.replacements
                .entry(target)
                .or_default()
                .push(Replacement {
                    identity: event.edit_identity(),
                    attachment,
                    attachment_name,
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
        if let Some(original) = relations.originals.get(&target) {
            for candidate in candidates {
                let decision = original.select_replacement(
                    &candidate.identity,
                    latest.get(&target).map(|edit: &Replacement| &edit.identity),
                );
                if decision != ReplacementDecision::Ineligible {
                    applied.insert(candidate.identity.id.clone());
                    if decision == ReplacementDecision::Latest {
                        latest.insert(target.clone(), candidate);
                    }
                }
            }
        }
    }

    archive.visit_events(&room.room.id, |event| {
        check()?;
        if !event.is_message() || applied.contains(&event.event_id) {
            return Ok(());
        }
        let mut text = String::new();
        let thread = event.thread_root().or_else(|| {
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
            let content = event.message_content().unwrap();
            reply_to = event.explicit_reply_to();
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
                text = sanitize(content.body());
                attachment = content.attachment();
                if attachment {
                    attachment_name = content.attachment_name().map(str::to_owned);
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
