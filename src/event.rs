use anyhow::{Context, Result};
use matrix_sdk::ruma::{OwnedEventId, OwnedRoomId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(i32)]
pub enum EventStatus {
    Readable = 1,
    Undecryptable = 0,
    Redacted = 2,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Event {
    pub room_id: OwnedRoomId,
    pub event_id: OwnedEventId,
    pub sender: String,
    #[serde(rename = "type")]
    pub event_type: String,
    pub origin_server_ts: i64,
    pub status: EventStatus,
    pub raw: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_count: Option<i64>,
}

impl Event {
    pub(crate) fn replacement(&self) -> Option<(OwnedEventId, MessageContent<'_>)> {
        if self.status != EventStatus::Readable
            || !matches!(self.event_type.as_str(), "m.room.message" | "m.sticker")
        {
            return None;
        }
        let target = self.relation_target("m.replace")?;
        let content = &self.raw["content"]["m.new_content"];
        ((self.event_type == "m.sticker" || content["msgtype"].is_string())
            && content["body"].is_string())
        .then(|| (target, MessageContent::new(self, content)))
    }

    pub fn from_raw(room_id: &OwnedRoomId, raw: Value) -> Result<Option<Self>> {
        if raw.get("state_key").is_some() {
            return Ok(None);
        }
        let field = |name| {
            raw.get(name)
                .and_then(Value::as_str)
                .with_context(|| format!("timeline event missing {name}"))
        };
        let event_type = field("type")?.to_owned();
        let status = if raw.pointer("/unsigned/redacted_because").is_some() {
            EventStatus::Redacted
        } else if event_type == "m.room.encrypted" {
            EventStatus::Undecryptable
        } else {
            EventStatus::Readable
        };
        Ok(Some(
            Self {
                room_id: room_id.clone(),
                event_id: OwnedEventId::try_from(field("event_id")?).context("invalid event ID")?,
                sender: field("sender")?.to_owned(),
                event_type,
                origin_server_ts: raw["origin_server_ts"]
                    .as_i64()
                    .context("timeline event missing numeric timestamp")?,
                status,
                raw,
                thread_count: None,
            }
            .normalized(),
        ))
    }

    pub fn redaction_target(&self) -> Option<&str> {
        if self.status == EventStatus::Redacted {
            return Some(self.event_id.as_str());
        }
        if self.event_type != "m.room.redaction" || self.status != EventStatus::Readable {
            return None;
        }
        self.raw
            .pointer("/content/redacts")
            .and_then(Value::as_str)
            .or_else(|| self.raw.get("redacts").and_then(Value::as_str))
    }
}

impl Event {
    pub fn normalized(mut self) -> Self {
        if let Some(unsigned) = self.raw.get_mut("unsigned").and_then(Value::as_object_mut) {
            if let Some(bundle) = unsigned.remove("m.relations") {
                self.thread_count = bundle
                    .pointer("/m.thread/count")
                    .and_then(Value::as_i64)
                    .filter(|count| *count >= 0);
            }
            if unsigned.is_empty() {
                self.raw.as_object_mut().unwrap().remove("unsigned");
            }
        }
        self.thread_count = self.thread_count.filter(|count| *count >= 0);
        if self.status == EventStatus::Redacted {
            self.redact();
        }
        self
    }

    pub fn redact(&mut self) {
        self.status = EventStatus::Redacted;
        self.raw["content"] = serde_json::json!({});
        self.thread_count = None;
    }

    fn relation_kind(&self) -> Option<&str> {
        self.raw.pointer("/content/m.relates_to/rel_type")?.as_str()
    }

    fn relation_target(&self, kind: &str) -> Option<OwnedEventId> {
        if self.relation_kind()? != kind {
            return None;
        }
        let target: OwnedEventId = self
            .raw
            .pointer("/content/m.relates_to/event_id")?
            .as_str()?
            .try_into()
            .ok()?;
        (target != self.event_id).then_some(target)
    }

    pub fn thread_root(&self) -> Option<OwnedEventId> {
        if self.status == EventStatus::Redacted
            || (self.status == EventStatus::Undecryptable && self.event_type != "m.room.encrypted")
        {
            return None;
        }
        self.relation_target("m.thread")
    }

    pub fn explicit_reply_to(&self) -> Option<OwnedEventId> {
        let content = self.readable_content()?;
        let relation = content.get("m.relates_to")?;
        if relation["rel_type"].as_str() == Some("m.thread")
            && relation["is_falling_back"].as_bool() == Some(true)
        {
            return None;
        }
        relation
            .pointer("/m.in_reply_to/event_id")?
            .as_str()?
            .try_into()
            .ok()
    }

    fn readable_content(&self) -> Option<&Value> {
        (self.status == EventStatus::Readable).then(|| &self.raw["content"])
    }

    pub fn message_content(&self) -> Option<MessageContent<'_>> {
        self.readable_content()
            .map(|content| MessageContent::new(self, content))
    }

    pub fn is_message(&self) -> bool {
        matches!(self.event_type.as_str(), "m.room.message" | "m.sticker")
            || self.status == EventStatus::Undecryptable
            || (self.event_type == "m.room.encrypted" && self.status == EventStatus::Redacted)
    }

    pub fn edit_identity(&self) -> EditIdentity {
        EditIdentity {
            room: self.room_id.clone(),
            id: self.event_id.clone(),
            sender: self.sender.clone(),
            kind: self.event_type.clone(),
            timestamp: self.origin_server_ts,
            replacement_target: self.replacement().map(|(target, _)| target),
            replaceable: self.status == EventStatus::Readable
                && self.is_message()
                && self.relation_kind() != Some("m.replace"),
        }
    }
}

#[derive(Debug)]
pub struct EditIdentity {
    room: OwnedRoomId,
    pub id: OwnedEventId,
    sender: String,
    kind: String,
    timestamp: i64,
    replaceable: bool,
    replacement_target: Option<OwnedEventId>,
}

impl EditIdentity {
    pub fn accepts(&self, candidate: &Self) -> bool {
        self.replaceable
            && candidate.replacement_target.as_ref() == Some(&self.id)
            && self.id != candidate.id
            && self.room == candidate.room
            && self.sender == candidate.sender
            && self.kind == candidate.kind
    }

    pub fn select_replacement(
        &self,
        candidate: &Self,
        selected: Option<&Self>,
    ) -> ReplacementDecision {
        if !self.accepts(candidate) {
            ReplacementDecision::Ineligible
        } else if selected
            .is_none_or(|old| (candidate.timestamp, &candidate.id) > (old.timestamp, &old.id))
        {
            ReplacementDecision::Latest
        } else {
            ReplacementDecision::Older
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplacementDecision {
    Ineligible,
    Older,
    Latest,
}

pub struct MessageContent<'a> {
    kind: &'a str,
    pub raw: &'a Value,
}

impl<'a> MessageContent<'a> {
    fn new(event: &'a Event, raw: &'a Value) -> Self {
        Self {
            kind: &event.event_type,
            raw,
        }
    }

    pub fn attachment(&self) -> bool {
        self.kind == "m.sticker"
            || (self.kind == "m.room.message"
                && matches!(
                    self.raw["msgtype"].as_str(),
                    Some("m.image" | "m.audio" | "m.video" | "m.file")
                ))
    }

    pub fn attachment_name(&self) -> Option<&'a str> {
        self.attachment()
            .then(|| {
                self.raw
                    .get("filename")
                    .or_else(|| self.raw.get("body"))
                    .and_then(Value::as_str)
            })
            .flatten()
    }

    pub fn body(&self) -> &'a str {
        let text = self.raw["body"].as_str().unwrap_or_default();
        if self
            .raw
            .pointer("/m.relates_to/m.in_reply_to/event_id")
            .is_some()
            && text.starts_with("> <")
            && let Some((quoted, reply)) = text.split_once("\n\n")
            && quoted.lines().all(|line| line.starts_with("> "))
        {
            return reply;
        }
        text
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CountEvidence {
    Current,
    Historical { root_observed: bool },
}

pub struct ThreadGap {
    pub root: OwnedEventId,
    pub evidence: CountEvidence,
    pub known_replies: i64,
}

impl ThreadGap {
    pub fn can_reconcile_empty(&self) -> bool {
        self.evidence
            == (CountEvidence::Historical {
                root_observed: true,
            })
            && self.known_replies == 0
    }
}

#[derive(Default)]
pub struct ThreadBackfill {
    has_unresolved_event: bool,
}

impl ThreadBackfill {
    pub fn observe_page(&mut self, events: &[Event], received: usize) {
        self.has_unresolved_event |= events.len() != received
            || events
                .iter()
                .any(|event| event.status != EventStatus::Redacted);
    }

    pub fn confirms_empty(&self) -> bool {
        !self.has_unresolved_event
    }
}

pub fn records_equal(left: &[u8], right: &[u8]) -> serde_json::Result<bool> {
    if left == right {
        return Ok(true);
    }
    Ok(serde_json::from_slice::<Value>(left)? == serde_json::from_slice::<Value>(right)?)
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use matrix_sdk::ruma::room_id;
    use serde_json::json;

    pub fn observation(id: &str, status: EventStatus, count: Option<i64>, body: &str) -> Event {
        let mut raw = json!({
            "event_id":id,"sender":"@alice:example.test","origin_server_ts":1,
            "type": if status == EventStatus::Undecryptable {"m.room.encrypted"} else {"m.room.message"},
            "content":{"msgtype":"m.text","body":body}
        });
        if status == EventStatus::Redacted {
            raw["unsigned"]["redacted_because"] = json!({});
        }
        if let Some(count) = count {
            raw["unsigned"]["m.relations"]["m.thread"] =
                json!({"count":count,"latest_event":{"content":{"body":"discard"}}});
        }
        Event::from_raw(&room_id!("!domain:example.test").to_owned(), raw)
            .unwrap()
            .unwrap()
    }

    pub fn reference_merge(old: Event, latest: Event) -> Event {
        assert_eq!(old.room_id, latest.room_id);
        assert_eq!(old.event_id, latest.event_id);
        let count = latest.thread_count.or(old.thread_count);
        let mut result = if latest.status as i32 >= old.status as i32 {
            latest
        } else {
            old
        };
        result.thread_count = if result.status == EventStatus::Redacted {
            None
        } else {
            count
        };
        result
    }

    #[test]
    fn normalization_keeps_only_valid_count_and_no_bundled_content() {
        for (value, expected) in [
            (json!(0), Some(0)),
            (json!(2), Some(2)),
            (json!(-1), None),
            (json!(2.0), None),
            (json!(true), None),
            (json!(null), None),
            (json!(u64::MAX), None),
            (json!("2"), None),
        ] {
            let mut event = observation("$root", EventStatus::Readable, None, "root");
            event.raw["unsigned"] = json!({
                "transaction_id":"tx",
                "m.relations":{"m.thread":{"count":value,"latest_event":{"content":{"body":"discard"}}},
                    "m.replace":{"content":{"body":"discard too"}}}
            });
            let event = event.normalized();
            assert_eq!(event.thread_count, expected);
            assert_eq!(event.raw["unsigned"], json!({"transaction_id":"tx"}));
            assert_eq!(event.raw["content"]["body"], "root");
        }
    }

    #[test]
    fn relationships_and_readable_content_are_independent() {
        for (status, root, fallback, expected_thread, expected_reply) in [
            (EventStatus::Readable, "$root", false, true, true),
            (EventStatus::Readable, "$root", true, true, false),
            (EventStatus::Undecryptable, "$root", false, true, false),
            (EventStatus::Redacted, "$root", false, false, false),
            (EventStatus::Readable, "$event", false, false, true),
            (EventStatus::Readable, "invalid", false, false, true),
        ] {
            let mut event = observation("$event", status, None, "body");
            event.raw["content"]["m.relates_to"] = json!({
                "rel_type":"m.thread","event_id":root,"m.in_reply_to":{"event_id":"$reply"},
                "is_falling_back":fallback
            });
            let event = event.normalized();
            assert_eq!(event.thread_root().is_some(), expected_thread);
            assert_eq!(event.explicit_reply_to().is_some(), expected_reply);
            assert_eq!(
                event.message_content().is_some(),
                status == EventStatus::Readable
            );
        }
    }

    #[test]
    fn replacement_eligibility_and_order_are_shared() {
        let original = observation("$root", EventStatus::Readable, None, "old");
        let edit = |id: &str, sender: &str, target: &str, kind: &str, valid: bool| {
            let mut event = observation(id, EventStatus::Readable, None, "fallback");
            event.sender = sender.into();
            event.event_type = kind.into();
            event.raw["content"]["m.relates_to"] =
                json!({"rel_type":"m.replace","event_id":target});
            event.raw["content"]["m.new_content"] = if valid {
                json!({"msgtype":"m.file","body":"report","filename":"report.pdf"})
            } else {
                json!({"msgtype":"m.file"})
            };
            event
        };
        let identity = original.edit_identity();
        let first = edit("$a", &original.sender, "$root", "m.room.message", true);
        let second = edit("$z", &original.sender, "$root", "m.room.message", true);
        for (candidate, expected) in [
            (
                edit("$a", &original.sender, "$root", "m.room.message", true),
                true,
            ),
            (
                edit("$a", "@bob:example.test", "$root", "m.room.message", true),
                false,
            ),
            (
                edit("$a", &original.sender, "$other", "m.room.message", true),
                false,
            ),
            (
                edit("$a", &original.sender, "$root", "m.sticker", true),
                false,
            ),
            (
                edit("$a", &original.sender, "$root", "m.room.message", false),
                false,
            ),
            (
                edit("$root", &original.sender, "$root", "m.room.message", true),
                false,
            ),
        ] {
            assert_eq!(identity.accepts(&candidate.edit_identity()), expected);
        }
        assert_eq!(
            identity.select_replacement(&second.edit_identity(), Some(&first.edit_identity())),
            ReplacementDecision::Latest
        );
        assert_eq!(
            identity.select_replacement(&first.edit_identity(), Some(&second.edit_identity())),
            ReplacementDecision::Older
        );
        let mut later = first.clone();
        later.origin_server_ts = 2;
        assert_eq!(
            identity.select_replacement(&later.edit_identity(), Some(&second.edit_identity())),
            ReplacementDecision::Latest
        );
        for status in [EventStatus::Redacted, EventStatus::Undecryptable] {
            assert!(
                !observation("$root", status, None, "hidden")
                    .edit_identity()
                    .accepts(&first.edit_identity())
            );
        }
        assert!(
            !first.edit_identity().accepts(
                &edit("$z", &original.sender, "$a", "m.room.message", true).edit_identity()
            )
        );
        let content = second.replacement().unwrap().1;
        assert!(content.attachment());
        assert_eq!(content.attachment_name(), Some("report.pdf"));
        assert_eq!(content.body(), "report");
    }

    #[test]
    fn only_freshly_observed_historical_empty_threads_can_reconcile() {
        for (evidence, replies, expected) in [
            (CountEvidence::Current, 0, false),
            (
                CountEvidence::Historical {
                    root_observed: false,
                },
                0,
                false,
            ),
            (
                CountEvidence::Historical {
                    root_observed: true,
                },
                1,
                false,
            ),
            (
                CountEvidence::Historical {
                    root_observed: true,
                },
                0,
                true,
            ),
        ] {
            assert_eq!(
                ThreadGap {
                    root: "$root".try_into().unwrap(),
                    evidence,
                    known_replies: replies
                }
                .can_reconcile_empty(),
                expected
            );
        }
        let mut backfill = ThreadBackfill::default();
        backfill.observe_page(&[], 0);
        backfill.observe_page(
            &[observation(
                "$redacted",
                EventStatus::Redacted,
                None,
                "discard",
            )],
            1,
        );
        assert!(backfill.confirms_empty());
        backfill.observe_page(
            &[observation(
                "$encrypted",
                EventStatus::Undecryptable,
                None,
                "hidden",
            )],
            1,
        );
        assert!(!backfill.confirms_empty());
        let mut missing = ThreadBackfill::default();
        missing.observe_page(&[], 1);
        assert!(!missing.confirms_empty());
    }
}
