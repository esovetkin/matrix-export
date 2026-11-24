use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use anyhow::{Context, Result};
use matrix_sdk::{
    Client, DynStateStore, Error as SdkError, HttpError, RoomState, StateStoreExt,
    config::{SyncSettings, SyncToken},
    deserialized_responses::{SyncOrStrippedState, TimelineEvent},
    room::{Messages, MessagesOptions, Room},
    ruma::{
        OwnedEventId, OwnedRoomId, OwnedServerName, OwnedUserId, RoomId,
        api::client::{error::ErrorKind, filter::FilterDefinition},
        events::{room::member::RoomMemberEventContent, space::child::SpaceChildEventContent},
        presence::PresenceState,
        uint,
    },
    store::{StateStoreDataKey, StateStoreDataValue},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Membership {
    Joined,
    Left,
    Invited,
    Knocked,
}

impl Membership {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Joined => "joined",
            Self::Left => "left",
            Self::Invited => "invited",
            Self::Knocked => "knocked",
        }
    }

    pub fn accessible(self) -> bool {
        matches!(self, Self::Joined | Self::Left)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RoomInfo {
    pub id: OwnedRoomId,
    pub name: Option<String>,
    pub membership: Membership,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub via: Vec<OwnedServerName>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub space_children: Vec<OwnedRoomId>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub member_names: BTreeMap<OwnedUserId, String>,
}

pub struct Inventory {
    pub rooms: Vec<RoomInfo>,
    pub next_batch: String,
    pub changes: Option<BTreeMap<OwnedRoomId, Vec<TimelineEvent>>>,
}

fn room_name(room: &Room) -> Option<String> {
    room.cached_display_name()
        .map(|name| name.to_string())
        .or_else(|| room.name())
        .or_else(|| room.canonical_alias().map(|alias| alias.to_string()))
}

pub async fn inventory(client: &Client, since: Option<&str>) -> Result<Inventory, SdkError> {
    let cached_token = client
        .state_store()
        .get_kv_data(StateStoreDataKey::SyncToken)
        .await?;
    let mut filter = FilterDefinition::default();
    filter.room.include_leave = true;
    filter.room.timeline.limit = Some(if since.is_some() { uint!(20) } else { uint!(1) });
    filter.room.ephemeral.types = Some(Vec::new());
    let sync = client
        .sync_once(
            SyncSettings::new()
                .token(since.map_or(SyncToken::NoToken, |token| {
                    SyncToken::Specific(token.to_owned())
                }))
                .filter(filter.into())
                .set_presence(PresenceState::Offline)
                .timeout(Duration::ZERO),
        )
        .await?;
    let updates = sync.rooms;
    let duplicate = matches!(cached_token, Some(StateStoreDataValue::SyncToken(token)) if token == sync.next_batch);
    let mut rooms = Vec::new();
    let mut changes = since
        .filter(|since| !duplicate || *since == sync.next_batch)
        .map(|_| BTreeMap::new());
    if duplicate && changes.is_none() {
        for room in client.rooms() {
            let membership = match room.state() {
                RoomState::Joined => Membership::Joined,
                RoomState::Left | RoomState::Banned => Membership::Left,
                RoomState::Invited => Membership::Invited,
                RoomState::Knocked => Membership::Knocked,
            };
            rooms.push(RoomInfo {
                id: room.room_id().to_owned(),
                name: room_name(&room),
                membership,
                via: Vec::new(),
                space_children: Vec::new(),
                member_names: BTreeMap::new(),
            });
        }
    } else {
        let add = |rooms: &mut Vec<RoomInfo>, id: OwnedRoomId, membership| {
            let name = client.get_room(&id).as_ref().and_then(room_name);
            rooms.push(RoomInfo {
                id,
                name,
                membership,
                via: Vec::new(),
                space_children: Vec::new(),
                member_names: BTreeMap::new(),
            });
        };
        for (id, update) in updates.joined {
            if let Some(changes) = &mut changes
                && (update.timeline.limited || !update.timeline.events.is_empty())
            {
                changes.insert(id.clone(), update.timeline.events);
            }
            add(&mut rooms, id, Membership::Joined);
        }
        for (id, update) in updates.left {
            if let Some(changes) = &mut changes
                && (update.timeline.limited || !update.timeline.events.is_empty())
            {
                changes.insert(id.clone(), update.timeline.events);
            }
            add(&mut rooms, id, Membership::Left);
        }
        for id in updates.invited.into_keys() {
            add(&mut rooms, id, Membership::Invited);
        }
        for id in updates.knocked.into_keys() {
            add(&mut rooms, id, Membership::Knocked);
        }
    }

    for info in &mut rooms {
        if info.membership.accessible()
            && let Some(room) = client.get_room(&info.id)
        {
            info.via = room.route().await.unwrap_or_default();
        }
    }
    Ok(Inventory {
        rooms,
        next_batch: sync.next_batch,
        changes,
    })
}

pub async fn update_space_children(
    client: &Client,
    rooms: &mut BTreeMap<OwnedRoomId, RoomInfo>,
    omitted: &BTreeSet<OwnedRoomId>,
) {
    for space in client.rooms().into_iter().filter(|room| room.is_space()) {
        if omitted.contains(space.room_id()) {
            continue;
        }
        let Some(info) = rooms.get_mut(space.room_id()) else {
            continue;
        };
        if !info.membership.accessible() {
            continue;
        }
        if let Ok(events) = space
            .get_state_events_static::<SpaceChildEventContent>()
            .await
        {
            let mut children = events
                .into_iter()
                .filter_map(|raw| {
                    let SyncOrStrippedState::Sync(event) = raw.deserialize().ok()? else {
                        return None;
                    };
                    let event = event.as_original()?;
                    (!event.content.via.is_empty()).then(|| event.state_key.clone())
                })
                .collect::<Vec<_>>();
            children.sort_unstable();
            children.dedup();
            info.space_children = children;
        }
    }
}

pub async fn update_member_names(
    store: &DynStateStore,
    room: &RoomId,
    names: &mut BTreeMap<OwnedUserId, String>,
) {
    if let Ok(events) = store
        .get_state_events_static::<RoomMemberEventContent>(room)
        .await
    {
        for raw in events {
            let Ok(SyncOrStrippedState::Sync(event)) = raw.deserialize() else {
                continue;
            };
            let name = event
                .as_original()
                .and_then(|event| event.content.displayname.as_ref())
                .filter(|name| !name.trim().is_empty());
            if let Some(name) = name {
                names.insert(event.state_key().to_owned(), name.clone());
            } else {
                names.remove(event.state_key());
            }
        }
    }
}

pub async fn messages(room: &Room, cursor: Option<&str>, limit: u32) -> Result<Messages, SdkError> {
    let mut options = MessagesOptions::backward().from(cursor);
    options.limit = limit.into();
    room.messages(options).await
}

pub fn status(error: &SdkError) -> Option<u16> {
    error
        .as_client_api_error()
        .map(|error| error.status_code.as_u16())
}

pub fn unknown_token(error: &SdkError) -> bool {
    matches!(
        error.client_api_error_kind(),
        Some(ErrorKind::UnknownToken { .. } | ErrorKind::MissingToken)
    ) || matches!(error, SdkError::Http(inner) if matches!(inner.as_ref(), HttpError::RefreshToken(_)))
        || status(error) == Some(401)
}

pub fn retry_delay(error: &SdkError, attempt: u32) -> Option<Duration> {
    use matrix_sdk::ruma::api::client::error::RetryAfter;

    let jitter = Duration::from_millis(rand::random_range(0..250));
    let default = Duration::from_secs(1 << attempt) + jitter;
    match error.client_api_error_kind() {
        Some(ErrorKind::LimitExceeded {
            retry_after: Some(RetryAfter::Delay(delay)),
        }) => Some(*delay),
        Some(ErrorKind::LimitExceeded {
            retry_after: Some(RetryAfter::DateTime(at)),
        }) => Some(
            at.duration_since(std::time::SystemTime::now())
                .unwrap_or_default(),
        ),
        _ if matches!(status(error), Some(429 | 500..=599)) => Some(default),
        _ if matches!(error, SdkError::Http(http) if matches!(http.as_ref(), HttpError::Reqwest(inner) if inner.is_connect() || inner.is_timeout() || inner.is_body() || inner.is_request())) => {
            Some(default)
        }
        _ => None,
    }
}

pub fn safe_error(error: &SdkError) -> String {
    if let Some(code) = status(error) {
        if let Some(kind) = error.client_api_error_kind() {
            return format!("Matrix HTTP {code} ({})", kind.errcode());
        }
        return format!("Matrix HTTP {code}");
    }
    if unknown_token(error) {
        return "Matrix session expired".into();
    }
    if matches!(error, SdkError::Http(inner) if matches!(inner.as_ref(), HttpError::Reqwest(_))) {
        return "Matrix connection failed".into();
    }
    "Matrix request or response processing failed".into()
}

pub async fn retry<T, F, Fut>(mut request: F) -> Result<T, SdkError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, SdkError>>,
{
    for attempt in 0..3 {
        match request().await {
            Ok(data) => return Ok(data),
            Err(error) => match retry_delay(&error, attempt) {
                Some(delay) if delay <= Duration::from_secs(120) => tokio::time::sleep(delay).await,
                _ => return Err(error),
            },
        }
    }
    request().await
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EventStatus {
    Readable = 1,
    Undecryptable = 0,
    Redacted = 2,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Event {
    pub room_id: OwnedRoomId,
    pub event_id: OwnedEventId,
    pub sender: String,
    #[serde(rename = "type")]
    pub event_type: String,
    pub origin_server_ts: i64,
    pub status: EventStatus,
    pub raw: Value,
}

impl Event {
    pub(crate) fn replacement(&self) -> Option<(OwnedEventId, &Value)> {
        if self.status != EventStatus::Readable
            || self
                .raw
                .pointer("/content/m.relates_to/rel_type")?
                .as_str()?
                != "m.replace"
        {
            return None;
        }
        let target = OwnedEventId::try_from(
            self.raw
                .pointer("/content/m.relates_to/event_id")?
                .as_str()?,
        )
        .ok()?;
        let content = &self.raw["content"]["m.new_content"];
        (target != self.event_id && content["msgtype"].is_string() && content["body"].is_string())
            .then_some((target, content))
    }

    pub fn from_timeline(room_id: &OwnedRoomId, event: &TimelineEvent) -> Result<Option<Self>> {
        Self::from_raw(room_id, serde_json::from_str(event.raw().json().get())?)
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
        Ok(Some(Self {
            room_id: room_id.clone(),
            event_id: OwnedEventId::try_from(field("event_id")?).context("invalid event ID")?,
            sender: field("sender")?.to_owned(),
            event_type,
            origin_server_ts: raw["origin_server_ts"]
                .as_i64()
                .context("timeline event missing numeric timestamp")?,
            status,
            raw,
        }))
    }

    pub fn redacts(&self) -> Option<&str> {
        if self.event_type != "m.room.redaction" || self.status != EventStatus::Readable {
            return None;
        }
        self.raw
            .pointer("/content/redacts")
            .and_then(Value::as_str)
            .or_else(|| self.raw.get("redacts").and_then(Value::as_str))
    }
}
