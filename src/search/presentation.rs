use std::{
    cell::OnceCell,
    collections::{BTreeMap, BTreeSet},
};

use matrix_sdk::ruma::{OwnedRoomId, RoomId};
use unicode_segmentation::UnicodeSegmentation;

use super::{
    Message, Room,
    project::{member_name, sanitize},
};

type RoomLabels = BTreeMap<OwnedRoomId, String>;

pub const MISSING_THREAD_ROOT: &str = "[Thread root unavailable]";

pub struct DisplayNames<'a> {
    pub room: &'a str,
    pub sender: Option<String>,
}

pub fn message_preview(message: &Message, max_bytes: usize) -> String {
    let text = single_line(message.description());
    let mut end = 0;
    for (index, grapheme) in text.graphemes(true).enumerate() {
        if index == 180 || end + grapheme.len() > max_bytes {
            let ellipsis = '…';
            while end + ellipsis.len_utf8() > max_bytes {
                end = text[..end]
                    .grapheme_indices(true)
                    .next_back()
                    .map_or(0, |(i, _)| i);
                if end == 0 {
                    break;
                }
            }
            let mut preview = text[..end].to_owned();
            if max_bytes >= ellipsis.len_utf8() {
                preview.push(ellipsis);
            }
            return preview;
        }
        end += grapheme.len();
    }
    text
}

pub fn sender_display_name(room: &Room, sender: &str) -> Option<String> {
    let name = single_line(member_name(room, sender)?);
    (!name.is_empty()).then_some(name)
}

pub fn single_line(text: &str) -> String {
    sanitize(text)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn room_labels(rooms: &[Room]) -> RoomLabels {
    let names = rooms
        .iter()
        .map(|room| {
            let label = single_line(room.label());
            let label = if label.is_empty() {
                room.info.id.to_string()
            } else {
                label
            };
            (&room.info.id, label)
        })
        .collect::<BTreeMap<_, _>>();
    let mut parents = BTreeMap::new();
    for space in rooms {
        let parent = &space.info.id;
        for child in &space.info.space_children {
            if child != parent && names.contains_key(child) {
                let selected = parents.entry(child).or_insert(parent);
                *selected = (*selected).min(parent);
            }
        }
    }
    names
        .keys()
        .map(|&room| {
            let mut path = vec![names[room].as_str()];
            let mut visited = BTreeSet::from([room]);
            let mut current = room;
            while let Some(&parent) = parents.get(current) {
                if !visited.insert(parent) {
                    break;
                }
                path.push(names[parent].as_str());
                current = parent;
            }
            path.reverse();
            (room.clone(), path.join("/"))
        })
        .collect()
}

pub struct RoomCatalog {
    rooms: Vec<Room>,
    by_id: BTreeMap<OwnedRoomId, usize>,
    labels: OnceCell<RoomLabels>,
}

impl RoomCatalog {
    pub(super) fn new(rooms: Vec<Room>) -> Self {
        let by_id = rooms
            .iter()
            .enumerate()
            .map(|(i, room)| (room.info.id.clone(), i))
            .collect();
        Self {
            rooms,
            by_id,
            labels: OnceCell::new(),
        }
    }

    pub fn rooms(&self) -> &[Room] {
        &self.rooms
    }

    pub fn get(&self, id: &RoomId) -> Option<&Room> {
        self.by_id.get(id).map(|&i| &self.rooms[i])
    }

    pub fn label_or_id<'a>(&'a self, id: &'a RoomId) -> &'a str {
        self.label(id).unwrap_or_else(|| id.as_str())
    }

    pub fn display_names<'a>(&'a self, id: &'a RoomId, sender: &str) -> DisplayNames<'a> {
        DisplayNames {
            room: self.label_or_id(id),
            sender: self
                .get(id)
                .and_then(|room| sender_display_name(room, sender)),
        }
    }

    pub fn label(&self, id: &RoomId) -> Option<&str> {
        self.labels
            .get_or_init(|| room_labels(&self.rooms))
            .get(id)
            .map(String::as_str)
    }
}
