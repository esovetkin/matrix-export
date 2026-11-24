use std::collections::{BTreeMap, BTreeSet};

use matrix_sdk::ruma::OwnedRoomId;
use unicode_segmentation::UnicodeSegmentation;

use super::{
    Message, Room,
    project::{member_name, sanitize},
};

pub type RoomLabels = BTreeMap<OwnedRoomId, String>;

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

pub fn room_labels(rooms: &[Room]) -> RoomLabels {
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
