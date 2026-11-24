use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Write},
    path::Path,
};

use anyhow::{Context, Result, bail, ensure};
use matrix_sdk::ruma::{EventId, OwnedEventId, OwnedRoomId, RoomId, UserId};
use serde::Serialize;
use unicode_segmentation::UnicodeSegmentation;

use crate::search::{Message, Page, Reader, Room, sanitize};

type RoomLabels = BTreeMap<OwnedRoomId, String>;
type RoomsById<'a> = BTreeMap<&'a RoomId, &'a Room>;
type ThreadKey = (OwnedRoomId, OwnedEventId);
const FIRST_BATCH: usize = 24;

#[derive(Serialize)]
struct Row {
    room_id: OwnedRoomId,
    event_id: OwnedEventId,
    when: i64,
    from: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    display_name: Option<String>,
    room: String,
    thread: String,
    reply: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    thread_info: Option<ThreadPosition>,
}

#[derive(Serialize)]
struct ThreadPosition {
    root: OwnedEventId,
    position: u64,
    total: u64,
}

#[derive(Serialize)]
struct Detail {
    when: Option<i64>,
    from: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    display_name: Option<String>,
    room: String,
    url: String,
    body: String,
}

pub fn search(
    root: &Path,
    account: Option<&str>,
    query: &str,
    threads: bool,
    stream: bool,
) -> Result<()> {
    let query = query.trim();
    if !stream {
        return write_json(&with_reader(root, account, |reader| {
            collect_rows(reader, query, threads)
        })?);
    }

    let reader = Reader::open(root, account)?;
    let mut output = io::BufWriter::new(io::stdout().lock());
    let mut batch = Vec::new();
    let mut limit = FIRST_BATCH;
    visit_rows(&reader, query, threads, |row| {
        batch.push(row);
        if batch.len() == limit {
            if limit == FIRST_BATCH {
                ensure_current_reader(root, account, &reader)?;
            }
            write_json_line(&mut output, &batch)?;
            batch.clear();
            limit = 128;
        }
        Ok(())
    })?;
    ensure_current_reader(root, account, &reader)?;
    if !batch.is_empty() {
        write_json_line(&mut output, &batch)?;
    }
    Ok(())
}

fn ensure_current_reader(root: &Path, account: Option<&str>, reader: &Reader) -> Result<()> {
    ensure!(
        Reader::open(root, account)?.revision == reader.revision,
        "search index changed while reading it; retry the command"
    );
    Ok(())
}

pub fn message(root: &Path, account: Option<&str>, room: &RoomId, event: &EventId) -> Result<()> {
    write_json(&with_reader(root, account, |reader| {
        message_detail(reader, room, event)
    })?)
}

fn message_detail(reader: &Reader, room: &RoomId, event: &EventId) -> Result<Detail> {
    let rooms = reader.rooms()?;
    let info = rooms
        .iter()
        .find(|entry| entry.info.id == room)
        .context("room is unavailable in the local index")?;
    let labels = room_labels(&rooms);
    let message = reader.message(room, event)?;
    let display_name = message
        .as_ref()
        .and_then(|message| sender_display_name(info, &message.sender));
    Ok(Detail {
        when: message.as_ref().map(|message| message.timestamp),
        from: message.as_ref().map(|message| single_line(&message.sender)),
        display_name,
        room: labels
            .get(room)
            .cloned()
            .unwrap_or_else(|| room.to_string()),
        url: info.permalink(event),
        body: message.as_ref().map_or_else(
            || "The message is unavailable in the local archive.".into(),
            |message| message.description().to_owned(),
        ),
    })
}

fn sender_display_name(room: &Room, sender: &str) -> Option<String> {
    let sender = <&UserId>::try_from(sender).ok()?;
    let name = single_line(room.info.member_names.get(sender)?);
    (!name.is_empty()).then_some(name)
}

fn write_json(data: &impl Serialize) -> Result<()> {
    write_json_line(&mut io::BufWriter::new(io::stdout().lock()), data)
}

fn write_json_line(out: &mut impl Write, data: &impl Serialize) -> Result<()> {
    serde_json::to_writer(&mut *out, data)?;
    out.write_all(b"\n")?;
    out.flush()?;
    Ok(())
}

fn with_reader<T>(
    root: &Path,
    account: Option<&str>,
    read: impl Fn(&Reader) -> Result<T>,
) -> Result<T> {
    for _ in 0..3 {
        let reader = Reader::open(root, account)?;
        match read(&reader) {
            Err(error) if Reader::is_modified(&error) => continue,
            result => {
                if Reader::open(root, account)?.revision == reader.revision {
                    return result;
                }
            }
        }
    }
    bail!("search index changed while reading it; retry the command")
}

struct Summary {
    when: i64,
    from: String,
    preview: String,
}

impl Summary {
    fn missing_root(when: i64) -> Self {
        Self {
            when,
            from: String::new(),
            preview: "[Thread root unavailable]".into(),
        }
    }

    fn row(
        self,
        labels: &RoomLabels,
        rooms: &RoomsById<'_>,
        room_id: OwnedRoomId,
        event_id: OwnedEventId,
        reply: bool,
        thread_info: Option<ThreadPosition>,
    ) -> Row {
        Row {
            room: labels
                .get(&room_id)
                .cloned()
                .unwrap_or_else(|| room_id.to_string()),
            display_name: rooms
                .get(&*room_id)
                .and_then(|room| sender_display_name(room, &self.from)),
            room_id,
            event_id,
            when: self.when,
            from: single_line(&self.from),
            thread: self.preview,
            reply,
            thread_info,
        }
    }
}

impl From<Message> for Summary {
    fn from(message: Message) -> Self {
        let preview = single_line(message.description());
        let mut parts = preview.graphemes(true);
        let mut short = parts.by_ref().take(180).collect::<String>();
        if parts.next().is_some() {
            short.push('…');
        }
        Self {
            when: message.timestamp,
            from: message.sender,
            preview: short,
        }
    }
}

fn single_line(text: &str) -> String {
    sanitize(text)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn thread_key(message: &Message) -> ThreadKey {
    let root = message.thread.as_ref().unwrap_or(&message.event_id);
    (message.room_id.clone(), root.clone())
}

fn collect_rows(reader: &Reader, query: &str, threads: bool) -> Result<Vec<Row>> {
    let mut rows = Vec::new();
    visit_rows(reader, query, threads, |row| {
        rows.push(row);
        Ok(())
    })?;
    Ok(rows)
}

fn visit_rows(
    reader: &Reader,
    query: &str,
    threads: bool,
    mut emit: impl FnMut(Row) -> Result<()>,
) -> Result<()> {
    let mut matched = BTreeMap::new();
    if !query.is_empty() {
        reader.visit_newest(query, |message| {
            matched
                .entry(thread_key(&message))
                .or_insert(message.timestamp);
            Ok(())
        })?;
        if matched.is_empty() {
            return Ok(());
        }
    }

    let rooms = reader.rooms()?;
    let labels = room_labels(&rooms);
    let rooms: RoomsById<'_> = rooms.iter().map(|room| (&*room.info.id, room)).collect();
    if !threads && !query.is_empty() && matched.len() <= FIRST_BATCH {
        let mut rows = Vec::with_capacity(matched.len());
        for ((room, root), when) in matched {
            let summary = reader
                .message(&room, &root)?
                .map(Summary::from)
                .unwrap_or_else(|| Summary::missing_root(when));
            rows.push(summary.row(&labels, &rooms, room, root, false, None));
        }
        rows.sort_unstable_by(|left, right| {
            (right.when, &right.event_id, &right.room_id).cmp(&(
                left.when,
                &left.event_id,
                &left.room_id,
            ))
        });
        return rows.into_iter().try_for_each(emit);
    }
    let mut seen = BTreeSet::new();
    let mut batch = BTreeMap::new();
    let mut when = None;
    let mut flush = |when, batch: BTreeMap<ThreadKey, Option<Message>>| -> Result<()> {
        for ((room, root), lead) in batch.into_iter().rev() {
            let has_replies = threads
                && lead
                    .as_ref()
                    .is_some_and(|message| message.thread.is_some());
            let root_message = match lead {
                Some(message) if message.event_id != root => reader.message(&room, &root)?,
                root_message => root_message,
            };
            let total = if has_replies {
                reader.thread_size(&room, &root)? + u64::from(root_message.is_none())
            } else {
                1
            };
            let position = |position| ThreadPosition {
                root: root.clone(),
                position,
                total,
            };
            let summary = root_message
                .map(Summary::from)
                .unwrap_or_else(|| Summary::missing_root(when));
            emit(summary.row(
                &labels,
                &rooms,
                room.clone(),
                root.clone(),
                false,
                (total > 1).then(|| position(1)),
            ))?;
            if total > 1 {
                let mut number = 2;
                let mut page = reader.timeline(&room, Some(&root), Page::First)?;
                loop {
                    let next = if page.1 {
                        Some(reader.timeline(
                            &room,
                            Some(&root),
                            Page::After(page.0.last().unwrap()),
                        )?)
                    } else {
                        None
                    };
                    for reply in page.0 {
                        let event = reply.event_id.clone();
                        emit(Summary::from(reply).row(
                            &labels,
                            &rooms,
                            room.clone(),
                            event,
                            true,
                            Some(position(number)),
                        ))?;
                        number += 1;
                    }
                    match next {
                        Some(next) => page = next,
                        None => break,
                    }
                }
            }
        }
        Ok(())
    };

    reader.visit_newest("", |message| {
        if when != Some(message.timestamp)
            && let Some(previous) = when.replace(message.timestamp)
        {
            flush(previous, std::mem::take(&mut batch))?;
        }
        let key = thread_key(&message);
        let latest_match = matched.get(&key);
        if !query.is_empty() && latest_match.is_none() {
            return Ok(());
        }
        if threads {
            if seen.insert(key.clone()) {
                batch.insert(key, Some(message));
            }
        } else if message.event_id == key.1 {
            seen.insert(key.clone());
            batch.insert(key, Some(message));
        } else if latest_match.is_none_or(|latest| *latest == message.timestamp)
            && seen.insert(key.clone())
            && reader.message(&key.0, &key.1)?.is_none()
        {
            batch.insert(key, None);
        }
        Ok(())
    })?;

    if let Some(when) = when {
        flush(when, batch)?;
    }
    Ok(())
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

#[cfg(test)]
mod tests {
    use matrix_sdk::{
        MemoryStore,
        ruma::{event_id, serde::Raw},
        store::{StateChanges, StateStore},
    };
    use serde_json::json;

    use super::*;
    use crate::{
        archive::Archive,
        matrix::{Event, Membership, RoomInfo, update_member_names},
        search::{advance_to, ensure_current},
    };

    #[tokio::test]
    async fn search_orders_collapsed_roots_and_expanded_threads() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let account = "@alice:example.test";
        let mut archive = Archive::open(&root, account, "https://example.test/").unwrap();
        let room: OwnedRoomId = "!room:example.test".try_into().unwrap();
        let run = archive
            .start(
                &[
                    RoomInfo {
                        id: "!space:example.test".try_into().unwrap(),
                        name: Some("Projects".into()),
                        membership: Membership::Joined,
                        via: Vec::new(),
                        space_children: vec![room.clone()],
                        member_names: BTreeMap::new(),
                    },
                    RoomInfo {
                        id: room.clone(),
                        name: Some("Release".into()),
                        membership: Membership::Joined,
                        via: Vec::new(),
                        space_children: Vec::new(),
                        member_names: BTreeMap::new(),
                    },
                ],
                false,
                false,
                None,
            )
            .unwrap();
        let event = |id: &str, when: i64, text: &str, thread: Option<&str>| {
            let mut content = json!({"msgtype": "m.text", "body": text});
            if let Some(thread) = thread {
                content["m.relates_to"] = json!({"rel_type":"m.thread", "event_id":thread});
            }
            Event::from_raw(
                &room,
                json!({"type": "m.room.message", "event_id":id,
                "origin_server_ts":when, "sender":account, "content":content}),
            )
            .unwrap()
            .unwrap()
        };
        let mut events = (1..=520)
            .map(|n| event(&format!("$message{n:03}"), n, "Regular note", None))
            .collect::<Vec<_>>();
        events.extend([
            event("$root", 0, "Original thread", None),
            event("$reply1", 521, "needle once", Some("$root")),
            event("$reply2", 522, "other reply", Some("$root")),
            event("$orphan", 523, "otherwise unique", Some("$missing")),
        ]);
        archive.commit_page(&run, &room, &events, None).unwrap();
        archive.publish(&run, None).unwrap();
        ensure_current(
            &archive,
            &archive.published_snapshot().unwrap().unwrap(),
            None,
        )
        .unwrap();

        let reader = Reader::open(&root, None).unwrap();
        let all = collect_rows(&reader, "", false).unwrap();
        assert_eq!(all.len(), 522);
        assert_eq!(all[0].event_id, "$missing");
        assert_eq!(all[1].event_id, "$message520");
        assert_eq!(all.last().unwrap().event_id, "$root");
        assert!(all.windows(2).all(|pair| pair[0].when > pair[1].when));
        assert!(all.iter().all(|row| row.room == "Projects/Release"));
        assert!(all.iter().all(|row| row.thread_info.is_none()));
        let hits = collect_rows(&reader, "needle", false).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].event_id, "$root");
        assert_eq!(hits[0].thread, "Original thread");
        assert_eq!(hits[0].when, 0);

        let expanded = collect_rows(&reader, "", true).unwrap();
        assert_eq!(expanded.len(), 525);
        let first = expanded
            .iter()
            .take(6)
            .map(|row| (row.event_id.as_str(), row.reply))
            .collect::<Vec<_>>();
        assert_eq!(
            first,
            [
                ("$missing", false),
                ("$orphan", true),
                ("$root", false),
                ("$reply1", true),
                ("$reply2", true),
                ("$message520", false),
            ]
        );
        assert_eq!(
            expanded
                .iter()
                .take(6)
                .map(|row| row.thread_info.as_ref().map(|info| (
                    info.root.as_str(),
                    info.position,
                    info.total,
                )))
                .collect::<Vec<_>>(),
            [
                Some(("$missing", 1, 2)),
                Some(("$missing", 2, 2)),
                Some(("$root", 1, 3)),
                Some(("$root", 2, 3)),
                Some(("$root", 3, 3)),
                None,
            ]
        );
        let expanded_hits = collect_rows(&reader, "needle", true).unwrap();
        assert_eq!(
            expanded_hits
                .iter()
                .map(|row| row.event_id.as_str())
                .collect::<Vec<_>>(),
            ["$root", "$reply1", "$reply2"]
        );
        assert!(
            collect_rows(&reader, "no-such-word", true)
                .unwrap()
                .is_empty()
        );

        let event = event_id!("$root");
        let detail = message_detail(&reader, &room, event).unwrap();
        assert_eq!(detail.from.as_deref(), Some(account));
        assert_eq!(detail.display_name, None);
        drop(reader);

        let store = MemoryStore::new();
        for (display_name, expected) in [
            (Some(" Alice\nExample "), Some("Alice Example")),
            (None, None),
        ] {
            let raw = Raw::from_json_string(
                json!({
                    "type": "m.room.member", "state_key": account, "sender": account,
                    "event_id": "$member", "origin_server_ts": 524,
                    "content": {"membership": "join", "displayname": display_name}
                })
                .to_string(),
            )
            .unwrap();
            let mut state = StateChanges::default();
            state.add_state_event(&room, raw.deserialize().unwrap(), raw);
            store.save_changes(&state).await.unwrap();

            let previous = archive.published_snapshot().unwrap().unwrap();
            let (_, rooms) = archive.published_inventory().unwrap();
            let run = archive.start(&rooms, false, false, None).unwrap();
            let mut info = rooms.into_iter().find(|info| info.id == room).unwrap();
            update_member_names(&store, &room, &mut info.member_names).await;
            archive.update_room_info(&run, &info).unwrap();
            archive.commit_page(&run, &room, &[], None).unwrap();
            archive.publish(&run, None).unwrap();
            let current = archive.published_snapshot().unwrap().unwrap();
            assert!(
                archive
                    .index_changes(&previous, &current)
                    .unwrap()
                    .is_empty()
            );
            advance_to(&archive, Some(&previous), &current, None).unwrap();

            let reader = Reader::open(&root, None).unwrap();
            let detail = message_detail(&reader, &room, event).unwrap();
            assert_eq!(detail.from.as_deref(), Some(account));
            assert_eq!(detail.display_name.as_deref(), expected);
            for (query, threaded) in [("", false), ("needle", false), ("needle", true)] {
                let rows = collect_rows(&reader, query, threaded).unwrap();
                assert!(!rows.is_empty());
                for row in rows {
                    if row.event_id == "$missing" {
                        assert!(row.from.is_empty());
                        assert_eq!(row.display_name, None);
                    } else {
                        assert_eq!(row.from, account);
                        assert_eq!(row.display_name.as_deref(), expected);
                    }
                }
            }
        }
    }
}
