use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Write},
    path::Path,
};

use anyhow::{Context, Result};
use matrix_sdk::ruma::{EventId, OwnedEventId, OwnedRoomId, RoomId};
use serde::Serialize;

use crate::search::{
    Message, ReadMode, Reader, Room, SearchQuery, consistent_read,
    presentation::{RoomCatalog, message_preview, sender_display_name, single_line},
    stream_read,
};

type ThreadKey = (OwnedRoomId, OwnedEventId);
const FIRST_BATCH: usize = 24;
const THREAD_LOOKUP_RATIO: u64 = 8;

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
    #[serde(flatten)]
    message: MessageDetail,
    room: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    in_reply_to: Option<MessageDetail>,
}

#[derive(Serialize)]
struct MessageDetail {
    when: Option<i64>,
    from: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    display_name: Option<String>,
    url: String,
    body: String,
}

#[derive(Serialize)]
struct RoomContext {
    older: Option<Row>,
    newer: Option<Row>,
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
        return write_json(&consistent_read(
            root,
            account,
            ReadMode::Latest,
            || Ok(()),
            |reader| collect_rows(reader, query, threads),
        )?);
    }

    let mut output = io::BufWriter::new(io::stdout().lock());
    stream_rows(root, account, query, threads, |batch| {
        write_json_line(&mut output, batch)
    })
}

fn stream_rows(
    root: &Path,
    account: Option<&str>,
    query: &str,
    threads: bool,
    emit: impl FnMut(&Vec<Row>) -> Result<()>,
) -> Result<()> {
    stream_read(
        root,
        account,
        |reader, emit| {
            let mut batch = Vec::new();
            let mut limit = FIRST_BATCH;
            visit_rows(reader, query, threads, |row| {
                batch.push(row);
                if batch.len() == limit {
                    emit(&batch)?;
                    batch.clear();
                    limit = 128;
                }
                Ok(())
            })?;
            Ok((!batch.is_empty()).then_some(batch))
        },
        emit,
    )
}

pub fn message(root: &Path, account: Option<&str>, room: &RoomId, event: &EventId) -> Result<()> {
    write_json(&consistent_read(
        root,
        account,
        ReadMode::Latest,
        || Ok(()),
        |reader| message_detail(reader, room, event),
    )?)
}

pub fn context(
    root: &Path,
    account: Option<&str>,
    room: &RoomId,
    older_from: &EventId,
    newer_from: &EventId,
) -> Result<()> {
    write_json(&consistent_read(
        root,
        account,
        ReadMode::Latest,
        || Ok(()),
        |reader| {
            let (older, newer) = reader.room_context(room, older_from, newer_from)?;
            let rooms = reader.room_catalog(|| Ok(()))?;
            let row = |message: Message| {
                let room = message.room_id.clone();
                let event = message.event_id.clone();
                Summary::from(message).row(rooms, room, event, false, None)
            };
            Ok(RoomContext {
                older: older.map(row),
                newer: newer.map(row),
            })
        },
    )?)
}

fn message_detail(reader: &Reader, room: &RoomId, event: &EventId) -> Result<Detail> {
    let rooms = reader.room_catalog(|| Ok(()))?;
    let info = rooms
        .get(room)
        .context("room is unavailable in the local index")?;
    let message = reader.message(room, event)?;
    let in_reply_to = message
        .as_ref()
        .and_then(|message| message.reply_to.as_deref())
        .filter(|target| *target != event)
        .map(|target| {
            reader
                .message(room, target)
                .map(|original| describe_message(info, target, original.as_ref()))
        })
        .transpose()?;
    Ok(Detail {
        message: describe_message(info, event, message.as_ref()),
        room: rooms
            .label(room)
            .map(str::to_owned)
            .unwrap_or_else(|| room.to_string()),
        in_reply_to,
    })
}

fn describe_message(room: &Room, event: &EventId, message: Option<&Message>) -> MessageDetail {
    MessageDetail {
        when: message.map(|message| message.timestamp),
        from: message.map(|message| single_line(&message.sender)),
        display_name: message.and_then(|message| sender_display_name(room, &message.sender)),
        url: room.permalink(event),
        body: message.map_or_else(
            || "The message is unavailable in the local archive.".into(),
            |message| message.description().to_owned(),
        ),
    }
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
        rooms: &RoomCatalog,
        room_id: OwnedRoomId,
        event_id: OwnedEventId,
        reply: bool,
        thread_info: Option<ThreadPosition>,
    ) -> Row {
        Row {
            room: rooms
                .label(&room_id)
                .map(str::to_owned)
                .unwrap_or_else(|| room_id.to_string()),
            display_name: rooms
                .get(&room_id)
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
        Self {
            preview: message_preview(&message, usize::MAX),
            when: message.timestamp,
            from: message.sender,
        }
    }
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
    text: &str,
    threads: bool,
    mut emit: impl FnMut(Row) -> Result<()>,
) -> Result<()> {
    let query = SearchQuery::parse(text)?;
    let collect_matches = !(text.is_empty() || threads && query.is_room_id_only());
    let mut matched = BTreeMap::new();
    if collect_matches {
        reader.visit_newest(&query, |message| {
            matched
                .entry(thread_key(&message))
                .or_insert((message.timestamp, message.thread.is_some()));
            Ok(())
        })?;
        if matched.is_empty() {
            return Ok(());
        }
    }

    let rooms = reader.room_catalog(|| Ok(()))?;
    if !threads && collect_matches && matched.len() <= FIRST_BATCH {
        let mut rows = Vec::with_capacity(matched.len());
        for ((room, root), (when, _)) in matched {
            let summary = reader
                .message(&room, &root)?
                .map(Summary::from)
                .unwrap_or_else(|| Summary::missing_root(when));
            rows.push(summary.row(rooms, room, root, false, None));
        }
        rows.sort_unstable_by(|left, right| {
            (right.when, &right.room_id, &right.event_id).cmp(&(
                left.when,
                &left.room_id,
                &left.event_id,
            ))
        });
        return rows.into_iter().try_for_each(emit);
    }
    let mut emit_thread =
        |when, (room, root): ThreadKey, root_message: Option<Message>, has_replies| -> Result<()> {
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
                rooms,
                room.clone(),
                root.clone(),
                false,
                (total > 1).then(|| position(1)),
            ))?;
            if total > 1 {
                let mut number = 2;
                let mut page = reader.timeline(&room, Some(&root), None)?;
                loop {
                    let next = if page.1 {
                        Some(reader.timeline(&room, Some(&root), page.0.last())?)
                    } else {
                        None
                    };
                    for reply in page.0 {
                        let event = reply.event_id.clone();
                        emit(Summary::from(reply).row(
                            rooms,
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
            Ok(())
        };

    if threads
        && collect_matches
        && matched.len() as u64 <= reader.message_count()? / THREAD_LOOKUP_RATIO
    {
        let mut ordered = Vec::with_capacity(matched.len());
        for ((room, root), (when, threaded)) in matched {
            let when = if threaded {
                reader.latest_thread_timestamp(&room, &root)?
            } else {
                when
            };
            ordered.push((when, (room, root), threaded));
        }
        ordered.sort_unstable_by(|left, right| right.cmp(left));
        for (when, (room, root), threaded) in ordered {
            let message = reader.message(&room, &root)?;
            emit_thread(when, (room, root), message, threaded)?;
        }
        return Ok(());
    }

    let mut seen = BTreeSet::new();
    let mut batch = BTreeMap::new();
    let mut when = None;
    let mut flush = |when, batch: BTreeMap<ThreadKey, Option<Message>>| -> Result<()> {
        for ((room, root), lead) in batch.into_iter().rev() {
            let threaded = threads
                && lead
                    .as_ref()
                    .is_some_and(|message| message.thread.is_some());
            let root_message = match lead {
                Some(message) if message.event_id != root => reader.message(&room, &root)?,
                root_message => root_message,
            };
            emit_thread(when, (room, root), root_message, threaded)?;
        }
        Ok(())
    };

    let all_messages = SearchQuery::parse("")?;
    let scan_query = if collect_matches {
        &all_messages
    } else {
        &query
    };
    reader.visit_newest(scan_query, |message| {
        if when != Some(message.timestamp)
            && let Some(previous) = when.replace(message.timestamp)
        {
            flush(previous, std::mem::take(&mut batch))?;
        }
        let key = thread_key(&message);
        let latest_match = matched.get(&key);
        if collect_matches && latest_match.is_none() {
            return Ok(());
        }
        if threads {
            if seen.insert(key.clone()) {
                batch.insert(key, Some(message));
            }
        } else if message.event_id == key.1 {
            seen.insert(key.clone());
            batch.insert(key, Some(message));
        } else if latest_match.is_none_or(|(latest, _)| *latest == message.timestamp)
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
        event::Event,
        matrix::{Membership, RoomInfo, update_member_names},
        search::{advance_to, ensure_current},
    };

    #[test]
    fn cli_latest_retries_and_stream_does_not_restart_after_output() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let account = "@alice:example.test";
        let mut archive = Archive::open(&root, account, "https://example.test/").unwrap();
        let info = RoomInfo {
            id: "!main:example.test".try_into().unwrap(),
            name: Some("Main".into()),
            membership: Membership::Joined,
            via: Vec::new(),
            space_children: Vec::new(),
            member_names: Default::default(),
        };
        let rooms = [info];
        let event = |i: i64| {
            Event::from_raw(&rooms[0].id, json!({
            "type": "m.room.message", "event_id": format!("$event{i}"), "origin_server_ts": i,
            "sender": account, "content": {"msgtype": "m.text", "body": "fixture message"}
        })).unwrap().unwrap()
        };
        let run = archive.start(&rooms, false, None).unwrap();
        archive
            .commit_page(
                &run,
                &rooms[0].id,
                &(0..160).map(event).collect::<Vec<_>>(),
                None,
            )
            .unwrap();
        let publication = archive.publish_fixture(&run).unwrap();
        let current = archive.published_snapshot().unwrap().unwrap();
        advance_to(&archive, &publication, &current, None).unwrap();
        drop(current);

        let mut calls = 0;
        let rows = consistent_read(
            &root,
            Some(account),
            ReadMode::Latest,
            || Ok(()),
            |reader| {
                calls += 1;
                let rows = collect_rows(reader, "room:Main", false)?;
                if calls == 1 {
                    let run = archive.start(&rooms, false, None)?;
                    archive.commit_page(&run, &rooms[0].id, &[event(160)], None)?;
                    let publication = archive.publish_fixture(&run)?;
                    let current = archive.published_snapshot()?.unwrap();
                    advance_to(&archive, &publication, &current, None)?;
                }
                Ok(rows)
            },
        )
        .unwrap();
        assert_eq!(calls, 2);
        assert_eq!(rows.len(), 161);
        assert_eq!(rows[0].event_id.as_str(), "$event160");
        drop(archive);

        let mut outputs = Vec::new();
        let error = stream_rows(&root, Some(account), "room:Main", false, |batch| {
            outputs.extend(batch.iter().map(|row| row.event_id.clone()));
            if outputs.len() == FIRST_BATCH {
                crate::search::rebuild_local(&root, Some(account))?;
            }
            Ok(())
        })
        .unwrap_err();
        assert!(matches!(
            error.downcast_ref::<crate::search::ReadFailure>(),
            Some(crate::search::ReadFailure::Changed)
        ));
        assert_eq!(outputs.len(), FIRST_BATCH + 128);
        assert!(
            outputs
                .iter()
                .eq(rows.iter().take(outputs.len()).map(|row| &row.event_id))
        );
    }

    #[test]
    fn collapsed_search_tie_order_is_consistent_across_query_sizes() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let account = "@alice:example.test";
        let mut archive = Archive::open(&root, account, "https://example.test/").unwrap();
        let rooms: [RoomInfo; 2] = ["!main:example.test", "!zzz:example.test"].map(|id| RoomInfo {
            id: id.try_into().unwrap(),
            name: None,
            membership: Membership::Joined,
            via: Vec::new(),
            space_children: Vec::new(),
            member_names: Default::default(),
        });
        let run = archive.start(&rooms, false, None).unwrap();
        let event = |room: &OwnedRoomId, id: &str, when, body: &str| {
            Event::from_raw(
                room,
                json!({
                    "type": "m.room.message", "event_id": id, "origin_server_ts": when,
                    "sender": account, "content": {"msgtype": "m.text", "body": body}
                }),
            )
            .unwrap()
            .unwrap()
        };
        let main = &rooms[0].id;
        let other = &rooms[1].id;
        let mut events = vec![event(main, "$z", 1, "tie pair")];
        for i in 0..FIRST_BATCH - 1 {
            let id = format!("$newer{i}");
            let body = if i == 0 { "tie" } else { "tie bounded" };
            events.push(event(main, &id, i as i64 + 2, body));
        }
        archive.commit_page(&run, main, &events, None).unwrap();
        archive
            .commit_page(&run, other, &[event(other, "$a", 1, "tie pair")], None)
            .unwrap();
        archive.publish_fixture(&run).unwrap();
        let snapshot = archive.published_snapshot().unwrap().unwrap();
        ensure_current(&archive, &snapshot, &snapshot.rooms().unwrap(), None).unwrap();
        let reader = Reader::open(&root, None).unwrap();

        for (query, count) in [
            ("", FIRST_BATCH + 1),
            ("tie", FIRST_BATCH + 1),
            ("pair", 2),
            ("pair OR bounded", FIRST_BATCH),
        ] {
            let rows = collect_rows(&reader, query, false).unwrap();
            assert_eq!(rows.len(), count, "{query}");
            assert_eq!(rows[count - 2].event_id, "$a", "{query}");
            assert_eq!(rows[count - 1].event_id, "$z", "{query}");
        }

        let focused = collect_rows(&reader, r#"room:"!main:example.test""#, true).unwrap();
        let all = collect_rows(&reader, "", true).unwrap();
        let expected: Vec<_> = all.iter().filter(|row| &row.room_id == main).collect();
        assert_eq!(
            serde_json::to_value(&focused).unwrap(),
            serde_json::to_value(&expected).unwrap()
        );
    }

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
        let mut events = (1..520)
            .map(|n| event(&format!("$message{n:03}"), n, "Regular note", None))
            .collect::<Vec<_>>();
        events.extend([
            event("$message520", 522, "Regular note targetword", None),
            event("$root", 0, "Original thread", None),
            event("$reply1", 521, "needle once targetword", Some("$root")),
            event("$reply2", 522, "other reply", Some("$root")),
            event(
                "$orphan",
                523,
                "otherwise unique targetword",
                Some("$missing"),
            ),
        ]);
        archive.commit_page(&run, &room, &events, None).unwrap();
        archive
            .commit_page(&run, &"!space:example.test".try_into().unwrap(), &[], None)
            .unwrap();
        archive.publish_fixture(&run).unwrap();
        let snapshot = archive.published_snapshot().unwrap().unwrap();
        ensure_current(&archive, &snapshot, &snapshot.rooms().unwrap(), None).unwrap();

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
        let focused = collect_rows(&reader, r#"room:"!room:example.test""#, true).unwrap();
        assert_eq!(
            serde_json::to_value(&focused).unwrap(),
            serde_json::to_value(&expanded).unwrap()
        );
        assert!(
            collect_rows(&reader, "room:!missing:example.test", true)
                .unwrap()
                .is_empty()
        );
        assert!(collect_rows(&reader, "room:!missing:example.test AND", true).is_err());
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
        let focused_hits =
            collect_rows(&reader, "needle AND room:!room:example.test", true).unwrap();
        assert_eq!(
            serde_json::to_value(&focused_hits).unwrap(),
            serde_json::to_value(&expanded_hits).unwrap()
        );
        assert_eq!(
            expanded_hits
                .iter()
                .map(|row| row.event_id.as_str())
                .collect::<Vec<_>>(),
            ["$root", "$reply1", "$reply2"]
        );
        let selective = collect_rows(&reader, "targetword", true).unwrap();
        assert_eq!(
            serde_json::to_value(&selective).unwrap(),
            serde_json::to_value(&expanded[..6]).unwrap()
        );
        let broad = collect_rows(&reader, "regular", true).unwrap();
        assert_eq!(broad.len(), 520);
        assert_eq!(broad[0].event_id, "$message520");
        assert!(
            collect_rows(&reader, "no-such-word", true)
                .unwrap()
                .is_empty()
        );

        let event = event_id!("$root");
        let detail = message_detail(&reader, &room, event).unwrap();
        assert_eq!(detail.message.from.as_deref(), Some(account));
        assert_eq!(detail.message.display_name, None);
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
            let run = archive.start(&rooms, false, None).unwrap();
            let mut info = rooms.into_iter().find(|info| info.id == room).unwrap();
            update_member_names(&store, &room, &mut info.member_names).await;
            archive.update_room_info(&run, &info).unwrap();
            archive.commit_page(&run, &room, &[], None).unwrap();
            archive
                .commit_page(&run, &"!space:example.test".try_into().unwrap(), &[], None)
                .unwrap();
            let publication = archive.publish_fixture(&run).unwrap();
            let current = archive.published_snapshot().unwrap().unwrap();
            assert!(
                previous
                    .rooms()
                    .unwrap()
                    .iter()
                    .zip(&current.rooms().unwrap())
                    .all(|(before, after)| {
                        before.room.id == after.room.id && before.events == after.events
                    })
            );
            advance_to(&archive, &publication, &current, None).unwrap();

            let reader = Reader::open(&root, None).unwrap();
            let detail = message_detail(&reader, &room, event).unwrap();
            assert_eq!(detail.message.from.as_deref(), Some(account));
            assert_eq!(detail.message.display_name.as_deref(), expected);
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
