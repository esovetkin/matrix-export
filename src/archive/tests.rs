use std::sync::atomic::AtomicBool;

use serde_json::json;

use super::*;
use crate::{event::EventStatus, matrix::Membership, search};

const ACCOUNT: &str = "@alice:example.test";
const SERVER: &str = "https://example.test/";

fn info(id: &str) -> RoomInfo {
    RoomInfo {
        id: matrix_sdk::ruma::RoomId::parse(id).unwrap(),
        name: Some(id.to_owned()),
        membership: Membership::Joined,
        via: Vec::new(),
        space_children: Vec::new(),
        member_names: BTreeMap::new(),
    }
}

fn message(room: &RoomInfo, id: &str, timestamp: i64) -> Event {
    Event::from_raw(
        &room.id,
        json!({
            "event_id": id, "sender": ACCOUNT, "origin_server_ts": timestamp,
            "type": "m.room.message", "content": {"msgtype": "m.text", "body": id}
        }),
    )
    .unwrap()
    .unwrap()
}

fn finish(archive: &mut Archive, run: &Run) -> PublishedSnapshot {
    finish_publication(archive, run).1
}

fn finish_publication(archive: &mut Archive, run: &Run) -> (Publication, PublishedSnapshot) {
    let publication = archive.publish_fixture(run).unwrap();
    let after = archive.published_snapshot().unwrap().unwrap();
    search::advance_to(archive, &publication, &after, None).unwrap();
    archive.collect_after_index().unwrap();
    (publication, after)
}

fn event_values(snapshot: &PublishedSnapshot, room: &RoomInfo) -> Vec<serde_json::Value> {
    let mut values = Vec::new();
    snapshot
        .visit_events(&room.id, |event| {
            values.push(serde_json::to_value(event)?);
            Ok(())
        })
        .unwrap();
    values
}

#[test]
fn token_only_sync_keeps_revision_and_one_event_baseline() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let mut room = info("!main:example.test");
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let run = archive
        .start(std::slice::from_ref(&room), false, None)
        .unwrap();
    let events = (0..200)
        .map(|i| message(&room, &format!("$history{i}"), i))
        .collect::<Vec<_>>();
    archive.commit_page(&run, &room.id, &events, None).unwrap();
    let first = finish(&mut archive, &run);
    let revision = search::Reader::open(&root, None).unwrap().revision();
    for i in 0..32 {
        let token = format!("checkpoint-{i}");
        let changes = BTreeMap::from([(room.id.clone(), vec![message(&room, "$history0", 0)])]);
        let run = archive
            .start(
                std::slice::from_ref(&room),
                false,
                Some(SyncCheckpoint {
                    token: &token,
                    fresh: false,
                    timeline: &changes,
                    omitted: &Default::default(),
                }),
            )
            .unwrap();
        archive.commit_page(&run, &room.id, &[], None).unwrap();
        assert_eq!(first.stamp(), finish(&mut archive, &run).stamp());
        assert_eq!(
            archive.published_token().unwrap().as_deref(),
            Some(token.as_str())
        );
    }
    assert_eq!(
        search::Reader::open(&root, None).unwrap().revision(),
        revision
    );
    room.name = Some("Renamed".into());
    let run = archive
        .start(std::slice::from_ref(&room), false, None)
        .unwrap();
    archive.commit_page(&run, &room.id, &[], None).unwrap();
    let next = finish(&mut archive, &run);
    assert_ne!(first.stamp().revision, next.stamp().revision);
    assert_eq!(event_values(&first, &room), event_values(&next, &room));
    let run = archive
        .start(std::slice::from_ref(&room), true, None)
        .unwrap();
    archive.commit_page(&run, &room.id, &events, None).unwrap();
    assert_eq!(next.stamp(), finish(&mut archive, &run).stamp());
    let run = archive
        .start(std::slice::from_ref(&room), false, None)
        .unwrap();
    archive
        .commit_page(&run, &room.id, &[message(&room, "$later", 500)], None)
        .unwrap();
    let publication = archive.publish_fixture(&run).unwrap();
    let current = archive.published_snapshot().unwrap().unwrap();
    assert!(
        search::advance_to(
            &archive,
            &publication,
            &current,
            Some(&AtomicBool::new(true))
        )
        .is_err()
    );
    assert!(search::Reader::open(&root, None).is_err());
    assert_eq!(event_values(&next, &room).len(), 200);
    assert_eq!(event_values(&current, &room).len(), 201);
    drop(archive);
    search::rebuild_local(&root, None).unwrap();
    assert!(search::Reader::open(&root, None).is_ok());
    assert!(!root.join("manifest.json").exists());
}

#[test]
fn thread_count_fallback_key_order_does_not_change_revision_or_index() {
    for count in [0, 1] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let room = info("!thread:example.test");
        let rooms = std::slice::from_ref(&room);
        let parent = |advertised: Option<i64>| {
            let mut event = message(&room, "$root", 1);
            event.raw["unsigned"] = if let Some(count) = advertised {
                json!({"m.relations":{"m.thread":{"count":count}},"transaction_id":"same-transaction"})
            } else {
                json!({"transaction_id":"same-transaction"})
            };
            event
        };
        let events = |advertised| {
            let mut events = vec![parent(advertised)];
            if count > 0 {
                let mut reply = message(&room, "$reply", 2);
                reply.raw["content"]["m.relates_to"] =
                    json!({"rel_type":"m.thread","event_id":"$root"});
                events.push(reply);
            }
            events
        };
        let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
        let run = archive.start(rooms, false, None).unwrap();
        archive
            .commit_page(&run, &room.id, &events(Some(count)), None)
            .unwrap();
        let initial = finish(&mut archive, &run);
        let index_revision = search::Reader::open(&root, None).unwrap().revision();
        let stored_record = |archive: &Archive| -> String {
            archive
                .db
                .query_row(
                    "SELECT record FROM events WHERE room_id=?1 AND event_id='$root'",
                    [room.id.as_str()],
                    |r| r.get(0),
                )
                .unwrap()
        };
        let baseline = stored_record(&archive);
        let mut fields: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(&baseline).unwrap();
        let raw = fields.remove("raw").unwrap();
        let reordered = format!(
            "{{\"raw\":{},{}",
            raw,
            serde_json::to_string(&fields)
                .unwrap()
                .trim_start_matches('{')
        );
        assert_ne!(baseline, reordered);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&baseline).unwrap(),
            serde_json::from_str::<serde_json::Value>(&reordered).unwrap()
        );

        for (i, (full_scan, advertised)) in [
            (false, None),
            (false, Some(count)),
            (false, None),
            (false, Some(count)),
            (true, None),
            (true, Some(count)),
        ]
        .into_iter()
        .enumerate()
        {
            let token = format!("checkpoint-{i}");
            let run = archive
                .start(
                    rooms,
                    full_scan,
                    Some(SyncCheckpoint {
                        token: &token,
                        fresh: true,
                        timeline: &Default::default(),
                        omitted: &Default::default(),
                    }),
                )
                .unwrap();
            archive
                .commit_page(&run, &room.id, &events(advertised), None)
                .unwrap();
            let staged: i64 = archive
                .db
                .query_row("SELECT count(*) FROM pending_events", [], |r| r.get(0))
                .unwrap();
            assert_eq!(staged, if full_scan { 1 + count } else { count });
            assert!(
                archive
                    .threads_to_backfill(&run, &room.id)
                    .unwrap()
                    .is_empty()
            );
            let (publication, snapshot) = finish_publication(&mut archive, &run);
            assert_eq!(initial.stamp(), snapshot.stamp());
            assert_eq!(
                event_values(&initial, &room),
                event_values(&snapshot, &room)
            );
            assert!(publication.changed_rooms.is_empty());
            assert!(publication.event_rooms.is_empty());
            assert_eq!(stored_record(&archive), baseline);
            assert_eq!(
                archive.published_token().unwrap().as_deref(),
                Some(token.as_str())
            );
            assert_eq!(
                search::Reader::open(&root, None).unwrap().revision(),
                index_revision
            );
        }

        archive
            .db
            .execute(
                "UPDATE events SET record=?1 WHERE room_id=?2 AND event_id='$root'",
                params![reordered, room.id.as_str()],
            )
            .unwrap();
        let run = archive.start(rooms, false, None).unwrap();
        archive
            .commit_page(&run, &room.id, &events(Some(count)), None)
            .unwrap();
        let (publication, snapshot) = finish_publication(&mut archive, &run);
        assert_eq!(initial.stamp(), snapshot.stamp());
        assert_eq!(stored_record(&archive), reordered);
        assert!(publication.event_rooms.is_empty());
        assert_eq!(
            search::Reader::open(&root, None).unwrap().revision(),
            index_revision
        );

        let run = archive.start(rooms, false, None).unwrap();
        let mut changed = parent(Some(count));
        changed.raw["content"]["body"] = json!("changed root body");
        archive
            .commit_page(&run, &room.id, &[changed], None)
            .unwrap();
        let (publication, updated) = finish_publication(&mut archive, &run);
        assert_ne!(updated.stamp().revision, initial.stamp().revision);
        assert_eq!(publication.event_rooms, vec![room.id.clone()]);
        assert_eq!(
            search::Reader::open(&root, None)
                .unwrap()
                .message(&room.id, matrix_sdk::ruma::event_id!("$root"))
                .unwrap()
                .unwrap()
                .body,
            "changed root body"
        );
    }
}

#[test]
fn redaction_target_arriving_after_its_tombstone_is_never_published_readable() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let rooms = [info("!main:example.test")];
    let room = &rooms[0];
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let redaction = Event::from_raw(
        &room.id,
        json!({
            "event_id": "$redaction", "sender": ACCOUNT, "origin_server_ts": 5,
            "type": "m.room.redaction", "content": {"redacts": "$target"}
        }),
    )
    .unwrap()
    .unwrap();
    let run = archive.start(&rooms, false, None).unwrap();
    archive
        .commit_page(&run, &room.id, &[redaction], None)
        .unwrap();
    finish(&mut archive, &run);
    drop(archive);

    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let run = archive.start(&rooms, false, None).unwrap();
    archive
        .commit_page(&run, &room.id, &[message(room, "$target", 2)], None)
        .unwrap();
    finish(&mut archive, &run);
    let reader = search::Reader::open(&root, Some(ACCOUNT)).unwrap();
    let target = reader
        .message(&room.id, matrix_sdk::ruma::event_id!("$target"))
        .unwrap()
        .unwrap();
    assert_eq!(target.status, EventStatus::Redacted);
    assert!(target.body.is_empty());
}

#[test]
fn resumed_export_applies_new_redactions_before_publishing() {
    check_resumed_export_redactions(false);
    check_resumed_export_redactions(true);
}

fn check_resumed_export_redactions(fresh: bool) {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let room = info("!main:example.test");
    let rooms = std::slice::from_ref(&room);
    let inline_target = message(&room, "$inline", 3);
    let later = message(&room, "$later", 6);
    let redaction = Event::from_raw(
        &room.id,
        json!({
            "event_id": "$redaction", "sender": ACCOUNT, "origin_server_ts": 4,
            "type": "m.room.redaction", "content": {"redacts": "$new"}
        }),
    )
    .unwrap()
    .unwrap();
    let mut raw = inline_target.raw.clone();
    raw["content"] = json!({});
    raw["unsigned"] = json!({"redacted_because": {"type": "m.room.redaction"}});
    let redacted_inline = Event::from_raw(&room.id, raw).unwrap().unwrap();

    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let omitted = BTreeSet::new();
    let baseline = archive
        .start(
            rooms,
            false,
            Some(SyncCheckpoint {
                token: "s1",
                fresh: true,
                timeline: &Default::default(),
                omitted: &omitted,
            }),
        )
        .unwrap();
    archive.commit_page(&baseline, &room.id, &[], None).unwrap();
    finish(&mut archive, &baseline);
    let changes = BTreeMap::from([(
        room.id.clone(),
        vec![message(&room, "$new", 2), inline_target],
    )]);
    let pending = archive
        .start(
            rooms,
            false,
            Some(SyncCheckpoint {
                token: "s2",
                fresh: false,
                timeline: &changes,
                omitted: &omitted,
            }),
        )
        .unwrap();
    archive.commit_page(&pending, &room.id, &[], None).unwrap();
    drop(archive);

    let later_id = later.event_id.clone();
    let changes = BTreeMap::from([(room.id.clone(), vec![redaction, redacted_inline, later])]);
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    assert_eq!(archive.published_token().unwrap().as_deref(), Some("s1"));
    let resumed = archive
        .start(
            rooms,
            false,
            Some(SyncCheckpoint {
                token: "s3",
                fresh,
                timeline: &changes,
                omitted: &omitted,
            }),
        )
        .unwrap();
    assert_eq!(resumed.id, pending.id);
    assert_eq!(
        archive.rooms(&resumed).unwrap()[0].state,
        ScanState::Threads { root: None }
    );
    let published = finish(&mut archive, &resumed);
    assert_eq!(archive.published_token().unwrap().as_deref(), Some("s2"));
    published
        .visit_events(&room.id, |event| {
            assert_eq!(event.status, EventStatus::Redacted);
            assert_eq!(event.raw["content"], json!({}));
            Ok(())
        })
        .unwrap();
    let reader = search::Reader::open(&root, Some(ACCOUNT)).unwrap();
    for id in ["$new", "$inline"] {
        let id = matrix_sdk::ruma::EventId::parse(id).unwrap();
        let indexed = reader.message(&room.id, &id).unwrap().unwrap();
        assert_eq!(indexed.status, EventStatus::Redacted);
        assert!(indexed.body.is_empty());
    }
    assert!(reader.message(&room.id, &later_id).unwrap().is_none());
}

#[test]
fn full_rescan_preserves_best_known_representation_of_returned_events() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let room = info("!main:example.test");
    let rooms = std::slice::from_ref(&room);
    let encrypted = |id, timestamp| {
        Event::from_raw(
            &room.id,
            json!({
                "event_id": id, "sender": ACCOUNT, "origin_server_ts": timestamp,
                "type": "m.room.encrypted", "content": {"ciphertext": "fixture"}
            }),
        )
        .unwrap()
        .unwrap()
    };
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let run = archive.start(rooms, false, None).unwrap();
    let retained = message(&room, "$retained", 1);
    let recovered = message(&room, "$recovered", 2);
    let mut redacted = message(&room, "$redacted", 3).raw;
    redacted["unsigned"] = json!({"redacted_because": {"type": "m.room.redaction"}});
    let redacted = Event::from_raw(&room.id, redacted).unwrap().unwrap();
    archive
        .commit_page(
            &run,
            &room.id,
            &[
                message(&room, "$retained", 1),
                encrypted("$recovered", 2),
                message(&room, "$redacted", 3),
                message(&room, "$omitted", 4),
            ],
            None,
        )
        .unwrap();
    let initial = finish(&mut archive, &run);
    assert_eq!(initial.rooms().unwrap()[0].undecryptable, 1);
    let reader = search::Reader::open(&root, Some(ACCOUNT)).unwrap();
    assert_eq!(
        reader
            .message(&room.id, &retained.event_id)
            .unwrap()
            .unwrap()
            .body,
        "$retained"
    );
    assert_eq!(
        reader
            .message(&room.id, &recovered.event_id)
            .unwrap()
            .unwrap()
            .status,
        EventStatus::Undecryptable
    );
    drop(reader);

    let run = archive.start(rooms, true, None).unwrap();
    assert!(
        archive
            .commit_page(
                &run,
                &room.id,
                &[encrypted("$retained", 1), recovered],
                Some("next")
            )
            .unwrap()
            .active()
    );
    assert!(
        archive
            .commit_page(
                &run,
                &room.id,
                &[redacted, encrypted("$new-locked", 5)],
                None
            )
            .unwrap()
            .active()
    );
    let mixed = finish(&mut archive, &run);
    assert_eq!(mixed.rooms().unwrap()[0].status, "partial");
    assert!(mixed.rooms().unwrap()[0].error.is_none());
    assert_eq!(mixed.rooms().unwrap()[0].events, 4);
    assert_eq!(mixed.rooms().unwrap()[0].undecryptable, 1);
    mixed.validate_all().unwrap();
    let reader = search::Reader::open(&root, Some(ACCOUNT)).unwrap();
    for (id, status, body) in [
        ("$retained", EventStatus::Readable, "$retained"),
        ("$recovered", EventStatus::Readable, "$recovered"),
        ("$redacted", EventStatus::Redacted, ""),
        ("$new-locked", EventStatus::Undecryptable, ""),
    ] {
        let id = matrix_sdk::ruma::EventId::parse(id).unwrap();
        let stored = mixed.event(&room.id, &id).unwrap().unwrap();
        assert_eq!(stored.status, status);
        if status == EventStatus::Readable {
            assert_eq!(stored.raw["content"]["body"], body);
        } else if status == EventStatus::Redacted {
            assert_eq!(stored.raw["content"], json!({}));
        }
        let indexed = reader.message(&room.id, &id).unwrap().unwrap();
        assert_eq!(indexed.status, status);
        assert_eq!(indexed.body, body);
    }
    let omitted = matrix_sdk::ruma::event_id!("$omitted");
    assert!(mixed.event(&room.id, omitted).unwrap().is_none());
    assert!(reader.message(&room.id, omitted).unwrap().is_none());
    drop(reader);

    let run = archive.start(rooms, true, None).unwrap();
    archive
        .commit_page(
            &run,
            &room.id,
            &[
                encrypted("$retained", 1),
                encrypted("$recovered", 2),
                message(&room, "$redacted", 3),
                encrypted("$new-locked", 5),
            ],
            None,
        )
        .unwrap();
    assert_eq!(mixed.stamp(), finish(&mut archive, &run).stamp());

    let run = archive.start(rooms, true, None).unwrap();
    archive
        .commit_page(
            &run,
            &room.id,
            &[encrypted("$retained", 1), encrypted("$recovered", 2)],
            None,
        )
        .unwrap();
    let complete = finish(&mut archive, &run);
    assert_eq!(complete.rooms().unwrap()[0].status, "complete");
    assert_eq!(complete.rooms().unwrap()[0].events, 2);
    assert_eq!(complete.rooms().unwrap()[0].undecryptable, 0);
    let reader = search::Reader::open(&root, Some(ACCOUNT)).unwrap();
    for id in ["$retained", "$recovered"] {
        let indexed = reader
            .message(&room.id, &matrix_sdk::ruma::EventId::parse(id).unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(indexed.status, EventStatus::Readable);
        assert_eq!(indexed.body, id);
    }
}

#[test]
fn rescans_use_latest_thread_count_without_losing_decrypted_content() {
    for full_scan in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let room = info("!thread:example.test");
        let rooms = std::slice::from_ref(&room);
        let parent = |count, encrypted: bool| {
            let mut event = message(&room, "$root", 1);
            event.raw["unsigned"] = json!({"m.relations":{"m.thread":{"count":count}}});
            if encrypted {
                event.raw["type"] = json!("m.room.encrypted");
                event.raw["content"] = json!({"ciphertext":"fixture"});
            }
            Event::from_raw(&room.id, event.raw).unwrap().unwrap()
        };
        let reply = |id, timestamp| {
            let mut event = message(&room, id, timestamp);
            event.raw["content"]["m.relates_to"] =
                json!({"rel_type":"m.thread","event_id":"$root"});
            event
        };
        let root_id = matrix_sdk::ruma::event_id!("$root");
        let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
        let run = archive.start(rooms, false, None).unwrap();
        archive
            .commit_page(&run, &room.id, &[parent(1, false), reply("$one", 2)], None)
            .unwrap();
        let initial = finish(&mut archive, &run);

        let run = archive.start(rooms, full_scan, None).unwrap();
        archive
            .commit_page(&run, &room.id, &[parent(2, true), reply("$one", 2)], None)
            .unwrap();
        drop(archive);
        let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
        let run = archive.start(rooms, full_scan, None).unwrap();
        assert_eq!(
            archive.threads_to_backfill(&run, &room.id).unwrap(),
            [root_id]
        );
        archive
            .commit_thread(
                &run,
                &room.id,
                matrix_sdk::ruma::event_id!("$root"),
                &[reply("$two", 3)],
                ThreadPageEnd::Exhausted { empty: false },
            )
            .unwrap();
        assert!(
            archive
                .threads_to_backfill(&run, &room.id)
                .unwrap()
                .is_empty()
        );
        let increased = finish(&mut archive, &run);
        assert_ne!(initial.stamp().revision, increased.stamp().revision);
        assert_eq!(increased.rooms().unwrap()[0].events, 3);
        assert_eq!(increased.rooms().unwrap()[0].status, "complete");
        let stored = increased.event(&room.id, root_id).unwrap().unwrap();
        assert_eq!(stored.status, EventStatus::Readable);
        assert_eq!(stored.thread_count, Some(2));
        assert_eq!(stored.raw["content"]["body"], "$root");
        let reader = search::Reader::open(&root, Some(ACCOUNT)).unwrap();
        assert_eq!(
            reader.message(&room.id, root_id).unwrap().unwrap().body,
            "$root"
        );
        drop(reader);

        let run = archive.start(rooms, full_scan, None).unwrap();
        let mut events = vec![parent(1, true), reply("$one", 2)];
        if !full_scan {
            let mut redacted = reply("$two", 3);
            redacted.status = EventStatus::Redacted;
            events.push(redacted);
        }
        archive.commit_page(&run, &room.id, &events, None).unwrap();
        assert!(
            archive
                .threads_to_backfill(&run, &room.id)
                .unwrap()
                .is_empty()
        );
        let decreased = finish(&mut archive, &run);
        assert_ne!(increased.stamp().revision, decreased.stamp().revision);
        assert_eq!(decreased.rooms().unwrap()[0].status, "complete");
        assert_eq!(decreased.rooms().unwrap()[0].undecryptable, 0);
        assert_eq!(
            decreased.rooms().unwrap()[0].events,
            if full_scan { 2 } else { 3 }
        );
        let stored = decreased.event(&room.id, root_id).unwrap().unwrap();
        assert_eq!(stored.status, EventStatus::Readable);
        assert_eq!(stored.thread_count, Some(1));
        assert_eq!(stored.raw["content"]["body"], "$root");
        let reader = search::Reader::open(&root, Some(ACCOUNT)).unwrap();
        assert_eq!(
            reader.message(&room.id, root_id).unwrap().unwrap().body,
            "$root"
        );
        drop(reader);

        let run = archive.start(rooms, full_scan, None).unwrap();
        let mut no_count = parent(0, true);
        no_count.thread_count = None;
        archive
            .commit_page(&run, &room.id, &[no_count, reply("$one", 2)], None)
            .unwrap();
        assert!(
            archive
                .threads_to_backfill(&run, &room.id)
                .unwrap()
                .is_empty()
        );
        assert_eq!(decreased.stamp(), finish(&mut archive, &run).stamp());
    }
}

#[tokio::test]
async fn exhausted_empty_thread_reconciles_historical_count_across_rescans() {
    use matrix_sdk::room::Relations;
    use std::future::ready;

    for full_scan in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let room = info("!thread:example.test");
        let rooms = std::slice::from_ref(&room);
        let root_id = matrix_sdk::ruma::event_id!("$root");
        let reply_id = matrix_sdk::ruma::event_id!("$reply");
        let mut parent = message(&room, "$root", 1);
        let mut reply = message(&room, "$reply", 2);
        reply.raw["content"]["m.relates_to"] = json!({"rel_type":"m.thread","event_id":"$root"});
        parent.raw["unsigned"] =
            json!({"m.relations":{"m.thread":{"count":1,"latest_event":reply.raw}}});
        let redaction = || {
            Event::from_raw(
                &room.id,
                json!({
                    "event_id":"$redaction","sender":ACCOUNT,"origin_server_ts":3,
                    "type":"m.room.redaction","content":{"redacts":"$reply"}
                }),
            )
            .unwrap()
            .unwrap()
        };
        let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
        let run = archive.start(rooms, false, None).unwrap();
        archive
            .commit_page(&run, &room.id, &[parent, reply], None)
            .unwrap();
        drop(finish(&mut archive, &run));

        let mut revision = None;
        for attempt in 0..2 {
            let run = archive.start(rooms, full_scan, None).unwrap();
            archive
                .commit_page(
                    &run,
                    &room.id,
                    &[message(&room, "$root", 1), redaction()],
                    None,
                )
                .unwrap();
            assert_eq!(
                archive.threads_to_backfill(&run, &room.id).unwrap().len(),
                if attempt == 0 { 1 } else { 0 }
            );
            let mut requests = 0;
            crate::export::scan_threads(&mut archive, &run, &room.id, |id, cursor| {
                assert_eq!(id, root_id);
                requests += 1;
                assert_eq!(
                    cursor.as_deref(),
                    if requests == 1 { None } else { Some("next") }
                );
                ready(Ok(Relations {
                    chunk: vec![],
                    prev_batch_token: None,
                    next_batch_token: (requests == 1).then(|| "next".into()),
                    recursion_depth: None,
                }))
            })
            .await
            .unwrap();
            assert_eq!(requests, if attempt == 0 { 2 } else { 0 });
            assert!(
                archive
                    .threads_to_backfill(&run, &room.id)
                    .unwrap()
                    .is_empty()
            );
            drop(archive);
            archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
            let run = archive.start(rooms, full_scan, None).unwrap();
            assert!(
                archive
                    .threads_to_backfill(&run, &room.id)
                    .unwrap()
                    .is_empty()
            );
            let snapshot = finish(&mut archive, &run);
            assert_eq!(snapshot.rooms().unwrap()[0].status, "complete");
            assert!(snapshot.rooms().unwrap()[0].error.is_none());
            assert_eq!(
                snapshot.rooms().unwrap()[0].events,
                if full_scan { 2 } else { 3 }
            );
            let stored = snapshot.event(&room.id, root_id).unwrap().unwrap();
            assert_eq!(stored.thread_count, Some(0));
            assert_eq!(stored.raw["content"]["body"], "$root");
            let reader = search::Reader::open(&root, Some(ACCOUNT)).unwrap();
            assert_eq!(
                reader.message(&room.id, root_id).unwrap().unwrap().body,
                "$root"
            );
            if full_scan {
                assert!(snapshot.event(&room.id, reply_id).unwrap().is_none());
                assert!(reader.message(&room.id, reply_id).unwrap().is_none());
            } else {
                let indexed = reader.message(&room.id, reply_id).unwrap().unwrap();
                assert_eq!(indexed.status, EventStatus::Redacted);
                assert!(indexed.body.is_empty());
            }
            if let Some(revision) = revision {
                assert_eq!(snapshot.stamp().revision, revision);
            }
            revision = Some(snapshot.stamp().revision);
        }
    }
}

#[tokio::test]
async fn empty_thread_backfill_does_not_override_current_count_or_incomplete_scan() {
    use matrix_sdk::{deserialized_responses::TimelineEvent, room::Relations, ruma::serde::Raw};
    use std::future::ready;

    for (full_scan, observation, outcome) in [
        (true, "current", "empty"),
        (false, "current", "empty"),
        (false, "unseen", "empty"),
        (true, "absent", "cycle"),
        (true, "absent", "encrypted"),
        (true, "absent", "survivor"),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let room = info("!thread:example.test");
        let rooms = std::slice::from_ref(&room);
        let root_id = matrix_sdk::ruma::event_id!("$root");
        let count = if outcome == "survivor" { 2 } else { 1 };
        let parent = || {
            let mut event = message(&room, "$root", 1);
            event.raw["unsigned"] = json!({"m.relations":{"m.thread":{"count":count}}});
            event
        };
        let reply = |id, timestamp| {
            let mut event = message(&room, id, timestamp);
            event.raw["content"]["m.relates_to"] =
                json!({"rel_type":"m.thread","event_id":"$root"});
            event
        };
        let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
        let run = archive.start(rooms, false, None).unwrap();
        let mut events = vec![parent(), reply("$reply", 2)];
        if count == 2 {
            events.push(reply("$survivor", 3));
        }
        archive.commit_page(&run, &room.id, &events, None).unwrap();
        drop(finish(&mut archive, &run));

        let run = archive.start(rooms, full_scan, None).unwrap();
        let mut events = vec![
            Event::from_raw(
                &room.id,
                json!({
                    "event_id":"$redaction","sender":ACCOUNT,"origin_server_ts":4,
                    "type":"m.room.redaction","content":{"redacts":"$reply"}
                }),
            )
            .unwrap()
            .unwrap(),
        ];
        if observation == "current" {
            events.push(parent());
        }
        if observation != "unseen" {
            events.push(message(&room, "$root", 1));
        }
        if outcome == "survivor" {
            events.push(reply("$survivor", 3));
        }
        archive.commit_page(&run, &room.id, &events, None).unwrap();
        assert_eq!(
            archive.threads_to_backfill(&run, &room.id).unwrap(),
            [root_id]
        );
        let mut requests = 0;
        crate::export::scan_threads(&mut archive, &run, &room.id, |id, _| {
            assert_eq!(id, root_id);
            requests += 1;
            let chunk = if outcome == "encrypted" && requests == 1 {
                vec![TimelineEvent::from_plaintext(
                    Raw::from_json_string(
                        json!({
                            "event_id":"$locked","sender":ACCOUNT,"origin_server_ts":5,
                            "type":"m.room.encrypted","content":{"ciphertext":"fixture"}
                        })
                        .to_string(),
                    )
                    .unwrap(),
                )]
            } else {
                vec![]
            };
            ready(Ok(Relations {
                chunk,
                prev_batch_token: None,
                next_batch_token: (outcome == "cycle" || (outcome == "encrypted" && requests == 1))
                    .then(|| "next".into()),
                recursion_depth: None,
            }))
        })
        .await
        .unwrap();
        assert_eq!(
            archive.threads_to_backfill(&run, &room.id).unwrap(),
            [root_id]
        );
        let snapshot = finish(&mut archive, &run);
        assert_eq!(snapshot.rooms().unwrap()[0].status, "partial");
        assert_eq!(
            snapshot.rooms().unwrap()[0].error.as_deref(),
            Some(if outcome == "cycle" {
                "homeserver repeated a thread cursor"
            } else {
                "homeserver advertised additional thread replies it did not return"
            })
        );
        let stored = snapshot.event(&room.id, root_id).unwrap().unwrap();
        assert_eq!(stored.thread_count, Some(count));
    }
}

#[test]
fn thread_count_updates_survive_multiple_pending_representations() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let room = info("!thread:example.test");
    let rooms = std::slice::from_ref(&room);
    let root_id = matrix_sdk::ruma::event_id!("$root");
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let run = archive.start(rooms, false, None).unwrap();
    let parent = |count: serde_json::Value, encrypted: bool| {
        let mut event = message(&room, "$root", 1);
        event.raw["unsigned"] = json!({"m.relations":{"m.thread":{
            "count":count,"latest_event":{"event_id":"$bundled","content":{"body":"not an archived reply"}}
        }}});
        if encrypted {
            event.raw["type"] = json!("m.room.encrypted");
            event.raw["content"] = json!({"ciphertext":"fixture"});
        }
        Event::from_raw(&room.id, event.raw).unwrap().unwrap()
    };
    archive
        .commit_page(&run, &room.id, &[parent(json!(0), false)], Some("next"))
        .unwrap();
    assert!(
        archive
            .threads_to_backfill(&run, &room.id)
            .unwrap()
            .is_empty()
    );
    archive
        .commit_page(&run, &room.id, &[parent(json!(2), true)], None)
        .unwrap();
    assert_eq!(
        archive.threads_to_backfill(&run, &room.id).unwrap(),
        [root_id]
    );
    for invalid in [json!(null), json!(-1), json!("0"), json!(false), json!(0.5)] {
        archive
            .commit_thread(
                &run,
                &room.id,
                matrix_sdk::ruma::event_id!("$root"),
                &[parent(invalid, true)],
                ThreadPageEnd::Exhausted { empty: false },
            )
            .unwrap();
        assert_eq!(
            archive.threads_to_backfill(&run, &room.id).unwrap(),
            [root_id]
        );
    }
    archive
        .commit_thread(
            &run,
            &room.id,
            matrix_sdk::ruma::event_id!("$root"),
            &[message(&room, "$root", 1)],
            ThreadPageEnd::Exhausted { empty: false },
        )
        .unwrap();
    assert_eq!(
        archive.threads_to_backfill(&run, &room.id).unwrap(),
        [root_id]
    );
    archive
        .commit_thread(
            &run,
            &room.id,
            matrix_sdk::ruma::event_id!("$root"),
            &[parent(json!(0), true)],
            ThreadPageEnd::Exhausted { empty: false },
        )
        .unwrap();
    assert!(
        archive
            .threads_to_backfill(&run, &room.id)
            .unwrap()
            .is_empty()
    );
    let snapshot = finish(&mut archive, &run);
    let stored = snapshot.event(&room.id, root_id).unwrap().unwrap();
    assert_eq!(stored.status, EventStatus::Readable);
    assert_eq!(stored.raw["content"]["body"], "$root");
    assert_eq!(stored.thread_count, Some(0));
    assert!(stored.raw.pointer("/unsigned/m.relations").is_none());
    assert_eq!(snapshot.rooms().unwrap()[0].status, "complete");
}

#[test]
fn redacting_bundled_thread_replies_drops_embedded_bodies() {
    for (full_scan, observe_root) in [(false, true), (true, true), (false, false), (true, false)] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let room = info("!thread:example.test");
        let rooms = std::slice::from_ref(&room);
        let root_id = matrix_sdk::ruma::event_id!("$root");
        let removed_id = matrix_sdk::ruma::event_id!("$removed");
        let bundle_path = "/unsigned/m.relations/m.thread";
        let reply = |id, timestamp| {
            let mut event = message(&room, id, timestamp);
            event.raw["content"]["m.relates_to"] =
                json!({"rel_type":"m.thread","event_id":"$root"});
            event
        };
        let removed = || {
            let mut event = reply("$removed", 3);
            event.raw["content"]["body"] = json!("obsolete bundled plaintext");
            event
        };
        let parent = |count, latest: Event, encrypted: bool| {
            let mut raw = message(&room, "$root", 1).raw;
            raw["unsigned"] = json!({
                "age": 42,
                "m.relations": {
                    "m.thread": {"count":count,"latest_event":latest.raw,"current_user_participated":true},
                    "m.annotation": {"chunk":[]}
                }
            });
            if encrypted {
                raw["type"] = json!("m.room.encrypted");
                raw["content"] = json!({"ciphertext":"fixture"});
            }
            Event::from_raw(&room.id, raw).unwrap().unwrap()
        };
        let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
        let run = archive.start(rooms, false, None).unwrap();
        archive
            .commit_page(
                &run,
                &room.id,
                &[parent(2, removed(), false), reply("$one", 2), removed()],
                None,
            )
            .unwrap();
        let initial = finish(&mut archive, &run);
        let stored = initial.event(&room.id, root_id).unwrap().unwrap();
        assert_eq!(stored.thread_count, Some(2));
        assert!(stored.raw.pointer(bundle_path).is_none());
        assert_eq!(stored.raw["unsigned"]["age"], 42);
        assert!(stored.raw.pointer("/unsigned/m.relations").is_none());
        drop(initial);

        let redaction = Event::from_raw(
            &room.id,
            json!({
                "event_id":"$redaction","origin_server_ts":4,"sender":ACCOUNT,
                "type":"m.room.redaction","content":{"redacts":removed_id.as_str()}
            }),
        )
        .unwrap()
        .unwrap();
        let run = archive.start(rooms, full_scan, None).unwrap();
        let mut events = vec![reply("$one", 2), redaction];
        if observe_root {
            events.push(parent(1, reply("$one", 2), true));
        }
        archive.commit_page(&run, &room.id, &events, None).unwrap();
        if observe_root {
            assert!(
                archive
                    .threads_to_backfill(&run, &room.id)
                    .unwrap()
                    .is_empty()
            );
        } else {
            archive
                .room_error(&run, &room.id, "thread history unavailable")
                .unwrap();
        }
        let snapshot = finish(&mut archive, &run);
        assert_eq!(snapshot.rooms().unwrap()[0].undecryptable, 0);
        assert_eq!(
            snapshot.rooms().unwrap()[0].status,
            if observe_root { "complete" } else { "partial" }
        );
        let stored = snapshot.event(&room.id, root_id).unwrap().unwrap();
        assert_eq!(stored.status, EventStatus::Readable);
        assert_eq!(stored.raw["content"]["body"], "$root");
        assert_eq!(stored.thread_count, Some(if observe_root { 1 } else { 2 }));
        assert!(
            !serde_json::to_string(&event_values(&snapshot, &room))
                .unwrap()
                .contains("obsolete bundled plaintext")
        );
        let reader = search::Reader::open(&root, Some(ACCOUNT)).unwrap();
        assert_eq!(
            reader.message(&room.id, root_id).unwrap().unwrap().body,
            "$root"
        );
        if full_scan && observe_root {
            assert!(snapshot.event(&room.id, removed_id).unwrap().is_none());
            assert!(reader.message(&room.id, removed_id).unwrap().is_none());
        } else {
            let removed = snapshot.event(&room.id, removed_id).unwrap().unwrap();
            assert_eq!(removed.status, EventStatus::Redacted);
            assert_eq!(removed.raw["content"], json!({}));
            let indexed = reader.message(&room.id, removed_id).unwrap().unwrap();
            assert_eq!(indexed.status, EventStatus::Redacted);
            assert!(indexed.body.is_empty());
        }
        snapshot.validate_all().unwrap();
    }
}

#[test]
fn sync_timeline_and_replayed_pages_keep_only_valid_thread_counts() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let room = info("!thread:example.test");
    let rooms = std::slice::from_ref(&room);
    let parent = |count: serde_json::Value, body: &str| {
        let mut event = message(&room, "$root", 1);
        event.raw["unsigned"] = json!({"m.relations":{"m.thread":{
            "count":count,"latest_event":{"event_id":"$bundled","content":{"body":body}}
        }}});
        event
    };
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let timeline = BTreeMap::from([(room.id.clone(), vec![parent(json!(0), "discard this body")])]);
    let run = archive
        .start(
            rooms,
            false,
            Some(SyncCheckpoint {
                token: "first",
                fresh: false,
                timeline: &timeline,
                omitted: &Default::default(),
            }),
        )
        .unwrap();
    let saved: String = archive
        .db
        .query_row("SELECT sync_events FROM pending_rooms", [], |r| r.get(0))
        .unwrap();
    assert!(!saved.contains("discard this body"));
    archive
        .commit_page(&run, &room.id, &[], Some("expired"))
        .unwrap();
    archive.reset_room(&run, &room.id).unwrap();
    archive.commit_page(&run, &room.id, &[], None).unwrap();
    let initial = finish(&mut archive, &run);
    let id = matrix_sdk::ruma::event_id!("$root");
    let bundle = "/unsigned/m.relations/m.thread";
    assert_eq!(
        initial.event(&room.id, id).unwrap().unwrap().thread_count,
        Some(0)
    );
    let run = archive.start(rooms, false, None).unwrap();
    archive
        .commit_page(
            &run,
            &room.id,
            &[parent(json!(0), "different bundled body")],
            None,
        )
        .unwrap();
    assert_eq!(initial.stamp(), finish(&mut archive, &run).stamp());

    let run = archive.start(rooms, false, None).unwrap();
    let mut invalid = parent(json!(-1), "invalid aggregate body");
    invalid.event_id = matrix_sdk::ruma::EventId::parse("$invalid").unwrap();
    invalid.raw["event_id"] = json!("$invalid");
    archive
        .commit_page(&run, &room.id, &[invalid], None)
        .unwrap();
    let snapshot = finish(&mut archive, &run);
    let stored = snapshot
        .event(&room.id, matrix_sdk::ruma::event_id!("$invalid"))
        .unwrap()
        .unwrap();
    assert!(stored.raw.pointer(bundle).is_none());
}

#[test]
fn full_rescans_preserve_known_redactions() {
    let temp = tempfile::tempdir().unwrap();
    let root = &temp.path().join("archive");
    let room = info("!main:example.test");
    let rooms = std::slice::from_ref(&room);
    let mut archive = Archive::open(root, ACCOUNT, SERVER).unwrap();
    let target = message(&room, "$target", 2);
    let redaction = Event::from_raw(
        &room.id,
        json!({
            "event_id": "$redaction", "sender": ACCOUNT, "origin_server_ts": 5,
            "type": "m.room.redaction", "content": {"redacts": "$target"}
        }),
    )
    .unwrap()
    .unwrap();
    let run = archive.start(rooms, false, None).unwrap();
    archive
        .commit_page(
            &run,
            &room.id,
            &[message(&room, "$target", 2), redaction],
            None,
        )
        .unwrap();
    let snapshot = finish(&mut archive, &run);

    let check_redacted = |snapshot: &PublishedSnapshot| {
        let reader = search::Reader::open(root, Some(ACCOUNT)).unwrap();
        let indexed = reader.message(&room.id, &target.event_id).unwrap().unwrap();
        assert_eq!(indexed.status, EventStatus::Redacted);
        assert!(indexed.body.is_empty());
        snapshot
            .visit_events(&room.id, |event| {
                if event.event_id == target.event_id {
                    assert_eq!(event.status, EventStatus::Redacted);
                    assert_eq!(event.raw["content"], json!({}));
                }
                Ok(())
            })
            .unwrap();
    };
    check_redacted(&snapshot);

    let replacement = message(&room, "$replacement", 3);
    for event in [&target, &replacement, &target] {
        let run = archive.start(rooms, true, None).unwrap();
        archive
            .commit_page(&run, &room.id, std::slice::from_ref(event), None)
            .unwrap();
        let snapshot = finish(&mut archive, &run);
        assert_eq!(snapshot.rooms().unwrap()[0].events, 1);
        if event.event_id == target.event_id {
            check_redacted(&snapshot);
        } else {
            let reader = search::Reader::open(root, Some(ACCOUNT)).unwrap();
            assert!(
                reader
                    .message(&room.id, &target.event_id)
                    .unwrap()
                    .is_none()
            );
        }
    }
}

#[test]
fn full_rescans_preserve_events_received_as_redacted() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let room = info("!main:example.test");
    let rooms = std::slice::from_ref(&room);
    let targets = [message(&room, "$target", 2), message(&room, "$legacy", 3)];
    let redacted = targets.each_ref().map(|event| {
        let mut raw = event.raw.clone();
        raw["content"] = json!({});
        raw["unsigned"] = json!({"redacted_because": {"type": "m.room.redaction"}});
        Event::from_raw(&room.id, raw).unwrap().unwrap()
    });

    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let run = archive.start(rooms, false, None).unwrap();
    archive
        .commit_page(&run, &room.id, &redacted, None)
        .unwrap();
    finish(&mut archive, &run);
    let check_redacted = |snapshot: &PublishedSnapshot| {
        let reader = search::Reader::open(&root, Some(ACCOUNT)).unwrap();
        for target in &targets {
            let indexed = reader.message(&room.id, &target.event_id).unwrap().unwrap();
            assert_eq!(indexed.status, EventStatus::Redacted);
            assert!(indexed.body.is_empty());
        }
        snapshot
            .visit_events(&room.id, |event| {
                assert_eq!(event.status, EventStatus::Redacted);
                assert_eq!(event.raw["content"], json!({}));
                Ok(())
            })
            .unwrap();
    };
    check_redacted(&archive.published_snapshot().unwrap().unwrap());
    let legacy_tombstones = archive
        .db
        .execute(
            "DELETE FROM redactions WHERE room_id = ?1 AND target = '$legacy'",
            [room.id.as_str()],
        )
        .unwrap();

    for events in [&targets[..], &[], &targets] {
        let run = archive.start(rooms, true, None).unwrap();
        archive.commit_page(&run, &room.id, events, None).unwrap();
        let snapshot = finish(&mut archive, &run);
        assert_eq!(snapshot.rooms().unwrap()[0].events as usize, events.len());
        if !events.is_empty() {
            check_redacted(&snapshot);
        }
    }
    assert_eq!(legacy_tombstones, 1);
}

#[test]
fn compact_preserves_pending_and_published_history() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let room = info("!main:example.test");
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let run = archive
        .start(std::slice::from_ref(&room), false, None)
        .unwrap();
    archive
        .commit_page(&run, &room.id, &[message(&room, "$first", 1)], None)
        .unwrap();
    drop(finish(&mut archive, &run));
    let run = archive
        .start(std::slice::from_ref(&room), false, None)
        .unwrap();
    archive
        .commit_page(&run, &room.id, &[message(&room, "$committed", 2)], None)
        .unwrap();
    archive.publish_fixture(&run).unwrap();
    let revision = archive
        .published_snapshot()
        .unwrap()
        .unwrap()
        .stamp()
        .revision;
    assert!(search::Reader::open(&root, None).is_err());
    let pending = archive
        .start(std::slice::from_ref(&room), false, None)
        .unwrap();
    archive
        .commit_page(
            &pending,
            &room.id,
            &[message(&room, "$pending", 3)],
            Some("cursor"),
        )
        .unwrap();
    drop(archive);
    maintenance::compact(&root, None, false).unwrap();
    maintenance::compact(&root, None, true).unwrap();
    assert!(search::Reader::open(&root, None).is_err());
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    assert_eq!(
        archive
            .published_snapshot()
            .unwrap()
            .unwrap()
            .stamp()
            .revision,
        revision
    );
    let run = archive
        .start(std::slice::from_ref(&room), false, None)
        .unwrap();
    assert_eq!(run.id, pending.id);
    assert_eq!(
        archive.rooms(&run).unwrap()[0].state.cursor(),
        Some("cursor")
    );
    archive.commit_page(&run, &room.id, &[], None).unwrap();
    assert_eq!(finish(&mut archive, &run).rooms().unwrap()[0].events, 3);
}

#[test]
fn invited_rooms_keep_archived_history_after_cleanup() {
    use crate::export::select_rooms;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let joined = info("!reinvited:example.test");
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let run = archive
        .start(std::slice::from_ref(&joined), false, None)
        .unwrap();
    let events = [message(&joined, "$original", 1)];
    archive
        .commit_page(&run, &joined.id, &events, None)
        .unwrap();
    let before = finish(&mut archive, &run);
    let original_events = event_values(&before, &joined);
    let mut invited = joined.clone();
    invited.membership = Membership::Invited;
    invited.name = None;
    let mut new_invite = info("!new:example.test");
    new_invite.membership = Membership::Invited;

    let mut another_invite = info("!another:example.test");
    another_invite.membership = Membership::Invited;
    for (full, reported) in [
        (false, vec![invited.clone(), new_invite.clone()]),
        (false, vec![]),
        (
            true,
            vec![invited.clone(), new_invite.clone(), another_invite],
        ),
    ] {
        let snapshot = archive.published_snapshot().unwrap().unwrap();
        let selection = select_rooms(
            snapshot
                .rooms()
                .unwrap()
                .into_iter()
                .map(|entry| entry.room),
            reported,
            full,
        )
        .unwrap();
        let rooms = selection.rooms.into_values().collect::<Vec<_>>();
        let changes = BTreeMap::new();
        let run = archive
            .start(
                &rooms,
                full,
                Some(SyncCheckpoint {
                    token: "invite-test",
                    fresh: full,
                    timeline: &changes,
                    omitted: &selection.omitted,
                }),
            )
            .unwrap();
        assert!(archive.rooms(&run).unwrap().iter().all(|room| {
            !room.info.membership.accessible() && room.state == ScanState::Skipped
        }));
        let published = finish(&mut archive, &run);
        let summaries = published.rooms().unwrap();
        let retained = summaries
            .iter()
            .find(|entry| entry.room.id == joined.id)
            .unwrap();
        assert_eq!(retained.room.membership, Membership::Invited);
        assert_eq!(retained.room.name, joined.name);
        assert_eq!(retained.status, "skipped");
        assert_eq!(retained.events, 1);
        assert_eq!(event_values(&published, &joined), original_events);
        let unseen = summaries
            .iter()
            .find(|entry| entry.room.id == new_invite.id)
            .unwrap();
        assert_eq!(unseen.status, "skipped");
        assert_eq!(unseen.events, 0);

        let reader = search::Reader::open(&root, None).unwrap();
        let mut hits = Vec::new();
        reader
            .visit_newest(
                &search::SearchQuery::parse("original").unwrap(),
                |message| {
                    hits.push(message.event_id.to_string());
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(hits, ["$original"]);
    }
    assert!(
        !root
            .join(format!("snapshots/{}.json", before.stamp().revision))
            .exists()
    );
}

#[test]
#[ignore = "synthetic storage and index benchmark"]
fn synthetic_archive_benchmark() {
    use std::time::Instant;
    for count in [8_000, 32_000, 150_000] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let mut room = info("!benchmark:example.test");
        let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
        let start = Instant::now();
        let run = archive
            .start(std::slice::from_ref(&room), false, None)
            .unwrap();
        for first in (0..count).step_by(1000) {
            let last = (first + 1000).min(count);
            let events = (first..last)
                .map(|n| message(&room, &format!("$benchmark{n}"), n))
                .collect::<Vec<_>>();
            let cursor = (last < count).then(|| last.to_string());
            archive
                .commit_page(&run, &room.id, &events, cursor.as_deref())
                .unwrap();
        }
        archive.publish_fixture(&run).unwrap();
        let initial = archive.published_snapshot().unwrap().unwrap();
        let publication_elapsed = start.elapsed();
        let start = Instant::now();
        search::ensure_current(&archive, &initial, &initial.rooms().unwrap(), None).unwrap();
        let rebuild_elapsed = start.elapsed();
        let start = Instant::now();
        let run = archive
            .start(std::slice::from_ref(&room), false, None)
            .unwrap();
        archive.commit_page(&run, &room.id, &[], None).unwrap();
        let stable = finish(&mut archive, &run);
        assert_eq!(stable.stamp().revision, initial.stamp().revision);
        let no_change = start.elapsed();
        let start = Instant::now();
        let run = archive
            .start(std::slice::from_ref(&room), false, None)
            .unwrap();
        archive
            .commit_page(&run, &room.id, &[message(&room, "$addition", count)], None)
            .unwrap();
        let added = finish(&mut archive, &run);
        assert_eq!(added.rooms().unwrap()[0].events, count as u64 + 1);
        let addition = start.elapsed();
        let start = Instant::now();
        room.name = Some("Renamed benchmark".into());
        let run = archive
            .start(std::slice::from_ref(&room), false, None)
            .unwrap();
        archive.commit_page(&run, &room.id, &[], None).unwrap();
        let renamed = finish(&mut archive, &run);
        assert_ne!(renamed.stamp().revision, added.stamp().revision);
        let metadata = start.elapsed();
        let start = Instant::now();
        let redaction = || {
            Event::from_raw(&room.id,json!({"event_id":"$removed","origin_server_ts":count+1,"sender":ACCOUNT,"type":"m.room.redaction","content":{"redacts":"$benchmark0"}})).unwrap().unwrap()
        };
        let run = archive
            .start(std::slice::from_ref(&room), false, None)
            .unwrap();
        archive
            .commit_page(&run, &room.id, &[redaction()], None)
            .unwrap();
        let redacted = finish(&mut archive, &run);
        let redaction_elapsed = start.elapsed();
        let start = Instant::now();
        let run = archive
            .start(std::slice::from_ref(&room), true, None)
            .unwrap();
        for first in (0..count).step_by(1000) {
            let last = (first + 1000).min(count);
            let events = (first..last)
                .map(|n| message(&room, &format!("$benchmark{n}"), n))
                .collect::<Vec<_>>();
            archive
                .commit_page(&run, &room.id, &events, Some(&format!("full-{last}")))
                .unwrap();
        }
        archive
            .commit_page(
                &run,
                &room.id,
                &[message(&room, "$addition", count), redaction()],
                None,
            )
            .unwrap();
        let rescanned = finish(&mut archive, &run);
        assert_eq!(rescanned.stamp().revision, redacted.stamp().revision);
        let full_scan = start.elapsed();

        let start = Instant::now();
        let reader = search::Reader::open(&root, None).unwrap();
        let mut hits = 0;
        let mut first_batch = None;
        reader
            .visit_newest(
                &search::SearchQuery::parse("room:benchmark").unwrap(),
                |_| {
                    hits += 1;
                    first_batch.get_or_insert(start.elapsed());
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(hits, count + 1);
        let search_elapsed = start.elapsed();
        drop(reader);
        drop(initial);
        drop(stable);
        drop(added);
        drop(renamed);
        drop(redacted);
        drop(rescanned);
        drop(archive);
        let db = storage::open_writer(&root, None, None).unwrap();
        db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        let db_bytes = std::fs::metadata(root.join(storage::FILE)).unwrap().len();
        let index_bytes = std::fs::read_dir(root.join("search"))
            .unwrap()
            .filter_map(std::result::Result::ok)
            .map(|entry| entry.path())
            .filter(|p| p.is_dir())
            .map(|p| {
                std::fs::read_dir(p.join("db"))
                    .unwrap()
                    .filter_map(std::result::Result::ok)
                    .map(|f| f.metadata().unwrap().len())
                    .sum::<u64>()
            })
            .sum::<u64>();
        eprintln!(
            "synthetic {count}: SQLite {db_bytes} B, Xapian {index_bytes} B, initial publication {publication_elapsed:?}, rebuild {rebuild_elapsed:?}, no change {no_change:?}, new event {addition:?}, metadata {metadata:?}, redaction {redaction_elapsed:?}, full rescan {full_scan:?}, first document {first_batch:?}, search {search_elapsed:?}"
        );
    }
}

#[test]
fn incremental_write_amplification_is_delta_bounded() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let mut room = info("!writes:example.test");
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let events = (0..8_000)
        .map(|n| message(&room, &format!("$write{n}"), n))
        .collect::<Vec<_>>();
    let run = archive
        .start(std::slice::from_ref(&room), false, None)
        .unwrap();
    archive.commit_page(&run, &room.id, &events, None).unwrap();
    drop(finish(&mut archive, &run));
    let wal = || std::fs::metadata(root.join("archive.sqlite3-wal")).map_or(0, |m| m.len());
    let measure = |archive: &mut Archive, room: &RoomInfo, events: &[Event], full: bool| {
        archive
            .db
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
            .unwrap();
        let run = archive
            .start(std::slice::from_ref(room), full, None)
            .unwrap();
        archive.commit_page(&run, &room.id, events, None).unwrap();
        drop(finish(archive, &run));
        wal()
    };
    let no_change = measure(&mut archive, &room, &[], false);
    assert!(no_change < 256 * 1024);
    let addition = message(&room, "$addition", 8000);
    let new_event = measure(&mut archive, &room, std::slice::from_ref(&addition), false);
    assert!(new_event < 1024 * 1024);
    room.name = Some("Metadata change".into());
    let metadata = measure(&mut archive, &room, &[], false);
    assert!(metadata < 256 * 1024);
    let redaction=Event::from_raw(&room.id,json!({"event_id":"$remove","origin_server_ts":8001,"sender":ACCOUNT,"type":"m.room.redaction","content":{"redacts":"$write0"}})).unwrap().unwrap();
    let redacted = measure(&mut archive, &room, std::slice::from_ref(&redaction), false);
    assert!(redacted < 1024 * 1024);
    let mut full = events;
    full.extend([addition, redaction]);
    let revision = archive
        .published_snapshot()
        .unwrap()
        .unwrap()
        .stamp()
        .revision;
    let rescan = measure(&mut archive, &room, &full, true);
    assert_eq!(
        archive
            .published_snapshot()
            .unwrap()
            .unwrap()
            .stamp()
            .revision,
        revision
    );
    eprintln!(
        "8k-event WAL bytes: no-change {no_change}, new event {new_event}, metadata {metadata}, redaction {redacted}, full rescan {rescan}"
    );
}

#[test]
fn sql_merge_matches_domain_policy_for_pending_and_published_events() {
    use crate::event::tests::{observation, reference_merge};
    use EventStatus::{Readable, Redacted, Undecryptable};

    for full_scan in [false, true] {
        for (old, observations) in [
            (
                (Readable, Some(3)),
                vec![(Undecryptable, Some(5)), (Undecryptable, None)],
            ),
            (
                (Readable, Some(3)),
                vec![(Undecryptable, Some(1)), (Readable, None)],
            ),
            (
                (Readable, Some(3)),
                vec![(Undecryptable, Some(0)), (Readable, None)],
            ),
            (
                (Undecryptable, Some(1)),
                vec![(Readable, None), (Undecryptable, Some(2))],
            ),
            (
                (Readable, None),
                vec![(Readable, Some(0)), (Undecryptable, None)],
            ),
            ((Readable, None), vec![(Readable, None), (Readable, None)]),
            (
                (Readable, Some(2)),
                vec![(Redacted, Some(1)), (Readable, Some(3))],
            ),
            (
                (Redacted, None),
                vec![(Readable, Some(2)), (Undecryptable, Some(0))],
            ),
        ] {
            let temp = tempfile::tempdir().unwrap();
            let room = info("!domain:example.test");
            let rooms = std::slice::from_ref(&room);
            let mut archive = Archive::open(&temp.path().join("archive"), ACCOUNT, SERVER).unwrap();
            let run = archive.start(rooms, false, None).unwrap();
            let mut expected = observation("$root", old.0, old.1, "original");
            archive
                .commit_page(
                    &run,
                    &room.id,
                    &[expected.clone(), message(&room, "$boundary", 100)],
                    None,
                )
                .unwrap();
            archive.publish_fixture(&run).unwrap();
            let run = archive.start(rooms, full_scan, None).unwrap();
            let mut pending = None;
            for (i, (status, count)) in observations.into_iter().enumerate() {
                let event = observation("$root", status, count, &format!("observation-{i}"));
                expected = reference_merge(expected, event.clone());
                pending = Some(match pending {
                    Some(prior) => reference_merge(prior, event.clone()),
                    None => event.clone(),
                });
                archive
                    .commit_page(&run, &room.id, &[event], Some(&format!("page-{i}")))
                    .unwrap();
                if full_scan {
                    let (record, count): (String, Option<i64>) = archive
                        .db
                        .query_row(
                            "SELECT record,thread_count FROM pending_events WHERE event_id='$root'",
                            [],
                            |row| Ok((row.get(0)?, row.get(1)?)),
                        )
                        .unwrap();
                    let mut actual: Event = serde_json::from_str(&record).unwrap();
                    actual.thread_count = count;
                    assert_eq!(
                        serde_json::to_value(actual).unwrap(),
                        serde_json::to_value(pending.as_ref().unwrap()).unwrap()
                    );
                }
                let missing = archive.threads_to_backfill(&run, &room.id).unwrap();
                assert_eq!(
                    !missing.is_empty(),
                    expected.thread_count.is_some_and(|n| n > 0)
                );
            }
            archive.commit_page(&run, &room.id, &[], None).unwrap();
            archive.publish_fixture(&run).unwrap();
            let snapshot = archive.published_snapshot().unwrap().unwrap();
            let actual = snapshot
                .event(&room.id, matrix_sdk::ruma::event_id!("$root"))
                .unwrap()
                .unwrap();
            assert_eq!(
                serde_json::to_value(actual).unwrap(),
                serde_json::to_value(expected).unwrap()
            );
        }
    }
}

#[test]
fn v6_upgrade_preserves_pending_observations_and_removes_legacy_bundles() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let room = info("!thread:example.test");
    let rooms = std::slice::from_ref(&room);
    let root_id = matrix_sdk::ruma::event_id!("$root");
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let mut parent = message(&room, "$root", 1);
    parent.raw["unsigned"] = json!({"m.relations":{"m.thread":{"count":1,"latest_event":{"content":{"body":"obsolete body"}}}}});
    let mut reply = message(&room, "$reply", 2);
    reply.raw["content"]["m.relates_to"] = json!({"rel_type":"m.thread","event_id":"$root"});
    let run = archive.start(rooms, false, None).unwrap();
    archive
        .commit_page(&run, &room.id, &[parent.clone(), reply], None)
        .unwrap();
    let before = finish(&mut archive, &run);
    let mut pending = parent.clone();
    pending.raw["unsigned"]["m.relations"]["m.thread"]["count"] = json!(0);
    let timeline = BTreeMap::from([(room.id.clone(), vec![pending.clone()])]);
    let run = archive
        .start(
            rooms,
            false,
            Some(SyncCheckpoint {
                token: "after-upgrade",
                fresh: false,
                timeline: &timeline,
                omitted: &Default::default(),
            }),
        )
        .unwrap();
    archive
        .commit_page(&run, &room.id, &[], Some("saved-cursor"))
        .unwrap();
    storage::stage_redaction(&archive.db, room.id.as_str(), "$reply").unwrap();
    archive
        .db
        .execute(
            "UPDATE events SET record=?1 WHERE event_id='$root'",
            [serde_json::to_string(&parent).unwrap()],
        )
        .unwrap();
    archive
        .db
        .execute(
            "UPDATE pending_events SET record=?1 WHERE event_id='$root'",
            [serde_json::to_string(&pending).unwrap()],
        )
        .unwrap();
    archive
        .db
        .execute(
            "UPDATE pending_rooms SET sync_events=?1",
            [serde_json::to_string(&vec![pending]).unwrap()],
        )
        .unwrap();
    drop(before);
    archive
        .db
        .execute_batch(
            "DROP INDEX event_replacements;
        ALTER TABLE events DROP COLUMN thread_count;
        ALTER TABLE events DROP COLUMN thread_root;
        ALTER TABLE events DROP COLUMN replacement_target;
        ALTER TABLE pending_events DROP COLUMN thread_count;
        ALTER TABLE pending_events DROP COLUMN thread_root;
        ALTER TABLE pending_events DROP COLUMN replacement_target;
        PRAGMA user_version=6;",
        )
        .unwrap();
    downgrade_pending_v7(&archive.db);
    // A malformed legacy record must roll back the entire migration.
    let original: String = archive
        .db
        .query_row(
            "SELECT record FROM pending_events WHERE event_id='$root'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    archive
        .db
        .execute(
            "UPDATE pending_events SET record='{}' WHERE event_id='$root'",
            [],
        )
        .unwrap();
    drop(archive);
    assert!(Archive::open(&root, ACCOUNT, SERVER).is_err());
    let raw = Connection::open(root.join(storage::FILE)).unwrap();
    assert_eq!(
        raw.pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))
            .unwrap(),
        6
    );
    assert!(raw.prepare("SELECT thread_count FROM events").is_err());
    raw.execute(
        "UPDATE pending_events SET record=?1 WHERE event_id='$root'",
        [original],
    )
    .unwrap();
    drop(raw);
    assert!(storage::open_read(&root).is_err());
    search::rebuild_local(&root, Some(ACCOUNT)).unwrap();
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let snapshot = archive.published_snapshot().unwrap().unwrap();
    let published = snapshot.event(&room.id, root_id).unwrap().unwrap();
    assert_eq!(published.thread_count, Some(1));
    assert!(!published.raw.to_string().contains("obsolete body"));
    let resumed = archive.start(rooms, false, None).unwrap();
    assert_eq!(resumed.id, run.id);
    assert_eq!(resumed.sync_token.as_deref(), Some("after-upgrade"));
    let cursor: String = archive
        .db
        .query_row("SELECT cursor FROM pending_rooms", [], |row| row.get(0))
        .unwrap();
    assert_eq!(cursor, "saved-cursor");
    assert!(
        archive
            .threads_to_backfill(&resumed, &room.id)
            .unwrap()
            .is_empty()
    );
    archive.reset_room(&resumed, &room.id).unwrap();
    archive.commit_page(&resumed, &room.id, &[], None).unwrap();
    assert!(
        archive
            .threads_to_backfill(&resumed, &room.id)
            .unwrap()
            .is_empty()
    );
    let snapshot = finish(&mut archive, &resumed);
    assert_eq!(
        snapshot
            .event(&room.id, root_id)
            .unwrap()
            .unwrap()
            .thread_count,
        Some(0)
    );
    assert_eq!(
        snapshot
            .event(&room.id, matrix_sdk::ruma::event_id!("$reply"))
            .unwrap()
            .unwrap()
            .status,
        EventStatus::Redacted
    );
    assert_eq!(
        archive.published_token().unwrap().as_deref(),
        Some("after-upgrade")
    );
    snapshot.validate_all().unwrap();
}

#[test]
fn stamp_inspection_does_not_load_room_or_event_records() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let room = info("!identity:example.test");
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();

    let (identity, revision) = ArchiveIdentity::inspect(&root, Some(ACCOUNT)).unwrap();
    assert_eq!(identity.account.as_str(), ACCOUNT);
    assert_eq!(identity.homeserver, SERVER);
    assert_eq!(revision, None);
    assert!(PublishedStamp::load(&root, None).unwrap().is_none());
    assert!(archive.published_snapshot().unwrap().is_none());

    let run = archive
        .start(std::slice::from_ref(&room), false, None)
        .unwrap();
    archive
        .commit_page(&run, &room.id, &[message(&room, "$one", 1)], None)
        .unwrap();
    let (publication, snapshot) = finish_publication(&mut archive, &run);
    assert_eq!(publication.stamp.identity, identity);
    assert_eq!(publication.stamp.revision, run.id);
    drop(snapshot);

    archive
        .db
        .execute("UPDATE rooms SET info='{}'", [])
        .unwrap();
    archive
        .db
        .execute("UPDATE events SET record='{}'", [])
        .unwrap();
    let stamp = PublishedStamp::load(&root, Some(ACCOUNT)).unwrap().unwrap();
    assert_eq!(stamp, publication.stamp);
    assert!(PublishedStamp::load(&root, Some("@bob:example.test")).is_err());

    let snapshot = PublishedSnapshot::load(&root, None).unwrap().unwrap();
    assert_eq!(snapshot.stamp(), &stamp);
    assert!(snapshot.rooms().is_err());
    assert!(
        snapshot
            .event(&room.id, matrix_sdk::ruma::event_id!("$one"))
            .is_err()
    );
    drop(snapshot);

    let reader = search::Reader::open(&root, None).unwrap();
    assert!(
        reader
            .message(&room.id, matrix_sdk::ruma::event_id!("$one"))
            .unwrap()
            .is_some()
    );
    let busy: i64 = archive
        .db
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
        .unwrap();
    assert_eq!(busy, 0);
}

#[test]
fn publication_results_distinguish_metadata_changes_events_and_deletions() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let mut rooms = [info("!a:example.test"), info("!b:example.test")];
    let a = rooms[0].id.clone();
    let b = rooms[1].id.clone();
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let run = archive.start(&rooms, false, None).unwrap();
    for room in &rooms {
        archive
            .commit_page(&run, &room.id, &[message(room, "$one", 1)], None)
            .unwrap();
    }
    let (initial, old_snapshot) = finish_publication(&mut archive, &run);
    assert_eq!(initial.previous_revision, None);
    assert_eq!(initial.stamp.revision, run.id);
    assert_eq!(initial.changed_rooms, [a.clone(), b.clone()]);
    assert_eq!(initial.event_rooms, initial.changed_rooms);
    assert_eq!(initial.rooms, old_snapshot.rooms().unwrap());
    assert!(!initial.partial());
    let first_index = search::Reader::open(&root, None).unwrap().revision();
    let run = archive.start(&rooms, false, None).unwrap();
    for room in &rooms {
        archive.commit_page(&run, &room.id, &[], None).unwrap();
    }
    let (unchanged, snapshot) = finish_publication(&mut archive, &run);
    assert_eq!(unchanged.previous_stamp().as_ref(), Some(&initial.stamp));
    assert_eq!(unchanged.stamp, initial.stamp);
    assert!(unchanged.changed_rooms.is_empty() && unchanged.event_rooms.is_empty());
    assert_eq!(
        first_index,
        search::Reader::open(&root, None).unwrap().revision()
    );
    drop(snapshot);

    rooms[0].name = Some("Renamed".into());
    let run = archive.start(&rooms, false, None).unwrap();
    for room in &rooms {
        archive.commit_page(&run, &room.id, &[], None).unwrap();
    }
    let metadata = archive.publish_fixture(&run).unwrap();
    let current = archive.published_snapshot().unwrap().unwrap();
    assert_eq!(metadata.previous_revision, Some(initial.stamp.revision));
    assert_eq!(metadata.stamp.revision, run.id);
    assert_eq!(metadata.changed_rooms.as_slice(), std::slice::from_ref(&a));
    assert!(metadata.event_rooms.is_empty());
    assert!(search::advance_to(&archive, &initial, &current, None).is_err());
    search::advance_to(&archive, &metadata, &current, None).unwrap();
    let reader = search::Reader::open(&root, None).unwrap();
    assert!(reader.revision().same_generation(first_index));
    assert_eq!(
        reader
            .rooms()
            .unwrap()
            .iter()
            .find(|room| room.info.id == a)
            .unwrap()
            .label(),
        "Renamed"
    );
    assert_eq!(old_snapshot.rooms().unwrap(), initial.rooms);
    assert_eq!(current.rooms().unwrap(), metadata.rooms);
    drop(current);

    let run = archive.start(&rooms, true, None).unwrap();
    archive.commit_page(&run, &a, &[], None).unwrap();
    archive
        .commit_page(&run, &b, &[message(&rooms[1], "$one", 1)], None)
        .unwrap();
    let (deleted, current) = finish_publication(&mut archive, &run);
    assert_eq!(deleted.previous_stamp().as_ref(), Some(&metadata.stamp));
    assert_eq!(deleted.changed_rooms.as_slice(), std::slice::from_ref(&a));
    assert_eq!(deleted.event_rooms.as_slice(), std::slice::from_ref(&a));
    let id = matrix_sdk::ruma::event_id!("$one");
    assert!(current.event(&a, id).unwrap().is_none());
    assert!(old_snapshot.event(&a, id).unwrap().is_some());
    assert!(current.event(&b, id).unwrap().is_some());
    let delta = search::Reader::open(&root, None).unwrap();
    assert!(delta.message(&a, id).unwrap().is_none());
    assert!(delta.message(&b, id).unwrap().is_some());
    assert!(search::advance_to(&archive, &metadata, &old_snapshot, None).is_err());
    drop(archive);
    search::rebuild_local(&root, None).unwrap();
    let rebuilt = search::Reader::open(&root, None).unwrap();
    assert_eq!(delta.rooms().unwrap(), rebuilt.rooms().unwrap());
    for room in [&a, &b] {
        assert_eq!(
            delta.timeline(room, None, None).unwrap(),
            rebuilt.timeline(room, None, None).unwrap()
        );
    }
}

fn downgrade_pending_v7(db: &Connection) {
    db.execute_batch("PRAGMA foreign_keys=OFF;
        CREATE TABLE legacy_pending_rooms (
            room_id TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES pending_run(run_id) ON DELETE CASCADE,
            info TEXT NOT NULL, cursor TEXT, done INTEGER NOT NULL DEFAULT 0,
            restarted INTEGER NOT NULL DEFAULT 0, error TEXT, check_history INTEGER NOT NULL DEFAULT 1,
            sync_events TEXT NOT NULL DEFAULT '[]'
        ) WITHOUT ROWID;
        INSERT INTO legacy_pending_rooms SELECT room_id,run_id,info,cursor,state IN ('threads','finished'),restart_used,error,plan!='preserve',sync_events FROM pending_rooms;
        DROP TABLE pending_rooms;
        ALTER TABLE legacy_pending_rooms RENAME TO pending_rooms;
        PRAGMA foreign_keys=ON;").unwrap();
}

#[tokio::test]
async fn pending_history_and_threads_are_resumable_but_not_publishable() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let room = info("!thread:example.test");
    let rooms = std::slice::from_ref(&room);
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let original = archive.start(rooms, false, None).unwrap();
    archive
        .commit_page(&original, &room.id, &[message(&room, "$old", 1)], None)
        .unwrap();
    archive.finish_threads(&original, &room.id).unwrap();
    let before = archive.publish(&original, None).unwrap();
    let mut parent = message(&room, "$root", 2);
    parent.thread_count = Some(2);
    let reply = |id, ts| {
        let mut event = message(&room, id, ts);
        event.raw["content"]["m.relates_to"] = json!({"rel_type":"m.thread","event_id":"$root"});
        event
    };
    let run = archive
        .start(
            rooms,
            true,
            Some(SyncCheckpoint {
                token: "original-checkpoint",
                fresh: true,
                timeline: &Default::default(),
                omitted: &Default::default(),
            }),
        )
        .unwrap();
    for invalid in [
        "UPDATE pending_rooms SET plan='preserve'",
        "UPDATE pending_rooms SET state='finished',cursor='invalid'",
        "UPDATE pending_rooms SET state='threads',restart_used=1",
        "UPDATE pending_rooms SET state='failed'",
    ] {
        assert!(archive.db.execute(invalid, []).is_err());
    }
    assert!(archive.publish(&run, None).is_err());
    assert!(
        archive
            .commit_thread(
                &run,
                &room.id,
                matrix_sdk::ruma::event_id!("$root"),
                &[],
                ThreadPageEnd::Exhausted { empty: false }
            )
            .is_err()
    );
    assert!(archive.finish_threads(&run, &room.id).is_err());
    let state = archive
        .commit_page(&run, &room.id, &[parent], Some("cursor"))
        .unwrap();
    drop(archive);
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let resumed = archive.start(rooms, true, None).unwrap();
    assert_eq!(resumed.id, run.id);
    assert_eq!(
        archive.room_progress(&resumed, &room.id).unwrap().state,
        state
    );
    assert_eq!(
        archive.commit_page(&resumed, &room.id, &[], None).unwrap(),
        ScanState::Threads { root: None }
    );
    assert!(archive.commit_page(&resumed, &room.id, &[], None).is_err());
    assert!(archive.reset_room(&resumed, &room.id).is_err());
    assert!(archive.publish(&resumed, None).is_err());
    archive
        .commit_thread(
            &resumed,
            &room.id,
            matrix_sdk::ruma::event_id!("$root"),
            &[reply("$one", 3), reply("$two", 4)],
            ThreadPageEnd::More,
        )
        .unwrap();
    assert!(archive.finish_threads(&resumed, &room.id).is_err());
    assert_eq!(
        archive.published_snapshot().unwrap().unwrap().stamp(),
        &before.stamp
    );
    drop(archive);
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let resumed = archive.start(rooms, true, None).unwrap();
    assert_eq!(resumed.id, run.id);
    assert_eq!(resumed.sync_token.as_deref(), Some("original-checkpoint"));
    assert_eq!(
        archive.room_progress(&resumed, &room.id).unwrap().state,
        ScanState::Threads {
            root: Some(matrix_sdk::ruma::event_id!("$root").to_owned())
        }
    );
    assert_eq!(
        archive
            .threads_to_backfill(&resumed, &room.id)
            .unwrap()
            .len(),
        1
    );
    assert!(archive.finish_threads(&resumed, &room.id).is_err());
    assert!(
        archive
            .commit_thread(
                &resumed,
                &room.id,
                matrix_sdk::ruma::event_id!("$different"),
                &[],
                ThreadPageEnd::Exhausted { empty: false }
            )
            .is_err()
    );
    let mut requests = 0;
    crate::export::scan_threads(&mut archive, &resumed, &room.id, |root, cursor| {
        assert_eq!(root, matrix_sdk::ruma::event_id!("$root"));
        assert!(cursor.is_none());
        requests += 1;
        std::future::ready(Ok(matrix_sdk::room::Relations {
            chunk: vec![
                matrix_sdk::deserialized_responses::TimelineEvent::from_plaintext(
                    matrix_sdk::ruma::serde::Raw::from_json_string(
                        reply("$three", 5).raw.to_string(),
                    )
                    .unwrap(),
                ),
            ],
            prev_batch_token: None,
            next_batch_token: None,
            recursion_depth: None,
        }))
    })
    .await
    .unwrap();
    assert_eq!(requests, 1);
    assert!(
        archive
            .commit_thread(
                &resumed,
                &room.id,
                matrix_sdk::ruma::event_id!("$root"),
                &[],
                ThreadPageEnd::Exhausted { empty: false }
            )
            .is_err()
    );
    assert!(
        archive
            .room_error(&resumed, &room.id, "late failure")
            .is_err()
    );
    let publication = archive.publish(&resumed, None).unwrap();
    assert_eq!(publication.previous_revision, Some(before.stamp.revision));
    assert_eq!(publication.event_rooms, std::slice::from_ref(&room.id));
    assert_eq!(publication.rooms[0].events, 4);
    assert_eq!(publication.rooms[0].status, "complete");
    assert_eq!(
        archive.published_token().unwrap().as_deref(),
        Some("original-checkpoint")
    );
    let snapshot = archive.published_snapshot().unwrap().unwrap();
    assert!(
        snapshot
            .event(&room.id, matrix_sdk::ruma::event_id!("$old"))
            .unwrap()
            .is_none()
    );
}

#[test]
fn resumed_full_scans_inherit_history_after_inventory_or_membership_change() {
    for finished in [false, true] {
        for change in ["omitted", "left", "invited"] {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path().join("archive");
            let room = info("!room:example.test");
            let rooms = std::slice::from_ref(&room);
            let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
            let baseline = archive.start(rooms, false, None).unwrap();
            archive
                .commit_page(&baseline, &room.id, &[message(&room, "$old", 1)], None)
                .unwrap();
            archive.publish_fixture(&baseline).unwrap();
            let run = archive.start(rooms, true, None).unwrap();
            archive
                .commit_page(&run, &room.id, &[message(&room, "$new", 2)], None)
                .unwrap();
            if finished {
                archive.finish_threads(&run, &room.id).unwrap();
            }
            drop(archive);
            let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
            let mut current = room.clone();
            let mut omitted = BTreeSet::new();
            match change {
                "omitted" => {
                    omitted.insert(room.id.clone());
                }
                "left" => current.membership = Membership::Left,
                "invited" => current.membership = Membership::Invited,
                _ => unreachable!(),
            }
            let resumed = archive
                .start(
                    &[current],
                    true,
                    Some(SyncCheckpoint {
                        token: "later",
                        fresh: true,
                        timeline: &Default::default(),
                        omitted: &omitted,
                    }),
                )
                .unwrap();
            assert_eq!(resumed.id, run.id);
            assert!(matches!(
                archive.room_progress(&resumed, &room.id).unwrap().state,
                ScanState::Failed(_)
            ));
            let publication = archive.publish(&resumed, None).unwrap();
            assert_eq!(publication.rooms[0].status, "partial");
            assert_eq!(publication.rooms[0].events, 2);
        }
    }
}

#[test]
fn v7_migration_retains_pending_states_and_requires_thread_completion() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let rooms = [
        info("!history:example.test"),
        info("!threads:example.test"),
        info("!failed:example.test"),
        RoomInfo {
            membership: Membership::Invited,
            ..info("!skipped:example.test")
        },
    ];
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let run = archive
        .start(
            &rooms,
            true,
            Some(SyncCheckpoint {
                token: "checkpoint",
                fresh: true,
                timeline: &Default::default(),
                omitted: &Default::default(),
            }),
        )
        .unwrap();
    let id = &rooms[0].id;
    let target = message(&rooms[0], "$target", 1);
    archive
        .commit_page(&run, id, std::slice::from_ref(&target), Some("expired"))
        .unwrap();
    archive.reset_room(&run, id).unwrap();
    archive
        .commit_page(&run, id, &[target], Some("restarted"))
        .unwrap();
    storage::stage_redaction(&archive.db, id.as_str(), "$target").unwrap();
    archive.commit_page(&run, &rooms[1].id, &[], None).unwrap();
    archive.finish_threads(&run, &rooms[1].id).unwrap(); // v7 could only record history completion.
    archive
        .room_error(&run, &rooms[2].id, "unavailable")
        .unwrap();
    downgrade_pending_v7(&archive.db);
    archive.db.pragma_update(None, "user_version", 7).unwrap();
    drop(archive);
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let resumed = archive.start(&rooms, true, None).unwrap();
    assert_eq!(resumed.id, run.id);
    assert_eq!(resumed.sync_token.as_deref(), Some("checkpoint"));
    for (room, state) in rooms.iter().zip([
        ScanState::History {
            cursor: Some("restarted".into()),
            restart_used: true,
        },
        ScanState::Threads { root: None },
        ScanState::Failed("unavailable".into()),
        ScanState::Skipped,
    ]) {
        assert_eq!(
            archive.room_progress(&resumed, &room.id).unwrap().state,
            state
        );
    }
    assert!(archive.reset_room(&resumed, id).is_err());
    assert!(archive.publish(&resumed, None).is_err());
    archive.commit_page(&resumed, id, &[], None).unwrap();
    archive.finish_threads(&resumed, id).unwrap();
    archive.finish_threads(&resumed, &rooms[1].id).unwrap();
    archive.publish(&resumed, None).unwrap();
    assert_eq!(
        archive.published_token().unwrap().as_deref(),
        Some("checkpoint")
    );
    assert_eq!(
        archive
            .published_snapshot()
            .unwrap()
            .unwrap()
            .event(id, matrix_sdk::ruma::event_id!("$target"))
            .unwrap()
            .unwrap()
            .status,
        EventStatus::Redacted
    );
}

#[test]
fn redactions_on_resume_reopen_a_finished_thread_scan() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let room = info("!thread:example.test");
    let rooms = std::slice::from_ref(&room);
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let baseline = archive.start(rooms, false, None).unwrap();
    archive
        .commit_page(&baseline, &room.id, &[message(&room, "$old", 1)], None)
        .unwrap();
    archive.publish_fixture(&baseline).unwrap();
    let run = archive.start(rooms, true, None).unwrap();
    let mut parent = message(&room, "$root", 2);
    parent.thread_count = Some(1);
    let mut reply = message(&room, "$reply", 3);
    reply.raw["content"]["m.relates_to"] = json!({"rel_type":"m.thread","event_id":"$root"});
    archive
        .commit_page(&run, &room.id, &[parent, reply], None)
        .unwrap();
    archive.finish_threads(&run, &room.id).unwrap();
    assert_eq!(
        archive.room_progress(&run, &room.id).unwrap().state,
        ScanState::Finished
    );
    drop(archive);
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let redaction = Event::from_raw(
        &room.id,
        json!({
            "event_id":"$redaction","sender":ACCOUNT,"origin_server_ts":4,
            "type":"m.room.redaction","content":{"redacts":"$reply"}
        }),
    )
    .unwrap()
    .unwrap();
    let timeline = BTreeMap::from([(room.id.clone(), vec![redaction])]);
    let resumed = archive
        .start(
            rooms,
            true,
            Some(SyncCheckpoint {
                token: "later",
                fresh: true,
                timeline: &timeline,
                omitted: &Default::default(),
            }),
        )
        .unwrap();
    assert_eq!(resumed.id, run.id);
    assert_eq!(
        archive.room_progress(&resumed, &room.id).unwrap().state,
        ScanState::Threads { root: None }
    );
    assert!(archive.publish(&resumed, None).is_err());
    archive.finish_threads(&resumed, &room.id).unwrap();
    let publication = archive.publish(&resumed, None).unwrap();
    assert_eq!(publication.rooms[0].status, "partial");
    let snapshot = archive.published_snapshot().unwrap().unwrap();
    assert!(
        snapshot
            .event(&room.id, matrix_sdk::ruma::event_id!("$old"))
            .unwrap()
            .is_some()
    );
    assert_eq!(
        snapshot
            .event(&room.id, matrix_sdk::ruma::event_id!("$reply"))
            .unwrap()
            .unwrap()
            .status,
        EventStatus::Redacted
    );
}

#[test]
fn pending_only_rooms_are_omitted_only_by_a_fresh_inventory() {
    for fresh in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let old = info("!old:example.test");
        let new = info("!new:example.test");
        let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
        let run = archive
            .start(std::slice::from_ref(&old), false, None)
            .unwrap();
        archive.commit_page(&run, &old.id, &[], None).unwrap();
        archive.publish_fixture(&run).unwrap();
        let run = archive
            .start(
                &[old.clone(), new.clone()],
                false,
                Some(SyncCheckpoint {
                    token: "first",
                    fresh: false,
                    timeline: &Default::default(),
                    omitted: &Default::default(),
                }),
            )
            .unwrap();
        let state = archive
            .commit_page(&run, &new.id, &[message(&new, "$new", 1)], Some("cursor"))
            .unwrap();
        drop(archive);
        let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
        let resumed = archive
            .start(
                std::slice::from_ref(&old),
                false,
                Some(SyncCheckpoint {
                    token: "later",
                    fresh,
                    timeline: &Default::default(),
                    omitted: &Default::default(),
                }),
            )
            .unwrap();
        assert_eq!(resumed.id, run.id);
        assert_eq!(resumed.sync_token.as_deref(), Some("first"));
        let actual = archive.room_progress(&resumed, &new.id).unwrap().state;
        if fresh {
            assert!(matches!(actual, ScanState::Failed(_)));
        } else {
            assert_eq!(actual, state);
            archive.commit_page(&resumed, &new.id, &[], None).unwrap();
            archive.finish_threads(&resumed, &new.id).unwrap();
        }
        let publication = archive.publish(&resumed, None).unwrap();
        let summary = publication
            .rooms
            .iter()
            .find(|room| room.room.id == new.id)
            .unwrap();
        assert_eq!(summary.events, 1);
        assert_eq!(summary.status, if fresh { "partial" } else { "complete" });
    }
}

#[test]
fn published_v7_archive_and_current_index_remain_readable_before_upgrade() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let room = info("!room:example.test");
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let run = archive
        .start(std::slice::from_ref(&room), false, None)
        .unwrap();
    archive
        .commit_page(&run, &room.id, &[message(&room, "$old", 1)], None)
        .unwrap();
    let snapshot = finish(&mut archive, &run);
    let stamp = snapshot.stamp().clone();
    drop(snapshot);
    let revision = search::Reader::open(&root, None).unwrap().revision();
    downgrade_pending_v7(&archive.db);
    archive.db.pragma_update(None, "user_version", 7).unwrap();
    drop(archive);

    assert_eq!(
        PublishedStamp::load(&root, Some(ACCOUNT)).unwrap().unwrap(),
        stamp
    );
    assert_eq!(
        search::Reader::open(&root, None).unwrap().revision(),
        revision
    );
    let archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    assert_eq!(
        archive.published_snapshot().unwrap().unwrap().stamp(),
        &stamp
    );
    assert_eq!(
        search::Reader::open(&root, None).unwrap().revision(),
        revision
    );
    assert_eq!(
        archive
            .db
            .pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
            .unwrap(),
        storage::VERSION
    );
}
