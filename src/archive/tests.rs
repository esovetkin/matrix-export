use std::sync::atomic::AtomicBool;

use serde_json::json;

use super::*;
use crate::{
    matrix::{EventStatus, Membership},
    search,
};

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

fn finish(archive: &mut Archive, run: &Run) -> PublishedArchive {
    let before = archive.published_snapshot().unwrap();
    archive.publish(run, None).unwrap();
    let after = archive.published_snapshot().unwrap().unwrap();
    search::advance_to(archive, before.as_ref(), &after, None).unwrap();
    archive.collect_after_index(&after).unwrap();
    after
}

fn event_values(snapshot: &PublishedArchive, room: &RoomInfo) -> Vec<serde_json::Value> {
    let mut values = Vec::new();
    snapshot
        .reader()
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
    let revision = search::Reader::open(&root, None).unwrap().revision;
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
        assert!(first.same_source(&finish(&mut archive, &run)));
        assert_eq!(
            archive.published_token().unwrap().as_deref(),
            Some(token.as_str())
        );
    }
    assert_eq!(
        search::Reader::open(&root, None).unwrap().revision,
        revision
    );
    room.name = Some("Renamed".into());
    let run = archive
        .start(std::slice::from_ref(&room), false, None)
        .unwrap();
    archive.commit_page(&run, &room.id, &[], None).unwrap();
    let next = finish(&mut archive, &run);
    assert_ne!(first.run_id, next.run_id);
    assert_eq!(event_values(&first, &room), event_values(&next, &room));
    let run = archive
        .start(std::slice::from_ref(&room), true, None)
        .unwrap();
    archive.commit_page(&run, &room.id, &events, None).unwrap();
    assert!(next.same_source(&finish(&mut archive, &run)));
    let run = archive
        .start(std::slice::from_ref(&room), false, None)
        .unwrap();
    archive
        .commit_page(&run, &room.id, &[message(&room, "$later", 500)], None)
        .unwrap();
    archive.publish(&run, None).unwrap();
    let current = archive.published_snapshot().unwrap().unwrap();
    assert!(
        search::advance_to(
            &archive,
            Some(&next),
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
    assert!(archive.rooms(&resumed).unwrap()[0].done);
    let published = finish(&mut archive, &resumed);
    assert_eq!(archive.published_token().unwrap().as_deref(), Some("s2"));
    published
        .reader()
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
    assert_eq!(initial.rooms[0].undecryptable, 1);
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
    );
    let mixed = finish(&mut archive, &run);
    assert_eq!(mixed.rooms[0].status, "partial");
    assert!(mixed.rooms[0].error.is_none());
    assert_eq!(mixed.rooms[0].events, 4);
    assert_eq!(mixed.rooms[0].undecryptable, 1);
    mixed.reader().validate_all().unwrap();
    let reader = search::Reader::open(&root, Some(ACCOUNT)).unwrap();
    for (id, status, body) in [
        ("$retained", EventStatus::Readable, "$retained"),
        ("$recovered", EventStatus::Readable, "$recovered"),
        ("$redacted", EventStatus::Redacted, ""),
        ("$new-locked", EventStatus::Undecryptable, ""),
    ] {
        let id = matrix_sdk::ruma::EventId::parse(id).unwrap();
        let stored = mixed.reader().event(&room.id, &id).unwrap().unwrap();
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
    assert!(mixed.reader().event(&room.id, omitted).unwrap().is_none());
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
    assert!(mixed.same_source(&finish(&mut archive, &run)));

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
    assert_eq!(complete.rooms[0].status, "complete");
    assert_eq!(complete.rooms[0].events, 2);
    assert_eq!(complete.rooms[0].undecryptable, 0);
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
        let count_path = "/unsigned/m.relations/m.thread/count";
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
        assert_eq!(archive.missing_threads(&run, &room.id).unwrap(), [root_id]);
        archive
            .commit_thread(&run, &room.id, &[reply("$two", 3)])
            .unwrap();
        assert!(archive.missing_threads(&run, &room.id).unwrap().is_empty());
        let increased = finish(&mut archive, &run);
        assert_ne!(initial.run_id, increased.run_id);
        assert_eq!(increased.rooms[0].events, 3);
        assert_eq!(increased.rooms[0].status, "complete");
        let stored = increased
            .reader()
            .event(&room.id, root_id)
            .unwrap()
            .unwrap();
        assert_eq!(stored.status, EventStatus::Readable);
        assert_eq!(stored.raw.pointer(count_path), Some(&json!(2)));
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
        assert!(archive.missing_threads(&run, &room.id).unwrap().is_empty());
        let decreased = finish(&mut archive, &run);
        assert_ne!(increased.run_id, decreased.run_id);
        assert_eq!(decreased.rooms[0].status, "complete");
        assert_eq!(decreased.rooms[0].undecryptable, 0);
        assert_eq!(decreased.rooms[0].events, if full_scan { 2 } else { 3 });
        let stored = decreased
            .reader()
            .event(&room.id, root_id)
            .unwrap()
            .unwrap();
        assert_eq!(stored.status, EventStatus::Readable);
        assert_eq!(stored.raw.pointer(count_path), Some(&json!(1)));
        assert_eq!(stored.raw["content"]["body"], "$root");
        let reader = search::Reader::open(&root, Some(ACCOUNT)).unwrap();
        assert_eq!(
            reader.message(&room.id, root_id).unwrap().unwrap().body,
            "$root"
        );
        drop(reader);

        let run = archive.start(rooms, full_scan, None).unwrap();
        let mut no_count = parent(0, true);
        no_count.raw.as_object_mut().unwrap().remove("unsigned");
        archive
            .commit_page(&run, &room.id, &[no_count, reply("$one", 2)], None)
            .unwrap();
        assert!(archive.missing_threads(&run, &room.id).unwrap().is_empty());
        assert!(decreased.same_source(&finish(&mut archive, &run)));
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
        event.raw["unsigned"] = json!({"m.relations":{"m.thread":{"count":count}}});
        if encrypted {
            event.raw["type"] = json!("m.room.encrypted");
            event.raw["content"] = json!({"ciphertext":"fixture"});
        }
        Event::from_raw(&room.id, event.raw).unwrap().unwrap()
    };
    archive
        .commit_page(&run, &room.id, &[parent(json!(0), false)], Some("next"))
        .unwrap();
    assert!(archive.missing_threads(&run, &room.id).unwrap().is_empty());
    archive
        .commit_page(&run, &room.id, &[parent(json!(2), true)], None)
        .unwrap();
    assert_eq!(archive.missing_threads(&run, &room.id).unwrap(), [root_id]);
    for invalid in [json!(null), json!(-1), json!("0"), json!(false), json!(0.5)] {
        archive
            .commit_thread(&run, &room.id, &[parent(invalid, true)])
            .unwrap();
        assert_eq!(archive.missing_threads(&run, &room.id).unwrap(), [root_id]);
    }
    archive
        .commit_thread(&run, &room.id, &[message(&room, "$root", 1)])
        .unwrap();
    assert_eq!(archive.missing_threads(&run, &room.id).unwrap(), [root_id]);
    archive
        .commit_thread(&run, &room.id, &[parent(json!(0), true)])
        .unwrap();
    assert!(archive.missing_threads(&run, &room.id).unwrap().is_empty());
    let snapshot = finish(&mut archive, &run);
    let stored = snapshot.reader().event(&room.id, root_id).unwrap().unwrap();
    assert_eq!(stored.status, EventStatus::Readable);
    assert_eq!(stored.raw["content"]["body"], "$root");
    assert_eq!(
        stored.raw.pointer("/unsigned/m.relations/m.thread/count"),
        Some(&json!(0))
    );
    assert_eq!(snapshot.rooms[0].status, "complete");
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

    let check_redacted = |snapshot: &PublishedArchive| {
        let reader = search::Reader::open(root, Some(ACCOUNT)).unwrap();
        let indexed = reader.message(&room.id, &target.event_id).unwrap().unwrap();
        assert_eq!(indexed.status, EventStatus::Redacted);
        assert!(indexed.body.is_empty());
        snapshot
            .reader()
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
        assert_eq!(snapshot.rooms[0].events, 1);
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
    let check_redacted = |snapshot: &PublishedArchive| {
        let reader = search::Reader::open(&root, Some(ACCOUNT)).unwrap();
        for target in &targets {
            let indexed = reader.message(&room.id, &target.event_id).unwrap().unwrap();
            assert_eq!(indexed.status, EventStatus::Redacted);
            assert!(indexed.body.is_empty());
        }
        snapshot
            .reader()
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
        assert_eq!(snapshot.rooms[0].events as usize, events.len());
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
    archive.publish(&run, None).unwrap();
    let revision = archive.published_snapshot().unwrap().unwrap().run_id;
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
        archive.published_snapshot().unwrap().unwrap().run_id,
        revision
    );
    let run = archive
        .start(std::slice::from_ref(&room), false, None)
        .unwrap();
    assert_eq!(run.id, pending.id);
    assert_eq!(
        archive.rooms(&run).unwrap()[0].cursor.as_deref(),
        Some("cursor")
    );
    archive.commit_page(&run, &room.id, &[], None).unwrap();
    assert_eq!(finish(&mut archive, &run).rooms[0].events, 3);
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
            snapshot.rooms.into_iter().map(|entry| entry.room),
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
            !room.info.membership.accessible() && !room.check_history && room.error.is_none()
        }));
        let published = finish(&mut archive, &run);
        let retained = published
            .rooms
            .iter()
            .find(|entry| entry.room.id == joined.id)
            .unwrap();
        assert_eq!(retained.room.membership, Membership::Invited);
        assert_eq!(retained.room.name, joined.name);
        assert_eq!(retained.status, "skipped");
        assert_eq!(retained.events, 1);
        assert_eq!(event_values(&published, &joined), original_events);
        let unseen = published
            .rooms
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
            .join(format!("snapshots/{}.json", before.run_id))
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
        archive.publish(&run, None).unwrap();
        let initial = archive.published_snapshot().unwrap().unwrap();
        let publication_elapsed = start.elapsed();
        let start = Instant::now();
        search::ensure_current(&archive, &initial, None).unwrap();
        let rebuild_elapsed = start.elapsed();
        let start = Instant::now();
        let run = archive
            .start(std::slice::from_ref(&room), false, None)
            .unwrap();
        archive.commit_page(&run, &room.id, &[], None).unwrap();
        let stable = finish(&mut archive, &run);
        assert_eq!(stable.run_id, initial.run_id);
        let no_change = start.elapsed();
        let start = Instant::now();
        let run = archive
            .start(std::slice::from_ref(&room), false, None)
            .unwrap();
        archive
            .commit_page(&run, &room.id, &[message(&room, "$addition", count)], None)
            .unwrap();
        let added = finish(&mut archive, &run);
        assert_eq!(added.rooms[0].events, count as u64 + 1);
        let addition = start.elapsed();
        let start = Instant::now();
        room.name = Some("Renamed benchmark".into());
        let run = archive
            .start(std::slice::from_ref(&room), false, None)
            .unwrap();
        archive.commit_page(&run, &room.id, &[], None).unwrap();
        let renamed = finish(&mut archive, &run);
        assert_ne!(renamed.run_id, added.run_id);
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
        assert_eq!(rescanned.run_id, redacted.run_id);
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
        let db = storage::open(&root, true).unwrap();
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
    let revision = archive.published_snapshot().unwrap().unwrap().run_id;
    let rescan = measure(&mut archive, &room, &full, true);
    assert_eq!(
        archive.published_snapshot().unwrap().unwrap().run_id,
        revision
    );
    eprintln!(
        "8k-event WAL bytes: no-change {no_change}, new event {new_event}, metadata {metadata}, redaction {redacted}, full rescan {rescan}"
    );
}
