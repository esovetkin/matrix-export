use std::{os::unix::fs::symlink, sync::atomic::AtomicBool, time::Instant};

use serde_json::json;

use super::*;
use crate::{matrix::Membership, search};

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

fn room_path<'a>(snapshot: &'a PublishedArchive, room: &RoomInfo) -> &'a Path {
    snapshot
        .rooms
        .iter()
        .find(|entry| entry.room.id == room.id)
        .unwrap()
        .path
        .as_deref()
        .unwrap()
}

fn count(db: &Connection, table: &str) -> u64 {
    db.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}

#[test]
fn unsupported_staging_versions_leave_published_data_intact() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let room = info("!main:example.test");
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let run = archive
        .start(std::slice::from_ref(&room), false, None)
        .unwrap();
    archive
        .commit_page(&run, &room.id, &[message(&room, "$original", 1)], None)
        .unwrap();
    let snapshot = finish(&mut archive, &run);
    drop(archive);

    let staging = root.join(STAGING_DB);
    let manifest = fs::read(root.join("manifest.json")).unwrap();
    let room_file = root.join(room_path(&snapshot, &room));
    let history = fs::read(&room_file).unwrap();
    for version in [1, 2, 3, 4] {
        let db = Connection::open(&staging).unwrap();
        db.pragma_update(None, "user_version", version).unwrap();
        drop(db);
        let before = fs::read(&staging).unwrap();
        let expected = format!("unsupported staging database version {version}");
        let Err(error) = Archive::open(&root, ACCOUNT, SERVER) else {
            panic!("unsupported staging schema opened");
        };
        assert!(error.to_string().contains(&expected));
        for apply in [false, true] {
            let error = maintenance::compact(&root, None, apply).unwrap_err();
            assert!(error.to_string().contains(&expected));
        }
        assert!(maintenance::recover_prepared(&root, None).is_err());
        assert_eq!(search::rebuild_local(&root, None).unwrap().messages, 1);
        assert_eq!(fs::read(&staging).unwrap(), before);
        assert_eq!(fs::read(root.join("manifest.json")).unwrap(), manifest);
        assert_eq!(fs::read(&room_file).unwrap(), history);
    }
}

#[test]
fn published_rooms_require_current_paths_and_metadata() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let room = info("!main:example.test");
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let run = archive
        .start(std::slice::from_ref(&room), false, None)
        .unwrap();
    archive
        .commit_page(&run, &room.id, &[message(&room, "$original", 1)], None)
        .unwrap();
    finish(&mut archive, &run);
    let path = root.join("manifest.json");
    let original: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let mut manifest = original.clone();
    manifest["rooms"][0]["path"] = json!(format!("runs/{}/rooms/{}.jsonl", run.id, "a".repeat(64)));
    fs::write(&path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    let Err(error) = PublishedArchive::load(&root, None) else {
        panic!("legacy room path accepted");
    };
    assert!(
        error
            .to_string()
            .contains("expected objects/rooms/<sha256>")
    );

    for field in ["via", "space_children", "member_names"] {
        let mut manifest = original.clone();
        manifest["rooms"][0]["room"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        fs::write(&path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        let Err(error) = PublishedArchive::load(&root, None) else {
            panic!("room without {field} accepted");
        };
        assert!(format!("{error:#}").contains(field));
    }
}

#[test]
fn token_only_sync_keeps_revision_and_one_event_baseline() {
    let start = Instant::now();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
    let mut rooms = [info("!one:example.test"), info("!two:example.test")];
    let mut archive = Archive::open(root, ACCOUNT, SERVER).unwrap();
    let run = archive.start(&rooms, false, None).unwrap();
    for room in &rooms {
        let history = (0..200)
            .map(|i| message(room, &format!("$history{i}"), i))
            .collect::<Vec<_>>();
        archive.commit_page(&run, &room.id, &history, None).unwrap();
    }
    let first = finish(&mut archive, &run);
    let original_bytes = fs::read(root.join("manifest.json")).unwrap();
    let original_index = search::Reader::open(root, None).unwrap().revision;
    let object_count = || fs::read_dir(root.join("objects/rooms")).unwrap().count();
    assert_eq!(object_count(), 2);
    let mut steady_size = 0;
    for i in 0..32 {
        let changes = BTreeMap::from([(
            rooms[0].id.clone(),
            vec![message(&rooms[0], "$history0", 0)],
        )]);
        let token = format!("checkpoint-{i}");
        let run = archive
            .start(
                &rooms,
                false,
                Some(SyncCheckpoint {
                    token: &token,
                    fresh: false,
                    timeline: &changes,
                    omitted: &Default::default(),
                }),
            )
            .unwrap();
        assert_eq!(count(&archive.db, "events"), 400);
        archive.commit_page(&run, &rooms[0].id, &[], None).unwrap();
        assert!(first.same_source(&finish(&mut archive, &run)));
        assert_eq!(
            archive.published_inventory().unwrap().0.as_deref(),
            Some(token.as_str())
        );
        if i == 7 {
            steady_size = fs::metadata(root.join(STAGING_DB)).unwrap().len();
        }
    }
    assert_eq!(
        fs::read(root.join("manifest.json")).unwrap(),
        original_bytes
    );
    assert_eq!(
        search::Reader::open(root, None).unwrap().revision,
        original_index
    );
    assert_eq!(object_count(), 2);
    assert!(!root.join("snapshots").exists());
    let used = fs::metadata(root.join(STAGING_DB)).unwrap().len();
    assert_eq!(used, steady_size);
    eprintln!(
        "32 duplicate/token-only syncs plus baseline in {:?}, {used} SQLite bytes, 400 events, 2 room objects",
        start.elapsed()
    );

    rooms[0].name = Some("Renamed".into());
    let changes = BTreeMap::new();
    let run = archive
        .start(
            &rooms,
            false,
            Some(SyncCheckpoint {
                token: "rename",
                fresh: false,
                timeline: &changes,
                omitted: &Default::default(),
            }),
        )
        .unwrap();
    let second = finish(&mut archive, &run);
    assert_ne!(first.run_id, second.run_id);
    assert_eq!(object_count(), 2);
    for room in &rooms {
        assert_eq!(room_path(&first, room), room_path(&second, room));
    }

    let run = archive.start(&rooms, false, None).unwrap();
    archive
        .commit_page(&run, &rooms[0].id, &[message(&rooms[0], "$new", 501)], None)
        .unwrap();
    assert_eq!(count(&archive.db, "events"), 401);
    archive.commit_page(&run, &rooms[1].id, &[], None).unwrap();
    let third = finish(&mut archive, &run);
    assert_eq!(room_path(&second, &rooms[1]), room_path(&third, &rooms[1]));
    assert_ne!(room_path(&second, &rooms[0]), room_path(&third, &rooms[0]));
    assert_eq!(object_count(), 3);
    assert!(
        !root
            .join(format!("snapshots/{}.json", first.run_id))
            .exists()
    );

    let run = archive.start(&rooms, false, None).unwrap();
    archive
        .commit_page(
            &run,
            &rooms[0].id,
            &[message(&rooms[0], "$later", 502)],
            None,
        )
        .unwrap();
    archive.commit_page(&run, &rooms[1].id, &[], None).unwrap();
    archive.publish(&run, None).unwrap();
    let fourth = archive.published_snapshot().unwrap().unwrap();
    let stopped = AtomicBool::new(true);
    assert!(search::advance_to(&archive, Some(&third), &fourth, Some(&stopped)).is_err());
    assert!(archive.collect_after_index(&fourth).is_err());
    assert!(root.join(room_path(&second, &rooms[0])).exists());
    drop(archive);
    search::rebuild_local(root, None).unwrap();
    assert!(root.join(room_path(&second, &rooms[0])).exists());
    Archive::open(root, ACCOUNT, SERVER)
        .unwrap()
        .collect_after_index(&fourth)
        .unwrap();
    assert!(!root.join(room_path(&second, &rooms[0])).exists());
    assert!(root.join(room_path(&third, &rooms[0])).exists());
    assert_eq!(object_count(), 3);
    for (snapshot, expected) in [
        (
            PublishedArchive::load(root, None).unwrap().unwrap(),
            "$later",
        ),
        (
            PublishedArchive::load_path(
                root,
                &Path::new("snapshots").join(format!("{}.json", third.run_id)),
                None,
            )
            .unwrap()
            .unwrap(),
            "$new",
        ),
    ] {
        let room = snapshot
            .rooms
            .iter()
            .find(|room| room.room.id == rooms[0].id)
            .unwrap();
        let mut last = String::new();
        room.visit_events(root, |event| {
            last = event.event_id.to_string();
            Ok(())
        })
        .unwrap();
        assert_eq!(last, expected);
    }
}

#[tokio::test]
async fn prepared_publication_recovers_on_either_side_of_manifest_rename() {
    for installed in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
        let room = info("!main:example.test");
        let rooms = [room.clone()];
        let mut archive = Archive::open(root, ACCOUNT, SERVER).unwrap();
        let run = archive.start(&rooms, false, None).unwrap();
        let original = message(&room, "$original", 1);
        archive
            .commit_page(&run, &room.id, std::slice::from_ref(&original), None)
            .unwrap();
        let first = finish(&mut archive, &run);
        let previous_bytes = fs::read(root.join("manifest.json")).unwrap();
        private_dir(&root.join("snapshots")).unwrap();
        atomic_write(
            &root.join(format!("snapshots/{}.json", first.run_id)),
            |file| Ok(file.write_all(&previous_bytes)?),
        )
        .unwrap();
        let mut target: Manifest = serde_json::from_slice(&previous_bytes).unwrap();
        let run = archive
            .start(
                &rooms,
                false,
                Some(SyncCheckpoint {
                    token: "prepared-token",
                    fresh: true,
                    timeline: &Default::default(),
                    omitted: &Default::default(),
                }),
            )
            .unwrap();
        archive
            .commit_page(&run, &room.id, &[message(&room, "$prepared", 2)], None)
            .unwrap();
        target.base_run_id = Some(target.run_id);
        target.run_id = run.id.clone();
        target.rooms[0].events = 2;
        target.rooms[0].messages = 2;
        target.rooms[0].newest_event_ts = Some(2);
        target.rooms[0].path = Some(
            delta::room_object(root, |file| {
                archive.write_rows(
                    file,
                    "SELECT record FROM effective_events WHERE run_id = ?1 ORDER BY timestamp",
                    [&run.id],
                )
            })
            .unwrap(),
        );
        let bytes = serde_json::to_vec_pretty(&target).unwrap();
        archive
            .db
            .execute(
                "INSERT INTO prepared VALUES (1, ?1, ?2, ?3)",
                params![run.id, target.base_run_id, bytes],
            )
            .unwrap();
        if installed {
            atomic_write(&root.join("manifest.json"), |file| {
                Ok(file.write_all(&bytes)?)
            })
            .unwrap();
        } else {
            assert_eq!(
                fs::read(root.join("manifest.json")).unwrap(),
                previous_bytes
            );
        }
        drop(archive);
        let manifest = fs::read(root.join("manifest.json")).unwrap();
        let staging = fs::read(root.join(STAGING_DB)).unwrap();
        let messages = if installed { 2 } else { 1 };
        assert_eq!(
            search::rebuild_local(root, None).unwrap().messages,
            messages
        );
        assert_eq!(fs::read(root.join("manifest.json")).unwrap(), manifest);
        assert_eq!(fs::read(root.join(STAGING_DB)).unwrap(), staging);
        let archive = Archive::open(root, ACCOUNT, SERVER).unwrap();
        assert_eq!(count(&archive.db, "prepared"), 0);
        assert_eq!(count(&archive.db, "events"), 2);
        assert_eq!(
            archive.published_inventory().unwrap().0.as_deref(),
            Some("prepared-token")
        );
        let recovered = archive.published_snapshot().unwrap().unwrap();
        assert_eq!(recovered.run_id.to_string(), run.id);
        search::ensure_current(&archive, &recovered, None).unwrap();
        archive.collect_after_index(&recovered).unwrap();
        let reader = search::Reader::open(root, None).unwrap();
        assert_eq!(reader.timeline(&room.id, None, None).unwrap().0.len(), 2);
        assert!(
            reader
                .message(&room.id, matrix_sdk::ruma::event_id!("$prepared"))
                .unwrap()
                .is_some()
        );
        assert!(root.join(room_path(&first, &room)).exists());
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
    assert!(archive.rooms(&resumed).unwrap()[0].done);
    let published = finish(&mut archive, &resumed);
    assert_eq!(archive.published_token().unwrap().as_deref(), Some("s2"));
    published.rooms[0]
        .visit_events(&root, |event| {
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
        snapshot.rooms[0]
            .visit_events(root, |event| {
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
        snapshot.rooms[0]
            .visit_events(&root, |event| {
                assert_eq!(event.status, EventStatus::Redacted);
                assert_eq!(event.raw["content"], json!({}));
                Ok(())
            })
            .unwrap();
    };
    check_redacted(&archive.published_snapshot().unwrap().unwrap());
    let legacy_tombstones = archive.db.execute(
        "DELETE FROM redactions WHERE run_id = 'current' AND room_id = ?1 AND target = '$legacy'",
        [room.id.as_str()],
    ).unwrap();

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
fn compaction_pruning_can_be_retried_after_interruption() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let rooms = [info("!main:example.test")];
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let mut old = Vec::new();
    for i in 0..3 {
        let run = archive.start(&rooms, false, None).unwrap();
        archive
            .commit_page(
                &run,
                &rooms[0].id,
                &[message(&rooms[0], &format!("$event{i}"), i)],
                None,
            )
            .unwrap();
        let snapshot = finish(&mut archive, &run);
        old.push(root.join(room_path(&snapshot, &rooms[0])));
    }
    drop(archive);
    let staging = root.join(STAGING_DB);
    let interrupted = root.join(".export/.matrix-export-tmp-000000000001");
    fs::write(&interrupted, b"partial replacement staging").unwrap();
    let previous = delta::checkpoint(&Connection::open(&staging).unwrap())
        .unwrap()
        .previous
        .unwrap();
    let retained_manifest = root.join(delta::historical_path(&previous).unwrap());
    let saved_manifest = fs::read(&retained_manifest).unwrap();
    fs::remove_file(&retained_manifest).unwrap();
    assert!(Archive::open(&root, ACCOUNT, SERVER).is_err());
    assert!(maintenance::compact(&root, None, true).is_err());
    assert!(interrupted.exists() && old[1..].iter().all(|path| path.exists()));
    fs::write(&retained_manifest, saved_manifest).unwrap();

    maintenance::compact(&root, None, false).unwrap();
    assert!(interrupted.exists() && !old[0].exists() && old[1..].iter().all(|path| path.exists()));
    maintenance::compact(&root, None, true).unwrap();
    assert!(!interrupted.exists() && !old[0].exists());
    assert!(old[1].exists() && old[2].exists());

    fs::create_dir_all(old[0].parent().unwrap()).unwrap();
    fs::write(
        &old[0],
        b"obsolete run file left behind after replacing staging",
    )
    .unwrap();
    let unknown = old[0].with_file_name("notes.txt");
    let link = old[0].with_file_name("f".repeat(64));
    fs::write(&unknown, b"keep").unwrap();
    symlink(&old[2], &link).unwrap();
    maintenance::compact(&root, None, true).unwrap();
    assert!(unknown.is_file() && link.is_symlink());
    assert!(!old[0].exists());
    assert!(old[1].exists() && old[2].exists());
    let db = Connection::open(staging).unwrap();
    assert_eq!(count(&db, "events"), 3);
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
    let original_path = room_path(&before, &joined);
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
        assert!(root.join(retained.path.as_ref().unwrap()).is_file());
        assert_eq!(retained.path.as_deref(), Some(original_path));
        let unseen = published
            .rooms
            .iter()
            .find(|entry| entry.room.id == new_invite.id)
            .unwrap();
        assert_eq!(unseen.status, "skipped");
        assert_eq!(unseen.events, 0);
        assert!(unseen.path.is_none());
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
