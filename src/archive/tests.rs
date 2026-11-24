use std::{
    os::unix::fs::{MetadataExt, symlink},
    sync::atomic::AtomicBool,
    time::Instant,
};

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

fn checksum(path: &Path) -> String {
    hash(&fs::read(path).unwrap())
}

#[test]
fn legacy_compaction_preserves_pending_run_and_cross_run_media() {
    let start = Instant::now();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
    let room = info("!main:example.test");
    let rooms = [room.clone()];
    let mut archive = Archive::open_legacy(root, ACCOUNT, SERVER).unwrap();
    let mut first = None;
    let mut third = None;
    let mut attachment_path = None;
    for step in 0..12 {
        let run = archive.start(&rooms, true, false, None).unwrap();
        let message = message(&room, "$retained", 1);
        archive
            .commit_page(&run, &room.id, &[message], None)
            .unwrap();
        if step == 0 {
            let relative = archive
                .write_attachment(&run, b"attachment in first run")
                .unwrap();
            archive
                .save_attachment(
                    &run,
                    &Attachment {
                        room_id: room.id.clone(),
                        event_id: "$retained".into(),
                        source: "mxc://example.test/file".into(),
                        display_name: None,
                        path: Some(relative.clone()),
                        error: None,
                    },
                )
                .unwrap();
            attachment_path = Some(relative);
        }
        let published = finish(&mut archive, &run);
        if step == 0 {
            first = Some(room_path(&published, &room).to_owned());
        }
        if step == 2 {
            third = Some(room_path(&published, &room).to_owned());
        }
    }
    let attachment = root.join(attachment_path.unwrap());
    let before_attachment = checksum(&attachment);
    let before = fs::read(root.join("manifest.json")).unwrap();
    let reader = search::Reader::open(root, None).unwrap();
    let revision = reader.revision;
    drop(reader);
    let pending = archive
        .start(
            &rooms,
            true,
            false,
            Some(SyncCheckpoint {
                token: "pending",
                changes: None,
                omitted: &Default::default(),
            }),
        )
        .unwrap();
    archive
        .commit_page(
            &pending,
            &room.id,
            &[message(&room, "$pending", 2)],
            Some("checkpoint"),
        )
        .unwrap();
    assert_eq!(count(&archive.db, "runs"), 13);
    assert_eq!(count(&archive.db, "events"), 14);
    drop(archive);

    let first = root.join(first.unwrap());
    let third = root.join(third.unwrap());
    let unknown = first.parent().unwrap().join("notes.txt");
    let link = first
        .parent()
        .unwrap()
        .join(format!("{}.jsonl", "f".repeat(64)));
    fs::write(&unknown, "keep").unwrap();
    symlink(&attachment, &link).unwrap();
    let baseline = fs::metadata(root.join(STAGING_DB)).unwrap().len();
    let staging_stat = fs::metadata(root.join(STAGING_DB)).unwrap();
    eprintln!(
        "Legacy fixture baseline: 12 snapshots, 14 events across 13 runs, {baseline} logical staging bytes, {} allocated staging bytes",
        staging_stat.blocks() * 512
    );
    maintenance::compact(root, Some(ACCOUNT), false).unwrap();
    assert_eq!(baseline, fs::metadata(root.join(STAGING_DB)).unwrap().len());
    assert!(first.exists() && third.exists());
    assert_eq!(fs::read(root.join("manifest.json")).unwrap(), before);
    fs::remove_file(&link).unwrap();
    fs::rename(&attachment, &link).unwrap();
    symlink(&link, &attachment).unwrap();
    assert!(maintenance::compact(root, Some(ACCOUNT), true).is_err());
    assert!(first.exists() && third.exists());
    fs::remove_file(&attachment).unwrap();
    fs::rename(&link, &attachment).unwrap();
    symlink(&attachment, &link).unwrap();

    maintenance::compact(root, Some(ACCOUNT), true).unwrap();
    assert!(!first.exists() && !third.exists());
    assert!(unknown.exists() && link.is_symlink());
    assert_eq!(checksum(&attachment), before_attachment);
    assert_eq!(fs::read(root.join("manifest.json")).unwrap(), before);
    assert_eq!(search::Reader::open(root, None).unwrap().revision, revision);
    let mut archive = Archive::open(root, ACCOUNT, SERVER).unwrap();
    assert!(!archive.managed());
    assert_eq!(count(&archive.db, "runs"), 3);
    let resumed = archive.start(&rooms, true, false, None).unwrap();
    assert_eq!(resumed.id, pending.id);
    assert_eq!(
        archive.rooms(&resumed).unwrap()[0].cursor.as_deref(),
        Some("checkpoint")
    );
    archive.commit_page(&resumed, &room.id, &[], None).unwrap();
    finish(&mut archive, &resumed);
    drop(archive);
    maintenance::compact(root, Some(ACCOUNT), true).unwrap();
    maintenance::compact(root, Some(ACCOUNT), true).unwrap();
    let archive = Archive::open(root, ACCOUNT, SERVER).unwrap();
    assert!(archive.managed());
    assert_eq!(
        archive.published_inventory().unwrap().0.as_deref(),
        Some("pending")
    );
    assert_eq!(count(&archive.db, "runs"), 1);
    assert_eq!(count(&archive.db, "events"), 2);
    assert_eq!(checksum(&attachment), before_attachment);
    eprintln!(
        "Legacy fixture compacted and migrated in {:?}",
        start.elapsed()
    );
}

#[test]
fn token_only_sync_keeps_revision_and_one_event_baseline() {
    let start = Instant::now();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
    let mut rooms = [info("!one:example.test"), info("!two:example.test")];
    let mut archive = Archive::open(root, ACCOUNT, SERVER).unwrap();
    let run = archive.start(&rooms, false, false, None).unwrap();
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
                false,
                Some(SyncCheckpoint {
                    token: &token,
                    changes: Some(&changes),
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
            false,
            Some(SyncCheckpoint {
                token: "rename",
                changes: Some(&changes),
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

    let run = archive.start(&rooms, false, false, None).unwrap();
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

    let run = archive.start(&rooms, false, false, None).unwrap();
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
    use std::future::ready;

    for (installed, with_media) in [(false, false), (true, false), (false, true), (true, true)] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
        let room = info("!main:example.test");
        let rooms = [room.clone()];
        let mut archive = Archive::open(root, ACCOUNT, SERVER).unwrap();
        let run = archive.start(&rooms, with_media, false, None).unwrap();
        let original = if with_media {
            attachment_event(
                &room,
                "$original",
                json!({"url": "mxc://example.test/asset"}),
            )
        } else {
            message(&room, "$original", 1)
        };
        archive
            .commit_page(&run, &room.id, std::slice::from_ref(&original), None)
            .unwrap();
        let attachment = with_media.then(|| root.join(cache_attachment(&archive, &run, &original)));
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
                with_media,
                false,
                Some(SyncCheckpoint {
                    token: "prepared-token",
                    changes: None,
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
            delta::object(root, "rooms", None, |file| {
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
        if let Some(path) = &attachment {
            fs::remove_file(path).unwrap();
        }
        if installed || with_media {
            search::rebuild_local(root, None).unwrap();
        }
        let mut archive = Archive::open(root, ACCOUNT, SERVER).unwrap();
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
        if let Some(path) = attachment {
            assert!(!path.exists());
            drop(reader);
            let run = archive.start(&rooms, true, false, None).unwrap();
            archive.commit_page(&run, &room.id, &[], None).unwrap();
            let mut requests = 0;
            crate::export::download_media(&mut archive, &run, |_| {
                requests += 1;
                ready(Ok(original.event_id.as_bytes().to_vec()))
            })
            .await
            .unwrap();
            assert_eq!(requests, 1);
            assert!(recovered.same_source(&finish(&mut archive, &run)));
            assert_eq!(fs::read(path).unwrap(), original.event_id.as_bytes());
        }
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
    let run = archive.start(&rooms, false, false, None).unwrap();
    archive
        .commit_page(&run, &room.id, &[redaction], None)
        .unwrap();
    finish(&mut archive, &run);
    drop(archive);

    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let run = archive.start(&rooms, false, false, None).unwrap();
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
fn legacy_destination_and_pruning_can_be_retried_after_interruption() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let rooms = [info("!main:example.test")];
    let mut archive = Archive::open_legacy(&root, ACCOUNT, SERVER).unwrap();
    let mut old = Vec::new();
    for i in 0..3 {
        let run = archive.start(&rooms, false, false, None).unwrap();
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
    maintenance::compact(&root, None, false).unwrap();
    assert!(interrupted.exists() && old.iter().all(|path| path.exists()));
    maintenance::compact(&root, None, true).unwrap();
    assert!(!interrupted.exists() && !old[0].exists());
    assert!(old[1].exists() && old[2].exists());

    fs::create_dir_all(old[0].parent().unwrap()).unwrap();
    fs::write(
        &old[0],
        b"obsolete run file left behind after replacing staging",
    )
    .unwrap();
    maintenance::compact(&root, None, true).unwrap();
    assert!(!old[0].exists());
    assert!(old[1].exists() && old[2].exists());
    let db = Connection::open(staging).unwrap();
    assert_eq!(count(&db, "events"), 3);
}

fn attachment_event(room: &RoomInfo, id: &str, source: serde_json::Value) -> Event {
    let mut raw = message(room, id, 1).raw;
    raw["content"] = source;
    raw["content"]["msgtype"] = json!("m.file");
    raw["content"]["body"] = json!(id);
    Event::from_raw(&room.id, raw).unwrap().unwrap()
}

fn cache_attachment(archive: &Archive, run: &Run, event: &Event) -> String {
    let mut attachment = Attachment::from_event(event).unwrap();
    let path = archive
        .write_attachment(run, event.event_id.as_bytes())
        .unwrap();
    attachment.path = Some(path.clone());
    archive.save_attachment(run, &attachment).unwrap();
    path
}

#[test]
fn retained_attachment_survives_text_only_publications() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let room = info("!media:example.test");
    let rooms = std::slice::from_ref(&room);
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let event = attachment_event(
        &room,
        "$file",
        json!({"url": "mxc://example.test/original"}),
    );
    let wanted = Attachment::from_event(&event).unwrap();
    let original = archive.start(rooms, true, false, None).unwrap();
    archive
        .commit_page(&original, &room.id, std::slice::from_ref(&event), None)
        .unwrap();
    let path = cache_attachment(&archive, &original, &event);
    finish(&mut archive, &original);

    let text = archive.start(rooms, false, false, None).unwrap();
    archive.commit_page(&text, &room.id, &[], None).unwrap();
    let current = finish(&mut archive, &text);
    assert!(current.media_index.is_none());
    assert_eq!(
        current.retained_attachment(&root, &wanted).as_deref(),
        Some(&b"$file"[..])
    );
    archive
        .db
        .execute("DELETE FROM media WHERE run_id = 'current'", [])
        .unwrap();
    assert_eq!(
        current.retained_attachment(&root, &wanted).as_deref(),
        Some(&b"$file"[..])
    );
    let mut mismatched = wanted;
    mismatched.source = "mxc://example.test/replacement".into();
    assert!(current.retained_attachment(&root, &mismatched).is_none());
    mismatched.source = "mxc://example.test/original".into();
    fs::write(root.join(path), b"wrong").unwrap();
    assert!(current.retained_attachment(&root, &mismatched).is_none());
}

#[tokio::test]
async fn media_sync_backfills_replacement_attachments_in_existing_archives() {
    use std::future::ready;

    use matrix_sdk::ruma::{event_id, events::room::MediaSource};

    for fallback in ["m.text", "m.file"] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let room = info("!media:example.test");
        let rooms = std::slice::from_ref(&room);
        let original = attachment_event(
            &room,
            "$original",
            json!({"url": "mxc://example.test/original"}),
        );
        let fallback_file = attachment_event(
            &room,
            "$edit",
            json!({"url": "mxc://example.test/fallback"}),
        );
        let mut raw = message(&room, "$edit", 2).raw;
        raw["content"] = json!({
            "msgtype": fallback, "body": "* replacement.txt",
            "info": {"size": 100000000},
            "m.relates_to": {"rel_type": "m.replace", "event_id": "$original"},
            "m.new_content": {
                "msgtype": "m.file", "body": "replacement.txt",
                "url": "mxc://example.test/replacement", "info": {"size": 11}
            }
        });
        if fallback == "m.file" {
            raw["content"]["url"] = json!("mxc://example.test/fallback");
        }
        let edit = Event::from_raw(&room.id, raw).unwrap().unwrap();
        let events = [original, edit];
        let original_path = {
            let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
            let run = archive.start(rooms, true, false, None).unwrap();
            archive.commit_page(&run, &room.id, &events, None).unwrap();
            let path = cache_attachment(&archive, &run, &events[0]);
            if fallback == "m.file" {
                cache_attachment(&archive, &run, &fallback_file);
            }
            finish(&mut archive, &run);
            archive.db.execute_batch(
                "DROP INDEX event_attachments_v2;
                 CREATE INDEX event_attachments ON events(run_id, room_id, event_id)
                 WHERE rank = 1 AND (json_extract(record, '$.type') = 'm.sticker'
                     OR (json_extract(record, '$.type') = 'm.room.message'
                         AND json_extract(record, '$.raw.content.msgtype') IN ('m.image', 'm.video', 'm.audio', 'm.file')));",
            ).unwrap();
            path
        };

        let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
        let run = archive.start(rooms, true, false, None).unwrap();
        archive.commit_page(&run, &room.id, &[], None).unwrap();
        let mut requests = Vec::new();
        crate::export::download_media(&mut archive, &run, |request| {
            let MediaSource::Plain(url) = request.source else {
                panic!("expected plain attachment")
            };
            requests.push(url.to_string());
            ready(Ok(b"replacement".to_vec()))
        })
        .await
        .unwrap();
        assert_eq!(requests, ["mxc://example.test/replacement"]);
        let published = finish(&mut archive, &run);
        let index = published.media_index.unwrap();
        let records = fs::read_to_string(root.join(&index)).unwrap();
        let attachments: BTreeMap<_, Attachment> = records
            .lines()
            .map(|line| {
                let attachment: Attachment = serde_json::from_str(line).unwrap();
                (attachment.event_id.clone(), attachment)
            })
            .collect();
        assert_eq!(attachments.len(), 2);
        assert_eq!(
            attachments["$original"].path.as_deref(),
            Some(original_path.as_str())
        );
        let replacement = &attachments["$edit"];
        assert_eq!(replacement.source, "mxc://example.test/replacement");
        assert_eq!(replacement.display_name.as_deref(), Some("replacement.txt"));
        assert_eq!(
            fs::read(root.join(replacement.path.as_ref().unwrap())).unwrap(),
            b"replacement"
        );
        assert_eq!(fs::read(root.join(&original_path)).unwrap(), b"$original");
        let reader = search::Reader::open(&root, None).unwrap();
        assert_eq!(
            reader
                .message(&room.id, event_id!("$original"))
                .unwrap()
                .unwrap()
                .body,
            "replacement.txt"
        );
        drop(reader);

        let text = archive.start(rooms, false, true, None).unwrap();
        archive.commit_page(&text, &room.id, &events, None).unwrap();
        finish(&mut archive, &text);
        let media = archive.start(rooms, true, false, None).unwrap();
        archive.commit_page(&media, &room.id, &[], None).unwrap();
        assert!(archive.media_candidates(&media, None).unwrap().is_empty());
        assert_eq!(finish(&mut archive, &media).media_index, Some(index));
    }
}

#[test]
fn invited_rooms_keep_archived_history_after_cleanup() {
    use crate::export::select_rooms;

    for managed in [true, false] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let joined = info("!reinvited:example.test");
        let mut archive = if managed {
            Archive::open(&root, ACCOUNT, SERVER).unwrap()
        } else {
            Archive::open_legacy(&root, ACCOUNT, SERVER).unwrap()
        };
        let run = archive
            .start(std::slice::from_ref(&joined), true, false, None)
            .unwrap();
        let attachment =
            attachment_event(&joined, "$file", json!({"url": "mxc://example.test/file"}));
        let events = [message(&joined, "$original", 1), attachment];
        archive
            .commit_page(&run, &joined.id, &events, None)
            .unwrap();
        let file = cache_attachment(&archive, &run, &events[1]);
        let before = finish(&mut archive, &run);
        let original_path = room_path(&before, &joined);
        let mut invited = joined.clone();
        invited.membership = Membership::Invited;
        invited.name = None;
        let mut new_invite = info("!new:example.test");
        new_invite.membership = Membership::Invited;
        let mut previous = before.run_id;

        for (full, include_media, reported) in [
            (false, false, vec![invited.clone(), new_invite.clone()]),
            (false, true, vec![]),
            (true, true, vec![invited.clone(), new_invite.clone()]),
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
                    include_media,
                    full,
                    Some(SyncCheckpoint {
                        token: "invite-test",
                        changes: (!full).then_some(&changes),
                        omitted: &selection.omitted,
                    }),
                )
                .unwrap();
            assert!(archive.rooms(&run).unwrap().iter().all(|room| {
                !room.info.membership.accessible() && !room.check_history && room.error.is_none()
            }));
            archive.retain_unscanned_full_room_history(&run).unwrap();
            if include_media {
                assert!(archive.media_candidates(&run, None).unwrap().is_empty());
            }
            let published = finish(&mut archive, &run);
            let retained = published
                .rooms
                .iter()
                .find(|entry| entry.room.id == joined.id)
                .unwrap();
            assert_eq!(retained.room.membership, Membership::Invited);
            assert_eq!(retained.room.name, joined.name);
            assert_eq!(retained.status, "skipped");
            assert_eq!(retained.events, 2);
            assert!(root.join(retained.path.as_ref().unwrap()).is_file());
            if managed {
                assert_eq!(retained.path.as_deref(), Some(original_path));
            }
            let unseen = published
                .rooms
                .iter()
                .find(|entry| entry.room.id == new_invite.id)
                .unwrap();
            assert_eq!(unseen.status, "skipped");
            assert_eq!(unseen.events, 0);
            assert!(unseen.path.is_none());
            if !full {
                assert_ne!(published.run_id, previous);
            }
            previous = published.run_id;
            let reader = search::Reader::open(&root, None).unwrap();
            let mut hits = Vec::new();
            reader
                .visit_newest("original", |message| {
                    hits.push(message.event_id.to_string());
                    Ok(())
                })
                .unwrap();
            assert_eq!(hits, ["$original"]);
            assert_eq!(fs::read(root.join(&file)).unwrap(), b"$file");
        }
        if managed {
            assert!(
                !root
                    .join(format!("snapshots/{}.json", before.run_id))
                    .exists()
            );
        }
    }
}

#[test]
fn text_only_full_rescan_keeps_cached_attachment_without_republishing() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let rooms = [info("!media:example.test")];
    let room = &rooms[0];
    let event = attachment_event(room, "$file", json!({"url": "mxc://example.test/file"}));
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let original = archive.start(&rooms, true, false, None).unwrap();
    archive
        .commit_page(&original, &room.id, std::slice::from_ref(&event), None)
        .unwrap();
    let path = cache_attachment(&archive, &original, &event);
    let first = finish(&mut archive, &original);
    let media_index = first.media_index.unwrap();

    let text = archive.start(&rooms, false, false, None).unwrap();
    archive.commit_page(&text, &room.id, &[], None).unwrap();
    let before = finish(&mut archive, &text);
    let revision = search::Reader::open(&root, None).unwrap().revision;
    let manifest = fs::read(root.join("manifest.json")).unwrap();

    let full = archive.start(&rooms, false, true, None).unwrap();
    archive
        .commit_page(&full, &room.id, std::slice::from_ref(&event), None)
        .unwrap();
    let after = finish(&mut archive, &full);
    assert!(before.same_source(&after));
    assert_eq!(
        revision,
        search::Reader::open(&root, None).unwrap().revision
    );
    assert_eq!(manifest, fs::read(root.join("manifest.json")).unwrap());

    drop(archive);
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let media = archive.start(&rooms, true, false, None).unwrap();
    archive.commit_page(&media, &room.id, &[], None).unwrap();
    assert!(archive.media_candidates(&media, None).unwrap().is_empty());
    let after_media = finish(&mut archive, &media);
    assert_eq!(
        after_media.media_index.as_deref(),
        Some(media_index.as_path())
    );
    assert_eq!(
        fs::read(root.join(&path)).unwrap(),
        event.event_id.as_bytes()
    );

    let full = archive.start(&rooms, true, true, None).unwrap();
    archive
        .commit_page(&full, &room.id, &[event], None)
        .unwrap();
    archive.retain_rescanned_media(&full).unwrap();
    assert!(archive.media_candidates(&full, None).unwrap().is_empty());
    assert!(after_media.same_source(&finish(&mut archive, &full)));
}

#[test]
fn text_only_full_rescan_drops_unusable_cached_attachments() {
    fn encrypted(iv: &str) -> serde_json::Value {
        json!({"file": {
            "url": "mxc://example.test/encrypted",
            "key": {"kty": "oct", "key_ops": ["encrypt", "decrypt"], "alg": "A256CTR", "k": "AA", "ext": true},
            "iv": iv, "hashes": {"sha256": "AA"}, "v": "v2"
        }})
    }

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let rooms = [info("!media:example.test")];
    let room = &rooms[0];
    let plain = |id, file: &str| {
        attachment_event(
            room,
            id,
            json!({"url": format!("mxc://example.test/{file}")}),
        )
    };
    let missing = plain("$missing", "missing");
    let redacted = plain("$redacted", "redacted");
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let original = archive.start(&rooms, true, false, None).unwrap();
    let old = [
        plain("$changed", "old"),
        attachment_event(room, "$encrypted", encrypted("AA")),
        plain("$missing", "missing"),
        plain("$redacted", "redacted"),
        plain("$removed", "removed"),
    ];
    archive
        .commit_page(&original, &room.id, &old, None)
        .unwrap();
    for event in &old {
        cache_attachment(&archive, &original, event);
    }
    finish(&mut archive, &original);
    let text = archive.start(&rooms, false, false, None).unwrap();
    archive.commit_page(&text, &room.id, &[], None).unwrap();
    finish(&mut archive, &text);
    fs::remove_file(
        root.join("objects/media")
            .join(hash(missing.event_id.as_bytes())),
    )
    .unwrap();

    let redaction = Event::from_raw(
        &room.id,
        json!({
            "event_id": "$redaction", "sender": ACCOUNT, "origin_server_ts": 2,
            "type": "m.room.redaction", "content": {"redacts": "$redacted"}
        }),
    )
    .unwrap()
    .unwrap();
    let full = archive.start(&rooms, false, true, None).unwrap();
    archive
        .commit_page(
            &full,
            &room.id,
            &[
                plain("$changed", "new"),
                attachment_event(room, "$encrypted", encrypted("AQ")),
                missing,
                redacted,
                redaction,
            ],
            None,
        )
        .unwrap();
    finish(&mut archive, &full);
    assert_eq!(count(&archive.db, "media"), 0);

    let media = archive.start(&rooms, true, false, None).unwrap();
    let candidates = archive
        .media_candidates(&media, None)
        .unwrap()
        .into_iter()
        .filter_map(|event| Attachment::from_event(&event).map(|record| record.event_id))
        .collect::<Vec<_>>();
    assert_eq!(candidates, ["$changed", "$encrypted", "$missing"]);
}

#[tokio::test]
async fn unchanged_sync_repairs_damaged_attachments_past_cached_results() {
    use std::future::ready;

    use matrix_sdk::ruma::events::room::MediaSource;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let rooms = [info("!media:example.test")];
    let room = &rooms[0];
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let original = archive.start(&rooms, true, false, None).unwrap();
    let cached = (0..128)
        .map(|i| {
            attachment_event(
                room,
                &format!("$cached{i:03}"),
                json!({"url": "mxc://example.test/cached"}),
            )
        })
        .collect::<Vec<_>>();
    let missing = attachment_event(
        room,
        "$missing",
        json!({"url": "mxc://example.test/missing"}),
    );
    archive
        .commit_page(&original, &room.id, &cached, Some("more"))
        .unwrap();
    archive
        .commit_page(&original, &room.id, std::slice::from_ref(&missing), None)
        .unwrap();
    let shared = archive.write_attachment(&original, b"cached").unwrap();
    for event in &cached {
        let mut attachment = Attachment::from_event(event).unwrap();
        attachment.path = Some(shared.clone());
        archive.save_attachment(&original, &attachment).unwrap();
    }
    let missing_path = root.join(cache_attachment(&archive, &original, &missing));
    let baseline = finish(&mut archive, &original);
    let revision = search::Reader::open(&root, None).unwrap().revision;
    drop(archive);

    for (staged, corrupt) in [(false, false), (true, false), (false, true), (true, true)] {
        let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
        let run = archive.start(&rooms, true, false, None).unwrap();
        archive.commit_page(&run, &room.id, &[], None).unwrap();
        if staged {
            cache_attachment(&archive, &run, &missing);
            drop(archive);
            archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
        }
        if corrupt {
            fs::write(&missing_path, b"damaged!").unwrap();
            assert_eq!(
                fs::metadata(&missing_path).unwrap().len(),
                missing.event_id.as_bytes().len() as u64
            );
            drop(archive);
            let error = maintenance::compact(&root, Some(ACCOUNT), false).unwrap_err();
            assert!(error.to_string().contains("attachment digest mismatch"));
            archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
        } else {
            fs::remove_file(&missing_path).unwrap();
        }
        let mut requests = 0;
        crate::export::download_media(&mut archive, &run, |request| {
            assert!(matches!(request.source, MediaSource::Plain(url) if url.as_str() == "mxc://example.test/missing"));
            requests += 1;
            ready(Ok(missing.event_id.as_bytes().to_vec()))
        }).await.unwrap();
        assert_eq!(requests, 1);
        assert_eq!(
            fs::read(&missing_path).unwrap(),
            missing.event_id.as_bytes()
        );
        assert!(baseline.same_source(&finish(&mut archive, &run)));
        assert_eq!(
            search::Reader::open(&root, None).unwrap().revision,
            revision
        );
    }
}

#[test]
fn attachment_pages_skip_text_without_scanning_or_sorting() {
    use rusqlite::StatementStatus;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let rooms = [info("!media:example.test")];
    let room = &rooms[0];
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let baseline = archive.start(&rooms, true, false, None).unwrap();
    archive.commit_page(&baseline, &room.id, &[], None).unwrap();
    archive.publish(&baseline, None).unwrap();
    archive
        .db
        .execute_batch("DROP INDEX event_attachments_v2")
        .unwrap();
    let record = serde_json::to_string(&message(room, "$text", 1)).unwrap();
    let fill = |archive: &Archive, first, last| {
        archive.db.execute(
            "WITH RECURSIVE numbers(n) AS (
                 SELECT ?1 UNION ALL SELECT n + 1 FROM numbers WHERE n < ?2
             )
             INSERT INTO events SELECT 'current', ?3, printf('$text%05d', n), n, 1, ?4 FROM numbers",
            params![first, last, room.id.as_str(), record],
        ).unwrap();
    };
    fill(&archive, 1, 8192);
    drop(archive);
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let run = archive.start(&rooms, true, false, None).unwrap();

    for size in [8192, 32768] {
        if size == 32768 {
            fill(&archive, 8193, size);
        }
        let start = Instant::now();
        assert!(archive.media_candidates(&run, None).unwrap().is_empty());
        let elapsed = start.elapsed();
        let mut page = archive.db.prepare(&attachment_page_sql()).unwrap();
        assert!(
            page.query(params![run.id, "", "", delta::CURRENT])
                .unwrap()
                .next()
                .unwrap()
                .is_none()
        );
        assert_eq!(page.get_status(StatementStatus::FullscanStep), 0);
        assert_eq!(page.get_status(StatementStatus::Sort), 0);
        let steps = page.get_status(StatementStatus::VmStep);
        assert!(steps < 128, "{steps} VM steps for {size} text events");
        eprintln!(
            "{size} text events: media candidates in {elapsed:?}, {steps} SQLite VM steps in the page query"
        );
    }
}

#[test]
fn attachment_pages_use_effective_events_and_deduplicate_staged_keys() {
    let temp = tempfile::tempdir().unwrap();
    let rooms = [info("!media:example.test")];
    let room = &rooms[0];
    let root = temp.path().join("archive");
    let mut archive = Archive::open(&root, ACCOUNT, SERVER).unwrap();
    let file = |id| attachment_event(room, id, json!({"url": "mxc://example.test/file"}));
    let baseline = archive.start(&rooms, true, false, None).unwrap();
    archive
        .commit_page(
            &baseline,
            &room.id,
            &[file("$duplicate"), file("$changed"), file("$hidden")],
            None,
        )
        .unwrap();
    archive.publish(&baseline, None).unwrap();

    let next = archive.start(&rooms, true, false, None).unwrap();
    let mut updated = file("$duplicate");
    updated.raw["unsigned"] = json!({"age": 12});
    let redaction = Event::from_raw(
        &room.id,
        json!({
            "event_id": "$redaction", "sender": ACCOUNT, "origin_server_ts": 2,
            "type": "m.room.redaction", "content": {"redacts": "$hidden"}
        }),
    )
    .unwrap()
    .unwrap();
    let mut raw_sticker = message(room, "$sticker", 2).raw;
    raw_sticker["type"] = json!("m.sticker");
    raw_sticker["content"] = json!({"url": "mxc://example.test/sticker", "body": "Sticker"});
    let sticker = Event::from_raw(&room.id, raw_sticker).unwrap().unwrap();
    archive
        .commit_page(
            &next,
            &room.id,
            &[message(room, "$changed", 1), updated, redaction, sticker],
            None,
        )
        .unwrap();

    let candidates = archive.media_candidates(&next, None).unwrap();
    let ids = candidates
        .iter()
        .map(|event| event.event_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(ids, ["$duplicate", "$sticker"]);
    assert_eq!(candidates[0].raw["unsigned"]["age"], 12);
    let next_page = archive
        .media_candidates(&next, Some((room.id.as_str(), "$duplicate")))
        .unwrap();
    assert_eq!(next_page.len(), 1);
    assert_eq!(next_page[0].event_id.as_str(), "$sticker");
}
