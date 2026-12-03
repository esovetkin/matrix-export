use std::{collections::BTreeSet, fs, time::Instant};

use matrix_sdk::ruma::{EventId, OwnedRoomId, RoomId, room_id};
use serde_json::{Value, json};

use super::*;
use crate::{
    event::Event,
    matrix::{Membership, RoomInfo},
};

const ACCOUNT: &str = "@alice:example.test";
const HOMESERVER: &str = "https://example.test/";
static ROOM_ID: std::sync::LazyLock<OwnedRoomId> =
    std::sync::LazyLock::new(|| room_id!("!main:example.test").to_owned());
static LEFT: std::sync::LazyLock<OwnedRoomId> =
    std::sync::LazyLock::new(|| room_id!("!left:example.test").to_owned());
static EMPTY: std::sync::LazyLock<OwnedRoomId> =
    std::sync::LazyLock::new(|| room_id!("!empty:example.test").to_owned());

fn room(id: &RoomId, name: &str, membership: Membership) -> RoomInfo {
    RoomInfo {
        id: id.to_owned(),
        name: Some(name.into()),
        membership,
        via: vec![],
        space_children: Vec::new(),
        member_names: Default::default(),
    }
}

fn event(room: &RoomId, id: &str, time: i64, kind: &str, content: Value) -> Event {
    Event::from_raw(
        &room.to_owned(),
        json!({
            "event_id": id, "origin_server_ts": time, "sender": ACCOUNT, "type": kind,
            "content": content,
        }),
    )
    .unwrap()
    .unwrap()
}

fn message(room: &RoomId, id: &str, time: i64, body: &str) -> Event {
    event(
        room,
        id,
        time,
        "m.room.message",
        json!({ "msgtype": "m.text", "body": body }),
    )
}

fn related(id: &str, time: i64, relation: &str, target: &str, body: &str) -> Event {
    event(
        &ROOM_ID,
        id,
        time,
        "m.room.message",
        json!({
            "msgtype": "m.text", "body": body,
            "m.relates_to": { "rel_type": relation, "event_id": target },
            "m.new_content": { "msgtype": "m.text", "body": body },
        }),
    )
}

fn redaction(id: &str, target: &str) -> Event {
    event(
        &ROOM_ID,
        id,
        15,
        "m.room.redaction",
        json!({ "redacts": target }),
    )
}

fn ids(reader: &Reader, room: &RoomId) -> BTreeSet<String> {
    let mut result = BTreeSet::new();
    let mut rows = reader.timeline(room, None, None).unwrap();
    loop {
        assert!(
            rows.0
                .windows(2)
                .all(|pair| pair[0].sort_key() < pair[1].sort_key())
        );
        for row in &rows.0 {
            assert!(result.insert(row.event_id.to_string()));
        }
        if !rows.1 {
            return result;
        }
        rows = reader.timeline(room, None, rows.0.last()).unwrap();
    }
}

fn expected(values: &[&str]) -> BTreeSet<String> {
    values.iter().map(|id| (*id).to_string()).collect()
}

fn search_count(reader: &Reader, text: &str) -> usize {
    search_rows(reader, text).unwrap().len()
}

fn search_rows(reader: &Reader, text: &str) -> Result<Vec<Message>> {
    let mut rows = Vec::new();
    reader.visit_newest(&SearchQuery::parse(text)?, |message| {
        rows.push(message);
        Ok(())
    })?;
    Ok(rows)
}

#[test]
fn previous_index_version_requires_a_rebuild() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let mut archive = Archive::open(&root, ACCOUNT, HOMESERVER).unwrap();
    let run = archive
        .start(&[room(&ROOM_ID, "Main", Membership::Joined)], false, None)
        .unwrap();
    let file = event(
        &ROOM_ID,
        "$file",
        1,
        "m.room.message",
        json!({
            "msgtype": "m.file", "body": "caption", "filename": "agenda.pdf",
            "url": "mxc://example.test/file"
        }),
    );
    archive.commit_page(&run, &ROOM_ID, &[file], None).unwrap();
    archive.publish_fixture(&run).unwrap();
    let snapshot = archive.published_snapshot().unwrap().unwrap();
    let path = index_root(&root);
    ensure_current(&archive, &snapshot, &snapshot.rooms().unwrap(), None).unwrap();
    let active = pointer(&path).unwrap().unwrap();
    let directory = generation(&path, active.generation);
    let mut catalog = Catalog::from(snapshot.stamp());
    catalog.version = VERSION - 1;
    let mut writer = xapian::Writer::open(&directory.join("db"), false).unwrap();
    let transaction = writer.begin().unwrap();
    transaction
        .metadata(METADATA, &serde_json::to_vec(&catalog).unwrap())
        .unwrap();
    transaction.commit().unwrap();
    drop(writer);

    let Err(error) = Reader::open(&root, None) else {
        panic!("previous index version opened");
    };
    assert!(error.to_string().contains("index rebuild"));
    assert!(matches!(
        inspect_index(&root, snapshot.stamp()).unwrap(),
        IndexState::Incompatible(_)
    ));

    ensure_current(&archive, &snapshot, &snapshot.rooms().unwrap(), None).unwrap();
    assert!(!directory.exists());
    let reader = Reader::open(&root, None).unwrap();
    let rows = search_rows(&reader, "attachment:agenda.pdf").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].event_id.as_str(), "$file");
}

#[test]
fn encrypted_thread_placeholders_are_grouped_without_projecting_untrusted_content() {
    use matrix_sdk::ruma::event_id;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let rooms = [room(&ROOM_ID, "Main", Membership::Joined)];
    let root_id = event_id!("$root");
    let reply_id = event_id!("$reply");
    let encrypted = |id, when, kind, target| {
        event(
            &ROOM_ID,
            id,
            when,
            "m.room.encrypted",
            json!({
                "ciphertext": "fixtureciphertext",
                "body": "untrustedbody",
                "msgtype":"m.file",
                "filename":"untrustedfilename",
                "m.new_content":{"msgtype":"m.text","body":"untrustededit"},
                "m.relates_to":{"rel_type":kind,"event_id":target,"m.in_reply_to":{"event_id":"$root"}}
            }),
        )
    };
    let mut archive = Archive::open(&root, ACCOUNT, HOMESERVER).unwrap();
    let run = archive.start(&rooms, false, None).unwrap();
    let mut parent = message(&ROOM_ID, "$root", 1, "unique root phrase");
    parent.raw["unsigned"] = json!({"m.relations":{"m.thread":{"count":1}}});
    let mut redacted = encrypted("$redacted", 6, "m.thread", "$root");
    redacted.status = EventStatus::Redacted;
    archive
        .commit_page(
            &run,
            &ROOM_ID,
            &[
                parent,
                encrypted("$reply", 2, "m.thread", "$root"),
                encrypted("$edit", 3, "m.replace", "$root"),
                encrypted("$self", 4, "m.thread", "$self"),
                encrypted("$invalid", 5, "m.thread", "not-an-event-id"),
                redacted,
            ],
            None,
        )
        .unwrap();
    assert!(
        archive
            .threads_to_backfill(&run, &ROOM_ID)
            .unwrap()
            .is_empty()
    );
    archive.publish_fixture(&run).unwrap();
    let before = archive.published_snapshot().unwrap().unwrap();
    assert_eq!(before.rooms().unwrap()[0].undecryptable, 4);
    ensure_current(&archive, &before, &before.rooms().unwrap(), None).unwrap();
    let reader = Reader::open(&root, None).unwrap();
    assert_eq!(reader.thread_size(&ROOM_ID, root_id).unwrap(), 2);
    let parent = reader.message(&ROOM_ID, root_id).unwrap().unwrap();
    assert_eq!(parent.thread.as_deref(), Some(root_id));
    assert_eq!(parent.body, "unique root phrase");
    assert!(!parent.edited);
    let (replies, more) = reader.timeline(&ROOM_ID, Some(root_id), None).unwrap();
    assert!(!more);
    assert_eq!(replies.len(), 1);
    let reply = &replies[0];
    assert_eq!(reply.event_id, reply_id);
    assert_eq!(reply.status, EventStatus::Undecryptable);
    assert_eq!(reply.thread.as_deref(), Some(root_id));
    assert!(reply.body.is_empty());
    for id in ["$reply", "$edit", "$self", "$invalid", "$redacted"] {
        let message = reader
            .message(&ROOM_ID, EventId::parse(id).unwrap().as_ref())
            .unwrap()
            .unwrap();
        assert_eq!(
            message.thread.as_deref(),
            (id == "$reply").then_some(root_id)
        );
        assert!(message.body.is_empty());
        assert!(message.reply_to.is_none());
        assert!(message.attachment_name.is_none());
        assert!(!message.attachment && !message.edited);
    }
    assert_eq!(
        search_count(
            &reader,
            "untrustedbody OR fixtureciphertext OR untrustededit"
        ),
        0
    );
    assert_eq!(search_count(&reader, "attachment:untrustedfilename"), 0);
    let original_revision = reader.revision();
    drop(reader);

    let run = archive.start(&rooms, false, None).unwrap();
    archive
        .commit_page(
            &run,
            &ROOM_ID,
            &[related("$reply", 2, "m.thread", "$root", "now readable")],
            None,
        )
        .unwrap();
    let publication = archive.publish_fixture(&run).unwrap();
    let after = archive.published_snapshot().unwrap().unwrap();
    advance_to(&archive, &publication, &after, None).unwrap();
    let reader = Reader::open(&root, None).unwrap();
    assert!(reader.revision().same_generation(original_revision));
    assert_eq!(reader.thread_size(&ROOM_ID, root_id).unwrap(), 2);
    let (replies, _) = reader.timeline(&ROOM_ID, Some(root_id), None).unwrap();
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].event_id, reply_id);
    assert_eq!(replies[0].status, EventStatus::Readable);
    assert_eq!(replies[0].body, "now readable");
    assert_eq!(replies[0].thread.as_deref(), Some(root_id));
    assert_eq!(search_count(&reader, "now readable"), 1);
    drop(reader);

    let run = archive.start(&rooms, false, None).unwrap();
    archive
        .commit_page(
            &run,
            &ROOM_ID,
            &[redaction("$remove-reply", "$reply")],
            None,
        )
        .unwrap();
    let publication = archive.publish_fixture(&run).unwrap();
    let current = archive.published_snapshot().unwrap().unwrap();
    advance_to(&archive, &publication, &current, None).unwrap();
    let reader = Reader::open(&root, None).unwrap();
    let removed = reader.message(&ROOM_ID, reply_id).unwrap().unwrap();
    assert_eq!(removed.status, EventStatus::Redacted);
    assert!(removed.thread.is_none());
    assert!(removed.body.is_empty());
    assert!(
        reader
            .timeline(&ROOM_ID, Some(root_id), None)
            .unwrap()
            .0
            .is_empty()
    );
}

#[test]
fn search_filters_by_room_display_name_id_and_date_across_batches() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let mut archive = Archive::open(&root, ACCOUNT, HOMESERVER).unwrap();
    let mut main = room(&ROOM_ID, "Main Project", Membership::Joined);
    main.member_names
        .insert(ACCOUNT.try_into().unwrap(), "Resident Álïce".into());
    let run = archive
        .start(
            &[main, room(&LEFT, "Former Project", Membership::Left)],
            false,
            None,
        )
        .unwrap();
    for (id, count, initial, step) in [(&*ROOM_ID, 60, 10_000, 100), (&*LEFT, 530, 20_000, 1)] {
        let events: Vec<_> = (0..count)
            .map(|n| message(id, &format!("${n}"), initial + n * step, "review plan"))
            .collect();
        archive.commit_page(&run, id, &events, None).unwrap();
    }
    archive.publish_fixture(&run).unwrap();
    let snapshot = archive.published_snapshot().unwrap().unwrap();
    ensure_current(&archive, &snapshot, &snapshot.rooms().unwrap(), None).unwrap();
    let reader = Reader::open(&root, None).unwrap();
    let term = r#"from:"ÁLÏ" AND "review plan""#;
    let results = search_rows(&reader, term).unwrap();
    assert_eq!(results.len(), 60);
    assert!(results.iter().all(|message| message.room_id == *ROOM_ID));

    let mut candidates = Vec::new();
    reader
        .visit_newest(
            &SearchQuery::parse(r#"from:"ÁLÏ" date:"@10..@11" (review OR absent)"#).unwrap(),
            |message| {
                candidates.push(message.timestamp);
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(
        candidates,
        (100..120).rev().map(|n| n * 100).collect::<Vec<_>>()
    );
    assert_eq!(
        search_count(&reader, r#"from:"@alice:example.test" date:"@20..""#),
        530
    );
    assert_eq!(search_count(&reader, r#"from:"ÁLÏ" date:"@20..""#), 0);
    assert_eq!(search_count(&reader, r#"room:"MAIN proj""#), 60);
    assert_eq!(search_count(&reader, "room:project"), 590);
    assert_eq!(search_count(&reader, "room:!left:example.test"), 530);
    let mut checkpoints = 0;
    let mut exact = 0;
    reader
        .scan_newest(
            &SearchQuery::parse("room:!main:example.test").unwrap(),
            None,
            || {
                checkpoints += 1;
                Ok(())
            },
            |_| {
                exact += 1;
                Ok(std::ops::ControlFlow::Continue(()))
            },
        )
        .unwrap();
    assert_eq!(exact, 60);
    assert_eq!(
        checkpoints, 1,
        "exact room ID does not need a room catalog lookup"
    );
    assert_eq!(search_count(&reader, "date:@10 date:@20"), 0);
    assert!(search_rows(&reader, "date:@10 date:@20 AND").is_err());
    assert_eq!(search_count(&reader, "room:!LEFT:example.test"), 0);
    assert_eq!(search_count(&reader, "room:nonexistent"), 0);
    assert_eq!(
        search_count(&reader, r#"room:main AND from:"álï" date:@10 review"#),
        10
    );
    assert!(search_rows(&reader, r#"room:"""#).is_err());
    assert!(search_rows(&reader, r#"date:"incorrect""#).is_err());
    assert!(search_rows(&reader, r#"from:"unterminated"#).is_err());
}

#[test]
fn native_index_backfills_copied_published_data_and_validates_failures() {
    let temp = tempfile::tempdir().unwrap();
    let src = temp.path().join("source");
    let copy = temp.path().join("copy");
    let mut archive = Archive::open(&src, ACCOUNT, HOMESERVER).unwrap();
    let run = archive
        .start(
            &[
                room(&ROOM_ID, "Main", Membership::Joined),
                room(&LEFT, "Former room", Membership::Left),
                room(&EMPTY, "Empty", Membership::Joined),
            ],
            false,
            None,
        )
        .unwrap();
    archive
        .commit_page(
            &run,
            &ROOM_ID,
            &[
                message(&ROOM_ID, "$fixed/+id", -5, "older text"),
                related("$reply", 1, "m.thread", "$fixed/+id", "東京 Café"),
                related("$edit", 2, "m.replace", "$fixed/+id", "new text"),
                event(
                    &ROOM_ID,
                    "$locked",
                    3,
                    "m.room.encrypted",
                    json!({"ciphertext":"fixturesecret"}),
                ),
                event(
                    &ROOM_ID,
                    "$file",
                    4,
                    "m.room.message",
                    json!({"msgtype":"m.file"}),
                ),
                event(
                    &ROOM_ID,
                    "$ordinary",
                    5,
                    "m.room.message",
                    json!({
                        "body": "> <@someone:example.test> duplicatequote\n\nactual reply",
                        "m.relates_to": { "m.in_reply_to": { "event_id": "$reply" } }
                    }),
                ),
            ],
            None,
        )
        .unwrap();
    archive
        .commit_page(
            &run,
            &LEFT,
            &[message(&LEFT, "$former", 0, "retained")],
            None,
        )
        .unwrap();
    archive.commit_page(&run, &EMPTY, &[], None).unwrap();
    archive.publish_fixture(&run).unwrap();
    let snapshot = archive.published_snapshot().unwrap().unwrap();
    archive::private_dir(&copy).unwrap();
    let db = archive::storage::open_read(&src).unwrap();
    db.execute(
        "VACUUM INTO ?1",
        [copy.join("archive.sqlite3").to_str().unwrap()],
    )
    .unwrap();
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(
        copy.join("archive.sqlite3"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    assert_eq!(
        rebuild_local(&copy, None).unwrap(),
        Stats {
            rooms: 3,
            messages: 6
        }
    );
    assert_eq!(
        archive::storage::open_read(&copy)
            .unwrap()
            .pragma_query_value(None, "journal_mode", |r| r.get::<_, String>(0))
            .unwrap(),
        "delete"
    );
    assert_eq!(
        archive.published_snapshot().unwrap().unwrap().stamp(),
        snapshot.stamp()
    );
    let reader = Reader::open(&copy, None).unwrap();
    assert_eq!(
        ids(&reader, &ROOM_ID),
        expected(&["$fixed/+id", "$reply", "$locked", "$file", "$ordinary"])
    );
    assert_eq!(ids(&reader, &LEFT), expected(&["$former"]));
    assert!(ids(&reader, &EMPTY).is_empty());
    assert_eq!(search_count(&reader, "\"new text\""), 1);
    assert_eq!(
        search_count(&reader, "older OR fixturesecret OR duplicatequote"),
        0
    );
    assert_eq!(search_count(&reader, "東京 AND café"), 1);
    let retained = search_rows(&reader, "retained from:@alice:example.test").unwrap();
    assert_eq!(retained.len(), 1);
    assert_eq!(retained[0].room_id, *LEFT);
    assert!(search_rows(&reader, "Tokyo AND").is_err());
    let root = reader
        .message(&ROOM_ID, "$fixed/+id".try_into().unwrap())
        .unwrap()
        .unwrap();
    assert!(root.edited);
    assert_eq!(root.thread.as_deref(), Some(&*root.event_id));
    let (replies, _) = reader
        .timeline(&ROOM_ID, root.thread.as_deref(), None)
        .unwrap();
    assert_eq!(replies.len(), 1);
    let rooms = reader.rooms().unwrap();
    let room = rooms.iter().find(|room| room.info.id == *ROOM_ID).unwrap();
    let permalink = room.permalink(&root.event_id);
    let parsed = matrix_sdk::ruma::MatrixToUri::parse(&permalink).unwrap();
    assert_eq!(parsed.id(), ROOM_ID.matrix_to_event_uri(root.event_id).id());
    assert!(Reader::open(&copy, Some("@other:example.test")).is_err());

    let current = pointer(&index_root(&copy)).unwrap().unwrap();
    drop(reader);
    let db = archive::storage::open_writer(&copy, None, None).unwrap();
    db.execute(
        "UPDATE rooms SET events=events+1 WHERE room_id=?1",
        [ROOM_ID.as_str()],
    )
    .unwrap();
    assert!(rebuild_local(&copy, None).is_err());
    assert_eq!(pointer(&index_root(&copy)).unwrap(), Some(current));
    db.execute(
        "UPDATE rooms SET events=events-1 WHERE room_id=?1",
        [ROOM_ID.as_str()],
    )
    .unwrap();
    db.execute(
        "UPDATE events SET timestamp=timestamp+1 WHERE room_id=?1",
        [ROOM_ID.as_str()],
    )
    .unwrap();
    assert!(rebuild_local(&copy, None).is_err());
    assert_eq!(pointer(&index_root(&copy)).unwrap(), Some(current));
    db.execute(
        "UPDATE events SET timestamp=timestamp-1 WHERE room_id=?1",
        [ROOM_ID.as_str()],
    )
    .unwrap();
    rebuild_local(&copy, None).unwrap();
    assert_ne!(pointer(&index_root(&copy)).unwrap(), Some(current));
}

#[test]
fn current_and_incremental_index_updates_tolerate_retirement_failure() {
    use std::os::unix::fs::PermissionsExt;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let mut archive = Archive::open(&root, ACCOUNT, HOMESERVER).unwrap();
    let rooms = [room(&ROOM_ID, "Main", Membership::Joined)];
    let run = archive.start(&rooms, false, None).unwrap();
    archive
        .commit_page(
            &run,
            &ROOM_ID,
            &[message(&ROOM_ID, "$original", 1, "original message")],
            None,
        )
        .unwrap();
    archive.publish_fixture(&run).unwrap();
    let before = archive.published_snapshot().unwrap().unwrap();
    ensure_current(&archive, &before, &before.rooms().unwrap(), None).unwrap();
    let reader = Reader::open(&root, None).unwrap();
    let path = index_root(&root);
    let old = generation(&path, reader.revision().generation);
    rebuild(&root, &path, &before, &before.rooms().unwrap(), None).unwrap();
    assert!(old.is_dir());
    assert_eq!(search_count(&reader, "original"), 1);
    drop(reader);

    let active = pointer(&path).unwrap().unwrap();
    let revision = Reader::open(&root, None).unwrap().revision();
    let permissions = fs::metadata(&old).unwrap().permissions();
    fs::set_permissions(&old, fs::Permissions::from_mode(0o500)).unwrap();
    let already_current = ensure_current(&archive, &before, &before.rooms().unwrap(), None);
    if old.exists() {
        fs::set_permissions(&old, permissions.clone()).unwrap();
    }
    already_current.unwrap();
    assert_eq!(pointer(&path).unwrap(), Some(active));
    assert_eq!(Reader::open(&root, None).unwrap().revision(), revision);

    let run = archive.start(&rooms, false, None).unwrap();
    archive
        .commit_page(
            &run,
            &ROOM_ID,
            &[message(&ROOM_ID, "$new", 2, "new message")],
            None,
        )
        .unwrap();
    let publication = archive.publish_fixture(&run).unwrap();
    let current = archive.published_snapshot().unwrap().unwrap();
    assert!(Reader::open(&root, None).is_err());
    if !old.exists() {
        archive::private_dir(&old).unwrap();
        fs::write(old.join("lease"), b"").unwrap();
    }
    fs::set_permissions(&old, fs::Permissions::from_mode(0o500)).unwrap();
    let updated = advance_to(&archive, &publication, &current, None);
    if old.exists() {
        fs::set_permissions(&old, permissions).unwrap();
    }
    updated.unwrap();
    assert_eq!(pointer(&path).unwrap(), Some(active));
    let reader = Reader::open(&root, None).unwrap();
    assert!(reader.revision().same_generation(revision));
    assert_ne!(reader.revision(), revision);
    assert_eq!(ids(&reader, &ROOM_ID), expected(&["$original", "$new"]));
    assert_eq!(search_count(&reader, "new"), 1);

    ensure_current(&archive, &current, &current.rooms().unwrap(), None).unwrap();
    assert!(!old.exists());
    assert_eq!(pointer(&path).unwrap(), Some(active));
    assert_eq!(
        Reader::open(&root, None).unwrap().revision(),
        reader.revision()
    );
}

#[test]
fn published_deltas_match_rebuild_and_recover_after_interruption() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let mut archive = Archive::open(&root, ACCOUNT, HOMESERVER).unwrap();
    let rooms = [
        room(&ROOM_ID, "Main", Membership::Joined),
        room(&LEFT, "Left", Membership::Left),
        room(&EMPTY, "Empty", Membership::Joined),
    ];
    let run = archive.start(&rooms, false, None).unwrap();
    archive
        .commit_page(
            &run,
            &ROOM_ID,
            &[
                message(&ROOM_ID, "$root", 1, "original paragraph"),
                related("$edit1", 2, "m.replace", "$root", "valid edit"),
                related("$edit2", 3, "m.replace", "$root", "obsolete phrase"),
                message(&ROOM_ID, "$hide", 4, "private phrase"),
                event(&ROOM_ID, "$locked", 5, "m.room.encrypted", json!({})),
                related("$late-reply", 6, "m.thread", "$late", "reply before root"),
            ],
            None,
        )
        .unwrap();
    archive
        .commit_page(
            &run,
            &LEFT,
            &[message(&LEFT, "$left", 1, "old left room")],
            None,
        )
        .unwrap();
    archive.commit_page(&run, &EMPTY, &[], None).unwrap();
    archive.publish_fixture(&run).unwrap();
    let before = archive.published_snapshot().unwrap().unwrap();
    let start = Instant::now();
    ensure_current(&archive, &before, &before.rooms().unwrap(), None).unwrap();
    eprintln!("fixture bootstrap: {:.2?}", start.elapsed());
    let previous_reader = Reader::open(&root, None).unwrap();
    assert_eq!(search_count(&previous_reader, "obsolete"), 1);

    let run = archive.start(&rooms, false, None).unwrap();
    for room in &rooms {
        archive.commit_page(&run, &room.id, &[], None).unwrap();
    }
    let publication = archive.publish_fixture(&run).unwrap();
    let unchanged = archive.published_snapshot().unwrap().unwrap();
    let start = Instant::now();
    advance_to(&archive, &publication, &unchanged, None).unwrap();
    eprintln!("fixture no-change update: {:.2?}", start.elapsed());
    assert_eq!(
        search_count(&Reader::open(&root, None).unwrap(), "obsolete"),
        1
    );

    let rooms = [
        room(&ROOM_ID, "Renamed", Membership::Joined),
        room(&LEFT, "Renamed left", Membership::Left),
    ];
    let run = archive.start(&rooms, false, None).unwrap();
    archive
        .commit_page(
            &run,
            &ROOM_ID,
            &[
                redaction("$removeedit", "$edit2"),
                redaction("$removemsg", "$hide"),
                message(&ROOM_ID, "$locked", 5, "now readable"),
                message(&ROOM_ID, "$late", 0, "late root"),
                message(&ROOM_ID, "$new", 6, "latest"),
                event(&ROOM_ID, "$file", 8, "m.room.message", json!({
                    "msgtype": "m.file", "url": "mxc://example.test/file", "body": "index fixture"
                })),
            ],
            None,
        )
        .unwrap();
    archive.commit_page(&run, &LEFT, &[], None).unwrap();
    let publication = archive.publish_fixture(&run).unwrap();
    let current = archive.published_snapshot().unwrap().unwrap();
    assert!(Reader::open(&root, None).is_err());
    let cancelled = AtomicBool::new(true);
    assert!(advance_to(&archive, &publication, &current, Some(&cancelled)).is_err());
    assert!(Reader::open(&root, None).is_err());
    assert_eq!(search_count(&previous_reader, "obsolete"), 1);
    let start = Instant::now();
    advance_to(&archive, &publication, &current, None).unwrap();
    eprintln!("fixture one-room update: {:.2?}", start.elapsed());
    let reader = Reader::open(&root, None).unwrap();
    assert_ne!(previous_reader.revision(), reader.revision());
    assert_eq!(
        reader
            .rooms()
            .unwrap()
            .iter()
            .map(|room| room.label().to_owned())
            .collect::<Vec<_>>(),
        ["Empty", "Renamed", "Renamed left"]
    );
    assert_eq!(search_count(&reader, "obsolete OR private"), 0);
    assert_eq!(search_count(&reader, "valid OR readable"), 2);
    let late = reader
        .message(&ROOM_ID, "$late".try_into().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(late.thread, Some(late.event_id));
    assert_eq!(ids(&reader, &LEFT), expected(&["$left"]));
    let complete = ids(&reader, &ROOM_ID);
    let rooms_after_delta = reader.rooms().unwrap();
    let messages_after_delta = reader.timeline(&ROOM_ID, None, None).unwrap();
    let previous_gen = pointer(&index_root(&root)).unwrap().unwrap();
    drop(archive);
    rebuild_local(&root, None).unwrap();
    let fresh = Reader::open(&root, None).unwrap();
    assert_ne!(fresh.revision().generation, reader.revision().generation);
    assert!(generation(&index_root(&root), previous_gen.generation).is_dir());
    assert_eq!(complete, ids(&fresh, &ROOM_ID));
    assert_eq!(rooms_after_delta, fresh.rooms().unwrap());
    assert_eq!(
        messages_after_delta,
        fresh.timeline(&ROOM_ID, None, None).unwrap()
    );
    drop(reader);
    drop(previous_reader);
    let mut archive = Archive::open(&root, ACCOUNT, HOMESERVER).unwrap();
    let latest = archive.published_snapshot().unwrap().unwrap();
    ensure_current(&archive, &latest, &latest.rooms().unwrap(), None).unwrap();
    assert!(!generation(&index_root(&root), previous_gen.generation).exists());

    let run = archive.start(&rooms, true, None).unwrap();
    archive
        .commit_page(
            &run,
            &ROOM_ID,
            &[message(&ROOM_ID, "$last", -10, "replacement snapshot")],
            None,
        )
        .unwrap();
    archive.commit_page(&run, &LEFT, &[], None).unwrap();
    let publication = archive.publish_fixture(&run).unwrap();
    let full = archive.published_snapshot().unwrap().unwrap();
    advance_to(&archive, &publication, &full, None).unwrap();
    assert_eq!(
        ids(&Reader::open(&root, None).unwrap(), &ROOM_ID),
        expected(&["$last"])
    );
}

#[test]
fn chronological_paging_and_long_ids_round_trip() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let mut archive = Archive::open(&root, ACCOUNT, HOMESERVER).unwrap();
    let long: OwnedRoomId = format!("!{}:example.test", "a".repeat(230))
        .try_into()
        .unwrap();
    let rooms = [room(&long, "Long ID", Membership::Joined)];
    let run = archive.start(&rooms, false, None).unwrap();
    let events = (0..110)
        .map(|index| {
            message(
                &long,
                &format!("$event{index:03}{}", "b".repeat(230)),
                1,
                "same token",
            )
        })
        .collect::<Vec<_>>();
    archive.commit_page(&run, &long, &events, None).unwrap();
    archive.publish_fixture(&run).unwrap();
    let snapshot = archive.published_snapshot().unwrap().unwrap();
    ensure_current(&archive, &snapshot, &snapshot.rooms().unwrap(), None).unwrap();
    let reader = Reader::open(&root, None).unwrap();
    assert_eq!(
        ids(&reader, &long),
        events
            .iter()
            .map(|event| event.event_id.to_string())
            .collect()
    );
    let matches = search_rows(&reader, "token from:@alice:example.test").unwrap();
    assert_eq!(matches.len(), events.len());
    assert!(
        matches
            .windows(2)
            .all(|pair| pair[0].sort_key() > pair[1].sort_key())
    );
    let (older, newer) = reader
        .room_context(&long, &events[50].event_id, &events[50].event_id)
        .unwrap();
    assert_eq!(older.unwrap().event_id, events[49].event_id);
    assert_eq!(newer.unwrap().event_id, events[51].event_id);
    let (older, newer) = reader
        .room_context(
            &long,
            &events[0].event_id,
            &events[events.len() - 1].event_id,
        )
        .unwrap();
    assert!(older.is_none() && newer.is_none());
}

#[test]
#[ignore = "set MATRIX_EXPORT_TEST_ARCHIVE to benchmark an existing archive in a private temporary copy"]
fn representative_archive_deltas() {
    let source = std::env::var_os("MATRIX_EXPORT_TEST_ARCHIVE").unwrap();
    let source = Path::new(&source);
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let before = PublishedSnapshot::load(source, None).unwrap().unwrap();
    archive::private_dir(&root).unwrap();
    let sqlite = archive::storage::open_read(source).unwrap();
    sqlite
        .execute(
            "VACUUM INTO ?1",
            [root.join("archive.sqlite3").to_str().unwrap()],
        )
        .unwrap();
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(
        root.join("archive.sqlite3"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    drop(sqlite);
    let start = Instant::now();
    let backfilled = rebuild_local(&root, None).unwrap();
    eprintln!(
        "representative bootstrap: {:.2?}; {backfilled:?}",
        start.elapsed()
    );
    let mut archive = Archive::open(
        &root,
        before.stamp().identity.account.as_str(),
        &before.stamp().identity.homeserver,
    )
    .unwrap();
    assert_eq!(
        archive.published_snapshot().unwrap().unwrap().stamp(),
        before.stamp()
    );
    let rooms = before
        .rooms()
        .unwrap()
        .iter()
        .map(|room| room.room.clone())
        .collect::<Vec<_>>();
    let target = rooms
        .iter()
        .find(|room| room.membership == Membership::Joined)
        .unwrap();
    let run = archive.start(&rooms, false, None).unwrap();
    for room in rooms.iter().filter(|room| room.membership.accessible()) {
        archive.commit_page(&run, &room.id, &[], None).unwrap();
    }
    let publication = archive.publish_fixture(&run).unwrap();
    let stable = archive.published_snapshot().unwrap().unwrap();
    assert_eq!(before.stamp().revision, stable.stamp().revision);
    let start = Instant::now();
    advance_to(&archive, &publication, &stable, None).unwrap();
    eprintln!(
        "representative no-change index update: {:.2?}",
        start.elapsed()
    );
    let run = archive.start(&rooms, false, None).unwrap();
    let addition = format!("$matrix-export-test-{}", Uuid::new_v4());
    for room in rooms.iter().filter(|room| room.membership.accessible()) {
        let new = (room.id == target.id)
            .then(|| message(&room.id, &addition, 1, "temporary acceptance message"));
        archive
            .commit_page(&run, &room.id, new.as_slice(), None)
            .unwrap();
    }
    let publication = archive.publish_fixture(&run).unwrap();
    let after = archive.published_snapshot().unwrap().unwrap();
    let start = Instant::now();
    advance_to(&archive, &publication, &after, None).unwrap();
    eprintln!(
        "representative one-room index update: {:.2?}",
        start.elapsed()
    );
    let updated = Reader::open(&root, None).unwrap();
    let keys = ids(&updated, &target.id);
    assert!(keys.contains(&addition));
    drop(archive);
    assert_eq!(
        rebuild_local(&root, None).unwrap(),
        Stats {
            rooms: backfilled.rooms,
            messages: backfilled.messages + 1
        }
    );
    assert_eq!(keys, ids(&Reader::open(&root, None).unwrap(), &target.id));
}

#[test]
fn typed_catalog_preserves_existing_serialized_format() {
    let archive_id = Uuid::new_v4();
    let revision = Uuid::new_v4();
    let value = json!({
        "version": VERSION,
        "archive_id": archive_id,
        "source": revision,
        "account": ACCOUNT,
        "homeserver": HOMESERVER,
    });
    let catalog: Catalog = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(catalog.stamp.identity.archive_id, archive_id);
    assert_eq!(catalog.stamp.revision, revision);
    assert_eq!(serde_json::to_value(catalog).unwrap(), value);
}

fn publish_message(archive: &mut Archive, id: &str, timestamp: i64) -> Publication {
    let run = archive
        .start(&[room(&ROOM_ID, "Main", Membership::Joined)], false, None)
        .unwrap();
    archive
        .commit_page(
            &run,
            &ROOM_ID,
            &[message(&ROOM_ID, id, timestamp, "fixture")],
            None,
        )
        .unwrap();
    archive.publish_fixture(&run).unwrap()
}

fn replace_catalog(root: &Path, data: &[u8]) {
    let path = index_root(root);
    let active = pointer(&path).unwrap().unwrap();
    let mut writer =
        xapian::Writer::open(&generation(&path, active.generation).join("db"), false).unwrap();
    let transaction = writer.begin().unwrap();
    transaction.metadata(METADATA, data).unwrap();
    transaction.commit().unwrap();
}

#[test]
fn inspection_and_update_plans_distinguish_identity_revision_and_damage() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let mut archive = Archive::open(&root, ACCOUNT, HOMESERVER).unwrap();
    let first = publish_message(&mut archive, "$first", 1);
    let snapshot = archive.published_snapshot().unwrap().unwrap();
    let inspect = |stamp: &PublishedStamp| inspect_index(&root, stamp).unwrap();
    assert!(matches!(inspect(&first.stamp), IndexState::Missing));
    assert!(matches!(
        update_plan(inspect(&first.stamp), Some(&first)).unwrap(),
        UpdatePlan::Rebuild
    ));
    advance_to(&archive, &first, &snapshot, None).unwrap();
    assert!(matches!(
        update_plan(inspect(&first.stamp), Some(&first)).unwrap(),
        UpdatePlan::Current(_)
    ));
    assert!(Reader::open(&root, Some("@bob:example.test")).is_err());

    let second = publish_message(&mut archive, "$second", 2);
    assert!(matches!(inspect(&second.stamp), IndexState::Stale(_)));
    assert!(matches!(
        update_plan(inspect(&second.stamp), Some(&second)).unwrap(),
        UpdatePlan::Incremental(..)
    ));
    let third = publish_message(&mut archive, "$third", 3);
    let current = archive.published_snapshot().unwrap().unwrap();
    assert_ne!(second.stamp, third.stamp);
    assert!(matches!(
        update_plan(inspect(&third.stamp), Some(&third)).unwrap(),
        UpdatePlan::Rebuild
    ));
    let old = Reader::open(&root, None);
    assert!(old.is_err());
    let path = index_root(&root);
    let original = pointer(&path).unwrap().unwrap();
    let cancelled = AtomicBool::new(true);
    assert!(advance_to(&archive, &third, &current, Some(&cancelled)).is_err());
    assert_eq!(pointer(&path).unwrap(), Some(original));
    advance_to(&archive, &third, &current, None).unwrap();
    assert_ne!(pointer(&path).unwrap(), Some(original));
    let accessible = Reader::open(&root, None).unwrap();
    assert_eq!(
        ids(&accessible, &ROOM_ID),
        expected(&["$first", "$second", "$third"])
    );
    drop(accessible);

    for (account, homeserver) in [
        (Some("@bob:example.test"), None),
        (None, Some("https://other.test/")),
    ] {
        let mut catalog = Catalog::from(&third.stamp);
        if let Some(account) = account {
            catalog.stamp.identity.account = account.try_into().unwrap();
        }
        if let Some(homeserver) = homeserver {
            catalog.stamp.identity.homeserver = homeserver.into();
        }
        replace_catalog(&root, &serde_json::to_vec(&catalog).unwrap());
        assert!(matches!(
            inspect(&third.stamp),
            IndexState::ForeignAccount(_)
        ));
        assert!(advance_to(&archive, &third, &current, None).is_err());
        assert!(Reader::open(&root, None).is_err());
    }

    let mut catalog = Catalog::from(&third.stamp);
    catalog.stamp.identity.archive_id = Uuid::new_v4();
    replace_catalog(&root, &serde_json::to_vec(&catalog).unwrap());
    assert!(matches!(inspect(&third.stamp), IndexState::Incompatible(_)));
    advance_to(&archive, &third, &current, None).unwrap();
    replace_catalog(&root, b"not JSON");
    assert!(matches!(inspect(&third.stamp), IndexState::Unusable(_)));
    assert!(Reader::open(&root, None).is_err());
    advance_to(&archive, &third, &current, None).unwrap();
    fs::write(path.join("current.json"), b"{").unwrap();
    assert!(matches!(inspect(&third.stamp), IndexState::Unusable(_)));
    assert!(Reader::open(&root, None).is_err());
    advance_to(&archive, &third, &current, None).unwrap();
    assert!(matches!(inspect(&third.stamp), IndexState::Current(_)));
    assert_eq!(
        ids(&Reader::open(&root, None).unwrap(), &ROOM_ID),
        expected(&["$first", "$second", "$third"])
    );
}

#[test]
fn consistent_read_modes_handle_generation_changes_and_published_staleness() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let mut archive = Archive::open(&root, ACCOUNT, HOMESERVER).unwrap();
    let first = publish_message(&mut archive, "$first", 1);
    let snapshot = archive.published_snapshot().unwrap().unwrap();
    advance_to(&archive, &first, &snapshot, None).unwrap();
    let path = index_root(&root);
    let mut calls = 0;
    let latest = consistent_read(
        &root,
        None,
        ReadMode::Latest,
        || Ok(()),
        |reader| {
            calls += 1;
            let revision = reader.revision();
            if calls == 1 {
                rebuild(&root, &path, &snapshot, &first.rooms, None)?;
            }
            Ok(revision)
        },
    )
    .unwrap();
    assert_eq!(calls, 2);
    assert_eq!(latest, Reader::open(&root, None).unwrap().revision());
    let mut calls = 0;
    let error = consistent_read(
        &root,
        None,
        ReadMode::Continuation(latest),
        || Ok(()),
        |_| {
            calls += 1;
            rebuild(&root, &path, &snapshot, &first.rooms, None)?;
            Ok(())
        },
    )
    .unwrap_err();
    assert_eq!(calls, 1);
    assert!(matches!(
        error.downcast_ref::<ReadFailure>(),
        Some(ReadFailure::StaleContinuation)
    ));

    let mut emitted = Vec::new();
    let error = stream_read(
        &root,
        None,
        |reader, emit| {
            let revision = reader.revision();
            let old = generation(&path, revision.generation);
            emit(&revision)?;
            rebuild(&root, &path, &snapshot, &first.rooms, None)?;
            assert!(old.is_dir());
            assert_eq!(reader.message_count()?, 1);
            emit(&reader.revision())?;
            Ok(Some(revision))
        },
        |revision| {
            emitted.push(*revision);
            Ok(())
        },
    )
    .unwrap_err();
    assert_eq!(emitted.len(), 2);
    assert_eq!(emitted[0], emitted[1]);
    assert!(matches!(
        error.downcast_ref::<ReadFailure>(),
        Some(ReadFailure::Changed)
    ));

    let mut emitted = false;
    assert!(
        stream_read(
            &root,
            None,
            |_, emit| {
                rebuild(&root, &path, &snapshot, &first.rooms, None)?;
                emit(&())?;
                Ok(None)
            },
            |_| {
                emitted = true;
                Ok(())
            }
        )
        .is_err()
    );
    assert!(!emitted);

    let original = Reader::open(&root, None).unwrap().revision();
    let publication = publish_message(&mut archive, "$new", 2);
    let error = consistent_read::<()>(
        &root,
        None,
        ReadMode::Continuation(original),
        || Ok(()),
        |_| unreachable!(),
    )
    .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<ReadFailure>(),
        Some(ReadFailure::StaleContinuation)
    ));
    let current = archive.published_snapshot().unwrap().unwrap();
    advance_to(&archive, &publication, &current, None).unwrap();
    assert_eq!(
        consistent_read(
            &root,
            None,
            ReadMode::Latest,
            || Ok(()),
            Reader::message_count
        )
        .unwrap(),
        2
    );
}

#[test]
fn room_catalog_is_reused_within_filtered_read_and_not_across_revisions() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let mut archive = Archive::open(&root, ACCOUNT, HOMESERVER).unwrap();
    let first = publish_message(&mut archive, "$first", 1);
    let snapshot = archive.published_snapshot().unwrap().unwrap();
    advance_to(&archive, &first, &snapshot, None).unwrap();
    consistent_read(
        &root,
        None,
        ReadMode::Latest,
        || Ok(()),
        |reader| {
            let before = reader.room_catalog(|| Ok(()))?;
            assert_eq!(search_count(reader, "room:Main from:alice"), 1);
            let mut checks = 0;
            let after = reader.room_catalog(|| {
                checks += 1;
                Ok(())
            })?;
            assert_eq!(checks, 1);
            assert!(std::ptr::eq(before, after));
            assert_eq!(after.label(&ROOM_ID), Some("Main"));
            Ok(())
        },
    )
    .unwrap();

    let run = archive
        .start(
            &[room(&ROOM_ID, "Renamed", Membership::Joined)],
            false,
            None,
        )
        .unwrap();
    archive.commit_page(&run, &ROOM_ID, &[], None).unwrap();
    let publication = archive.publish_fixture(&run).unwrap();
    assert!(publication.event_rooms.is_empty());
    let current = archive.published_snapshot().unwrap().unwrap();
    advance_to(&archive, &publication, &current, None).unwrap();
    consistent_read(
        &root,
        None,
        ReadMode::Latest,
        || Ok(()),
        |reader| {
            assert_eq!(search_count(reader, "room:Renamed"), 1);
            assert_eq!(
                reader.room_catalog(|| Ok(()))?.label(&ROOM_ID),
                Some("Renamed")
            );
            Ok(())
        },
    )
    .unwrap();
}

#[test]
#[ignore = "synthetic many-room read benchmark"]
fn many_room_consistent_reads_benchmark() {
    use std::hint::black_box;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let mut archive = Archive::open(&root, ACCOUNT, HOMESERVER).unwrap();
    let members = (0..1024)
        .map(|i| {
            (
                format!("@member{i}:example.test").try_into().unwrap(),
                format!("Member display name {i}"),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let rooms = (0..96)
        .map(|i| {
            let id: OwnedRoomId = format!("!room{i}:example.test").try_into().unwrap();
            let mut info = room(&id, &format!("Example room {i}"), Membership::Joined);
            info.member_names = members.clone();
            info
        })
        .collect::<Vec<_>>();
    let run = archive.start(&rooms, false, None).unwrap();
    for info in &rooms {
        archive.commit_page(&run, &info.id, &[], None).unwrap();
    }
    let publication = archive.publish_fixture(&run).unwrap();
    let snapshot = archive.published_snapshot().unwrap().unwrap();
    advance_to(&archive, &publication, &snapshot, None).unwrap();

    const ITERATIONS: u32 = 10;
    let start = Instant::now();
    for _ in 0..ITERATIONS {
        let snapshot = PublishedSnapshot::load(&root, None).unwrap().unwrap();
        assert_eq!(black_box(snapshot.rooms().unwrap()).len(), rooms.len());
    }
    let full = start.elapsed() / ITERATIONS;
    let start = Instant::now();
    for _ in 0..ITERATIONS {
        assert_eq!(
            black_box(lifecycle::require_stamp(&root, None).unwrap()),
            publication.stamp
        );
    }
    let stamp = start.elapsed() / ITERATIONS;
    let start = Instant::now();
    for _ in 0..ITERATIONS {
        assert_eq!(
            consistent_read(
                &root,
                None,
                ReadMode::Latest,
                || Ok(()),
                Reader::message_count
            )
            .unwrap(),
            0
        );
    }
    let read = start.elapsed() / ITERATIONS;
    let reader = Reader::open(&root, None).unwrap();
    let start = Instant::now();
    let catalog = reader.room_catalog(|| Ok(())).unwrap();
    let load = start.elapsed();
    let start = Instant::now();
    for _ in 0..ITERATIONS {
        assert!(std::ptr::eq(
            catalog,
            reader.room_catalog(|| Ok(())).unwrap()
        ));
    }
    let reuse = start.elapsed() / ITERATIONS;
    eprintln!(
        "96 rooms × 1024 members: full SQLite snapshot + rooms {full:.2?}; stamp {stamp:.2?}; complete consistent count read {read:.2?}; indexed room catalog load {load:.2?}; reuse {reuse:.2?}"
    );
}
