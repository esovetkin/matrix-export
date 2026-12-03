use std::{fs, io::Cursor, path::Path};

use matrix_sdk::ruma::{api::client::error::ErrorKind, room_id, serde::Raw, user_id};
use matrix_sdk_crypto::{
    DecryptionSettings, OlmMachine, TrustRequirement, decrypt_room_key_export,
    encrypt_room_key_export,
    olm::ExportedRoomKey,
    vodozemac::{
        megolm::{GroupSession, InboundGroupSession, SessionConfig},
        olm::Account,
    },
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixListener,
};

use crate::{
    Args,
    archive::{Archive, ScanPlan, ScanState, ThreadPageEnd, private_dir},
    auth::{Auth, import_keys},
    event::{Event, EventStatus},
    export::run_with_auth,
    matrix::{Membership, RoomInfo},
};

fn room(id: &str, membership: Membership) -> RoomInfo {
    RoomInfo {
        id: id.try_into().unwrap(),
        name: None,
        membership,
        via: Vec::new(),
        space_children: Vec::new(),
        member_names: Default::default(),
    }
}

fn raw_message(id: &str, timestamp: i64, sender: &str) -> Value {
    json!({
        "event_id": id, "origin_server_ts": timestamp, "sender": sender,
        "type": "m.room.message", "content": {"msgtype": "m.text", "body": id},
    })
}

fn archive_summary(root: &Path) -> Value {
    let snapshot = crate::archive::PublishedSnapshot::load(root, None)
        .unwrap()
        .unwrap();
    json!({"run_id":snapshot.stamp().revision,"rooms":snapshot.rooms().unwrap()})
}

fn room_events(root: &Path, room: &str) -> Vec<Value> {
    let snapshot = crate::archive::PublishedSnapshot::load(root, None)
        .unwrap()
        .unwrap();
    let mut events = Vec::new();
    snapshot
        .visit_events(&matrix_sdk::ruma::RoomId::parse(room).unwrap(), |event| {
            events.push(serde_json::to_value(event)?);
            Ok(())
        })
        .unwrap();
    events
}

fn summary<'a>(manifest: &'a Value, id: &str) -> &'a Value {
    manifest["rooms"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["room"]["id"] == id)
        .unwrap()
}

#[test]
fn resumes_transactional_pages_and_retains_previous_publications() {
    const USER: &str = "@alice:example.test";
    const SERVER: &str = "https://example.test/";
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("archive");
    let rooms = [
        room("!dm:example.test", Membership::Joined),
        room("!group:example.test", Membership::Joined),
        room("!inaccessible:example.test", Membership::Left),
        room("!empty:example.test", Membership::Left),
        room("!invite:example.test", Membership::Invited),
        room("!knock:example.test", Membership::Knocked),
    ];
    let dm = &rooms[0].id;
    let event = |id, timestamp, sender| {
        Event::from_raw(dm, raw_message(id, timestamp, sender))
            .unwrap()
            .unwrap()
    };
    let mut archive = Archive::open(&root, USER, SERVER).unwrap();
    assert!(Archive::open(&root, USER, SERVER).is_err());
    let run = archive.start(&rooms, false, None).unwrap();
    assert!(
        archive
            .commit_page(
                &run,
                dm,
                &[event("$second", 200, "@bob:example.test")],
                Some("a")
            )
            .unwrap()
            .active()
    );
    assert!(
        archive
            .commit_page(&run, dm, &[], Some("b"))
            .unwrap()
            .active()
    );
    assert!(archive.published_snapshot().unwrap().is_none());
    drop(archive);

    let mut archive = Archive::open(&root, USER, SERVER).unwrap();
    let resumed = archive.start(&[], false, None).unwrap();
    assert_eq!(resumed.id, run.id);
    let progress = archive
        .rooms(&run)
        .unwrap()
        .into_iter()
        .find(|entry| &entry.info.id == dm)
        .unwrap();
    assert_eq!(progress.state.cursor(), Some("b"));
    assert!(
        archive
            .commit_page(
                &run,
                dm,
                &[
                    event("$first", 100, USER),
                    event("$second", 200, "@bob:example.test")
                ],
                None
            )
            .unwrap()
            .active()
    );
    let group_event = Event::from_raw(&rooms[1].id, raw_message("$group", 100, USER))
        .unwrap()
        .unwrap();
    archive
        .commit_page(&run, &rooms[1].id, &[group_event], None)
        .unwrap();
    archive
        .room_error(&run, &rooms[2].id, "Matrix HTTP 403 (M_FORBIDDEN)")
        .unwrap();
    archive.commit_page(&run, &rooms[3].id, &[], None).unwrap();
    assert!(archive.publish_fixture(&run).unwrap().partial());
    let first = archive_summary(&root);
    let first_lines = room_events(&root, dm.as_str());
    let lines = &first_lines;
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["event_id"], "$first");
    assert_eq!(lines[1]["sender"], "@bob:example.test");
    assert_eq!(summary(&first, "!group:example.test")["status"], "complete");
    assert_eq!(summary(&first, "!empty:example.test")["status"], "empty");
    assert_eq!(
        summary(&first, "!inaccessible:example.test")["status"],
        "inaccessible"
    );
    assert_eq!(summary(&first, "!invite:example.test")["status"], "skipped");
    assert_eq!(summary(&first, "!knock:example.test")["status"], "skipped");

    drop(archive);
    let mut archive = Archive::open(&root, USER, SERVER).unwrap();
    let fresh = archive.start(&rooms[..1], true, None).unwrap();
    assert_ne!(fresh.id, run.id);
    let mut redaction = raw_message("$redaction", 300, USER);
    redaction["type"] = json!("m.room.redaction");
    redaction["content"] = json!({"redacts": "$first"});
    let redaction = Event::from_raw(dm, redaction).unwrap().unwrap();
    archive
        .commit_page(
            &fresh,
            dm,
            &[
                redaction,
                event("$first", 100, USER),
                event("$new", 400, USER),
            ],
            None,
        )
        .unwrap();
    assert_eq!(archive_summary(&root)["run_id"], run.id.to_string());
    assert!(archive.publish_fixture(&fresh).unwrap().partial());
    assert_eq!(room_events(&root, "!group:example.test").len(), 1);
    let lines = room_events(&root, dm.as_str());
    assert_eq!(lines[0]["status"], "redacted");
    assert_eq!(lines[0]["raw"]["content"], json!({}));
    assert_eq!(lines[2]["event_id"], "$new");
    assert_eq!(first_lines[0]["status"], "readable");
    drop(archive);
    assert!(Archive::open(&root, "@other:example.test", SERVER).is_err());
}

fn encrypted_message() -> (Value, ExportedRoomKey) {
    let room = room_id!("!encrypted:example.test");
    let config = SessionConfig::version_1();
    let mut session = GroupSession::new(config);
    let incoming = InboundGroupSession::new(&session.session_key(), config);
    let sender_key = Account::new().curve25519_key().to_base64();
    let plaintext = json!({
        "room_id": room, "type": "m.room.message",
        "content": {"msgtype": "m.text", "body": "old plaintext"},
    });
    let message = json!({
        "event_id": "$encrypted", "origin_server_ts": 50,
        "sender": "@bob:example.test", "type": "m.room.encrypted",
        "content": {
            "algorithm": "m.megolm.v1.aes-sha2", "session_id": session.session_id(),
            "sender_key": sender_key, "device_id": "BOB", "ciphertext": session.encrypt(plaintext.to_string()).to_base64(),
        },
    });
    let key = serde_json::from_value(json!({
        "algorithm": "m.megolm.v1.aes-sha2", "room_id": room, "sender_key": sender_key,
        "session_id": session.session_id(), "session_key": incoming.export_at_first_known_index().to_base64(),
    })).unwrap();
    (message, key)
}

#[tokio::test]
async fn exported_key_decrypts_the_same_event_after_import() {
    use matrix_sdk::ruma::device_id;

    let room = room_id!("!encrypted:example.test").to_owned();
    let (event, key) = encrypted_message();
    let placeholder = Event::from_raw(&room, event.clone()).unwrap().unwrap();
    assert_eq!(placeholder.status, EventStatus::Undecryptable);
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("archive");
    let rooms = [RoomInfo {
        id: room.clone(),
        name: None,
        membership: Membership::Joined,
        via: Vec::new(),
        space_children: Vec::new(),
        member_names: Default::default(),
    }];
    let mut archive = Archive::open(&root, "@alice:example.test", "https://example.test/").unwrap();
    let initial = archive.start(&rooms, false, None).unwrap();
    archive
        .commit_page(&initial, &room, &[placeholder], None)
        .unwrap();
    let initial_manifest = archive.publish_fixture(&initial).unwrap();
    assert!(initial_manifest.partial());
    assert_eq!(initial_manifest.rooms[0].undecryptable, 1);
    let machine = OlmMachine::new(user_id!("@alice:example.test"), device_id!("ALICE")).await;
    let encrypted = Raw::from_json_string(event.to_string()).unwrap();
    let settings = DecryptionSettings {
        sender_device_trust_requirement: TrustRequirement::Untrusted,
    };
    assert!(
        machine
            .decrypt_room_event(&encrypted, &room, &settings)
            .await
            .is_err()
    );
    let serialized = encrypt_room_key_export(&[key], "fixture-passphrase", 10).unwrap();
    let keys = decrypt_room_key_export(Cursor::new(serialized), "fixture-passphrase").unwrap();
    machine
        .store()
        .import_exported_room_keys(keys, |_, _| {})
        .await
        .unwrap();
    let decrypted = machine
        .decrypt_room_event(&encrypted, &room, &settings)
        .await
        .unwrap();
    let raw = serde_json::from_str(decrypted.event.json().get()).unwrap();
    let record = Event::from_raw(&room, raw).unwrap().unwrap();
    assert_eq!(record.event_id.as_str(), "$encrypted");
    assert_eq!(record.status, EventStatus::Readable);
    assert_eq!(record.raw["content"]["body"], "old plaintext");
    let next = archive.start(&rooms, false, None).unwrap();
    archive.commit_page(&next, &room, &[record], None).unwrap();
    let new_manifest = archive.publish_fixture(&next).unwrap();
    assert!(!new_manifest.partial());
    let contents = serde_json::to_string(&room_events(&root, room.as_str())).unwrap();
    assert!(contents.contains("old plaintext"));
    assert!(!contents.contains("fixture-passphrase"));
    assert!(!contents.contains("ciphertext"));
}

#[tokio::test]
#[ignore = "requires permission to bind a Unix-domain socket"]
async fn unix_http_fixture_exports_rooms_and_reuses_session() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("matrix.sock");
    let listener = UnixListener::bind(&socket)
        .expect("local HTTP fixture requires Unix socket bind permission");
    let (encrypted, room_key) = encrypted_message();
    let key_path = dir.path().join("keys.txt");
    fs::write(
        &key_path,
        encrypt_room_key_export(&[room_key], "fixture-passphrase", 10).unwrap(),
    )
    .unwrap();
    let forbid_plain = Arc::new(AtomicBool::new(false));
    let server = tokio::spawn(serve_fixture(listener, encrypted, forbid_plain.clone()));
    let root = dir.path().join("archive");
    private_dir(&root).unwrap();
    let mut args = Args {
        user: "@alice:example.test".try_into().unwrap(),
        output: root.clone(),
        homeserver: Some("http://localhost/".parse().unwrap()),
        non_interactive: true,
        recover_keys: false,
        full: false,
    };
    let state_dir = dir.path().join("state");
    let auth = Auth::open_at(&args, state_dir.clone(), false).unwrap();
    assert!(
        auth.connect()
            .await
            .unwrap_err()
            .to_string()
            .contains("interactive Matrix login required")
    );
    drop(auth);
    args.non_interactive = false;
    let mut auth = Auth::open_at(&args, state_dir.clone(), false).unwrap();
    auth.mock_transport(&socket).unwrap();
    assert!(
        run_with_auth(&args, &auth, &std::sync::atomic::AtomicBool::new(false))
            .await
            .unwrap()
    );
    let manifest = archive_summary(&root);
    assert_eq!(
        summary(&manifest, "!left:example.test")["status"],
        "complete"
    );
    assert_eq!(summary(&manifest, "!empty:example.test")["status"], "empty");
    assert_eq!(summary(&manifest, "!group:example.test")["messages"], 1);
    assert_eq!(
        summary(&manifest, "!forbidden:example.test")["status"],
        "inaccessible"
    );
    assert_eq!(
        summary(&manifest, "!invite:example.test")["status"],
        "skipped"
    );
    assert_eq!(
        summary(&manifest, "!knock:example.test")["status"],
        "skipped"
    );
    assert_eq!(
        summary(&manifest, "!encrypted:example.test")["undecryptable"],
        1
    );
    let messages = room_events(&root, "!plain:example.test");
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0]["event_id"], "$first");
    assert_eq!(
        messages[1]["raw"]["content"]["m.relates_to"]["rel_type"],
        "m.thread"
    );
    drop(auth);

    args.non_interactive = true;
    let mut auth = Auth::open_at(&args, state_dir, false).unwrap();
    auth.mock_transport(&socket).unwrap();
    let restore = auth.connect().await.unwrap();
    import_keys(&restore, key_path, "fixture-passphrase")
        .await
        .unwrap();
    drop(restore);
    args.full = true;
    forbid_plain.store(true, Ordering::Relaxed);
    assert!(
        run_with_auth(&args, &auth, &std::sync::atomic::AtomicBool::new(false))
            .await
            .unwrap()
    );
    let current = archive_summary(&root);
    assert_ne!(manifest["run_id"], current["run_id"]);
    let plain = summary(&current, "!plain:example.test");
    assert_eq!(plain["status"], "partial");
    assert_eq!(plain["error"], "Matrix HTTP 403 (M_FORBIDDEN)");
    assert_eq!(plain["messages"], 2);
    let index = crate::search::Reader::open(&root, None).unwrap();
    assert!(
        index
            .message(
                room_id!("!plain:example.test"),
                matrix_sdk::ruma::event_id!("$first")
            )
            .unwrap()
            .is_some()
    );
    let recovered = summary(&current, "!encrypted:example.test");
    assert_eq!(recovered["undecryptable"], 0);
    assert_eq!(
        room_events(&root, "!encrypted:example.test")[0]["raw"]["content"]["body"],
        "old plaintext"
    );

    let client = auth.connect().await.unwrap();
    let replay = crate::matrix::inventory(&client, Some("inventory"))
        .await
        .unwrap();
    let id = room_id!("!plain:example.test");
    assert_eq!(replay.next_batch, "redaction");
    assert_eq!(
        Event::from_timeline(&id.to_owned(), &replay.timeline[id][0])
            .unwrap()
            .unwrap()
            .redaction_target(),
        Some("$first")
    );
    drop(client);
    args.full = false;
    assert!(
        run_with_auth(&args, &auth, &AtomicBool::new(false))
            .await
            .unwrap()
    );
    let archive = Archive::open(&root, args.user.as_str(), "http://localhost/").unwrap();
    assert_eq!(
        archive.published_token().unwrap().as_deref(),
        Some("redaction")
    );
    let current = archive_summary(&root);
    let plain = summary(&current, id.as_str());
    assert_eq!(plain["status"], "partial");
    assert_eq!(plain["error"], "Matrix HTTP 403 (M_FORBIDDEN)");
    let index = crate::search::Reader::open(&root, None).unwrap();
    let message = index
        .message(id, matrix_sdk::ruma::event_id!("$first"))
        .unwrap()
        .unwrap();
    assert_eq!(message.status, EventStatus::Redacted);
    assert!(message.body.is_empty());
    server.abort();
}

async fn serve_fixture(
    listener: UnixListener,
    encrypted: Value,
    forbid_plain: std::sync::Arc<std::sync::atomic::AtomicBool>,
) {
    loop {
        let (mut socket, _) = listener.accept().await.unwrap();
        let event = encrypted.clone();
        let forbid_plain = forbid_plain.clone();
        tokio::spawn(async move {
            let mut request = Vec::new();
            let mut buffer = [0; 4096];
            while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                let Ok(read) = socket.read(&mut buffer).await else {
                    return;
                };
                if read == 0 || request.len() > 64 * 1024 {
                    return;
                }
                request.extend_from_slice(&buffer[..read]);
            }
            let line = std::str::from_utf8(&request)
                .unwrap()
                .lines()
                .next()
                .unwrap();
            let mut fields = line.split_whitespace();
            let method = fields.next().unwrap();
            let path = fields.next().unwrap();
            let (status, data) = fixture_response(
                method,
                path,
                event,
                forbid_plain.load(std::sync::atomic::Ordering::Relaxed),
            );
            let body = data.to_string();
            let response = format!(
                "HTTP/1.1 {status} Test\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
        });
    }
}

fn fixture_response(
    method: &str,
    path: &str,
    encrypted: Value,
    forbid_plain: bool,
) -> (u16, Value) {
    let endpoint = path.split('?').next().unwrap();
    let room = json!({"timeline": {"events": [], "limited": false, "prev_batch": "initial"}});
    let not_found = json!({"errcode": "M_NOT_FOUND", "error": "fixture resource not found"});
    let body = if endpoint.ends_with("/versions") {
        json!({"versions": ["v1.1", "v1.3", "v1.11"], "unstable_features": {}})
    } else if endpoint.ends_with("/login") {
        if method == "GET" {
            json!({"flows": [{"type": "m.login.password"}]})
        } else {
            json!({"user_id": "@alice:example.test", "device_id": "ALICE", "access_token": "synthetic-fixture-token"})
        }
    } else if endpoint.ends_with("/whoami") {
        json!({"user_id": "@alice:example.test", "device_id": "ALICE"})
    } else if endpoint.ends_with("/sync") {
        assert!(path.contains("include_leave"));
        assert!(path.contains("set_presence=offline"));
        if path.contains("since=inventory") {
            let redaction = json!({
                "event_id": "$redaction",
                "origin_server_ts": 30,
                "sender": "@alice:example.test",
                "type": "m.room.redaction",
                "redacts": "$first",
                "content": {},
            });
            return (
                200,
                json!({"next_batch": "redaction", "rooms": {
                    "join": {"!plain:example.test": {"timeline": {
                        "events": [redaction], "limited": false, "prev_batch": "earlier"
                    }}}
                }}),
            );
        }
        assert!(!path.contains("since="));
        json!({"next_batch": "inventory",
            "rooms": {
                "join": {"!plain:example.test": room, "!encrypted:example.test": room, "!group:example.test": room},
                "leave": {"!left:example.test": room, "!forbidden:example.test": room, "!empty:example.test": room},
                "invite": {"!invite:example.test": {"invite_state": {"events": []}}},
                "knock": {"!knock:example.test": {"knock_state": {"events": []}}}
            }
        })
    } else if endpoint.ends_with("/messages") {
        if endpoint.contains("forbidden") || (forbid_plain && endpoint.contains("plain")) {
            return (
                403,
                json!({"errcode": "M_FORBIDDEN", "error": "unauthorized room"}),
            );
        }
        if endpoint.contains("encrypted") {
            json!({"start":"current", "chunk": [encrypted]})
        } else if endpoint.contains("plain") && !path.contains("from=") {
            let mut reply = raw_message("$reply", 20, "@bob:example.test");
            reply["content"]["m.relates_to"] =
                json!({"rel_type": "m.thread", "event_id": "$first"});
            json!({"start":"current", "end":"page2", "chunk": [reply]})
        } else if endpoint.contains("plain") && path.contains("from=page2") {
            json!({"start":"page2", "end":"page3", "chunk": []})
        } else if endpoint.contains("plain") {
            json!({"start":"page3", "chunk": [raw_message("$first", 10, "@alice:example.test")]})
        } else if endpoint.contains("left") || endpoint.contains("group") {
            json!({"start":"current", "chunk": [raw_message("$other-room", 10, "@bob:example.test")]})
        } else {
            json!({"start":"current", "chunk": []})
        }
    } else if endpoint.ends_with("/keys/upload") {
        json!({"one_time_key_counts": {"signed_curve25519": 50}})
    } else if endpoint.ends_with("/keys/query") {
        json!({"device_keys": {}, "failures": {}})
    } else {
        return (404, not_found);
    };
    (200, body)
}

fn sdk_error(status: u16, kind: ErrorKind) -> matrix_sdk::Error {
    use matrix_sdk::{
        HttpError, RumaApiError,
        ruma::api::{
            client::error::{Error, ErrorBody, StandardErrorBody},
            error::FromHttpResponseError,
        },
    };
    let error = Error::new(
        status.try_into().unwrap(),
        ErrorBody::Standard(StandardErrorBody::new(kind, "private server detail".into())),
    );
    HttpError::Api(Box::new(FromHttpResponseError::Server(
        RumaApiError::ClientApi(error),
    )))
    .into()
}

#[tokio::test]
async fn resume_restarts_a_rejected_cursor_and_honors_retry_budget() {
    use matrix_sdk::{deserialized_responses::TimelineEvent, room::Messages};
    use std::{collections::VecDeque, future::ready};

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("archive");
    let rooms = [room("!room:example.test", Membership::Joined)];
    let id = &rooms[0].id;
    let mut archive = Archive::open(&root, "@alice:example.test", "https://example.test/").unwrap();
    let run = archive.start(&rooms, false, None).unwrap();
    let stale = Event::from_raw(id, raw_message("$stale", 200, "@bob:example.test"))
        .unwrap()
        .unwrap();
    archive
        .commit_page(&run, id, &[stale], Some("valid-prefix"))
        .unwrap();
    archive
        .commit_page(&run, id, &[], Some("expired-tail"))
        .unwrap();
    let progress = archive.rooms(&run).unwrap().remove(0);
    let event = TimelineEvent::from_plaintext(
        Raw::from_json_string(raw_message("$fresh", 100, "@alice:example.test").to_string())
            .unwrap(),
    );
    let mut responses = VecDeque::from([
        (
            Some("expired-tail"),
            Err(sdk_error(400, ErrorKind::InvalidParam)),
        ),
        (
            None,
            Ok(Messages {
                end: Some("valid-prefix".into()),
                ..Default::default()
            }),
        ),
        (
            Some("valid-prefix"),
            Ok(Messages {
                end: Some("new-tail".into()),
                ..Default::default()
            }),
        ),
        (
            Some("new-tail"),
            Ok(Messages {
                chunk: vec![event],
                ..Default::default()
            }),
        ),
    ]);
    crate::export::scan_room(&mut archive, &run, &progress, |cursor, _| {
        let (expected, response) = responses.pop_front().unwrap();
        assert_eq!(cursor.as_deref(), expected);
        ready(response)
    })
    .await
    .unwrap();
    assert!(responses.is_empty());
    assert_eq!(
        archive.rooms(&run).unwrap()[0].state,
        ScanState::Threads { root: None }
    );
    let manifest = archive.publish_fixture(&run).unwrap();
    assert!(!manifest.partial());
    assert_eq!(manifest.rooms[0].status, "complete");
    assert_eq!(manifest.rooms[0].events, 1);
    assert_eq!(room_events(&root, id.as_str())[0]["event_id"], "$fresh");

    use matrix_sdk::ruma::api::client::error::RetryAfter;
    let mut attempts = 0;
    let error = crate::matrix::retry(|| {
        attempts += 1;
        ready(Err::<(), _>(sdk_error(
            429,
            ErrorKind::LimitExceeded {
                retry_after: Some(RetryAfter::Delay(std::time::Duration::ZERO)),
            },
        )))
    })
    .await
    .unwrap_err();
    assert_eq!(attempts, 4);
    assert_eq!(
        crate::matrix::safe_error(&error),
        "Matrix HTTP 429 (M_LIMIT_EXCEEDED)"
    );
}

#[tokio::test]
async fn restarted_scan_rejects_cycles_and_a_second_expired_cursor() {
    use matrix_sdk::room::Messages;
    use std::{collections::VecDeque, future::ready};

    for (last_response, expected_error) in [
        (
            Ok(Messages {
                end: Some("valid-prefix".into()),
                ..Default::default()
            }),
            "homeserver repeated a pagination cursor",
        ),
        (
            Err(sdk_error(400, ErrorKind::InvalidParam)),
            "Matrix HTTP 400 (M_INVALID_PARAM)",
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("archive");
        let rooms = [room("!room:example.test", Membership::Joined)];
        let id = &rooms[0].id;
        let mut archive =
            Archive::open(&root, "@alice:example.test", "https://example.test/").unwrap();
        let run = archive.start(&rooms, false, None).unwrap();
        assert!(
            archive
                .commit_page(&run, id, &[], Some("valid-prefix"))
                .unwrap()
                .active()
        );
        assert!(
            archive
                .commit_page(&run, id, &[], Some("expired-tail"))
                .unwrap()
                .active()
        );
        let progress = archive.rooms(&run).unwrap().remove(0);
        let mut responses = VecDeque::from([
            (
                Some("expired-tail"),
                Err(sdk_error(400, ErrorKind::InvalidParam)),
            ),
            (
                None,
                Ok(Messages {
                    end: Some("valid-prefix".into()),
                    ..Default::default()
                }),
            ),
            (
                Some("valid-prefix"),
                Ok(Messages {
                    end: Some("new-tail".into()),
                    ..Default::default()
                }),
            ),
            (Some("new-tail"), last_response),
        ]);
        crate::export::scan_room(&mut archive, &run, &progress, |cursor, _| {
            let (expected, response) = responses.pop_front().unwrap();
            assert_eq!(cursor.as_deref(), expected);
            ready(response)
        })
        .await
        .unwrap();
        assert!(responses.is_empty());
        let progress = archive.rooms(&run).unwrap().remove(0);
        assert_eq!(progress.state, ScanState::Failed(expected_error.into()));
        let manifest = archive.publish_fixture(&run).unwrap();
        assert!(manifest.partial());
        assert_eq!(manifest.rooms[0].status, "inaccessible");
        assert_eq!(manifest.rooms[0].error.as_deref(), Some(expected_error));
    }
}

#[test]
fn detects_missing_thread_replies_and_deduplicates_backfill() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("archive");
    let rooms = [room("!thread:example.test", Membership::Joined)];
    let id = &rooms[0].id;
    let mut archive = Archive::open(&root, "@alice:example.test", "https://example.test/").unwrap();
    let run = archive.start(&rooms, false, None).unwrap();
    let mut parent = raw_message("$root", 10, "@alice:example.test");
    parent["unsigned"] = json!({"m.relations":{"m.thread":{"count":2}}});
    let reply = |event_id, timestamp| {
        let mut raw = raw_message(event_id, timestamp, "@bob:example.test");
        raw["content"]["m.relates_to"] = json!({"rel_type":"m.thread", "event_id":"$root"});
        Event::from_raw(id, raw).unwrap().unwrap()
    };
    let event = Event::from_raw(id, parent).unwrap().unwrap();
    archive
        .commit_page(&run, id, &[event, reply("$one", 20)], None)
        .unwrap();
    assert_eq!(
        archive.threads_to_backfill(&run, id).unwrap()[0].as_str(),
        "$root"
    );
    archive
        .commit_thread(
            &run,
            id,
            matrix_sdk::ruma::event_id!("$root"),
            &[reply("$one", 20), reply("$two", 30)],
            ThreadPageEnd::Exhausted { empty: false },
        )
        .unwrap();
    assert!(archive.threads_to_backfill(&run, id).unwrap().is_empty());
    assert_eq!(archive.publish_fixture(&run).unwrap().rooms[0].messages, 3);

    let encrypted =
        |event_id, timestamp| {
            Event::from_raw(id, json!({
            "event_id": event_id, "origin_server_ts": timestamp, "sender": "@bob:example.test",
            "type": "m.room.encrypted", "content": {"ciphertext": "fixture"}
        })).unwrap().unwrap()
        };
    let run = archive.start(&rooms, true, None).unwrap();
    archive
        .commit_page(
            &run,
            id,
            &[encrypted("$root", 10), encrypted("$one", 20)],
            None,
        )
        .unwrap();
    assert_eq!(
        archive.threads_to_backfill(&run, id).unwrap()[0].as_str(),
        "$root"
    );
    archive
        .commit_thread(
            &run,
            id,
            matrix_sdk::ruma::event_id!("$root"),
            &[encrypted("$two", 30)],
            ThreadPageEnd::Exhausted { empty: false },
        )
        .unwrap();
    assert!(archive.threads_to_backfill(&run, id).unwrap().is_empty());
    let manifest = archive.publish_fixture(&run).unwrap();
    assert_eq!(manifest.rooms[0].messages, 3);
    assert_eq!(manifest.rooms[0].undecryptable, 0);
}

#[tokio::test]
async fn permission_denied_in_a_left_room_leaves_other_rooms_exportable() {
    use std::future::ready;

    use matrix_sdk::room::Messages;

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("archive");
    let rooms = [
        room("!blocked:example.test", Membership::Left),
        room("!empty:example.test", Membership::Left),
    ];
    let mut archive = Archive::open(&root, "@alice:example.test", "https://example.test/").unwrap();
    let run = archive.start(&rooms, false, None).unwrap();
    let mut progress = archive.rooms(&run).unwrap().into_iter();
    let blocked = progress.next().unwrap();
    let empty = progress.next().unwrap();
    crate::export::scan_room(&mut archive, &run, &blocked, |_, _| {
        let forbidden =
            serde_json::from_value(json!({"errcode":"M_FORBIDDEN", "error":"fixture"})).unwrap();
        ready(Err(sdk_error(403, forbidden)))
    })
    .await
    .unwrap();
    crate::export::scan_room(&mut archive, &run, &empty, |_, _| {
        ready(Ok(Messages::default()))
    })
    .await
    .unwrap();
    let manifest = archive.publish_fixture(&run).unwrap();
    assert!(manifest.partial());
    assert_eq!(manifest.rooms[0].status, "inaccessible");
    assert_eq!(
        manifest.rooms[0].error.as_deref(),
        Some("Matrix HTTP 403 (M_FORBIDDEN)")
    );
    assert_eq!(manifest.rooms[1].status, "empty");
}

#[tokio::test]
async fn full_rescan_retains_history_only_for_failed_rooms() {
    use std::future::ready;

    use matrix_sdk::{deserialized_responses::TimelineEvent, room::Messages, ruma::event_id};

    const USER: &str = "@alice:example.test";
    let temp = tempfile::tempdir().unwrap();
    let rooms = [
        room("!blocked:example.test", Membership::Joined),
        room("!empty:example.test", Membership::Joined),
        room("!partial:example.test", Membership::Joined),
        room("!success:example.test", Membership::Joined),
    ];
    let root = temp.path().join("archive");
    let mut archive = Archive::open(&root, USER, "https://example.test/").unwrap();
    let original = archive.start(&rooms, false, None).unwrap();
    for info in &rooms {
        let event = Event::from_raw(&info.id, raw_message("$original", 10, USER))
            .unwrap()
            .unwrap();
        archive
            .commit_page(&original, &info.id, &[event], None)
            .unwrap();
    }
    let publication = archive.publish_fixture(&original).unwrap();
    let previous = archive.published_snapshot().unwrap().unwrap();
    crate::search::advance_to(&archive, &publication, &previous, None).unwrap();

    let rescan = archive.start(&rooms, true, None).unwrap();
    let mut progress = archive.rooms(&rescan).unwrap().into_iter();
    let forbidden = || {
        let kind = serde_json::from_value(json!({"errcode": "M_FORBIDDEN"})).unwrap();
        sdk_error(403, kind)
    };
    crate::export::scan_room(&mut archive, &rescan, &progress.next().unwrap(), |_, _| {
        ready(Err(forbidden()))
    })
    .await
    .unwrap();
    crate::export::scan_room(&mut archive, &rescan, &progress.next().unwrap(), |_, _| {
        ready(Ok(Messages::default()))
    })
    .await
    .unwrap();
    let timeline = |event: Value| {
        TimelineEvent::from_plaintext(Raw::from_json_string(event.to_string()).unwrap())
    };
    let redaction = json!({
        "event_id": "$redaction", "origin_server_ts": 30, "sender": USER,
        "type": "m.room.redaction", "content": {"redacts": "$original"},
    });
    crate::export::scan_room(
        &mut archive,
        &rescan,
        &progress.next().unwrap(),
        |cursor, _| {
            ready(if cursor.is_none() {
                Ok(Messages {
                    end: Some("next".into()),
                    chunk: vec![
                        timeline(raw_message("$new", 20, USER)),
                        timeline(redaction.clone()),
                    ],
                    ..Default::default()
                })
            } else {
                Err(forbidden())
            })
        },
    )
    .await
    .unwrap();
    crate::export::scan_room(&mut archive, &rescan, &progress.next().unwrap(), |_, _| {
        ready(Ok(Messages {
            chunk: vec![timeline(raw_message("$replacement", 40, USER))],
            ..Default::default()
        }))
    })
    .await
    .unwrap();
    let manifest = archive.publish_fixture(&rescan).unwrap();
    assert!(manifest.partial());
    assert_eq!(manifest.rooms[0].status, "partial");
    assert_eq!(manifest.rooms[0].messages, 1);
    assert_eq!(
        manifest.rooms[0].error.as_deref(),
        Some("Matrix HTTP 403 (M_FORBIDDEN)")
    );
    assert_eq!(manifest.rooms[1].status, "empty");
    assert_eq!(manifest.rooms[1].messages, 0);
    assert_eq!(manifest.rooms[2].status, "partial");
    assert_eq!(manifest.rooms[2].messages, 2);
    assert_eq!(manifest.rooms[3].status, "complete");
    assert_eq!(manifest.rooms[3].messages, 1);

    let current = archive.published_snapshot().unwrap().unwrap();
    crate::search::advance_to(&archive, &manifest, &current, None).unwrap();
    let index = crate::search::Reader::open(&root, Some(USER)).unwrap();
    let original = event_id!("$original");
    assert_eq!(
        index.message(&rooms[0].id, original).unwrap().unwrap().body,
        "$original"
    );
    assert!(index.message(&rooms[1].id, original).unwrap().is_none());
    let redacted = index.message(&rooms[2].id, original).unwrap().unwrap();
    assert_eq!(redacted.status, EventStatus::Redacted);
    assert!(redacted.body.is_empty());
    assert!(
        index
            .message(&rooms[2].id, event_id!("$new"))
            .unwrap()
            .is_some()
    );
    assert!(index.message(&rooms[3].id, original).unwrap().is_none());
    assert!(
        index
            .message(&rooms[3].id, event_id!("$replacement"))
            .unwrap()
            .is_some()
    );
    let mut hits = Vec::new();
    index
        .visit_newest(
            &crate::search::SearchQuery::parse("original").unwrap(),
            |message| {
                hits.push(message.room_id);
                Ok(())
            },
        )
        .unwrap();
    assert_eq!(hits, [rooms[0].id.clone()]);
}

#[tokio::test]
async fn incremental_run_stops_at_the_published_boundary() {
    use std::future::ready;

    use matrix_sdk::{deserialized_responses::TimelineEvent, room::Messages};

    const USER: &str = "@alice:example.test";
    const SERVER: &str = "https://example.test/";
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("archive");
    let rooms = [room("!incremental:example.test", Membership::Joined)];
    let id = &rooms[0].id;
    let raw = |event_id, ts| raw_message(event_id, ts, USER);
    let event = |event_id, ts| Event::from_raw(id, raw(event_id, ts)).unwrap().unwrap();
    let timeline = |value: Value| {
        TimelineEvent::from_plaintext(Raw::from_json_string(value.to_string()).unwrap())
    };

    let mut archive = Archive::open(&root, USER, SERVER).unwrap();
    let original = archive.start(&rooms, false, None).unwrap();
    archive
        .commit_page(
            &original,
            id,
            &[event("$old", 10), event("$boundary", 20)],
            None,
        )
        .unwrap();
    archive.publish_fixture(&original).unwrap();
    let old_lines = room_events(&root, id.as_str());
    let incremental = archive.start(&rooms, false, None).unwrap();
    assert_eq!(
        archive
            .room_progress(&incremental, id)
            .unwrap()
            .plan
            .boundary()
            .map(|id| id.as_str()),
        Some("$boundary")
    );
    assert!(archive.start(&rooms, true, None).is_err());
    archive
        .commit_page(
            &incremental,
            id,
            &[event("$discarded-cursor-page", 35)],
            Some("expired"),
        )
        .unwrap();

    drop(archive);
    let mut archive = Archive::open(&root, USER, SERVER).unwrap();
    let resumed = archive.start(&rooms, false, None).unwrap();
    assert_eq!(resumed.id, incremental.id);
    let progress = archive.rooms(&resumed).unwrap().remove(0);
    let mut redaction = raw("$redaction", 30);
    redaction["type"] = json!("m.room.redaction");
    redaction["content"] = json!({"redacts": "$old"});
    let mut requests = 0;
    crate::export::scan_room(&mut archive, &resumed, &progress, |cursor, limit| {
        requests += 1;
        if requests == 1 {
            assert_eq!(cursor.as_deref(), Some("expired"));
            assert_eq!(limit, 100);
            return ready(Err(sdk_error(400, ErrorKind::InvalidParam)));
        }
        assert_eq!(requests, 2, "the previous boundary must stop pagination");
        assert_eq!(cursor.as_deref(), None);
        assert_eq!(limit, 20);
        ready(Ok(Messages {
            chunk: vec![
                timeline(raw("$new", 40)),
                timeline(redaction.clone()),
                timeline(raw("$boundary", 20)),
            ],
            end: Some("more-old-history".into()),
            ..Default::default()
        }))
    })
    .await
    .unwrap();
    assert_eq!(requests, 2);
    let published = archive.publish_fixture(&resumed).unwrap();
    assert!(!published.partial());
    let lines = room_events(&root, id.as_str());
    assert_eq!(
        lines
            .iter()
            .map(|line| line["event_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["$old", "$boundary", "$redaction", "$new"]
    );
    assert_eq!(lines[0]["status"], "redacted");
    assert_eq!(old_lines[0]["status"], "readable");

    let full = archive.start(&rooms, true, None).unwrap();
    assert_eq!(
        archive.room_progress(&full, id).unwrap().plan,
        ScanPlan::Full
    );
    archive
        .commit_page(&full, id, &[event("$new", 40)], None)
        .unwrap();
    assert_eq!(archive.publish_fixture(&full).unwrap().rooms[0].events, 1);
}

#[test]
fn sync_checkpoint_skips_unchanged_rooms_and_survives_resume() {
    use std::collections::BTreeMap;

    use crate::archive::SyncCheckpoint;

    const USER: &str = "@alice:example.test";
    const SERVER: &str = "https://example.test/";
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("archive");
    let rooms = [
        room("!changed:example.test", Membership::Joined),
        room("!unchanged:example.test", Membership::Joined),
        room("!failed:example.test", Membership::Joined),
        room("!left:example.test", Membership::Joined),
    ];
    let event = |id, event_id, ts| {
        Event::from_raw(id, raw_message(event_id, ts, USER))
            .unwrap()
            .unwrap()
    };

    let mut archive = Archive::open(&root, USER, SERVER).unwrap();
    let baseline = archive
        .start(
            &rooms,
            false,
            Some(SyncCheckpoint {
                token: "s1",
                fresh: true,
                timeline: &Default::default(),
                omitted: &Default::default(),
            }),
        )
        .unwrap();
    assert_eq!(archive.published_inventory().unwrap().0, None);
    for info in [&rooms[0], &rooms[1], &rooms[3]] {
        archive
            .commit_page(
                &baseline,
                &info.id,
                &[event(&info.id, "$initial", 10)],
                None,
            )
            .unwrap();
    }
    archive
        .room_error(&baseline, &rooms[2].id, "fixture request failed")
        .unwrap();
    archive.publish_fixture(&baseline).unwrap();

    let mut inventory = archive.published_inventory().unwrap().1;
    inventory
        .iter_mut()
        .find(|info| info.id == rooms[3].id)
        .unwrap()
        .membership = Membership::Left;
    inventory.push(room("!new:example.test", Membership::Joined));
    let changed = &rooms[0].id;
    let changes = BTreeMap::from([(changed.clone(), vec![event(changed, "$synced", 9)])]);
    let incremental = archive
        .start(
            &inventory,
            false,
            Some(SyncCheckpoint {
                token: "s2",
                fresh: false,
                timeline: &changes,
                omitted: &Default::default(),
            }),
        )
        .unwrap();
    let progress = archive.rooms(&incremental).unwrap();
    assert_eq!(
        progress.iter().filter(|room| room.state.active()).count(),
        4
    );
    let unchanged = progress
        .iter()
        .find(|info| info.info.id == rooms[1].id)
        .unwrap();
    assert_eq!(unchanged.plan, ScanPlan::Preserve);
    assert_eq!(unchanged.state, ScanState::Finished);
    assert_eq!(
        archive.published_inventory().unwrap().0.as_deref(),
        Some("s1")
    );

    archive
        .commit_page(&incremental, changed, &[], Some("expired"))
        .unwrap();
    drop(archive);
    let mut archive = Archive::open(&root, USER, SERVER).unwrap();
    let resumed = archive
        .start(
            &inventory,
            false,
            Some(SyncCheckpoint {
                token: "s3",
                fresh: true,
                timeline: &Default::default(),
                omitted: &Default::default(),
            }),
        )
        .unwrap();
    assert_eq!(resumed.id, incremental.id);
    assert_eq!(resumed.sync_token.as_deref(), Some("s2"));
    archive.reset_room(&resumed, changed).unwrap();
    for room in archive
        .rooms(&resumed)
        .unwrap()
        .into_iter()
        .filter(|room| matches!(room.state, ScanState::History { .. }))
    {
        archive
            .commit_page(&resumed, &room.info.id, &[], None)
            .unwrap();
    }
    archive.publish_fixture(&resumed).unwrap();
    assert_eq!(
        archive.published_inventory().unwrap().0.as_deref(),
        Some("s2")
    );
    let manifest = archive_summary(&root);
    assert!(!manifest.to_string().contains("sync_token"));
    for (id, expected) in [(changed, 2), (&rooms[1].id, 1)] {
        assert_eq!(room_events(&root, id.as_str()).len(), expected);
    }
}

#[tokio::test]
async fn fresh_inventory_omissions_preserve_history_after_later_cleanup() {
    use std::{collections::BTreeMap, future::ready};

    use crate::{
        archive::SyncCheckpoint,
        export::{fetch_inventory, select_rooms},
        matrix::Inventory,
        search,
    };
    use matrix_sdk::ruma::event_id;

    const USER: &str = "@alice:example.test";
    const SERVER: &str = "https://example.test/";
    for (full, resume_old_run) in [(false, false), (true, false), (true, true)] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let a = room("!a:example.test", Membership::Joined);
        let mut b = room("!b:example.test", Membership::Joined);
        b.name = Some("Archived room".into());
        let original_rooms = [a.clone(), b.clone()];
        let message = |room: &RoomInfo, id, timestamp| {
            Event::from_raw(&room.id, raw_message(id, timestamp, USER))
                .unwrap()
                .unwrap()
        };
        let mut archive = Archive::open(&root, USER, SERVER).unwrap();
        let baseline = archive
            .start(
                &original_rooms,
                false,
                Some(SyncCheckpoint {
                    token: "saved",
                    fresh: true,
                    timeline: &Default::default(),
                    omitted: &Default::default(),
                }),
            )
            .unwrap();
        archive
            .commit_page(&baseline, &a.id, &[message(&a, "$a1", 1)], None)
            .unwrap();
        archive
            .commit_page(&baseline, &b.id, &[message(&b, "$b1", 2)], None)
            .unwrap();
        let publication = archive.publish_fixture(&baseline).unwrap();
        let original = archive.published_snapshot().unwrap().unwrap();
        search::advance_to(&archive, &publication, &original, None).unwrap();
        let b_events = room_events(&root, b.id.as_str());

        if resume_old_run {
            archive
                .start(
                    std::slice::from_ref(&a),
                    full,
                    Some(SyncCheckpoint {
                        token: "refreshed",
                        fresh: true,
                        timeline: &Default::default(),
                        omitted: &Default::default(),
                    }),
                )
                .unwrap();
            drop(archive);
            archive = Archive::open(&root, USER, SERVER).unwrap();
        }

        let (published_token, previous_rooms) = archive.published_inventory().unwrap();
        let mut requests = Vec::new();
        let refreshed = fetch_inventory(published_token.as_deref().filter(|_| !full), |since| {
            requests.push(since);
            ready(match since {
                Some("saved") => Err(sdk_error(400, ErrorKind::InvalidParam)),
                None => Ok(Inventory {
                    rooms: vec![a.clone()],
                    next_batch: "refreshed".into(),
                    fresh: true,
                    timeline: BTreeMap::new(),
                }),
                _ => unreachable!(),
            })
        })
        .await
        .unwrap();
        assert_eq!(
            requests,
            if full {
                vec![None]
            } else {
                vec![Some("saved"), None]
            }
        );
        assert!(select_rooms(previous_rooms.clone(), vec![], true).is_err());
        let selected = select_rooms(previous_rooms, refreshed.rooms, refreshed.fresh).unwrap();
        assert_eq!(selected.omitted, [b.id.clone()].into());
        let rooms = selected.rooms.into_values().collect::<Vec<_>>();
        let fallback = archive
            .start(
                &rooms,
                full,
                Some(SyncCheckpoint {
                    token: &refreshed.next_batch,
                    fresh: refreshed.fresh,
                    timeline: &Default::default(),
                    omitted: &selected.omitted,
                }),
            )
            .unwrap();
        let omitted = archive
            .rooms(&fallback)
            .unwrap()
            .into_iter()
            .find(|progress| progress.info.id == b.id)
            .unwrap();
        assert!(!omitted.state.active());
        assert!(
            omitted
                .state
                .error()
                .unwrap()
                .contains("absent from the refreshed Matrix inventory")
        );
        archive
            .commit_page(&fallback, &a.id, &[message(&a, "$a1", 1)], None)
            .unwrap();
        let publication = archive.publish_fixture(&fallback).unwrap();
        assert!(publication.partial());
        let refreshed_snapshot = archive.published_snapshot().unwrap().unwrap();
        search::advance_to(&archive, &publication, &refreshed_snapshot, None).unwrap();
        archive.collect_after_index().unwrap();
        let refreshed_manifest = archive_summary(&root);
        let archived_b = summary(&refreshed_manifest, b.id.as_str());
        assert_eq!(archived_b["status"], "partial");
        assert_eq!(archived_b["room"]["name"], "Archived room");
        assert_eq!(room_events(&root, b.id.as_str()), b_events);
        let reader = search::Reader::open(&root, Some(USER)).unwrap();
        assert_eq!(
            reader
                .message(&b.id, event_id!("$b1"))
                .unwrap()
                .unwrap()
                .body,
            "$b1"
        );
        drop(reader);

        let (token, previous_rooms) = archive.published_inventory().unwrap();
        assert_eq!(token.as_deref(), Some("refreshed"));
        let selected = select_rooms(previous_rooms, vec![a.clone()], false).unwrap();
        assert!(selected.omitted.is_empty());
        let rooms = selected.rooms.into_values().collect::<Vec<_>>();
        let changes = BTreeMap::from([(a.id.clone(), vec![message(&a, "$a2", 3)])]);
        let next = archive
            .start(
                &rooms,
                false,
                Some(SyncCheckpoint {
                    token: "next",
                    fresh: false,
                    timeline: &changes,
                    omitted: &selected.omitted,
                }),
            )
            .unwrap();
        archive.commit_page(&next, &a.id, &[], None).unwrap();
        archive
            .room_error(&next, &b.id, "Matrix HTTP 404 (M_NOT_FOUND)")
            .unwrap();
        let publication = archive.publish_fixture(&next).unwrap();
        let current = archive.published_snapshot().unwrap().unwrap();
        search::advance_to(&archive, &publication, &current, None).unwrap();
        archive.collect_after_index().unwrap();

        assert!(
            !root
                .join(format!("snapshots/{}.json", original.stamp().revision))
                .exists()
        );
        assert_eq!(room_events(&root, b.id.as_str()), b_events);
        assert_eq!(b_events[0]["event_id"], "$b1");
        let reader = search::Reader::open(&root, Some(USER)).unwrap();
        assert!(reader.message(&b.id, event_id!("$b1")).unwrap().is_some());
        assert!(reader.message(&a.id, event_id!("$a2")).unwrap().is_some());
    }
}
