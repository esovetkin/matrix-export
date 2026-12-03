use std::path::Path;

use chrono::TimeZone;
use matrix_sdk::ruma::room_id;
use serde_json::json;

use super::*;
use crate::{
    archive::Archive,
    event::Event,
    matrix::{Membership, RoomInfo},
    search::{advance_to, ensure_current},
};

const USER: &str = "@alice:example.test";
const HOMESERVER: &str = "https://example.test/";

fn fixture(root: &Path) -> Archive {
    Archive::open(root, USER, HOMESERVER).unwrap()
}

fn publish(archive: &mut Archive, messages: &[(&str, i64)]) -> crate::archive::Publication {
    let room = room_id!("!room:example.test");
    let run = archive
        .start(
            &[RoomInfo {
                id: room.to_owned(),
                name: Some("Release".into()),
                membership: Membership::Joined,
                via: vec![],
                space_children: vec![],
                member_names: Default::default(),
            }],
            false,
            None,
        )
        .unwrap();
    let records: Vec<_> = messages
        .iter()
        .map(|(id, time)| {
            Event::from_raw(
                &room.to_owned(),
                json!({
                    "event_id": id, "type": "m.room.message", "origin_server_ts": time,
                    "sender": USER, "content": {"msgtype": "m.text", "body": "release"}
                }),
            )
            .unwrap()
            .unwrap()
        })
        .collect();
    archive
        .commit_page(&run, &room.to_owned(), &records, None)
        .unwrap();
    archive.publish_fixture(&run).unwrap()
}

fn search(query: &str, cursor: Option<String>, now: DateTime<Utc>) -> ValidatedSearch {
    ValidatedSearch::new(
        SearchArgs {
            query: query.to_owned(),
            limit: Some(1),
            cursor,
        },
        now,
    )
    .unwrap()
}

#[test]
fn continuation_keeps_relative_date_at_original_day() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let mut archive = fixture(&root);
    let at = |day, hour, minute| {
        Local
            .with_ymd_and_hms(2026, 11, day, hour, minute, 0)
            .single()
            .unwrap()
            .with_timezone(&Utc)
    };
    publish(
        &mut archive,
        &[
            ("$prior", at(24, 23, 0).timestamp_millis()),
            ("$latest", at(24, 23, 10).timestamp_millis()),
            ("$new_day", at(25, 0, 1).timestamp_millis()),
        ],
    );
    let snapshot = archive.published_snapshot().unwrap().unwrap();
    ensure_current(&archive, &snapshot, &snapshot.rooms().unwrap(), None).unwrap();
    let reader = Reader::open(&root, None).unwrap();
    let deadline = Instant::now() + TIMEOUT;
    let first = search_page(
        &reader,
        &search("date:today", None, at(24, 23, 59)),
        deadline,
    )
    .unwrap();
    assert_eq!(first["messages"][0]["event_id"], "$latest");
    let cursor = first["next_cursor"].as_str().unwrap().to_owned();
    let second = search_page(
        &reader,
        &search("date:today", Some(cursor), at(25, 0, 2)),
        deadline,
    )
    .unwrap();
    assert_eq!(second["messages"][0]["event_id"], "$prior");
    assert!(second["next_cursor"].is_null());
    let fresh = search_page(&reader, &search("date:today", None, at(25, 0, 2)), deadline).unwrap();
    assert_eq!(fresh["messages"][0]["event_id"], "$new_day");
}

#[test]
fn retries_changed_revision_after_incremental_publication() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let mut archive = fixture(&root);
    publish(&mut archive, &[("$old", 1), ("$current", 2)]);
    let previous = archive.published_snapshot().unwrap().unwrap();
    ensure_current(&archive, &previous, &previous.rooms().unwrap(), None).unwrap();
    let source = Source {
        root,
        account: None,
    };
    let request = search("release", None, Utc::now());
    let deadline = Instant::now() + TIMEOUT;
    let old_revision = Reader::open(&source.root, None).unwrap().revision();
    let first = source
        .read(None, deadline, |reader| {
            search_page(reader, &request, deadline)
        })
        .unwrap();
    let cursor = first["next_cursor"].as_str().map(str::to_owned);
    assert!(cursor.is_some());
    let resume = search("release", cursor, Utc::now());
    let publication = publish(&mut archive, &[]);
    let stable = archive.published_snapshot().unwrap().unwrap();
    assert_eq!(previous.stamp(), stable.stamp());
    advance_to(&archive, &publication, &stable, None).unwrap();
    let next_page = source
        .read(resume.revision, deadline, |reader| {
            search_page(reader, &resume, deadline)
        })
        .unwrap();
    assert_eq!(next_page["messages"][0]["event_id"], "$old");

    let mut calls = 0;
    let next = source
        .read(None, deadline, |reader| {
            let page = search_page(reader, &request, deadline)?;
            calls += 1;
            if calls == 1 {
                let publication = publish(&mut archive, &[("$new", 3)]);
                let current = archive.published_snapshot().unwrap().unwrap();
                advance_to(&archive, &publication, &current, None).unwrap();
            }
            Ok(page)
        })
        .unwrap();
    assert_eq!(calls, 2);
    assert_eq!(next["messages"][0]["event_id"], "$new");
    let current_revision = Reader::open(&source.root, None).unwrap().revision();
    assert_ne!(old_revision, current_revision);
    assert!(old_revision.same_generation(current_revision));

    let stale = source
        .read::<()>(resume.revision, deadline, |_| unreachable!())
        .unwrap_err();
    assert!(matches!(
        ToolError::from_worker(&stale),
        ToolError::StaleCursor
    ));
}

#[test]
fn concurrent_searches_stay_available_during_compaction() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    let mut archive = fixture(&root);
    publish(&mut archive, &[("$old", 1), ("$current", 2)]);
    let snapshot = archive.published_snapshot().unwrap().unwrap();
    ensure_current(&archive, &snapshot, &snapshot.rooms().unwrap(), None).unwrap();
    drop(snapshot);
    drop(archive);
    let source = Source {
        root,
        account: None,
    };
    let start = std::sync::Barrier::new(9);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                start.wait();
                let request = search("release", None, Utc::now());
                for _ in 0..16 {
                    let deadline = Instant::now() + TIMEOUT;
                    let page = source
                        .read(None, deadline, |reader| {
                            search_page(reader, &request, deadline)
                        })
                        .unwrap();
                    assert_eq!(page["messages"][0]["event_id"], "$current");
                }
            });
        }
        start.wait();
        crate::archive::maintenance::compact(&source.root, None, true).unwrap();
    });
}

#[tokio::test]
async fn occupied_slots_and_worker_deadline_stay_bounded() {
    let server = MatrixSearchServer::new(Source {
        root: PathBuf::new(),
        account: None,
    });
    let slots = server
        .in_flight
        .clone()
        .try_acquire_many_owned(MAX_IN_FLIGHT)
        .unwrap();
    let busy = server.execute(|_, _| unreachable!()).await;
    assert_eq!(busy.is_error, Some(true));
    assert!(serde_json::to_string(&busy).unwrap().contains("busy"));
    drop(slots);

    let workers = server
        .workers
        .clone()
        .try_acquire_many_owned(WORKERS)
        .unwrap();
    let queued = server.execute(|_, _| Ok(json!({"queued": true})));
    tokio::pin!(queued);
    std::future::poll_fn(|cx| {
        assert!(queued.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    drop(workers);
    assert_eq!(
        queued.await.structured_content,
        Some(json!({"queued": true}))
    );

    let timed_out = server
        .execute(|_, deadline| {
            check_deadline(deadline - TIMEOUT)?;
            unreachable!()
        })
        .await;
    assert_eq!(timed_out.is_error, Some(true));
    assert!(
        serde_json::to_string(&timed_out)
            .unwrap()
            .contains("timeout")
    );
    assert_eq!(server.workers.available_permits(), WORKERS as usize);
    assert_eq!(server.in_flight.available_permits(), MAX_IN_FLIGHT as usize);
}
