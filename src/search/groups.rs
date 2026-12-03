use std::collections::{BTreeMap, BTreeSet};

use anyhow::Result;
use matrix_sdk::ruma::{OwnedEventId, OwnedRoomId};

use super::{Message, Reader, SearchQuery};

const COLLAPSED_LOOKUP_LIMIT: usize = 24;
const THREAD_LOOKUP_RATIO: u64 = 8;
const ROOT_CACHE_LIMIT: usize = 512;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct GroupKey {
    pub room: OwnedRoomId,
    pub root: OwnedEventId,
}

impl GroupKey {
    fn for_message(message: &Message) -> Self {
        Self {
            room: message.room_id.clone(),
            root: message.thread.as_ref().unwrap_or(&message.event_id).clone(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GroupView {
    Collapsed,
    Expanded,
}

#[derive(Debug)]
struct ResultGroup {
    key: GroupKey,
    timestamp: i64,
    threaded: bool,
}

impl ResultGroup {
    fn order(&self) -> (i64, &GroupKey) {
        (self.timestamp, &self.key)
    }
}

// A resolved root can be reused by the emitter, but the ordering descriptor
// never needs to retain message bodies for an entire collection of groups.
enum RootHint {
    Lookup,
    Present(Message),
    Missing,
}

impl RootHint {
    fn resolve(self, reader: &Reader, key: &GroupKey) -> Result<Option<Message>> {
        match self {
            Self::Lookup => reader.message(&key.room, &key.root),
            Self::Present(message) => Ok(Some(message)),
            Self::Missing => Ok(None),
        }
    }
}

struct Candidate {
    group: ResultGroup,
    root: RootHint,
}

#[derive(Clone, Copy)]
struct Match {
    timestamp: i64,
    threaded: bool,
}

type Matches = BTreeMap<GroupKey, Match>;

enum Strategy<'a> {
    Indexed(&'a Matches),
    Chronological,
}

struct Selection<'a, 'q> {
    query: &'a SearchQuery<'q>,
    view: GroupView,
    matches: Option<Matches>,
}

impl<'a, 'q> Selection<'a, 'q> {
    fn prepare(reader: &Reader, query: &'a SearchQuery<'q>, view: GroupView) -> Result<Self> {
        let matches =
            if query.is_unfiltered() || view == GroupView::Expanded && query.is_room_id_only() {
                None
            } else {
                let mut matched = Matches::new();
                reader.visit_newest(query, |message| {
                    matched
                        .entry(GroupKey::for_message(&message))
                        .or_insert(Match {
                            timestamp: message.timestamp,
                            threaded: message.thread.is_some(),
                        });
                    Ok(())
                })?;
                Some(matched)
            };
        Ok(Self {
            query,
            view,
            matches,
        })
    }

    fn strategy(&self, reader: &Reader) -> Result<Strategy<'_>> {
        let Some(matches) = &self.matches else {
            return Ok(Strategy::Chronological);
        };
        let narrow = match self.view {
            GroupView::Collapsed => matches.len() <= COLLAPSED_LOOKUP_LIMIT,
            GroupView::Expanded => {
                matches.is_empty()
                    || matches.len() as u64 <= reader.message_count()? / THREAD_LOOKUP_RATIO
            }
        };
        Ok(if narrow {
            Strategy::Indexed(matches)
        } else {
            Strategy::Chronological
        })
    }

    fn visit(
        &self,
        reader: &Reader,
        strategy: Strategy<'_>,
        emit: impl FnMut(Candidate) -> Result<()>,
    ) -> Result<()> {
        if self.matches.as_ref().is_some_and(BTreeMap::is_empty) {
            return Ok(());
        }
        match strategy {
            Strategy::Indexed(matches) => self.indexed(reader, matches, emit),
            Strategy::Chronological => self.chronological(reader, emit),
        }
    }

    fn indexed(
        &self,
        reader: &Reader,
        matches: &Matches,
        mut emit: impl FnMut(Candidate) -> Result<()>,
    ) -> Result<()> {
        let mut groups = Vec::with_capacity(matches.len());
        for (key, matched) in matches {
            let (timestamp, root) = match self.view {
                GroupView::Collapsed => match reader.message(&key.room, &key.root)? {
                    Some(message) => (message.timestamp, RootHint::Present(message)),
                    None => (matched.timestamp, RootHint::Missing),
                },
                GroupView::Expanded => {
                    let timestamp = if matched.threaded {
                        reader.latest_thread_timestamp(&key.room, &key.root)?
                    } else {
                        matched.timestamp
                    };
                    (timestamp, RootHint::Lookup)
                }
            };
            groups.push(Candidate {
                group: ResultGroup {
                    key: key.clone(),
                    timestamp,
                    threaded: matched.threaded,
                },
                root,
            });
        }
        emit_ordered(&mut groups, &mut emit)
    }

    fn chronological(
        &self,
        reader: &Reader,
        mut emit: impl FnMut(Candidate) -> Result<()>,
    ) -> Result<()> {
        let mut seen = BTreeSet::new();
        let mut batch = Vec::new();
        let mut when = None;
        let all = SearchQuery::parse("")?;
        let query = if self.matches.is_some() {
            &all
        } else {
            self.query
        };
        reader.visit_newest(query, |message| {
            if when != Some(message.timestamp) && when.replace(message.timestamp).is_some() {
                emit_ordered(&mut batch, &mut emit)?;
            }
            let key = GroupKey::for_message(&message);
            let matched = self.matches.as_ref().and_then(|matches| matches.get(&key));
            if self.matches.is_some() && matched.is_none() {
                return Ok(());
            }
            let timestamp = message.timestamp;
            let threaded = message.thread.is_some();
            let is_root = message.event_id == key.root;
            let root = match self.view {
                GroupView::Expanded if !threaded || seen.insert(key.clone()) => {
                    if is_root && batch.len() < ROOT_CACHE_LIMIT {
                        RootHint::Present(message)
                    } else {
                        RootHint::Lookup
                    }
                }
                GroupView::Collapsed if is_root => {
                    if threaded {
                        seen.insert(key.clone());
                    }
                    if batch.len() < ROOT_CACHE_LIMIT {
                        RootHint::Present(message)
                    } else {
                        RootHint::Lookup
                    }
                }
                // In collapsed view a missing root is ordered by its newest
                // matching reply, not necessarily the thread's latest activity.
                GroupView::Collapsed
                    if matched.is_none_or(|m| m.timestamp == timestamp)
                        && seen.insert(key.clone())
                        && reader.message(&key.room, &key.root)?.is_none() =>
                {
                    RootHint::Missing
                }
                _ => return Ok(()),
            };
            batch.push(Candidate {
                group: ResultGroup {
                    key,
                    timestamp,
                    threaded,
                },
                root,
            });
            Ok(())
        })?;
        emit_ordered(&mut batch, &mut emit)
    }
}

fn emit_ordered(
    groups: &mut Vec<Candidate>,
    emit: &mut impl FnMut(Candidate) -> Result<()>,
) -> Result<()> {
    groups.sort_unstable_by(|left, right| right.group.order().cmp(&left.group.order()));
    groups.drain(..).try_for_each(emit)
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum GroupMember {
    Message(Message),
    MissingRoot { key: GroupKey, timestamp: i64 },
}

#[derive(Debug, PartialEq, Eq, serde::Serialize)]
pub(crate) struct ThreadPosition {
    pub root: OwnedEventId,
    pub position: u64,
    pub total: u64,
}

fn emit_group(
    reader: &Reader,
    view: GroupView,
    candidate: Candidate,
    emit: &mut impl FnMut(GroupMember, Option<ThreadPosition>) -> Result<()>,
) -> Result<()> {
    let ResultGroup {
        key,
        timestamp,
        threaded,
    } = candidate.group;
    let root = candidate.root.resolve(reader, &key)?;
    let total = if view == GroupView::Expanded && threaded {
        reader.thread_size(&key.room, &key.root)? + u64::from(root.is_none())
    } else {
        1
    };
    let position = |position| ThreadPosition {
        root: key.root.clone(),
        position,
        total,
    };
    emit(
        root.map_or_else(
            || GroupMember::MissingRoot {
                key: key.clone(),
                timestamp,
            },
            GroupMember::Message,
        ),
        (total > 1).then(|| position(1)),
    )?;
    if total > 1 {
        let mut number = 2;
        let mut page = reader.timeline(&key.room, Some(&key.root), None)?;
        loop {
            let next = if page.1 {
                Some(reader.timeline(&key.room, Some(&key.root), page.0.last())?)
            } else {
                None
            };
            for reply in page.0 {
                emit(GroupMember::Message(reply), Some(position(number)))?;
                number += 1;
            }
            match next {
                Some(next) => page = next,
                None => break,
            }
        }
    }
    Ok(())
}

pub(crate) fn visit_members(
    reader: &Reader,
    query: &SearchQuery<'_>,
    view: GroupView,
    mut emit: impl FnMut(GroupMember, Option<ThreadPosition>) -> Result<()>,
) -> Result<()> {
    let selection = Selection::prepare(reader, query, view)?;
    selection.visit(reader, selection.strategy(reader)?, |candidate| {
        emit_group(reader, view, candidate, &mut emit)
    })
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use serde_json::json;

    use super::*;
    use crate::{
        archive::Archive,
        event::{Event, EventStatus},
        matrix::{Membership, RoomInfo},
        search::ensure_current,
    };

    const ACCOUNT: &str = "@alice:example.test";
    const MAIN: &str = "!main:example.test";
    const OTHER: &str = "!other:example.test";

    fn room(id: &str) -> RoomInfo {
        RoomInfo {
            id: id.try_into().unwrap(),
            name: Some(id.to_owned()),
            membership: Membership::Joined,
            via: Vec::new(),
            space_children: Vec::new(),
            member_names: Default::default(),
        }
    }

    fn message(room: &RoomInfo, id: &str, timestamp: i64, text: &str, root: Option<&str>) -> Event {
        let mut content = json!({"msgtype":"m.text", "body":text});
        if let Some(root) = root {
            content["m.relates_to"] = json!({"rel_type":"m.thread","event_id":root});
        }
        Event::from_raw(
            &room.id,
            json!({
                "event_id":id, "origin_server_ts":timestamp, "sender":ACCOUNT,
                "type":"m.room.message", "content":content
            }),
        )
        .unwrap()
        .unwrap()
    }

    fn build_index(root: &Path, rooms: &[RoomInfo], events: Vec<Vec<Event>>) {
        let mut archive = Archive::open(root, ACCOUNT, "https://example.test/").unwrap();
        let run = archive.start(rooms, false, None).unwrap();
        for (room, events) in rooms.iter().zip(events) {
            for (i, page) in events.chunks(1000).enumerate() {
                let next = ((i + 1) * 1000 < events.len()).then(|| i.to_string());
                archive
                    .commit_page(&run, &room.id, page, next.as_deref())
                    .unwrap();
            }
            if events.is_empty() {
                archive.commit_page(&run, &room.id, &[], None).unwrap();
            }
        }
        archive.publish_fixture(&run).unwrap();
        let snapshot = archive.published_snapshot().unwrap().unwrap();
        ensure_current(&archive, &snapshot, &snapshot.rooms().unwrap(), None).unwrap();
    }

    fn both_strategies(
        reader: &Reader,
        text: &str,
        view: GroupView,
    ) -> Vec<(GroupMember, Option<ThreadPosition>)> {
        let query = SearchQuery::parse(text).unwrap();
        let selection = Selection::prepare(reader, &query, view).unwrap();
        let matches = selection.matches.as_ref().unwrap();
        let mut outputs = Vec::new();
        for strategy in [Strategy::Indexed(matches), Strategy::Chronological] {
            let mut rows = Vec::new();
            selection
                .visit(reader, strategy, |candidate| {
                    emit_group(reader, view, candidate, &mut |member, position| {
                        rows.push((member, position));
                        Ok(())
                    })
                })
                .unwrap();
            outputs.push(rows);
        }
        assert_eq!(outputs[0], outputs[1], "{text} {view:?}");
        outputs.pop().unwrap()
    }

    fn id(member: &GroupMember) -> &str {
        match member {
            GroupMember::Message(message) => message.event_id.as_str(),
            GroupMember::MissingRoot { key, .. } => key.root.as_str(),
        }
    }

    #[test]
    fn narrow_and_broad_strategies_share_ordering_missing_roots_and_thread_expansion() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let rooms = [room(MAIN), room(OTHER)];
        let main = &rooms[0];
        let other = &rooms[1];
        let m = |id, timestamp, text, root| message(main, id, timestamp, text, root);
        let mut redacted = m("$redacted", 10, "redacted content", None);
        redacted.redact();
        let encrypted = Event::from_raw(
            &main.id,
            json!({
                "event_id":"$encrypted", "origin_server_ts":90, "sender":ACCOUNT,
                "type":"m.room.encrypted", "content":{"ciphertext":"private",
                "m.relates_to":{"rel_type":"m.thread","event_id":"$root"}}
            }),
        )
        .unwrap()
        .unwrap();
        let mut events = vec![
            m("$root", 10, "root", None),
            m("$match", 30, "needle", Some("$root")),
            m("$secondmatch", 45, "needle", Some("$root")),
            m("$otherreply", 80, "nonmatching", Some("$root")),
            encrypted,
            redacted,
            m("$redactedreply", 70, "needle", Some("$redacted")),
            m("$orphanmatch", 50, "needle", Some("$missing")),
            m("$orphannonmatch", 100, "nonmatching", Some("$missing")),
            m("$standalone", 50, "needle", None),
            m("$large", 5, "longthread", None),
        ];
        events.extend((0..260).map(|n| {
            message(
                main,
                &format!("$large{n:03}"),
                200 + n,
                "reply",
                Some("$large"),
            )
        }));
        build_index(
            &root,
            &rooms,
            vec![
                events,
                vec![
                    message(other, "$a", 50, "needle", None),
                    message(other, "$root", 10, "root", None),
                    message(other, "$reply", 80, "needle", Some("$root")),
                ],
            ],
        );
        let reader = Reader::open(&root, None).unwrap();

        let collapsed = both_strategies(&reader, "needle", GroupView::Collapsed);
        assert_eq!(
            collapsed
                .iter()
                .map(|(member, _)| id(member))
                .collect::<Vec<_>>(),
            [
                "$a",
                "$standalone",
                "$missing",
                "$root",
                "$root",
                "$redacted"
            ]
        );
        assert!(matches!(
            &collapsed[2].0,
            GroupMember::MissingRoot { timestamp: 50, .. }
        ));
        assert!(collapsed.iter().all(|(_, position)| position.is_none()));

        let expanded = both_strategies(&reader, "needle", GroupView::Expanded);
        assert_eq!(
            expanded
                .iter()
                .map(|(member, _)| id(member))
                .collect::<Vec<_>>(),
            [
                "$missing",
                "$orphanmatch",
                "$orphannonmatch",
                "$root",
                "$match",
                "$secondmatch",
                "$otherreply",
                "$encrypted",
                "$root",
                "$reply",
                "$redacted",
                "$redactedreply",
                "$a",
                "$standalone"
            ]
        );
        assert!(matches!(
            &expanded[0].0,
            GroupMember::MissingRoot { timestamp: 100, .. }
        ));
        assert!(
            matches!(&expanded[7].0, GroupMember::Message(message) if message.status == EventStatus::Undecryptable)
        );
        assert!(
            matches!(&expanded[10].0, GroupMember::Message(message) if message.status == EventStatus::Redacted)
        );
        assert_eq!(expanded[7].1.as_ref().unwrap().total, 5);

        let large = both_strategies(&reader, "longthread", GroupView::Expanded);
        assert_eq!(large.len(), 261);
        assert_eq!(id(&large[0].0), "$large");
        assert_eq!(id(&large[260].0), "$large259");
        for (i, (_, position)) in large.iter().enumerate() {
            let position = position.as_ref().unwrap();
            assert_eq!((position.position, position.total), (i as u64 + 1, 261));
        }

        let parsed = SearchQuery::parse("needle").unwrap();
        let matched = Selection::prepare(&reader, &parsed, GroupView::Expanded).unwrap();
        assert!(matches!(
            matched.strategy(&reader).unwrap(),
            Strategy::Indexed(_)
        ));
        let parsed = SearchQuery::parse("room:!main:example.test").unwrap();
        let matched = Selection::prepare(&reader, &parsed, GroupView::Expanded).unwrap();
        assert!(matches!(
            matched.strategy(&reader).unwrap(),
            Strategy::Chronological
        ));
        assert!(matched.matches.is_none());
    }

    #[test]
    fn large_timestamp_ties_order_by_room_then_root_without_retaining_all_bodies() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let rooms = [room(MAIN), room(OTHER)];
        let events = rooms
            .iter()
            .map(|room| {
                (0..300)
                    .map(|n| message(room, &format!("$tie{n:03}"), 42, "tie", None))
                    .collect()
            })
            .collect();
        build_index(&root, &rooms, events);
        let reader = Reader::open(&root, None).unwrap();
        for view in [GroupView::Collapsed, GroupView::Expanded] {
            let results = both_strategies(&reader, "tie", view);
            assert_eq!(results.len(), 600);
            for (i, (member, position)) in results.iter().enumerate() {
                let GroupMember::Message(message) = member else {
                    panic!("root exists")
                };
                assert_eq!(message.room_id.as_str(), if i < 300 { OTHER } else { MAIN });
                assert_eq!(
                    message.event_id.as_str(),
                    format!("$tie{:03}", 299 - i % 300)
                );
                assert!(position.is_none());
            }
        }
    }

    #[test]
    #[ignore = "synthetic grouped-search benchmark; optionally compare release binaries"]
    fn grouped_search_benchmark() {
        use std::{
            fs,
            hash::{DefaultHasher, Hasher},
            io::{BufRead, BufReader},
            process::{Command, Stdio},
            time::Instant,
        };

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let config = temp.path().join("export.toml");
        fs::write(&config, "output = \"archive\"\n").unwrap();
        let rooms = [room(MAIN), room(OTHER)];
        let mut events: Vec<Vec<Event>> = rooms
            .iter()
            .map(|room| {
                (0..20_000)
                    .map(|n| {
                        message(
                            room,
                            &format!("$message{n}"),
                            n,
                            if n == 100 { "common rare" } else { "common" },
                            None,
                        )
                    })
                    .collect()
            })
            .collect();
        events[0].push(message(&rooms[0], "$long", -1, "longthread", None));
        let body = "long thread reply ".repeat(64);
        events[0].extend((0..4_000).map(|n| {
            message(
                &rooms[0],
                &format!("$reply{n}"),
                20_000 + n,
                &body,
                Some("$long"),
            )
        }));
        build_index(&root, &rooms, events);

        let current = std::env::var_os("MATRIX_EXPORT_SEARCH_BENCH_BIN")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|| {
                std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                    .join("target/debug/matrix-export")
            });
        let baseline =
            std::env::var_os("MATRIX_EXPORT_SEARCH_BENCH_BASELINE").map(std::path::PathBuf::from);
        for (text, view, count) in [
            ("rare", GroupView::Collapsed, 2),
            ("rare", GroupView::Expanded, 2),
            ("room:!main:example.test", GroupView::Expanded, 24_001),
            ("common", GroupView::Expanded, 40_000),
            ("longthread", GroupView::Expanded, 4_001),
        ] {
            let mut results = Vec::new();
            for (name, bin) in baseline
                .iter()
                .map(|bin| ("before", bin))
                .chain([("after", &current)])
            {
                let memory = temp.path().join("rss.txt");
                let mut command = Command::new("/usr/bin/time");
                command
                    .args(["-f", "%M", "-o"])
                    .arg(&memory)
                    .arg(bin)
                    .arg("--config")
                    .arg(&config)
                    .args(["search", "--stream", "--query", text]);
                if view == GroupView::Expanded {
                    command.arg("--threads");
                }
                let start = Instant::now();
                let mut child = command.stdout(Stdio::piped()).spawn().unwrap();
                let mut stdout = BufReader::new(child.stdout.take().unwrap());
                let mut line = Vec::new();
                let mut first = None;
                let mut rows = 0;
                let mut bytes = 0;
                let mut digest = DefaultHasher::new();
                while stdout.read_until(b'\n', &mut line).unwrap() != 0 {
                    first.get_or_insert(start.elapsed());
                    rows += serde_json::from_slice::<Vec<serde_json::Value>>(&line)
                        .unwrap()
                        .len();
                    bytes += line.len();
                    digest.write(&line);
                    line.clear();
                }
                assert!(child.wait().unwrap().success());
                assert_eq!(rows, count);
                let rss = fs::read_to_string(&memory).unwrap();
                eprintln!(
                    "{name} {text:?} {view:?}: rows={rows}, first={:?}, total={:?}, peak_rss={} KiB, bytes={bytes}",
                    first.unwrap(),
                    start.elapsed(),
                    rss.trim()
                );
                results.push((digest.finish(), bytes, rows));
            }
            if results.len() == 2 {
                assert_eq!(results[0], results[1], "stream output changed for {text}");
            }
        }
    }
}
