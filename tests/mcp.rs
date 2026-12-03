use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::{Child, ChildStdin, Command, Stdio},
    sync::mpsc::{self, Receiver},
    thread,
    time::Duration,
};

use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::os::unix::fs::PermissionsExt;

const BIN: &str = env!("CARGO_BIN_EXE_matrix-export");
const ACCOUNT: &str = "@alice:example.test";
const BOB: &str = "@bob:example.test";
const LONGER_ID: &str = "@alice:example.test.org";
const MAIN: &str = "!main:example.test";
const OTHER: &str = "!other:example.test";
const SPACE: &str = "!space:example.test";
const SENDERS: &str = "!senders:example.test";

struct Client {
    child: Child,
    input: Option<ChildStdin>,
    output: Receiver<Value>,
    id: u64,
}

impl Client {
    fn new(config: &Path, override_account: Option<&str>) -> Self {
        let mut cmd = matrix_export(config);
        if let Some(account) = override_account {
            cmd.args(["--user", account]);
        }
        Self::start(cmd)
    }

    fn start(mut cmd: Command) -> Self {
        let mut child = cmd
            .arg("mcp")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let input = child.stdin.take();
        let output = child.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(output).lines() {
                let value: Value = serde_json::from_str(&line.unwrap()).unwrap();
                if tx.send(value).is_err() {
                    break;
                }
            }
        });
        let mut client = Self {
            child,
            input,
            output: rx,
            id: 0,
        };
        let result = client.request(
            "initialize",
            json!({
                "protocolVersion": "2025-11-25",
                "capabilities": {},
                "clientInfo": {"name": "matrix-export-test", "version": "1"}
            }),
        );
        assert_eq!(result["serverInfo"]["name"], "matrix-export");
        assert_eq!(result["protocolVersion"], "2025-11-25");
        assert!(result["capabilities"]["tools"].is_object());
        client.write(json!({"jsonrpc": "2.0", "method": "notifications/initialized"}));
        client
    }

    fn write(&mut self, packet: Value) {
        let input = self.input.as_mut().unwrap();
        writeln!(input, "{packet}").unwrap();
        input.flush().unwrap();
    }

    fn send(&mut self, method: &str, params: Value) -> u64 {
        self.id += 1;
        self.write(json!({"jsonrpc": "2.0", "id": self.id, "method": method, "params": params}));
        self.id
    }

    fn receive(&self) -> Value {
        self.output.recv_timeout(Duration::from_secs(15)).unwrap()
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        let id = self.send(method, params);
        let response = self.receive();
        assert_eq!(response["id"], id);
        assert!(response["error"].is_null(), "{response}");
        response["result"].clone()
    }

    fn call(&mut self, name: &str, arguments: Value) -> Value {
        self.request("tools/call", json!({"name": name, "arguments": arguments}))
    }

    fn search(&mut self, query: &str, limit: u32, cursor: Option<&Value>) -> Value {
        success(self.call(
            "search_messages",
            json!({"query": query, "limit": limit, "cursor": cursor}),
        ))
    }

    fn get(&mut self, room: &str, event: &str) -> Value {
        success(self.call("get_message", json!({"room_id": room, "event_id": event})))["message"]
            .clone()
    }

    fn finish(mut self) {
        self.input.take();
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(exit) = self.child.try_wait().unwrap() {
                assert!(exit.success(), "{exit}");
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "MCP process did not exit at EOF"
            );
            thread::sleep(Duration::from_millis(10));
        }
        assert!(matches!(
            self.output.recv_timeout(Duration::from_secs(1)),
            Err(mpsc::RecvTimeoutError::Disconnected)
        ));
        let mut stderr = String::new();
        self.child
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        assert!(stderr.is_empty(), "{stderr}");
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn success(result: Value) -> Value {
    assert_ne!(result["isError"], true, "{result}");
    let data: Value = serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(data, result["structuredContent"]);
    data
}

fn failure(result: Value, code: &str) {
    assert_eq!(result["isError"], true, "{result}");
    let error: Value =
        serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(error["code"], code, "{result}");
    assert!(!result.to_string().contains("private sentinel"));
}

fn event(room: &str, id: &str, sender: &str, time: i64, body: &str) -> Value {
    json!({
        "room_id": room, "event_id": id, "sender": sender, "origin_server_ts": time,
        "type": "m.room.message", "status": "readable",
        "raw": {"content": {"msgtype": "m.text", "body": body}}
    })
}

fn relation(event: &mut Value, kind: &str, target: &str) {
    event["raw"]["content"]["m.relates_to"] = json!({"rel_type": kind, "event_id": target});
}

fn event_records(_root: &Path, events: &[Value]) -> Value {
    json!(events)
}

fn write_fixture(root: &Path, data: Value) {
    let path = root.join("archive.sqlite3");
    let fresh = !path.exists();
    let mut db = Connection::open(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    if fresh {
        db.execute_batch(include_str!("../src/archive/schema.sql"))
            .unwrap();
        db.execute_batch(
            "PRAGMA application_id=1296126552; PRAGMA user_version=8; PRAGMA journal_mode=WAL;",
        )
        .unwrap();
        db.execute(
            "INSERT INTO archive_state(singleton,archive_id,account,homeserver) VALUES(1,?1,?2,?3)",
            params![
                uuid::Uuid::new_v4().to_string(),
                ACCOUNT,
                "https://example.test/"
            ],
        )
        .unwrap();
    }
    let tx = db.transaction().unwrap();
    tx.execute_batch("DELETE FROM events; DELETE FROM redactions; DELETE FROM rooms;")
        .unwrap();
    tx.execute(
        "UPDATE archive_state SET revision=?1",
        [data["run_id"].as_str().unwrap()],
    )
    .unwrap();
    for entry in data["rooms"].as_array().unwrap() {
        let info = &entry["room"];
        let id = info["id"].as_str().unwrap();
        let events = entry["records"].as_array().unwrap();
        let messages = events
            .iter()
            .filter(|e| matches!(e["type"].as_str(), Some("m.room.message" | "m.sticker")))
            .count();
        let oldest = events
            .iter()
            .filter_map(|e| e["origin_server_ts"].as_i64())
            .min();
        let newest = events
            .iter()
            .filter_map(|e| e["origin_server_ts"].as_i64())
            .max();
        tx.execute(
            "INSERT INTO rooms VALUES(?1,?2,?3,NULL,1,?4,?5,?6,?7,?8)",
            params![
                id,
                info.to_string(),
                entry["status"].as_str().unwrap(),
                events.len(),
                messages,
                entry["undecryptable"].as_u64().unwrap(),
                oldest,
                newest
            ],
        )
        .unwrap();
        for event in events {
            let rank = match event["status"].as_str().unwrap() {
                "readable" => 1,
                "redacted" => 2,
                _ => 0,
            };
            let mut record = event.clone();
            let count = record
                .pointer("/raw/unsigned/m.relations/m.thread/count")
                .and_then(Value::as_i64);
            if let Some(unsigned) = record
                .pointer_mut("/raw/unsigned")
                .and_then(Value::as_object_mut)
            {
                unsigned.remove("m.relations");
            }
            if rank == 2 {
                record["raw"]["content"] = json!({});
            }
            let relation = record.pointer("/raw/content/m.relates_to");
            let kind = relation.and_then(|r| r["rel_type"].as_str());
            let target = relation.and_then(|r| r["event_id"].as_str());
            tx.execute(
                "INSERT INTO events(room_id,event_id,timestamp,rank,record,thread_count,thread_root,replacement_target) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
                params![
                    id,
                    event["event_id"].as_str().unwrap(),
                    event["origin_server_ts"].as_i64().unwrap(),
                    rank,
                    record.to_string(),
                    count.filter(|_| rank<2),
                    target.filter(|_| kind==Some("m.thread") && rank<2),
                    target.filter(|_| kind==Some("m.replace") && rank==1)
                ],
            )
            .unwrap();
        }
    }
    tx.commit().unwrap();
}

fn publish(root: &Path, include_new: bool) {
    let mut main = vec![
        event(MAIN, "$root", ACCOUNT, 10_010, "review plan root"),
        event(MAIN, "$tie", ACCOUNT, 10_040, "review plan tie"),
        event(
            MAIN,
            "$reply",
            ACCOUNT,
            10_030,
            "> <@alice:example.test> old quoted text\n\nreview plan reply\nSecond line",
        ),
        event(MAIN, "$edit", ACCOUNT, 10_050, "* review plan edited"),
        event(
            MAIN,
            "$redacted",
            BOB,
            10_060,
            "private sentinel hidden body",
        ),
        event(MAIN, "$locked", BOB, 10_070, ""),
        event(MAIN, "$attachment", BOB, 10_080, ""),
        event(MAIN, "$long", BOB, 10_090, &"💬\"\n".repeat(4_000)),
    ];
    relation(&mut main[2], "m.thread", "$root");
    main[2]["raw"]["content"]["m.relates_to"]["m.in_reply_to"] = json!({"event_id": "$root"});
    relation(&mut main[3], "m.replace", "$root");
    main[3]["raw"]["content"]["m.new_content"] =
        json!({"msgtype": "m.text", "body": "review plan edited"});
    main[4]["status"] = json!("redacted");
    main[5]["type"] = json!("m.room.encrypted");
    main[5]["status"] = json!("undecryptable");
    main[5]["raw"]["content"] = json!({"ciphertext": "private sentinel ciphertext"});
    main[6]["raw"]["content"] = json!({
        "msgtype": "m.image", "filename": "Status Diagram.png", "url": "mxc://example.test/image"
    });
    main.push(event(MAIN, "$report", BOB, 10_081, "draft"));
    let mut report_edit = event(MAIN, "$report-edit", BOB, 10_082, "* roadmap report");
    relation(&mut report_edit, "m.replace", "$report");
    report_edit["raw"]["content"]["m.new_content"] = json!({
        "msgtype": "m.file", "filename": "Quarterly Plan.pdf",
        "body": "roadmap report 2026FL001", "url": "mxc://example.test/report"
    });
    main.push(report_edit);
    if include_new {
        main.push(event(MAIN, "$new", ACCOUNT, 50_000, "review plan new"));
    }
    let mut other = vec![event(
        OTHER,
        "$tie",
        ACCOUNT,
        10_040,
        "review plan matching tie",
    )];
    other.extend((0..525).map(|n| {
        event(
            OTHER,
            &format!("$noise{n}"),
            BOB,
            20_000 + n,
            "review plan noise",
        )
    }));
    other.extend((0..50).map(|n| {
        event(
            MAIN,
            &format!("$budget{n}"),
            BOB,
            30_000 + n,
            &format!("budget {}", "\"💬".repeat(180)),
        )
    }));
    let budget_rows = other.split_off(526);
    main.extend(budget_rows);
    let run = uuid::Uuid::new_v4().to_string();
    let mut rooms = Vec::new();
    for (id, room, mut events, status) in [
        (
            MAIN,
            json!({"id": MAIN, "name": "Main Project", "membership": "joined",
          "via": ["example.test"], "space_children": [], "member_names": {ACCOUNT: "Alice Chen", BOB: "\"".repeat(500)}}),
            main,
            "partial",
        ),
        (
            OTHER,
            json!({"id": OTHER, "name": "! Release Planning Project", "membership": "left",
                "via": [], "space_children": [], "member_names": {}}),
            other,
            "complete",
        ),
        (
            SPACE,
            json!({"id": SPACE, "name": "Engineering", "membership": "joined",
          "via": [], "space_children": [MAIN], "member_names": {}}),
            Vec::new(),
            "empty",
        ),
        (
            SENDERS,
            json!({"id": SENDERS, "name": "!alerts", "membership": "joined", "via": [], "space_children": [],
                   "member_names": {ACCOUNT: "Alice Chen", BOB: ACCOUNT}}),
            vec![
                event(SENDERS, "$alice", ACCOUNT, 40_010, "sender identifier"),
                event(SENDERS, "$longer", LONGER_ID, 40_020, "sender identifier"),
                event(SENDERS, "$bob", BOB, 40_030, "sender identifier"),
            ],
            "complete",
        ),
    ] {
        events.sort_by_key(|event| event["origin_server_ts"].as_i64().unwrap());
        let file = event_records(root, &events);
        rooms.push(
            json!({"room": room, "records": file, "events": events.len(),
            "status": status, "undecryptable": u8::from(id == MAIN)}),
        );
    }
    write_fixture(
        root,
        json!({
            "run_id": run, "rooms": rooms
        }),
    );
}

fn matrix_export(config: &Path) -> Command {
    let mut cmd = Command::new(BIN);
    cmd.arg("--config").arg(config);
    cmd
}

fn cli(config: &Path, args: &[&str]) -> Vec<u8> {
    cli_output(matrix_export(config).args(args))
}

fn cli_output(cmd: &mut Command) -> Vec<u8> {
    let result = cmd.output().unwrap();
    assert!(result.status.success(), "{:?}", result);
    result.stdout
}

fn ids(page: &Value) -> Vec<(&str, &str)> {
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["room_id"].as_str().unwrap(),
                row["event_id"].as_str().unwrap(),
            )
        })
        .collect()
}

#[test]
fn compaction_ignores_unrelated_and_unreadable_external_backups() {
    let temp = tempfile::tempdir().unwrap();
    let parent = temp.path().join("parent");
    fs::create_dir(&parent).unwrap();
    let root = parent.join("archive");
    fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    let config = temp.path().join("export.toml");
    fs::write(&config, "output = \"parent/archive\"\n").unwrap();
    publish(&root, false);
    cli(&config, &["index", "rebuild"]);
    let matching = parent.join("archive.legacy-readable");
    fs::create_dir(&matching).unwrap();
    fs::write(matching.join("payload"), b"backup").unwrap();
    for name in ["data.legacy-readable", ".v4-backup-unrelated"] {
        fs::create_dir(parent.join(name)).unwrap();
    }
    let unrelated = parent.join("data.legacy-unrelated");
    let blocked = parent.join("archive.legacy-blocked").join("nested");
    for path in [&unrelated, &blocked] {
        fs::create_dir_all(path).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o000)).unwrap();
    }
    let blocked_readable = fs::read_dir(&blocked).is_ok();
    let compact = |mode| {
        matrix_export(&config)
            .args(["archive", "compact", mode])
            .output()
            .unwrap()
    };
    let results = ["--dry-run", "--apply"].map(compact);
    for path in [&unrelated, &blocked] {
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    }
    for result in results {
        assert!(result.status.success(), "{result:?}");
        let output = String::from_utf8(result.stdout).unwrap();
        assert!(output.contains(&format!("External backup {}: 6 bytes", matching.display())));
        for name in [
            "data.legacy-readable",
            "data.legacy-unrelated",
            ".v4-backup-unrelated",
        ] {
            assert!(!output.contains(name), "{output}");
        }
        if !blocked_readable {
            assert!(!output.contains("archive.legacy-blocked"), "{output}");
        }
    }

    let permissions = fs::metadata(&parent).unwrap().permissions();
    fs::set_permissions(&parent, fs::Permissions::from_mode(0o100)).unwrap();
    let parent_readable = fs::read_dir(&parent).is_ok();
    let results = ["--dry-run", "--apply"].map(compact);
    fs::set_permissions(&parent, permissions).unwrap();
    for result in results {
        assert!(result.status.success(), "{result:?}");
        let output = String::from_utf8(result.stdout).unwrap();
        assert!(output.contains("SQLite:"));
        if !parent_readable {
            assert!(!output.contains("External backup"), "{output}");
        }
    }
    cli(&config, &["search", "--query", "review plan"]);
}

#[test]
fn compaction_succeeds_with_a_damaged_index_pointer() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    let config = temp.path().join("export.toml");
    fs::write(&config, "output = \"archive\"\n").unwrap();
    publish(&root, false);
    cli(&config, &["index", "rebuild"]);
    let expected = cli(&config, &["search", "--query", "review plan"]);
    let database = root.join("archive.sqlite3");
    let index = root.join("search");
    let pointer = index.join("current.json");
    let active: Value = serde_json::from_slice(&fs::read(&pointer).unwrap()).unwrap();
    let generation = index.join(format!(
        "generation-{}",
        active["generation"].as_str().unwrap()
    ));
    let old = index.join(format!("generation-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&old).unwrap();
    fs::write(old.join("sentinel"), b"retired generation").unwrap();
    let db = Connection::open(&database).unwrap();
    let revision: String = db
        .query_row("SELECT revision FROM archive_state", [], |row| row.get(0))
        .unwrap();
    drop(db);

    for damaged in ["{", "{\"generation\":\"invalid\"}"] {
        let db = Connection::open(&database).unwrap();
        db.execute_batch("CREATE TABLE scratch(payload BLOB); INSERT INTO scratch VALUES(zeroblob(1048576)); DROP TABLE scratch; PRAGMA wal_checkpoint(TRUNCATE);").unwrap();
        let free: u64 = db
            .pragma_query_value(None, "freelist_count", |row| row.get(0))
            .unwrap();
        assert!(free > 0);
        drop(db);
        let before = fs::metadata(&database).unwrap().len();
        fs::write(&pointer, damaged).unwrap();

        let result = matrix_export(&config)
            .args(["archive", "compact", "--apply"])
            .output()
            .unwrap();
        assert!(result.status.success(), "{result:?}");
        assert!(
            String::from_utf8(result.stdout)
                .unwrap()
                .contains("SQLite compaction completed successfully")
        );
        let warning = String::from_utf8(result.stderr).unwrap();
        assert!(
            warning.contains("reading Xapian index pointer"),
            "{warning}"
        );
        assert!(warning.contains("index rebuild"), "{warning}");
        assert!(fs::metadata(&database).unwrap().len() < before);
        assert_eq!(fs::read_to_string(&pointer).unwrap(), damaged);
        assert!(generation.is_dir());
        assert_eq!(
            fs::read(old.join("sentinel")).unwrap(),
            b"retired generation"
        );

        let db = Connection::open(&database).unwrap();
        let after_revision: String = db
            .query_row("SELECT revision FROM archive_state", [], |row| row.get(0))
            .unwrap();
        let free: u64 = db
            .pragma_query_value(None, "freelist_count", |row| row.get(0))
            .unwrap();
        assert_eq!(after_revision, revision);
        assert_eq!(free, 0);
    }
    let permissions = fs::metadata(&index).unwrap().permissions();
    fs::set_permissions(&index, fs::Permissions::from_mode(0o000)).unwrap();
    let index_readable = fs::read_dir(&index).is_ok();
    let result = matrix_export(&config)
        .args(["archive", "compact", "--apply"])
        .output();
    fs::set_permissions(&index, permissions).unwrap();
    let result = result.unwrap();
    assert!(result.status.success(), "{result:?}");
    if !index_readable {
        assert!(
            String::from_utf8(result.stdout)
                .unwrap()
                .contains("search: unavailable")
        );
        let warning = String::from_utf8(result.stderr).unwrap();
        assert!(
            warning.contains("opening Xapian index pointer"),
            "{warning}"
        );
        assert!(warning.contains("index rebuild"), "{warning}");
    }
    assert!(generation.is_dir());
    assert!(old.is_dir());
    cli(&config, &["index", "rebuild"]);
    assert_eq!(
        cli(&config, &["search", "--query", "review plan"]),
        expected
    );
    assert!(!old.exists());
}

#[test]
fn index_rebuild_succeeds_when_retired_generation_cannot_be_removed() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    let config = temp.path().join("export.toml");
    fs::write(&config, "output = \"archive\"\n").unwrap();
    publish(&root, false);
    let indexed = cli(&config, &["index", "rebuild"]);
    let expected = cli(&config, &["search", "--query", "review plan"]);
    let index = root.join("search");
    let pointer = index.join("current.json");
    let active: Value = serde_json::from_slice(&fs::read(&pointer).unwrap()).unwrap();
    let old = index.join(format!(
        "generation-{}",
        active["generation"].as_str().unwrap()
    ));
    let permissions = fs::metadata(&old).unwrap().permissions();
    fs::set_permissions(&old, fs::Permissions::from_mode(0o500)).unwrap();
    let result = matrix_export(&config).args(["index", "rebuild"]).output();
    let retained = old.exists();
    if retained {
        fs::set_permissions(&old, permissions).unwrap();
    }
    let result = result.unwrap();
    assert!(result.status.success(), "{result:?}");
    assert_eq!(result.stdout, indexed);
    if retained {
        let warning = String::from_utf8(result.stderr).unwrap();
        assert!(warning.contains("search index is current"), "{warning}");
        assert!(warning.contains("retired generation cleanup"), "{warning}");
        assert!(warning.contains(old.to_str().unwrap()), "{warning}");
        assert!(warning.contains("Permission denied"), "{warning}");
    }
    let replacement: Value = serde_json::from_slice(&fs::read(&pointer).unwrap()).unwrap();
    assert_ne!(active, replacement);
    assert_eq!(
        cli(&config, &["search", "--query", "review plan"]),
        expected
    );

    assert_eq!(cli(&config, &["index", "rebuild"]), indexed);
    assert!(!old.exists());
    assert_eq!(
        cli(&config, &["search", "--query", "review plan"]),
        expected
    );
}

#[test]
fn thread_fallbacks_do_not_appear_as_explicit_replies() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    let config = temp.path().join("export.toml");
    fs::write(&config, "output = \"archive\"\n").unwrap();
    let mut events = vec![
        event(MAIN, "$root", ACCOUNT, 1, "Thread root"),
        event(MAIN, "$previous", ACCOUNT, 2, "Earlier thread message"),
    ];
    relation(&mut events[1], "m.thread", "$root");
    for (time, id, flag) in [
        (3, "$fallback", Some(true)),
        (4, "$explicit", Some(false)),
        (5, "$default", None),
    ] {
        let mut post = event(
            MAIN,
            id,
            BOB,
            time,
            "> <@alice:example.test> Earlier thread message\n\nNew post",
        );
        relation(&mut post, "m.thread", "$root");
        let relation = &mut post["raw"]["content"]["m.relates_to"];
        relation["m.in_reply_to"] = json!({"event_id": "$previous"});
        if let Some(flag) = flag {
            relation["is_falling_back"] = json!(flag);
        }
        events.push(post);
    }
    let file = event_records(&root, &events);
    write_fixture(
        &root,
        json!({
            "run_id": uuid::Uuid::new_v4(),
            "account": ACCOUNT, "homeserver": "https://example.test/",
            "rooms": [{
                "room": {"id": MAIN, "name": "Project", "membership": "joined",
                         "via": [], "space_children": [], "member_names": {}},
                "records": file, "status": "complete", "events": events.len(), "undecryptable": 0
            }]
        }),
    );
    cli(&config, &["index", "rebuild"]);
    let mut client = Client::start(matrix_export(&config));
    let page = client.search("New post", 10, None);
    assert_eq!(
        ids(&page),
        [(MAIN, "$default"), (MAIN, "$explicit"), (MAIN, "$fallback")]
    );
    for row in page["messages"].as_array().unwrap() {
        let id = row["event_id"].as_str().unwrap();
        let detail: Value =
            serde_json::from_slice(&cli(&config, &["message", "--room", MAIN, "--event", id]))
                .unwrap();
        assert_eq!(row["thread_root_event_id"], "$root");
        assert_eq!(detail["body"], "New post");
        if id == "$fallback" {
            assert_eq!(row["reply_to_event_id"], Value::Null);
            assert!(detail.get("in_reply_to").is_none());
        } else {
            assert_eq!(row["reply_to_event_id"], "$previous");
            assert_eq!(detail["in_reply_to"]["body"], "Earlier thread message");
        }
    }
    client.finish();
}

#[test]
fn encrypted_thread_replies_appear_in_cli_and_emacs_stream_before_and_after_recovery() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    let config = temp.path().join("export.toml");
    fs::write(&config, "output = \"archive\"\n").unwrap();
    for recovered in [false, true] {
        let mut reply = event(MAIN, "$reply", BOB, 2, "recovered thread reply");
        if !recovered {
            reply["type"] = json!("m.room.encrypted");
            reply["status"] = json!("undecryptable");
            reply["raw"]["content"] = json!({
                "ciphertext":"private sentinel ciphertext",
                "msgtype":"m.file","body":"private sentinel body",
                "filename":"untrusted.pdf"
            });
        }
        relation(&mut reply, "m.thread", "$root");
        let events = vec![
            event(MAIN, "$root", ACCOUNT, 1, "unique root phrase"),
            reply,
        ];
        write_fixture(
            &root,
            json!({
                "run_id":uuid::Uuid::new_v4(),
                "rooms":[{
                    "room":{"id":MAIN,"name":"Thread project","membership":"joined",
                            "via":[],"space_children":[],"member_names":{}},
                    "records":event_records(&root,&events),
                    "status":if recovered {"complete"} else {"partial"},
                    "events":events.len(),"undecryptable":u8::from(!recovered)
                }]
            }),
        );
        cli(&config, &["index", "rebuild"]);
        let reply_body = if recovered {
            "recovered thread reply"
        } else {
            "[Encrypted event · no local key]"
        };
        for query in ["", "unique root phrase"] {
            for stream in [false, true] {
                let output = cli_output(
                    matrix_export(&config)
                        .args(["search", "--threads", "--query", query])
                        .args(if stream { &["--stream"][..] } else { &[][..] }),
                );
                let rows: Vec<Value> = if stream {
                    output
                        .split(|byte| *byte == b'\n')
                        .filter(|line| !line.is_empty())
                        .flat_map(|line| serde_json::from_slice::<Vec<Value>>(line).unwrap())
                        .collect()
                } else {
                    serde_json::from_slice(&output).unwrap()
                };
                assert_eq!(rows.len(), 2);
                for (i, id) in ["$root", "$reply"].into_iter().enumerate() {
                    assert_eq!(rows[i]["event_id"], id);
                    assert_eq!(rows[i]["reply"], i == 1);
                    assert_eq!(
                        rows[i]["thread_info"],
                        json!({"root":"$root","position":i+1,"total":2})
                    );
                }
                assert_eq!(rows[1]["thread"], reply_body);
            }
        }
        let detail: Value = serde_json::from_slice(&cli(
            &config,
            &["message", "--room", MAIN, "--event", "$reply"],
        ))
        .unwrap();
        assert_eq!(detail["body"], reply_body);
        let mut client = Client::start(matrix_export(&config));
        let detail = client.get(MAIN, "$reply");
        assert_eq!(detail["thread_root_event_id"], "$root");
        assert_eq!(
            detail["status"],
            if recovered {
                "readable"
            } else {
                "undecryptable"
            }
        );
        assert_eq!(detail["body"], reply_body);
        assert_eq!(detail["has_attachment"], false);
        assert_eq!(detail["edited"], false);
        assert_eq!(detail["reply_to_event_id"], Value::Null);
        assert!(ids(&client.search("private sentinel", 10, None)).is_empty());
        assert_eq!(
            ids(&client.search("recovered thread reply", 10, None)).len(),
            usize::from(recovered)
        );
        client.finish();
    }
}

#[test]
fn wildcard_expansion_is_bounded_and_preserves_streamed_matches() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    let config = temp.path().join("export.toml");
    fs::write(&config, "output = \"archive\"\n").unwrap();
    let events: Vec<_> = (0..700)
        .map(|n| {
            let suffix = n % 129;
            event(
                MAIN,
                &format!("${n}"),
                ACCOUNT,
                n,
                &format!("project{n:06} projectcommon ticket{suffix:03} link{suffix:03} limita{:03} limitb{:03}", n % 128, n % 128),
            )
        })
        .collect();
    let file = event_records(&root, &events);
    write_fixture(
        &root,
        json!({
            "run_id": uuid::Uuid::new_v4(),
            "account": ACCOUNT, "homeserver": "https://example.test/",
            "rooms": [{
                "room": {"id": MAIN, "name": "Project", "membership": "joined",
                         "via": [], "space_children": [], "member_names": {}},
                "records": file, "status": "complete", "events": events.len(), "undecryptable": 0
            }]
        }),
    );
    cli(&config, &["index", "rebuild"]);
    let mut client = Client::start(matrix_export(&config));
    for query in [
        "project*",
        "ticket* AND link*",
        "limita* AND limitb* AND projectcomm*",
    ] {
        let output = matrix_export(&config)
            .args(["search", "--threads", "--stream", "--query", query])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8_lossy(&output.stderr).contains("use longer prefixes"));
        failure(
            client.call("search_messages", json!({"query": query, "limit": 1})),
            "wildcard_too_broad",
        );
    }
    let streamed = |query| {
        cli(
            &config,
            &["search", "--threads", "--stream", "--query", query],
        )
    };
    assert_eq!(streamed("projectcomm*"), streamed("projectcommon"));
    assert_eq!(streamed("PROJECTCOMM*"), streamed("projectcommon"));
    assert_eq!(streamed("limita* AND limitb*"), streamed("projectcommon"));
    assert_eq!(
        streamed("(projectcomm* OR unmatched*) NOT project00069*"),
        streamed("projectcommon NOT project00069*")
    );
    let first = client.search("project00069*", 1, None);
    assert_eq!(ids(&first), [(MAIN, "$699")]);
    let second = client.search("project00069*", 1, Some(&first["next_cursor"]));
    assert_eq!(ids(&second), [(MAIN, "$698")]);
    client.finish();
}

#[test]
fn rejects_ngram_wildcards_in_cli_and_mcp_searches() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    let config = temp.path().join("export.toml");
    fs::write(&config, "output = \"archive\"\n").unwrap();
    let events = [
        event(MAIN, "$contiguous", ACCOUNT, 1, "東京都庁 cafés 2026FL001"),
        event(MAIN, "$separated", ACCOUNT, 2, "東京 京都"),
    ];
    let file = event_records(&root, &events);
    write_fixture(
        &root,
        json!({
            "run_id": uuid::Uuid::new_v4(),
            "account": ACCOUNT, "homeserver": "https://example.test/",
            "rooms": [{
                "room": {"id": MAIN, "name": "東京都*", "membership": "joined",
                         "via": [], "space_children": [], "member_names": {}},
                "records": file, "status": "complete", "events": events.len(), "undecryptable": 0
            }]
        }),
    );
    cli(&config, &["index", "rebuild"]);
    let mut client = Client::start(matrix_export(&config));
    for query in [
        "東京都*",
        "(2026FL* OR 東京都*)",
        "東京都* AND room:missing",
        "한*",
    ] {
        let output = matrix_export(&config)
            .args(["search", "--threads", "--stream", "--query", query])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "{query}");
        assert!(output.stdout.is_empty(), "{query}");
        assert!(String::from_utf8_lossy(&output.stderr).contains("Use a quoted phrase"));
        let result = client.call("search_messages", json!({"query": query}));
        assert!(
            result["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("Use a quoted phrase")
        );
        failure(result, "invalid_query");
    }
    for (query, expected) in [
        ("東京都", &["$separated", "$contiguous"][..]),
        (r#""東京都""#, &["$contiguous"][..]),
        (r#""東京都*" AND café*"#, &["$contiguous"][..]),
        ("“東京都*” AND 2026FL*", &["$contiguous"][..]),
        (r#"room:"東京都*""#, &["$separated", "$contiguous"][..]),
    ] {
        let rows: Vec<Value> =
            serde_json::from_slice(&cli(&config, &["search", "--query", query])).unwrap();
        assert_eq!(
            rows.iter()
                .map(|row| row["event_id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            expected,
            "{query}"
        );
        assert_eq!(
            ids(&client.search(query, 10, None)),
            expected.iter().map(|id| (MAIN, *id)).collect::<Vec<_>>(),
            "{query}"
        );
    }
    client.finish();
}

#[test]
fn quoted_body_phrases_keep_filter_names_literal() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    let config = temp.path().join("export.toml");
    fs::write(&config, "output = \"archive\"\n").unwrap();
    let events = [
        event(MAIN, "$alice", ACCOUNT, 1, "plan from:alice next"),
        event(MAIN, "$bob", BOB, 2, "plan from:alice next"),
        event(MAIN, "$separated", ACCOUNT, 3, "plan next from:alice"),
    ];
    let file = event_records(&root, &events);
    write_fixture(
        &root,
        json!({
            "run_id": uuid::Uuid::new_v4(),
            "account": ACCOUNT, "homeserver": "https://example.test/",
            "rooms": [{
                "room": {"id": MAIN, "name": "Planning “Team” Notes", "membership": "joined",
                         "via": [], "space_children": [], "member_names": {}},
                "records": file, "status": "complete", "events": events.len(), "undecryptable": 0
            }]
        }),
    );
    cli(&config, &["index", "rebuild"]);
    let mut client = Client::start(matrix_export(&config));
    for (query, expected) in [
        (r#""plan from:alice""#, &["$bob", "$alice"][..]),
        ("“plan from:alice”", &["$bob", "$alice"][..]),
        (r#"“plan from:alice" AND from:bob"#, &["$bob"][..]),
        (r#"(“plan (from:alice)”) AND from:bob"#, &["$bob"][..]),
        (r#"“plan from:alice\” AND from:bob"#, &["$bob"][..]),
        (
            r#"“plan from:alice” room:"Planning “Team” Notes""#,
            &["$bob", "$alice"][..],
        ),
    ] {
        let rows: Vec<Value> =
            serde_json::from_slice(&cli(&config, &["search", "--query", query])).unwrap();
        assert_eq!(
            rows.iter()
                .map(|row| row["event_id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            expected,
            "CLI {query}"
        );
        assert_eq!(
            ids(&client.search(query, 10, None)),
            expected.iter().map(|id| (MAIN, *id)).collect::<Vec<_>>(),
            "MCP {query}"
        );
    }
    client.finish();
}

#[test]
fn extracting_filters_preserves_body_query_spacing() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    let config = temp.path().join("export.toml");
    fs::write(&config, "output = \"archive\"\n").unwrap();
    let events = [
        event(MAIN, "$literal", ACCOUNT, 1, "agenda not minutes"),
        event(MAIN, "$agenda", ACCOUNT, 2, "agenda"),
        event(MAIN, "$minutes", ACCOUNT, 3, "agenda minutes"),
        event(MAIN, "$calendar", ACCOUNT, 4, "calendar"),
    ];
    let file = event_records(&root, &events);
    write_fixture(
        &root,
        json!({
            "run_id": uuid::Uuid::new_v4(),
            "account": ACCOUNT, "homeserver": "https://example.test/",
            "rooms": [{
                "room": {"id": MAIN, "name": "Project", "membership": "joined",
                         "via": [], "space_children": [], "member_names": {}},
                "records": file, "status": "complete", "events": events.len(), "undecryptable": 0
            }]
        }),
    );
    cli(&config, &["index", "rebuild"]);
    let mut client = Client::start(matrix_export(&config));
    for query in [
        r#"calendar room:Project OR"agenda""#,
        r#"calendar room:Project OR "agenda""#,
        "calendar room:Project oR“agenda”",
        r#"calendar room:Project NOT"agenda""#,
        r#"calendar room:Project XOR"agenda""#,
    ] {
        let output = matrix_export(&config)
            .args(["search", "--query", query])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "CLI {query}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("combine search filters with AND"),
            "CLI {query}"
        );
        failure(
            client.call("search_messages", json!({"query": query})),
            "invalid_query",
        );
    }
    for (query, expected) in [
        ("agenda NOT(minutes)", "$literal"),
        ("agenda NOT(minutes) AND room:Project", "$literal"),
        ("room:Project AND (agenda NOT(minutes))", "$literal"),
        ("agenda room:Project NOT(minutes)", "$literal"),
        ("agenda NOT (minutes) AND room:Project", "$agenda"),
        (r#"room:Project AND"calendar""#, "$calendar"),
        (r#"room:Project AND "calendar""#, "$calendar"),
        ("room:Project anD“calendar”", "$calendar"),
        (r#"agenda NOT"minutes" room:Project"#, "$agenda"),
    ] {
        let rows: Vec<Value> =
            serde_json::from_slice(&cli(&config, &["search", "--query", query])).unwrap();
        assert_eq!(rows.len(), 1, "CLI {query}");
        assert_eq!(rows[0]["event_id"], expected, "CLI {query}");
        assert_eq!(
            ids(&client.search(query, 10, None)),
            [(MAIN, expected)],
            "MCP {query}"
        );
    }
    client.finish();
}

#[test]
fn searches_calendar_days_on_both_sides_of_a_midnight_gap() {
    assert_local_date_searches(
        "America/Santiago",
        &[
            ("$previous-noon", "2026-09-05T16:00:00Z"),
            ("$before-gap", "2026-09-06T03:59:59.999Z"),
            ("$after-gap", "2026-09-06T04:00:00Z"),
            ("$next-noon", "2026-09-06T15:00:00Z"),
            ("$ordinary-noon", "2026-09-07T15:00:00Z"),
        ],
        &[
            ("2026-09-05", &["$before-gap", "$previous-noon"]),
            ("2026-09-06", &["$next-noon", "$after-gap"]),
            ("2026-09-07", &["$ordinary-noon"]),
            ("..2026-09-05", &["$before-gap", "$previous-noon"]),
            (
                "2026-09-06..",
                &["$ordinary-noon", "$next-noon", "$after-gap"],
            ),
        ],
    );
    assert_local_date_searches(
        "America/Sao_Paulo",
        &[
            ("$previous-noon", "2018-11-03T15:00:00Z"),
            ("$before-gap", "2018-11-04T02:59:59.999Z"),
            ("$after-gap", "2018-11-04T03:00:00Z"),
            ("$next-noon", "2018-11-04T14:00:00Z"),
        ],
        &[
            ("2018-11-03", &["$before-gap", "$previous-noon"]),
            ("2018-11-04", &["$next-noon", "$after-gap"]),
        ],
    );
}

#[test]
fn keeps_both_occurrences_after_a_repeated_midnight_in_the_same_day() {
    assert_local_date_searches(
        "America/Havana",
        &[
            ("$prior", "2025-11-01T23:50:00-04:00"),
            ("$first", "2025-11-02T00:10:00-04:00"),
            ("$second", "2025-11-02T00:10:00-05:00"),
        ],
        &[
            ("2025-11-01", &["$prior"]),
            ("2025-11-02", &["$second", "$first"]),
            ("..2025-11-01", &["$prior"]),
            ("2025-11-02..", &["$second", "$first"]),
            ("2025-11-02 00:10", &["$second", "$first"]),
        ],
    );
}

#[test]
fn searches_both_occurrences_of_a_repeated_local_minute() {
    assert_local_date_searches(
        "Europe/Amsterdam",
        &[
            ("$before", "2026-10-25T00:29:59.999Z"),
            ("$first", "2026-10-25T00:30:00Z"),
            ("$between", "2026-10-25T01:00:00Z"),
            ("$second", "2026-10-25T01:30:00Z"),
            ("$after", "2026-10-25T01:31:00Z"),
        ],
        &[
            ("2026-10-25 02:30", &["$second", "$between", "$first"]),
            ("2026-10-25 02:30 +02:00", &["$first"]),
            ("2026-10-25 02:30 +01:00", &["$second"]),
        ],
    );
}

#[test]
fn searches_local_hours_across_half_hour_clock_changes() {
    assert_local_date_searches(
        "Australia/Lord_Howe",
        &[
            ("$april-before", "2026-04-04T13:59:59.999Z"),
            ("$april-first", "2026-04-04T14:45:00Z"),
            ("$april-second", "2026-04-04T15:15:00Z"),
            ("$april-after", "2026-04-04T15:30:00Z"),
            ("$october-before", "2026-10-03T15:29:59.999Z"),
            ("$october-start", "2026-10-03T15:30:00Z"),
            ("$october-message", "2026-10-03T15:45:00Z"),
            ("$october-after", "2026-10-03T16:00:00Z"),
        ],
        &[
            (
                "2026-04-05 01:00..2026-04-05 01:59",
                &["$april-second", "$april-first"],
            ),
            ("2026-04-05 1am", &["$april-second", "$april-first"]),
            ("2026-04-05 2am", &["$april-after"]),
            ("2026-10-04 1am", &["$october-before"]),
            ("2026-10-04 2am", &["$october-message", "$october-start"]),
        ],
    );
}

#[test]
fn searches_iso_timestamps_at_the_written_fractional_precision() {
    assert_local_date_searches(
        "UTC",
        &[
            ("$099", "2020-01-01T00:00:00.099Z"),
            ("$100", "2020-01-01T00:00:00.100Z"),
            ("$119", "2020-01-01T00:00:00.119Z"),
            ("$120", "2020-01-01T00:00:00.120Z"),
            ("$123", "2020-01-01T00:00:00.123Z"),
            ("$129", "2020-01-01T00:00:00.129Z"),
            ("$130", "2020-01-01T00:00:00.130Z"),
            ("$199", "2020-01-01T00:00:00.199Z"),
            ("$200", "2020-01-01T00:00:00.200Z"),
        ],
        &[
            ("2020-01-01T00:00:00.12Z", &["$129", "$123", "$120"]),
            (
                "2020-01-01T01:00:00.1+01:00",
                &["$199", "$130", "$129", "$123", "$120", "$119", "$100"],
            ),
            (
                "2020-01-01T00:00:00.120Z..2020-01-01T00:00:00.12Z",
                &["$129", "$123", "$120"],
            ),
            ("2020-01-01T00:00:00.123Z", &["$123"]),
            (
                "2020-01-01T00:00:00Z",
                &[
                    "$200", "$199", "$130", "$129", "$123", "$120", "$119", "$100", "$099",
                ],
            ),
        ],
    );
}

#[test]
fn searches_iso_intervals_at_millisecond_resolution() {
    assert_local_date_searches(
        "UTC",
        &[
            ("$zero", "1970-01-01T00:00:10.000Z"),
            ("$one", "1970-01-01T00:00:10.001Z"),
            ("$two", "1970-01-01T00:00:10.002Z"),
        ],
        &[
            ("1970-01-01T00:00:10.0009Z", &[]),
            (
                "1970-01-01T00:00:10.0009Z..1970-01-01T00:00:10.001Z",
                &["$one"],
            ),
            ("1970-01-01T00:00:10.0000Z", &["$zero"]),
            ("1970-01-01T01:00:10.0010+01:00", &["$one"]),
            ("1970-01-01T00:00:10.00100000001Z", &[]),
            ("1970-01-01T00:00:10.00100000000Z", &["$one"]),
            ("1970-01-01T00:00:10.0011Z..", &["$two"]),
            ("..1970-01-01T00:00:10.0009Z", &["$zero"]),
        ],
    );
}

#[test]
fn rejects_iso_leap_second_date_bounds() {
    let temp = tempfile::tempdir().unwrap();
    let config = date_search_config(
        temp.path(),
        &[
            ("$zero", "2017-01-01T00:00:00.000Z"),
            ("$half", "2017-01-01T00:00:00.500Z"),
            ("$one", "2017-01-01T00:00:01.000Z"),
        ],
    );
    let mut client = Client::start(matrix_export(&config));
    for date in [
        "2016-12-31T23:59:60Z",
        "2016-12-31T23:59:60.500Z",
        "2017-01-01T00:59:60.5+01:00..",
        "..2016-12-31T23:59:60Z",
    ] {
        let query = format!(r#"date:"{date}""#);
        let output = matrix_export(&config)
            .args(["search", "--query", &query])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1), "CLI {query}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("leap seconds are not supported"),
            "CLI {query}"
        );
        failure(
            client.call("search_messages", json!({"query": query})),
            "invalid_query",
        );
    }
    let query = "date:2017-01-01T00:00:00Z";
    let rows: Vec<Value> =
        serde_json::from_slice(&cli(&config, &["search", "--query", query])).unwrap();
    assert_eq!(rows[0]["event_id"], "$half");
    assert_eq!(rows[1]["event_id"], "$zero");
    assert_eq!(rows.len(), 2);
    assert_eq!(
        ids(&client.search(query, 10, None)),
        [(MAIN, "$half"), (MAIN, "$zero")]
    );
    client.finish();
}

fn date_search_config(directory: &Path, rows: &[(&str, &str)]) -> PathBuf {
    let root = directory.join("archive");
    fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    let config = directory.join("export.toml");
    fs::write(&config, "output = \"archive\"\n").unwrap();
    let events = rows
        .iter()
        .map(|&(id, timestamp)| {
            let millis = chrono::DateTime::parse_from_rfc3339(timestamp)
                .unwrap()
                .timestamp_millis();
            event(MAIN, id, ACCOUNT, millis, "clock change")
        })
        .collect::<Vec<_>>();
    let file = event_records(&root, &events);
    write_fixture(
        &root,
        json!({
            "run_id": uuid::Uuid::new_v4(),
            "account": ACCOUNT, "homeserver": "https://example.test/",
            "rooms": [{
                "room": {"id": MAIN, "name": "Clock change", "membership": "joined",
                         "via": [], "space_children": [], "member_names": {}},
                "records": file, "status": "complete", "events": rows.len(), "undecryptable": 0
            }]
        }),
    );
    cli(&config, &["index", "rebuild"]);
    config
}

fn assert_local_date_searches(timezone: &str, rows: &[(&str, &str)], searches: &[(&str, &[&str])]) {
    let temp = tempfile::tempdir().unwrap();
    let config = date_search_config(temp.path(), rows);
    let local = || {
        let mut cmd = matrix_export(&config);
        cmd.env("TZ", timezone);
        cmd
    };
    let mut client = Client::start(local());
    for &(date, expected) in searches {
        let query = format!(r#"date:"{date}""#);
        let rows: Vec<Value> =
            serde_json::from_slice(&cli_output(local().args(["search", "--query", &query])))
                .unwrap();
        assert_eq!(
            rows.iter()
                .map(|row| row["event_id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            expected,
            "{timezone} CLI date:{date}"
        );
        let page = client.search(&query, 10, None);
        assert_eq!(
            ids(&page).into_iter().map(|(_, id)| id).collect::<Vec<_>>(),
            expected,
            "{timezone} MCP date:{date}"
        );
    }
    client.finish();
}

#[test]
fn serves_search_lookup_and_index_publications_over_stdio() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("archive");
    fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
    let config = temp.path().join("export.toml");
    fs::write(&config, "output = \"archive\"\n").unwrap();
    let mut client = Client::new(&config, None);
    let list = client.request("tools/list", json!({}));
    let tools = list["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 2);
    for tool in tools {
        assert_eq!(tool["inputSchema"]["type"], "object");
        assert_eq!(tool["outputSchema"]["type"], "object");
        assert_eq!(tool["annotations"]["readOnlyHint"], true);
        assert_eq!(tool["annotations"]["openWorldHint"], false);
    }
    failure(
        client.call("search_messages", json!({"query": ""})),
        "index_unavailable",
    );
    publish(&root, false);
    cli(&config, &["index", "rebuild"]);
    let mut other_account = Client::new(&config, Some(BOB));
    failure(
        other_account.call("search_messages", json!({"query": ""})),
        "index_unavailable",
    );
    other_account.finish();

    let query = r#"room:project from:alice "review plan""#;
    let first = client.search(query, 1, None);
    let second = client.search(query, 1, Some(&first["next_cursor"]));
    let mut restarted = Client::new(&config, None);
    assert_eq!(
        restarted.search(query, 1, Some(&first["next_cursor"])),
        second
    );
    restarted.finish();
    let third = client.search(query, 1, Some(&second["next_cursor"]));
    let fourth = client.search(query, 1, Some(&third["next_cursor"]));
    assert_eq!(ids(&first), vec![(OTHER, "$tie")]);
    assert_eq!(ids(&second), vec![(MAIN, "$tie")]);
    assert_eq!(ids(&third), vec![(MAIN, "$reply")]);
    assert_eq!(ids(&fourth), vec![(MAIN, "$root")]);
    assert!(fourth["next_cursor"].is_null());
    assert_eq!(first["messages"][0]["sender_display_name"], Value::Null);
    assert_eq!(third["messages"][0]["thread_root_event_id"], "$root");
    assert_eq!(third["messages"][0]["reply_to_event_id"], "$root");
    assert!(
        third["messages"][0]["permalink"]
            .as_str()
            .unwrap()
            .contains("$reply?via=example.test")
    );
    assert_eq!(fourth["messages"][0]["thread_root_event_id"], "$root");
    assert_eq!(fourth["messages"][0]["sender_display_name"], "Alice Chen");
    assert_eq!(fourth["messages"][0]["room"], "Engineering/Main Project");
    assert_eq!(fourth["messages"][0]["edited"], true);
    assert_eq!(fourth["messages"][0]["snippet"], "review plan edited");

    for (query, room, event) in [
        (
            r#"room:"! Release Planning" "review plan" date:@10"#,
            OTHER,
            "$tie",
        ),
        (
            r#"room:"Release Planning" "review plan" date:@10"#,
            OTHER,
            "$tie",
        ),
        (
            r#"room:!other:example.test "review plan" date:@10"#,
            OTHER,
            "$tie",
        ),
        (
            r#"room:"!other:example.test" "review plan" date:@10"#,
            OTHER,
            "$tie",
        ),
        (
            r#"room:"!alerts" from:@alice:example.test"#,
            SENDERS,
            "$alice",
        ),
        (
            r#"room:"alerts" from:@alice:example.test"#,
            SENDERS,
            "$alice",
        ),
        (
            "room:!senders:example.test from:@alice:example.test",
            SENDERS,
            "$alice",
        ),
    ] {
        let rows: Vec<Value> =
            serde_json::from_slice(&cli(&config, &["search", "--query", query])).unwrap();
        assert_eq!(rows.len(), 1, "{query}");
        assert_eq!(rows[0]["room_id"], room, "{query}");
        assert_eq!(rows[0]["event_id"], event, "{query}");
        assert_eq!(
            ids(&client.search(query, 10, None)),
            [(room, event)],
            "{query}"
        );
    }

    let date_query = r#"room:!main:example.test from:"Alice Chen" date:@10 "review plan""#;
    let found = client.search(date_query, 50, None);
    assert_eq!(
        ids(&found),
        vec![(MAIN, "$tie"), (MAIN, "$reply"), (MAIN, "$root")]
    );
    let emacs = cli(
        &config,
        &["search", "--stream", "--threads", "--query", date_query],
    );
    let rows: Vec<_> = emacs
        .split(|b| *b == b'\n')
        .filter(|line| !line.is_empty())
        .flat_map(|line| serde_json::from_slice::<Vec<Value>>(line).unwrap())
        .collect();
    assert_eq!(rows[0]["event_id"], "$tie");
    assert_eq!(rows[1]["event_id"], "$root");
    assert_eq!(rows[1]["display_name"], "Alice Chen");
    assert_eq!(rows[2]["thread_info"]["position"], 2);
    let context: Value = serde_json::from_slice(&cli(
        &config,
        &["context", "--room", MAIN, "--event", "$reply"],
    ))
    .unwrap();
    assert_eq!(context["older"]["event_id"], "$root");
    assert_eq!(context["newer"]["event_id"], "$tie");
    assert_eq!(context["newer"]["room_id"], MAIN);
    let context: Value = serde_json::from_slice(&cli(
        &config,
        &[
            "context",
            "--room",
            MAIN,
            "--event",
            "$reply",
            "--older-from",
            "$root",
            "--newer-from",
            "$tie",
        ],
    ))
    .unwrap();
    assert!(context["older"].is_null());
    assert_eq!(context["newer"]["event_id"], "$redacted");
    let json = cli(&config, &["search", "--threads", "--query", date_query]);
    assert_eq!(serde_json::from_slice::<Vec<Value>>(&json).unwrap(), rows);
    let mixed_query =
        r#"(review or absent) aNd ROOM:!main:example.test AND FrOm:"Alice Chen" and DaTe:@10"#;
    assert_eq!(ids(&client.search(mixed_query, 50, None)), ids(&found));
    assert_eq!(
        cli(
            &config,
            &["search", "--stream", "--threads", "--query", mixed_query]
        ),
        emacs
    );
    for (expression, expected) in [
        ("review not (reply Or edited)", &["$tie"][..]),
        ("review xOr edited", &["$tie", "$reply"][..]),
        ("review nEaR plan", &["$tie", "$reply", "$root"][..]),
        ("review aDj plan", &["$tie", "$reply", "$root"][..]),
        (r#""review and plan""#, &[][..]),
    ] {
        let query = format!("{expression} ROOM:!main:example.test DaTe:@10");
        assert_eq!(
            ids(&client.search(&query, 50, None)),
            expected
                .iter()
                .map(|event| (MAIN, *event))
                .collect::<Vec<_>>(),
            "{query}"
        );
    }
    for operator in ["or", "NoT", "xOr"] {
        let query = format!("review {operator} fRoM:alice");
        failure(
            client.call("search_messages", json!({"query": query})),
            "invalid_query",
        );
    }
    let indexed_ids: std::collections::BTreeSet<_> = rows
        .iter()
        .map(|row| {
            (
                row["room_id"].as_str().unwrap(),
                row["event_id"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        ids(&found)
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        indexed_ids
    );

    for (filter, expected) in [
        (r#"from:"@alice:example.test""#, &["$alice"][..]),
        ("from:@alice:example.test.org", &["$longer"][..]),
        (r#"FrOm:"@ALICE:example.test""#, &[][..]),
        (r#"from:"@ALICE""#, &["$bob", "$longer", "$alice"][..]),
        (
            r#"from:"@alice:example.test" from:"ALICE CHEN""#,
            &["$alice"][..],
        ),
    ] {
        let query = format!(r#"{filter} "sender identifier""#);
        let page = client.search(&query, 20, None);
        let mcp_ids: Vec<_> = ids(&page).into_iter().map(|(_, event)| event).collect();
        assert_eq!(mcp_ids, expected, "{query}");
        let rows: Vec<Value> =
            serde_json::from_slice(&cli(&config, &["search", "--query", &query])).unwrap();
        let cli_ids: Vec<_> = rows
            .iter()
            .map(|row| row["event_id"].as_str().unwrap())
            .collect();
        assert_eq!(cli_ids, expected, "{query}");
    }

    assert!(ids(&client.search("room:absent", 4, None)).is_empty());
    let valid_missing_room = "alpha AND beta room:absent";
    assert!(ids(&client.search(valid_missing_room, 4, None)).is_empty());
    assert_eq!(
        cli(&config, &["search", "--query", valid_missing_room]),
        b"[]\n"
    );
    for query in [
        "alpha AND (beta OR) room:project",
        "alpha AND (beta OR) room:absent",
        "review and RoOm:project anD",
        "review and RoOm:absent anD",
        "aNd ROOM:project",
        "ROOM:project AND and From:alice",
        "ROOM:project AND ()",
    ] {
        for flags in [&[][..], &["--threads", "--stream"][..]] {
            let output = matrix_export(&config)
                .args(["search", "--query", query])
                .args(flags)
                .output()
                .unwrap();
            assert_eq!(output.status.code(), Some(1), "{query}");
            assert!(output.stdout.is_empty());
            assert!(String::from_utf8_lossy(&output.stderr).contains("invalid search syntax"));
        }
        failure(
            client.call("search_messages", json!({"query": query})),
            "invalid_query",
        );
    }
    assert_eq!(
        ids(&client.search("room:project and from:alice", 20, None)),
        ids(&client.search("room:project from:alice", 20, None)),
    );
    assert_eq!(
        client.get(MAIN, "$reply")["body"],
        "review plan reply\nSecond line"
    );
    let detail: Value = serde_json::from_slice(&cli(
        &config,
        &["message", "--room", MAIN, "--event", "$reply"],
    ))
    .unwrap();
    assert_eq!(detail["body"], "review plan reply\nSecond line");
    let mcp_detail = client.get(MAIN, "$reply");
    assert_eq!(detail["room"], mcp_detail["room"]);
    assert_eq!(detail["from"], mcp_detail["sender_id"]);
    assert_eq!(detail["display_name"], mcp_detail["sender_display_name"]);
    assert_eq!(detail["url"], mcp_detail["permalink"]);
    assert_eq!(detail["in_reply_to"]["body"], "review plan edited");
    assert_eq!(detail["in_reply_to"]["from"], ACCOUNT);
    assert_eq!(detail["in_reply_to"]["display_name"], "Alice Chen");
    assert!(
        detail["in_reply_to"]["url"]
            .as_str()
            .unwrap()
            .ends_with("/$root?via=example.test")
    );
    assert_eq!(client.get(MAIN, "$redacted")["status"], "redacted");
    assert_eq!(client.get(MAIN, "$redacted")["body"], "[Redacted message]");
    assert_eq!(client.get(MAIN, "$locked")["status"], "undecryptable");
    assert_eq!(
        client.get(MAIN, "$locked")["body"],
        "[Encrypted event · no local key]"
    );
    assert_eq!(client.get(MAIN, "$attachment")["has_attachment"], true);
    assert_eq!(client.get(MAIN, "$attachment")["body"], "[Attachment]");
    for (query, expected) in [
        ("attachment:", &["$report", "$attachment"][..]),
        (
            "ATTACHMENT: and roadmap room:project from:bob date:@10",
            &["$report"][..],
        ),
        ("2026FL*", &["$report"][..]),
        ("2026FL", &[][..]),
        (
            "attachment: AND (Roadm* OR absent) 2026fl* room:project",
            &["$report"][..],
        ),
        ("attachment: review", &[][..]),
        ("attachment: room:absent", &[][..]),
        (
            r#"AtTaChMeNt:"QUARTERLY PLAN" AND roadmap room:project"#,
            &["$report"][..],
        ),
        ("attachment:diagram.png", &["$attachment"][..]),
        ("attachment:roadmap", &[][..]),
        ("attachment:plan attachment:.pdf", &["$report"][..]),
    ] {
        let page = client.search(query, 10, None);
        assert_eq!(
            ids(&page)
                .into_iter()
                .map(|(_, event)| event)
                .collect::<Vec<_>>(),
            expected,
            "{query}"
        );
        assert!(
            page["messages"]
                .as_array()
                .unwrap()
                .iter()
                .all(|row| row["has_attachment"] == true)
        );
        for flags in [&[][..], &["--threads", "--stream"][..]] {
            let result = cli_output(
                matrix_export(&config)
                    .args(["search", "--query", query])
                    .args(flags),
            );
            let rows: Vec<Value> = result
                .split(|byte| *byte == b'\n')
                .filter(|line| !line.is_empty())
                .flat_map(|line| serde_json::from_slice::<Vec<Value>>(line).unwrap())
                .collect();
            assert_eq!(
                rows.iter()
                    .map(|row| row["event_id"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                expected,
                "{query} {flags:?}"
            );
        }
    }
    for query in [
        r#"attachment:"missing quote"#,
        "attachment: OR review",
        "review AND attachment: AND",
    ] {
        failure(
            client.call("search_messages", json!({"query": query})),
            "invalid_query",
        );
    }
    let long = client.get(MAIN, "$long");
    assert_eq!(long["body_truncated"], true);
    let body = long["body"].as_str().unwrap();
    assert!(body.len() <= 16 * 1024 && body.contains("💬\"\n"));

    let budget = client.search("budget", 50, None);
    assert!((1..50).contains(&ids(&budget).len()));
    assert!(budget.to_string().len() <= 64 * 1024);
    assert!(budget["next_cursor"].is_string());
    let remainder = client.search("budget", 50, Some(&budget["next_cursor"]));
    assert!(remainder["next_cursor"].is_null());
    let mut budget_ids = ids(&budget);
    budget_ids.extend(ids(&remainder));
    assert_eq!(budget_ids.len(), 50);
    for ((room, event), i) in budget_ids.into_iter().zip((0..50).rev()) {
        assert_eq!(room, MAIN);
        assert_eq!(event, format!("$budget{i}"));
    }

    failure(
        client.call("search_messages", json!({"query": query, "limit": 51})),
        "invalid_arguments",
    );
    failure(
        client.call(
            "search_messages",
            json!({"query": query, "cursor": "?private sentinel?"}),
        ),
        "invalid_cursor",
    );
    failure(
        client.call(
            "search_messages",
            json!({"query": "another search", "cursor": first["next_cursor"]}),
        ),
        "invalid_cursor",
    );
    failure(
        client.call(
            "search_messages",
            json!({"query": "date:\"private sentinel\""}),
        ),
        "invalid_query",
    );
    failure(
        client.call("search_messages", json!({"query": "review AND"})),
        "invalid_query",
    );
    failure(
        client.call(
            "search_messages",
            json!({"query": query, "limit": "private sentinel"}),
        ),
        "invalid_arguments",
    );
    let bad_call = client.send("tools/call", json!({"name": "unknown", "arguments": {}}));
    let response = client.receive();
    assert_eq!(response["id"], bad_call);
    assert_eq!(response["error"]["code"], -32602);
    failure(
        client.call(
            "get_message",
            json!({"room_id": "private sentinel", "event_id": "$root"}),
        ),
        "invalid_arguments",
    );
    failure(
        client.call(
            "get_message",
            json!({"room_id": OTHER, "event_id": "$root"}),
        ),
        "message_not_found",
    );

    for _ in 0..4 {
        let mut requests = std::collections::BTreeMap::new();
        for n in 0..12 {
            let search = n % 3 != 0;
            let params = if search {
                json!({"name": "search_messages", "arguments": {"query": query}})
            } else {
                json!({"name": "get_message", "arguments": {"room_id": MAIN, "event_id": "$root"}})
            };
            requests.insert(client.send("tools/call", params), search);
        }
        while !requests.is_empty() {
            let response = client.receive();
            let search = requests.remove(&response["id"].as_u64().unwrap()).unwrap();
            let result = success(response["result"].clone());
            if search {
                assert_eq!(
                    ids(&result),
                    vec![
                        (OTHER, "$tie"),
                        (MAIN, "$tie"),
                        (MAIN, "$reply"),
                        (MAIN, "$root")
                    ]
                );
            } else {
                assert_eq!(result["message"]["body"], "review plan edited");
            }
        }
    }

    publish(&root, true);
    failure(
        client.call("search_messages", json!({"query": query})),
        "index_unavailable",
    );
    cli(&config, &["index", "rebuild"]);
    failure(
        client.call(
            "search_messages",
            json!({"query": query, "cursor": first["next_cursor"]}),
        ),
        "stale_cursor",
    );
    assert_eq!(ids(&client.search(query, 1, None)), vec![(MAIN, "$new")]);
    client.finish();
}
