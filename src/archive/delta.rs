use matrix_sdk::ruma::events::room::MediaSource;

use super::*;

pub(super) const CURRENT: &str = "current";

const SCHEMA: &str = "
CREATE TABLE checkpoint (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    revision TEXT,
    previous TEXT,
    legacy_previous INTEGER NOT NULL DEFAULT 0
);
INSERT INTO checkpoint (singleton) VALUES (1);
CREATE TABLE prepared (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    run_id TEXT NOT NULL,
    base TEXT,
    manifest BLOB NOT NULL
);
PRAGMA user_version = 4;
";

const VIEWS: &str = "
CREATE TEMP VIEW inherited_rooms AS
SELECT r.run_id, r.room_id FROM rooms r JOIN runs p ON p.id = r.run_id
WHERE p.published = 0 AND (p.full_scan = 0 OR r.error IS NOT NULL)
    AND json_extract(r.info, '$.membership') IN ('joined','left');

CREATE TEMP VIEW pending_room_events AS
SELECT r.run_id, e.room_id, e.event_id, e.timestamp, e.rank, e.record, 1 AS inherited
FROM inherited_rooms r JOIN events e ON e.run_id = 'current' AND e.room_id = r.room_id
WHERE NOT EXISTS (
    SELECT 1 FROM events p WHERE p.run_id = r.run_id AND p.room_id = r.room_id
        AND p.event_id = e.event_id AND p.rank >= e.rank
)
UNION ALL
SELECT p.run_id, p.room_id, p.event_id, p.timestamp, p.rank, p.record, r.run_id IS NOT NULL
FROM events p JOIN rooms candidate ON candidate.run_id = p.run_id AND candidate.room_id = p.room_id
LEFT JOIN inherited_rooms r ON r.run_id = p.run_id AND r.room_id = p.room_id
WHERE p.run_id <> 'current' AND json_extract(candidate.info, '$.membership') IN ('joined','left')
    AND (r.run_id IS NULL OR NOT EXISTS (
    SELECT 1 FROM events e WHERE e.run_id = 'current' AND e.room_id = p.room_id
        AND e.event_id = p.event_id AND e.rank > p.rank
));

CREATE TEMP VIEW effective_events AS
SELECT run_id, room_id, event_id, timestamp,
    CASE WHEN redacted THEN 2 ELSE rank END AS rank,
    CASE WHEN redacted THEN json_set(record, '$.status', 'redacted', '$.raw.content', json('{}'))
        ELSE record END AS record
FROM (
    SELECT e.*, e.rank < 2 AND EXISTS (
        SELECT 1 FROM redactions t WHERE t.room_id = e.room_id AND t.target = e.event_id
            AND (t.run_id = e.run_id OR (e.inherited AND t.run_id = 'current'))
    ) AS redacted
    FROM pending_room_events e
);

CREATE TEMP VIEW effective_media AS
SELECT p.run_id, p.room_id, p.event_id, p.record FROM media p WHERE p.run_id <> 'current'
UNION ALL
SELECT r.run_id, m.room_id, m.event_id, m.record
FROM inherited_rooms r JOIN media m ON m.run_id = 'current' AND m.room_id = r.room_id
WHERE json_extract(m.record, '$.path') IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM media p WHERE p.run_id = r.run_id AND p.room_id = m.room_id AND p.event_id = m.event_id
);
";

pub(super) fn install_schema(db: &Connection) -> Result<()> {
    db.execute_batch(SCHEMA)?;
    Ok(())
}

pub(super) fn open_views(db: &Connection) -> Result<()> {
    ensure!(
        EventStatus::Redacted as i32 == 2,
        "unexpected redacted event rank"
    );
    db.execute_batch(VIEWS)?;
    Ok(())
}

pub(super) struct Checkpoint {
    pub revision: Option<String>,
    pub previous: Option<String>,
    pub legacy_previous: bool,
}

pub(super) fn checkpoint(db: &Connection) -> Result<Checkpoint> {
    Ok(db.query_row(
        "SELECT revision, previous, legacy_previous FROM checkpoint WHERE singleton = 1",
        [],
        |row| {
            Ok(Checkpoint {
                revision: row.get(0)?,
                previous: row.get(1)?,
                legacy_previous: row.get(2)?,
            })
        },
    )?)
}

struct Prepared {
    run_id: String,
    base: Option<String>,
    bytes: Vec<u8>,
}

impl Prepared {
    fn load(db: &Connection) -> Result<Option<Self>> {
        Ok(db
            .query_row(
                "SELECT run_id, base, manifest FROM prepared WHERE singleton = 1",
                [],
                |row| {
                    Ok(Self {
                        run_id: row.get(0)?,
                        base: row.get(1)?,
                        bytes: row.get(2)?,
                    })
                },
            )
            .optional()?)
    }

    fn manifest(&self) -> Result<PublishedArchive> {
        let manifest: PublishedArchive = serde_json::from_slice(&self.bytes)?;
        ensure!(
            manifest.run_id.to_string() == self.run_id,
            "prepared archive manifest has the wrong revision"
        );
        Ok(manifest)
    }
}

fn historical_path(revision: &str) -> Result<PathBuf> {
    let id = uuid::Uuid::parse_str(revision).context("invalid snapshot revision")?;
    Ok(Path::new("snapshots").join(format!("{id}.json")))
}

fn retained_snapshot(
    live: &mut maintenance::LiveFiles,
    root: &Path,
    revision: &str,
    account: &str,
    homeserver: &str,
) -> Result<()> {
    let relative = historical_path(revision)?;
    live.add(root, &relative)?;
    let manifest = PublishedArchive::load_path(root, &relative, Some(account))?
        .context("missing retained snapshot")?;
    ensure!(
        manifest.run_id.to_string() == revision && manifest.homeserver == homeserver,
        "retained snapshot belongs to a different archive or revision"
    );
    live.manifest(root, &manifest, false)
}

pub(super) fn live_files(
    db: &Connection,
    root: &Path,
    active: &PublishedArchive,
) -> Result<maintenance::LiveFiles> {
    let state = checkpoint(db)?;
    let mut live = maintenance::LiveFiles::default();
    live.manifest(root, active, false)?;
    if let Some(previous) = state.previous {
        if state.legacy_previous {
            live.legacy_directory(root, &previous)?;
        } else {
            retained_snapshot(
                &mut live,
                root,
                &previous,
                &active.account,
                &active.homeserver,
            )?;
        }
    }
    if let Some(prepared) = Prepared::load(db)? {
        let target = prepared.manifest()?;
        ensure!(
            target.account == active.account && target.homeserver == active.homeserver,
            "prepared snapshot belongs to a different archive"
        );
        live.manifest(root, &target, false)?;
        if let Some(base) = prepared.base {
            retained_snapshot(&mut live, root, &base, &active.account, &active.homeserver)?;
        }
    }
    let mut media =
        db.prepare("SELECT record FROM media WHERE json_extract(record, '$.path') IS NOT NULL")?;
    for record in media.query_map([], |row| row.get::<_, String>(0))? {
        if let Some(path) = serde_json::from_str::<Attachment>(&record?)?.path {
            live.add_attachment(root, Path::new(&path), false)?;
        }
    }
    Ok(live)
}

pub(super) fn store(
    tx: &rusqlite::Transaction<'_>,
    run: &Run,
    room: &str,
    events: &[Event],
) -> Result<()> {
    for event in events {
        let key = params![&run.id, room, event.event_id.as_str()];
        store_event(tx, &run.id, room, event, true)?;
        if !run.full_scan {
            tx.execute(
                "DELETE FROM events AS p WHERE p.run_id = ?1 AND p.room_id = ?2 AND p.event_id = ?3
                 AND EXISTS (SELECT 1 FROM events e WHERE e.run_id = 'current' AND e.room_id = p.room_id
                     AND e.event_id = p.event_id AND (e.rank > p.rank OR (e.rank = p.rank AND e.record = p.record)))",
                key,
            )?;
        }
    }
    Ok(())
}

pub(super) fn room_changed(db: &Connection, run: &Run, room: &OwnedRoomId) -> Result<bool> {
    if run.full_scan {
        return Ok(true);
    }
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM events WHERE run_id = ?1 AND room_id = ?2)
          OR EXISTS(SELECT 1 FROM redactions t JOIN events e
                     ON e.run_id = 'current' AND e.room_id = t.room_id AND e.event_id = t.target
                     WHERE t.run_id = ?1 AND t.room_id = ?2 AND e.rank < 2)",
        params![run.id, room.as_str()],
        |row| row.get(0),
    )?)
}

pub(super) fn media_may_change(db: &Connection, run: &Run, previous: &Manifest) -> Result<bool> {
    if !previous.include_media || run.full_scan {
        return Ok(true);
    }
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM media WHERE run_id = ?1)
           OR EXISTS(SELECT 1 FROM media m WHERE m.run_id = 'current' AND (
                  NOT EXISTS(SELECT 1 FROM inherited_rooms i WHERE i.run_id = ?1 AND i.room_id = m.room_id)
                  OR EXISTS(SELECT 1 FROM redactions t WHERE t.run_id = ?1 AND t.room_id = m.room_id AND t.target = m.event_id)
                  OR EXISTS(SELECT 1 FROM events p WHERE p.run_id = ?1 AND p.room_id = m.room_id AND p.event_id = m.event_id)))",
        [&run.id], |row| row.get(0))?)
}

fn media_source(event: &Event) -> Option<serde_json::Value> {
    let source: MediaSource = serde_json::from_value(event.raw["content"].clone()).ok()?;
    serde_json::to_value(source).ok()
}

struct HashWriter<W> {
    digest: Sha256,
    writer: W,
}

impl<W: Write> Write for HashWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let written = self.writer.write(bytes)?;
        self.digest.update(&bytes[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.writer.flush()
    }
}

fn file_hash(path: &Path) -> Result<String> {
    let mut digest = Sha256::new();
    std::io::copy(&mut File::open(path)?, &mut digest)?;
    Ok(format!("{:x}", digest.finalize()))
}

fn durable_dir(root: &Path, relative: &Path) -> Result<()> {
    let mut path = root.to_owned();
    for component in relative {
        path.push(component);
        let existed = path.try_exists()?;
        private_dir(&path)?;
        if !existed {
            File::open(path.parent().context("missing directory parent")?)?.sync_all()?;
        }
    }
    Ok(())
}

pub(super) fn object(
    root: &Path,
    kind: &str,
    previous: Option<&str>,
    write: impl FnOnce(&mut dyn Write) -> Result<()>,
) -> Result<String> {
    let directory = Path::new("objects").join(kind);
    durable_dir(root, &directory)?;
    let mut temp = tempfile::Builder::new()
        .prefix(maintenance::TEMP_PREFIX)
        .rand_bytes(12)
        .tempfile_in(root.join(&directory))?;
    let digest = {
        let mut output = HashWriter {
            digest: Sha256::new(),
            writer: BufWriter::new(temp.as_file_mut()),
        };
        write(&mut output)?;
        output.flush()?;
        format!("{:x}", output.digest.finalize())
    };
    if let Some(previous) = previous {
        maintenance::regular_path(root, Path::new(previous))?;
        if file_hash(&root.join(previous))? == digest {
            return Ok(previous.to_owned());
        }
    }
    let relative = directory.join(&digest);
    let path = root.join(&relative);
    if path.try_exists()? {
        maintenance::regular_path(root, &relative)?;
        ensure!(
            file_hash(&path)? == digest,
            "archive object digest mismatch"
        );
    } else {
        temp.as_file().sync_all()?;
        temp.persist_noclobber(path)?;
        File::open(root.join(directory))?.sync_all()?;
    }
    Ok(relative.to_str().context("invalid object path")?.to_owned())
}

impl Archive {
    pub(crate) fn retain_rescanned_media(&mut self, run: &Run) -> Result<()> {
        if !self.managed || !run.full_scan || self.published_run_id.is_none() {
            return Ok(());
        }
        let tx = self.db.transaction()?;
        let mut retained = Vec::new();
        {
            let mut select = tx.prepare(
                "SELECT m.record, old.record, e.record
                 FROM media m JOIN events old USING (run_id, room_id, event_id)
                 JOIN effective_events e ON e.run_id = ?1 AND e.room_id = m.room_id AND e.event_id = m.event_id
                 WHERE m.run_id = 'current' AND old.rank = 1 AND e.rank = 1
                   AND json_type(m.record, '$.path') = 'text'
                   AND json_extract(m.record, '$.error') IS NULL
                   AND NOT EXISTS (
                       SELECT 1 FROM inherited_rooms i WHERE i.run_id = e.run_id AND i.room_id = e.room_id
                   )
                   AND NOT EXISTS (
                       SELECT 1 FROM media p WHERE p.run_id = e.run_id AND p.room_id = e.room_id AND p.event_id = e.event_id
                   )",
            )?;
            let mut rows = select.query([&run.id])?;
            while let Some(row) = rows.next()? {
                let saved: Attachment = serde_json::from_str(row.get_ref(0)?.as_str()?)?;
                let old: Event = serde_json::from_str(row.get_ref(1)?.as_str()?)?;
                let event: Event = serde_json::from_str(row.get_ref(2)?.as_str()?)?;
                let Some(mut attachment) = Attachment::from_event(&event) else {
                    continue;
                };
                let Some(source) = media_source(&event) else {
                    continue;
                };
                let Some(path) = saved.path else { continue };
                if saved.source == attachment.source
                    && media_source(&old).as_ref() == Some(&source)
                    && maintenance::attachment_exists(&self.root, Path::new(&path))?
                {
                    attachment.path = Some(path);
                    retained.push(attachment);
                }
            }
        }
        for attachment in retained {
            tx.execute(
                "INSERT INTO media VALUES (?1, ?2, ?3, ?4)",
                params![
                    run.id,
                    attachment.room_id.as_str(),
                    attachment.event_id,
                    serde_json::to_string(&attachment)?
                ],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub(super) fn finish_prepared(&mut self, active: Option<&str>) -> Result<()> {
        let state = checkpoint(&self.db)?;
        if let Some(prepared) = Prepared::load(&self.db)? {
            ensure!(
                prepared.base == state.revision,
                "prepared publication has an unexpected staging baseline"
            );
            let manifest = prepared.manifest()?;
            ensure!(
                manifest.account == self.account && manifest.homeserver == self.homeserver,
                "prepared publication belongs to a different archive"
            );
            let mut live = maintenance::LiveFiles::default();
            live.manifest(&self.root, &manifest, false)?;
            if let Some(base) = &prepared.base {
                retained_snapshot(&mut live, &self.root, base, &self.account, &self.homeserver)?;
            }
            let pending = self.db.query_row(
                "SELECT EXISTS(SELECT 1 FROM runs WHERE id = ?1 AND published = 0)",
                [&prepared.run_id],
                |row| row.get::<_, bool>(0),
            )?;
            ensure!(
                pending,
                "prepared publication is missing its staged changes"
            );
            let target = Some(prepared.run_id.as_str());
            if active == target {
                ensure!(
                    fs::read(self.root.join("manifest.json"))? == prepared.bytes,
                    "active manifest differs from the prepared publication"
                );
            } else {
                ensure!(
                    active == prepared.base.as_deref(),
                    "active manifest differs from the prepared baseline"
                );
                atomic_write(&self.root.join("manifest.json"), |file| {
                    Ok(file.write_all(&prepared.bytes)?)
                })?;
            }
            self.apply_delta(&prepared.run_id, target, prepared.base.as_deref())?;
            self.published_run_id = Some(prepared.run_id);
        } else {
            ensure!(
                active == state.revision.as_deref(),
                "{MISSING_INCREMENTAL_BASE}"
            );
        }
        Ok(())
    }

    pub(super) fn publish_delta(
        &mut self,
        run: &Run,
        manifest: Manifest,
        previous: Option<Manifest>,
    ) -> Result<Manifest> {
        ensure!(manifest.run_id == run.id, "invalid candidate revision");
        if let Some(previous) = previous {
            if manifest.same_export(&previous) {
                self.apply_delta(&run.id, None, None)?;
                return Ok(previous);
            }
            let relative = historical_path(&previous.run_id)?;
            durable_dir(&self.root, Path::new("snapshots"))?;
            let bytes = fs::read(self.root.join("manifest.json"))?;
            let path = self.root.join(relative);
            if path.try_exists()? {
                ensure!(
                    fs::read(&path)? == bytes,
                    "retained snapshot differs from active manifest"
                );
            } else {
                atomic_write(&path, |file| Ok(file.write_all(&bytes)?))?;
            }
        }
        let mut bytes = serde_json::to_vec_pretty(&manifest)?;
        bytes.push(b'\n');
        let base = self.published_run_id.clone();
        self.db.execute(
            "INSERT INTO prepared (singleton, run_id, base, manifest) VALUES (1, ?1, ?2, ?3)",
            params![run.id, base, bytes],
        )?;
        self.finish_prepared(base.as_deref())?;
        Ok(manifest)
    }

    fn apply_delta(
        &mut self,
        run: &str,
        revision: Option<&str>,
        previous: Option<&str>,
    ) -> Result<()> {
        let tx = self.db.transaction()?;
        tx.execute_batch(
            "CREATE TEMP TABLE commit_events (
            room_id TEXT NOT NULL, event_id TEXT NOT NULL, timestamp INTEGER NOT NULL,
            rank INTEGER NOT NULL, record TEXT NOT NULL, PRIMARY KEY (room_id, event_id)
        ) WITHOUT ROWID;
        CREATE TEMP TABLE removed_rooms (room_id TEXT PRIMARY KEY) WITHOUT ROWID;",
        )?;
        tx.execute(
            "INSERT INTO removed_rooms
            SELECT room_id FROM rooms r WHERE r.run_id = 'current' AND NOT EXISTS (
                SELECT 1 FROM inherited_rooms i WHERE i.run_id = ?1 AND i.room_id = r.room_id
            )",
            [run],
        )?;
        tx.execute(
            "WITH changed_ids AS (
                SELECT room_id, event_id FROM events WHERE run_id = ?1
                UNION
                SELECT room_id, target FROM redactions WHERE run_id = ?1
            )
            INSERT INTO commit_events SELECT e.room_id, e.event_id, e.timestamp, e.rank, e.record
            FROM changed_ids c CROSS JOIN effective_events e
            WHERE e.run_id = ?1 AND e.room_id = c.room_id AND e.event_id = c.event_id",
            [run],
        )?;
        for table in ["events", "redactions", "media"] {
            tx.execute(
                &format!(
                    "DELETE FROM {table} WHERE run_id = 'current'
                AND room_id IN (SELECT room_id FROM removed_rooms)"
                ),
                [],
            )?;
        }
        tx.execute("INSERT INTO events
            SELECT 'current', room_id, event_id, timestamp, rank, record FROM commit_events WHERE 1
            ON CONFLICT DO UPDATE SET timestamp = excluded.timestamp, rank = excluded.rank, record = excluded.record
            WHERE events.rank <> excluded.rank OR events.record <> excluded.record", [])?;
        tx.execute(
            "INSERT OR IGNORE INTO redactions
            SELECT 'current', t.room_id, t.target FROM redactions t
            JOIN rooms r USING (run_id, room_id)
            WHERE t.run_id = ?1 AND json_extract(r.info, '$.membership') IN ('joined','left')",
            [run],
        )?;
        tx.execute(
            "INSERT OR REPLACE INTO media SELECT 'current', p.room_id, p.event_id, p.record
            FROM media p JOIN events e ON e.run_id = 'current' AND e.room_id = p.room_id
                AND e.event_id = p.event_id AND e.rank = 1
            WHERE p.run_id = ?1",
            [run],
        )?;
        tx.execute(
            "DELETE FROM media WHERE run_id = 'current' AND (room_id, event_id) IN (
            SELECT room_id, event_id FROM commit_events WHERE rank <> 1
        )",
            [],
        )?;
        tx.execute("DELETE FROM rooms WHERE run_id = 'current'", [])?;
        tx.execute("UPDATE rooms SET run_id = 'current', cursor = NULL, sync_events = '[]' WHERE run_id = ?1", [run])?;
        for table in ["events", "redactions", "media", "seen_cursors"] {
            tx.execute(&format!("DELETE FROM {table} WHERE run_id = ?1"), [run])?;
        }
        tx.execute(
            "INSERT OR REPLACE INTO runs SELECT 'current', account, homeserver, include_media,
            started, 1, NULL, 0, sync_token FROM runs WHERE id = ?1",
            [run],
        )?;
        tx.execute("DELETE FROM runs WHERE id = ?1", [run])?;
        if let Some(revision) = revision {
            tx.execute(
                "UPDATE checkpoint SET revision = ?1, previous = ?2, legacy_previous = 0",
                params![revision, previous],
            )?;
            tx.execute("DELETE FROM prepared", [])?;
        }
        tx.execute_batch("DROP TABLE commit_events; DROP TABLE removed_rooms;")?;
        tx.commit()?;
        Ok(())
    }
}
