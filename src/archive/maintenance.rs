use std::io::Read;

use fs2::available_space;
use rusqlite::OpenFlags;

use super::*;

pub(super) const TEMP_PREFIX: &str = ".matrix-export-tmp-";

const TABLES: &[(&str, &[&str])] = &[
    (
        "runs",
        &[
            "id",
            "account",
            "homeserver",
            "include_media",
            "started",
            "published",
            "base_run_id",
            "full_scan",
            "sync_token",
        ],
    ),
    (
        "rooms",
        &[
            "run_id",
            "room_id",
            "info",
            "cursor",
            "done",
            "restarted",
            "error",
            "check_history",
            "sync_events",
        ],
    ),
    ("seen_cursors", &["run_id", "room_id", "token"]),
    (
        "events",
        &[
            "run_id",
            "room_id",
            "event_id",
            "timestamp",
            "rank",
            "record",
        ],
    ),
    ("redactions", &["run_id", "room_id", "target"]),
    ("media", &["run_id", "room_id", "event_id", "record"]),
];

fn uuid_name(name: &str) -> bool {
    uuid::Uuid::parse_str(name).is_ok_and(|id| id.to_string() == name)
}

fn digest_name(name: &str) -> bool {
    name.len() == 64
        && name
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

fn object_temp(name: &str) -> bool {
    name.strip_prefix(TEMP_PREFIX).is_some_and(|suffix| {
        suffix.len() == 12 && suffix.bytes().all(|c| c.is_ascii_alphanumeric())
    })
}

fn managed_path(path: &Path) -> bool {
    let parts = path
        .iter()
        .map(|part| part.to_str().unwrap_or(""))
        .collect::<Vec<_>>();
    match parts.as_slice() {
        ["runs", id, "rooms", file] => {
            uuid_name(id) && file.strip_suffix(".jsonl").is_some_and(digest_name)
        }
        ["runs", id, "media", file] => uuid_name(id) && digest_name(file),
        ["runs", id, "media.jsonl"] => uuid_name(id),
        ["objects", "rooms" | "media" | "media-index", file] => {
            digest_name(file) || object_temp(file)
        }
        [".export", file] => {
            object_temp(file)
                || ["-journal", "-wal", "-shm"]
                    .iter()
                    .any(|suffix| file.strip_suffix(suffix).is_some_and(object_temp))
        }
        ["snapshots", file] => file.strip_suffix(".json").is_some_and(uuid_name),
        _ => false,
    }
}

pub(super) fn regular_path(root: &Path, relative: &Path) -> Result<fs::Metadata> {
    ensure!(
        relative
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
            && !relative.as_os_str().is_empty(),
        "invalid archive path {}",
        relative.display()
    );
    let mut path = root.to_owned();
    let mut parts = relative.iter().peekable();
    while let Some(part) = parts.next() {
        path.push(part);
        let stat =
            fs::symlink_metadata(&path).with_context(|| format!("checking {}", path.display()))?;
        if parts.peek().is_none() {
            ensure!(
                stat.is_file(),
                "expected a regular file at {}",
                path.display()
            );
            return Ok(stat);
        }
        ensure!(stat.is_dir(), "expected a directory at {}", path.display());
    }
    unreachable!()
}

fn attachment_present(root: &Path, relative: &Path) -> Result<bool> {
    match regular_path(root, relative) {
        Ok(_) => Ok(true),
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
        {
            Ok(false)
        }
        Err(error) => Err(error),
    }
}

pub(super) fn attachment_valid(root: &Path, relative: &Path) -> Result<bool> {
    let digest = attachment_digest(relative)
        .with_context(|| format!("invalid attachment digest in {}", relative.display()))?;
    if !attachment_present(root, relative)? {
        return Ok(false);
    }
    let path = root.join(relative);
    Ok(
        file_hash(&path).with_context(|| format!("hashing attachment {}", path.display()))?
            == digest,
    )
}

fn attachment_digest(relative: &Path) -> Option<&str> {
    relative
        .file_name()?
        .to_str()
        .filter(|name| digest_name(name))
}

fn media_records(file: File) -> impl Iterator<Item = Result<Attachment>> {
    BufReader::new(file)
        .lines()
        .map(|line| Ok(serde_json::from_str(&line?)?))
}

fn cached_bytes(root: &Path, wanted: &Attachment, record: Attachment) -> Option<Vec<u8>> {
    if record.room_id != wanted.room_id
        || record.event_id != wanted.event_id
        || record.source != wanted.source
        || record.error.is_some()
    {
        return None;
    }
    let path = Path::new(record.path.as_deref()?);
    let digest = attachment_digest(path)?;
    let metadata = regular_path(root, path).ok()?;
    if metadata.len() > MAX_MEDIA_BYTES as u64 {
        return None;
    }
    let mut bytes = Vec::new();
    File::open(root.join(path))
        .ok()?
        .take(MAX_MEDIA_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    (bytes.len() <= MAX_MEDIA_BYTES && hash(&bytes) == digest).then_some(bytes)
}

fn cached_from_index(root: &Path, path: &Path, wanted: &Attachment) -> Option<Vec<u8>> {
    regular_path(root, path).ok()?;
    let file = File::open(root.join(path)).ok()?;
    media_records(file)
        .filter_map(Result::ok)
        .find_map(|record| cached_bytes(root, wanted, record))
}

pub(super) fn retained_attachment(
    root: &Path,
    snapshot: &PublishedArchive,
    wanted: &Attachment,
) -> Option<Vec<u8>> {
    if wanted.source.is_empty() {
        return None;
    }
    if let Some(bytes) = snapshot
        .media_index
        .as_deref()
        .and_then(|path| cached_from_index(root, path, wanted))
    {
        return Some(bytes);
    }
    regular_path(root, Path::new(STAGING_DB)).ok()?;
    let db = readonly(&root.join(STAGING_DB)).ok()?;
    cached_from_staging(&db, root, snapshot, wanted)
        .ok()
        .flatten()
}

fn cached_from_staging(
    db: &Connection,
    root: &Path,
    snapshot: &PublishedArchive,
    wanted: &Attachment,
) -> Result<Option<Vec<u8>>> {
    let mut statement = db.prepare(
        "SELECT m.record FROM runs r CROSS JOIN media m
         WHERE r.account = ?1 AND r.homeserver = ?2 AND r.published = 1
             AND m.run_id = r.id AND m.room_id = ?3 AND m.event_id = ?4
         ORDER BY r.started DESC",
    )?;
    let records = statement.query_map(
        params![
            snapshot.account,
            snapshot.homeserver,
            wanted.room_id.as_str(),
            wanted.event_id
        ],
        |row| row.get::<_, String>(0),
    )?;
    for record in records.filter_map(Result::ok) {
        if let Ok(record) = serde_json::from_str(&record)
            && let Some(bytes) = cached_bytes(root, wanted, record)
        {
            return Ok(Some(bytes));
        }
    }
    let version: i64 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version != 4 {
        return Ok(None);
    }
    let state = super::delta::checkpoint(db)?;
    let revision = snapshot.run_id.to_string();
    let Some(previous) = state.previous.filter(|previous| uuid_name(previous)) else {
        return Ok(None);
    };
    if state.revision.as_deref() != Some(&revision) {
        return Ok(None);
    }
    if state.legacy_previous {
        let path = Path::new("runs").join(previous).join("media.jsonl");
        return Ok(cached_from_index(root, &path, wanted));
    }
    let path = super::delta::historical_path(&previous)?;
    regular_path(root, &path)?;
    let manifest = PublishedArchive::load_path(root, &path, Some(&snapshot.account))?;
    Ok(manifest
        .filter(|old| old.homeserver == snapshot.homeserver && old.run_id.to_string() == previous)
        .and_then(|old| old.media_index)
        .and_then(|path| cached_from_index(root, &path, wanted)))
}

#[derive(Default)]
pub(super) struct LiveFiles {
    paths: BTreeSet<PathBuf>,
    attachments: BTreeSet<PathBuf>,
}

impl LiveFiles {
    pub(super) fn add(&mut self, root: &Path, relative: &Path) -> Result<()> {
        regular_path(root, relative)?;
        self.paths.insert(relative.to_owned());
        Ok(())
    }

    pub(super) fn add_attachment(
        &mut self,
        root: &Path,
        relative: &Path,
        required: bool,
    ) -> Result<()> {
        if attachment_present(root, relative)? {
            self.paths.insert(relative.to_owned());
            self.attachments.insert(relative.to_owned());
        } else {
            ensure!(!required, "missing attachment {}", relative.display());
        }
        Ok(())
    }

    fn verify_attachments(&self, root: &Path) -> Result<()> {
        for path in &self.attachments {
            ensure!(
                attachment_valid(root, path)?,
                "attachment digest mismatch at {}",
                path.display()
            );
        }
        Ok(())
    }

    fn media_index(
        &mut self,
        root: &Path,
        relative: &Path,
        require_attachments: bool,
    ) -> Result<()> {
        self.add(root, relative)?;
        for record in media_records(File::open(root.join(relative))?) {
            if let Some(path) = record?.path {
                self.add_attachment(root, Path::new(&path), require_attachments)?;
            }
        }
        Ok(())
    }

    pub(super) fn manifest(
        &mut self,
        root: &Path,
        manifest: &PublishedArchive,
        require_attachments: bool,
    ) -> Result<()> {
        for room in &manifest.rooms {
            if let Some(path) = &room.path {
                self.add(root, path)?;
            }
        }
        if let Some(path) = &manifest.media_index {
            self.media_index(root, path, require_attachments)?;
        }
        Ok(())
    }

    pub(super) fn legacy_directory(&mut self, root: &Path, run: &str) -> Result<()> {
        ensure!(uuid_name(run), "invalid staging run ID");
        let dir = Path::new("runs").join(run);
        let mut files = Vec::new();
        let mut dirs = Vec::new();
        discover(root, &dir, &mut files, &mut dirs)?;
        for (path, _) in files {
            if path.ends_with("media.jsonl") {
                self.media_index(root, &path, true)?;
            } else {
                self.add(root, &path)?;
            }
        }
        Ok(())
    }

    fn obsolete(&self, root: &Path) -> Result<(ArchiveFiles, Vec<PathBuf>)> {
        let mut files = Vec::new();
        let mut dirs = Vec::new();
        for base in ["runs", "objects", "snapshots", ".export"] {
            discover(root, Path::new(base), &mut files, &mut dirs)?;
        }
        files.retain(|(path, _)| !self.paths.contains(path));
        Ok((files, dirs))
    }

    pub(super) fn collect(&self, root: &Path) -> Result<()> {
        let (files, dirs) = self.obsolete(root)?;
        let mut touched = BTreeSet::new();
        for (path, _) in files {
            fs::remove_file(root.join(&path))?;
            if let Some(parent) = path.parent() {
                touched.insert(parent.to_owned());
            }
        }
        for dir in dirs {
            match fs::remove_dir(root.join(&dir)) {
                Ok(()) => {
                    touched.remove(&dir);
                    touched.insert(dir.parent().unwrap_or(Path::new("")).to_owned());
                }
                Err(error) if error.kind() == std::io::ErrorKind::DirectoryNotEmpty => {}
                Err(error) => return Err(error.into()),
            }
        }
        for dir in touched {
            File::open(root.join(dir))?.sync_all()?;
        }
        Ok(())
    }
}

type ArchiveFiles = Vec<(PathBuf, u64)>;

fn discover(
    root: &Path,
    relative: &Path,
    files: &mut ArchiveFiles,
    dirs: &mut Vec<PathBuf>,
) -> Result<()> {
    let stat = match fs::symlink_metadata(root.join(relative)) {
        Ok(stat) => stat,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if !stat.is_dir() {
        return Ok(());
    }
    for entry in fs::read_dir(root.join(relative))? {
        let entry = entry?;
        let path = relative.join(entry.file_name());
        let kind = entry.file_type()?;
        if kind.is_file() && managed_path(&path) {
            files.push((path, entry.metadata()?.len()));
        } else if kind.is_dir() {
            let parts = path
                .iter()
                .map(|part| part.to_str().unwrap_or(""))
                .collect::<Vec<_>>();
            let recognized = match parts.as_slice() {
                ["runs", id] | ["runs", id, "rooms" | "media"] => uuid_name(id),
                ["objects", "rooms" | "media" | "media-index"] => true,
                _ => false,
            };
            if recognized {
                discover(root, &path, files, dirs)?;
                dirs.push(path);
            }
        }
    }
    Ok(())
}

struct LegacyRetention {
    active: String,
    previous: Option<String>,
    pending: Vec<(String, Option<String>)>,
    runs: BTreeSet<String>,
    live: LiveFiles,
}

impl LegacyRetention {
    fn inspect(
        db: &Connection,
        root: &Path,
        snapshot: &PublishedArchive,
        version: i64,
    ) -> Result<Self> {
        let active = snapshot.run_id.to_string();
        let has_base = version >= 2;
        let mut list = db.prepare(if has_base {
            "SELECT id, account, homeserver, published, base_run_id FROM runs ORDER BY started DESC, rowid DESC"
        } else {
            "SELECT id, account, homeserver, published, NULL FROM runs ORDER BY started DESC, rowid DESC"
        })?;
        let runs = list
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, bool>(3)?,
                    r.get::<_, Option<String>>(4)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        ensure!(
            runs.iter().all(|(id, account, server, _, _)| {
                uuid_name(id) && account == &snapshot.account && server == &snapshot.homeserver
            }),
            "invalid or mismatched staging run"
        );
        let position = runs
            .iter()
            .position(|(id, ..)| id == &active)
            .context(MISSING_INCREMENTAL_BASE)?;
        let previous = if let Some(id) = &runs[position].4 {
            runs.iter()
                .any(|(run, _, _, published, _)| run == id && *published)
                .then(|| id.clone())
        } else {
            runs[position + 1..]
                .iter()
                .find(|(_, _, _, published, _)| *published)
                .map(|(id, ..)| id.clone())
        };
        let pending = runs
            .iter()
            .filter(|(id, _, _, published, _)| id != &active && !published)
            .map(|(id, _, _, _, base)| (id.clone(), base.clone()))
            .collect::<Vec<_>>();
        let mut keep = BTreeSet::from([active.clone()]);
        keep.extend(previous.iter().cloned());
        for (id, base) in &pending {
            keep.insert(id.clone());
            if let Some(base) = base {
                ensure!(
                    runs.iter().any(|(id, ..)| id == base),
                    "pending run requires a missing baseline"
                );
                keep.insert(base.clone());
            }
        }
        let mut live = LiveFiles::default();
        live.manifest(root, snapshot, true)?;
        for id in &keep {
            if id != &active {
                live.legacy_directory(root, id)?;
            }
            let mut media = db.prepare("SELECT record FROM media WHERE run_id = ?1")?;
            for record in media.query_map([id], |row| row.get::<_, String>(0))? {
                if let Some(path) = serde_json::from_str::<Attachment>(&record?)?.path {
                    live.add_attachment(root, Path::new(&path), true)?;
                }
            }
        }
        validate_baseline(db, snapshot, &active)?;
        Ok(Self {
            active,
            previous,
            pending,
            runs: keep,
            live,
        })
    }
}

pub(super) fn validate_baseline(
    db: &Connection,
    snapshot: &PublishedArchive,
    storage_id: &str,
) -> Result<()> {
    let account: Option<(String, String)> = db
        .query_row(
            "SELECT account, homeserver FROM runs WHERE id = ?1",
            [storage_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    ensure!(
        account.as_ref().is_some_and(
            |(user, server)| user == &snapshot.account && server == &snapshot.homeserver
        ),
        "{MISSING_INCREMENTAL_BASE}"
    );
    for room in &snapshot.rooms {
        if room.path.is_none() {
            continue;
        }
        let count: u64 = db.query_row(
            "SELECT COUNT(*) FROM events WHERE run_id = ?1 AND room_id = ?2",
            params![storage_id, room.room.id.as_str()],
            |r| r.get(0),
        )?;
        ensure!(
            count == room.events,
            "staging event count differs from the published archive"
        );
    }
    Ok(())
}

fn readonly(path: &Path) -> Result<Connection> {
    Ok(Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?)
}

fn copy_rows(
    dest: &rusqlite::Transaction<'_>,
    version: i64,
    source: &str,
    destination: &str,
) -> Result<()> {
    for (table, cols) in TABLES {
        let all = cols.join(", ");
        let select = cols
            .iter()
            .map(|&col| match col {
                "id" | "run_id" => "?2",
                "base_run_id" if version < 2 => "NULL",
                "full_scan" if version < 2 => "0",
                "sync_token" if version < 3 => "NULL",
                "check_history" if version < 3 => "1",
                "sync_events" if version < 3 => "'[]'",
                _ => col,
            })
            .collect::<Vec<_>>()
            .join(", ");
        let key = cols[0];
        let inserted = dest.execute(
            &format!("INSERT INTO main.{table} ({all}) SELECT {select} FROM source.{table} WHERE {key} = ?1"),
            params![source, destination],
        )?;
        let count = dest.query_row(
            &format!("SELECT COUNT(*) FROM source.{table} WHERE {key} = ?1"),
            [source],
            |row| row.get::<_, usize>(0),
        )?;
        ensure!(
            inserted == count,
            "retained staging row count differs for {table}"
        );
    }
    Ok(())
}

fn prepare_replace(root: &Path, required: u64) -> Result<()> {
    let dir = root.join(".export");
    ensure!(
        available_space(&dir)? >= required,
        "insufficient free space to repack SQLite (need about {required} bytes)"
    );
    let db = Connection::open(root.join(STAGING_DB))?;
    let mode: String = db.pragma_query_value(None, "journal_mode", |r| r.get(0))?;
    if mode != "delete" {
        let next: String = db.query_row("PRAGMA journal_mode = DELETE", [], |r| r.get(0))?;
        ensure!(
            next == "delete",
            "could not checkpoint staging before repacking"
        );
    }
    drop(db);
    for suffix in ["-wal", "-shm", "-journal"] {
        ensure!(
            !root.join(format!("{STAGING_DB}{suffix}")).try_exists()?,
            "SQLite sidecar is still in use"
        );
    }
    Ok(())
}

fn replace_staging(root: &Path, temp: tempfile::NamedTempFile, db: Connection) -> Result<()> {
    let integrity: String = db.pragma_query_value(None, "integrity_check", |r| r.get(0))?;
    ensure!(
        integrity == "ok",
        "replacement staging failed integrity check: {integrity}"
    );
    db.close().map_err(|(_, error)| error)?;
    temp.as_file().sync_all()?;
    temp.persist(root.join(STAGING_DB))
        .context("installing compacted staging database")?;
    File::open(root.join(".export"))?.sync_all()?;
    Ok(())
}

fn staging_temp(root: &Path) -> Result<tempfile::NamedTempFile> {
    Ok(tempfile::Builder::new()
        .prefix(TEMP_PREFIX)
        .rand_bytes(12)
        .tempfile_in(root.join(".export"))?)
}

fn repack_legacy(
    root: &Path,
    plan: &LegacyRetention,
    snapshot: &PublishedArchive,
    version: i64,
    migrate: bool,
    required: u64,
) -> Result<()> {
    prepare_replace(root, required)?;
    let temp = staging_temp(root)?;
    let mut db = Connection::open(temp.path())?;
    db.pragma_update(None, "synchronous", "FULL")?;
    db.execute_batch(SCHEMA)?;
    db.execute(
        "ATTACH DATABASE ?1 AS source",
        [format!(
            "file:{}?mode=ro",
            url::Url::from_file_path(root.canonicalize()?.join(STAGING_DB))
                .map_err(|()| anyhow::anyhow!("invalid staging path"))?
                .path()
        )],
    )?;
    let tx = db.transaction()?;
    if migrate {
        copy_rows(&tx, version, &plan.active, super::delta::CURRENT)?;
        super::delta::install_schema(&tx)?;
        tx.execute("UPDATE checkpoint SET revision = ?1, previous = ?2, legacy_previous = ?3 WHERE singleton = 1",
            params![&plan.active, &plan.previous, plan.previous.is_some()])?;
        validate_baseline(&tx, snapshot, super::delta::CURRENT)?;
    } else {
        for id in &plan.runs {
            copy_rows(&tx, version, id, id)?;
        }
        tx.execute(
            "UPDATE runs SET published = 1 WHERE id = ?1",
            [&plan.active],
        )?;
        validate_baseline(&tx, snapshot, &plan.active)?;
    }
    tx.commit()?;
    db.execute_batch("DETACH DATABASE source")?;
    replace_staging(root, temp, db)
}

pub fn compact(root: &Path, account: Option<&str>, apply: bool) -> Result<()> {
    verify_private_dir(root)?;
    verify_private_dir(&root.join(".export"))?;
    let _writer = lock(&root.join(".export/writer.lock"))?;
    regular_path(root, Path::new("manifest.json"))?;
    let snapshot = PublishedArchive::load(root, account)?.context("no published Matrix archive")?;
    require_staging_file(root)?;
    let staging_size = regular_path(root, Path::new(STAGING_DB))?.len();
    let db = readonly(&root.join(STAGING_DB))?;
    let version: i64 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
    ensure!(
        (1..=4).contains(&version),
        "unsupported staging database version {version}"
    );
    if version == 4 {
        return compact_delta(root, snapshot, db, staging_size, apply);
    }
    let plan = LegacyRetention::inspect(&db, root, &snapshot, version)?;
    plan.live.verify_attachments(root)?;
    let migrate = plan.pending.is_empty();
    let runs = db.query_row("SELECT COUNT(*) FROM runs", [], |r| r.get::<_, u64>(0))?;
    let retained = if migrate { 1 } else { plan.runs.len() as u64 };
    let estimate = staging_size.saturating_mul(retained) / runs.max(1);
    report(
        root,
        &plan.live,
        &plan.active,
        plan.previous.as_deref(),
        plan.pending.len(),
        staging_size,
        staging_size.saturating_sub(estimate),
    )?;
    if migrate {
        println!("Apply will migrate the active staging baseline to incremental storage.");
    } else {
        println!("Resume the pending sync with its original options before migrating staging.");
    }
    if apply {
        crate::search::verify_current_for_maintenance(root, &snapshot)?;
        drop(db);
        repack_legacy(
            root,
            &plan,
            &snapshot,
            version,
            migrate,
            estimate.saturating_mul(2).saturating_add(16 * 1024 * 1024),
        )?;
        plan.live.collect(root)?;
        println!(
            "Archive compacted. Staging now uses {} bytes.",
            fs::metadata(root.join(STAGING_DB))?.len()
        );
    }
    Ok(())
}

fn report(
    root: &Path,
    live: &LiveFiles,
    active: &str,
    previous: Option<&str>,
    pending: usize,
    staging_size: u64,
    estimated_savings: u64,
) -> Result<()> {
    let (obsolete, _) = live.obsolete(root)?;
    let protected_bytes = live.paths.iter().try_fold(0_u64, |sum, path| {
        Ok::<_, anyhow::Error>(sum + regular_path(root, path)?.len())
    })?;
    println!("Active snapshot {active}");
    println!("Previous snapshot {}", previous.unwrap_or("unavailable"));
    println!("Pending operations {pending}");
    println!(
        "Protected files {} ({protected_bytes} bytes)",
        live.paths.len()
    );
    println!(
        "Obsolete files {} ({} bytes)",
        obsolete.len(),
        obsolete.iter().map(|(_, size)| size).sum::<u64>()
    );
    println!("Staging {staging_size} bytes (estimated savings {estimated_savings} bytes)");
    Ok(())
}

fn compact_delta(
    root: &Path,
    snapshot: PublishedArchive,
    db: Connection,
    staging_size: u64,
    apply: bool,
) -> Result<()> {
    let state = super::delta::checkpoint(&db)?;
    let live = super::delta::live_files(&db, root, &snapshot)?;
    live.verify_attachments(root)?;
    let active = snapshot.run_id.to_string();
    let pending = db.query_row("SELECT COUNT(*) FROM runs WHERE published = 0", [], |r| {
        r.get::<_, usize>(0)
    })?;
    let free = db.pragma_query_value(None, "freelist_count", |r| r.get::<_, u64>(0))?;
    let page = db.pragma_query_value(None, "page_size", |r| r.get::<_, u64>(0))?;
    report(
        root,
        &live,
        &active,
        state.previous.as_deref(),
        pending,
        staging_size,
        free * page,
    )?;
    if apply {
        ensure!(
            state.revision.as_deref() == Some(&active),
            "resume sync to finish the prepared publication"
        );
        validate_baseline(&db, &snapshot, super::delta::CURRENT)?;
        crate::search::verify_current_for_maintenance(root, &snapshot)?;
        drop(db);
        prepare_replace(root, staging_size.saturating_add(16 * 1024 * 1024))?;
        let temp = staging_temp(root)?;
        let source = readonly(&root.join(STAGING_DB))?;
        source.execute(
            "VACUUM INTO ?1",
            [temp.path().to_str().context("invalid temporary path")?],
        )?;
        drop(source);
        let compacted = Connection::open(temp.path())?;
        validate_baseline(&compacted, &snapshot, super::delta::CURRENT)?;
        replace_staging(root, temp, compacted)?;
        live.collect(root)?;
        println!(
            "Archive compacted. Staging now uses {} bytes.",
            fs::metadata(root.join(STAGING_DB))?.len()
        );
    }
    Ok(())
}

pub(crate) fn collect_after_rebuild(root: &Path, snapshot: &PublishedArchive) -> Result<()> {
    if !root.join(STAGING_DB).try_exists()? {
        return Ok(());
    }
    let db = readonly(&root.join(STAGING_DB))?;
    let version: i64 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version == 4
        && super::delta::checkpoint(&db)?.revision.as_deref() == Some(&snapshot.run_id.to_string())
    {
        super::delta::live_files(&db, root, snapshot)?.collect(root)?;
    }
    Ok(())
}

pub(crate) fn recover_prepared(root: &Path, account: Option<&str>) -> Result<()> {
    if !root.join(STAGING_DB).try_exists()? {
        return Ok(());
    }
    let db = readonly(&root.join(STAGING_DB))?;
    let version: i64 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version != 4 {
        return Ok(());
    }
    let owner: Option<(String, String)> = db
        .query_row(
            "SELECT r.account, r.homeserver FROM prepared p JOIN runs r ON r.id = p.run_id",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    drop(db);
    if let Some((user, server)) = owner {
        ensure!(
            account.is_none_or(|account| account == user),
            "prepared archive belongs to a different account"
        );
        Archive::open(root, &user, &server)?;
    }
    Ok(())
}
