use super::{storage, writer_lock};
use anyhow::{Result, ensure};
use std::{fs, path::Path};

fn size(path: &Path) -> Result<u64> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(error) => return Err(error.into()),
    };
    if metadata.is_dir() {
        let mut total = 0;
        for entry in fs::read_dir(path)? {
            total += size(&entry?.path())?;
        }
        Ok(total)
    } else if metadata.is_file() {
        Ok(metadata.len())
    } else {
        Ok(0)
    }
}

fn report_external_backups(root: &Path) {
    let Ok(root) = root.canonicalize() else {
        return;
    };
    let (Some(parent), Some(name)) = (root.parent(), root.file_name()) else {
        return;
    };
    let mut prefix = name.to_os_string();
    prefix.push(".legacy-");
    let Ok(entries) = fs::read_dir(parent) else {
        return;
    };
    for entry in entries.flatten() {
        if entry
            .file_name()
            .as_encoded_bytes()
            .starts_with(prefix.as_encoded_bytes())
            && entry.file_type().is_ok_and(|kind| kind.is_dir())
            && let Ok(bytes) = size(&entry.path())
        {
            println!("External backup {}: {bytes} bytes", entry.path().display());
        }
    }
}

pub fn compact(root: &Path, account: Option<&str>, apply: bool) -> Result<()> {
    let _lock = if apply {
        Some(writer_lock(root)?)
    } else {
        None
    };
    let db = if apply {
        storage::open_writer(root, account, None)?
    } else {
        let db = storage::open_read(root)?;
        storage::identity(&db, account, None)?;
        db
    };
    let pages: u64 = db.pragma_query_value(None, "page_count", |r| r.get(0))?;
    let free: u64 = db.pragma_query_value(None, "freelist_count", |r| r.get(0))?;
    let page_size: u64 = db.pragma_query_value(None, "page_size", |r| r.get(0))?;
    let pending: bool =
        db.query_row("SELECT EXISTS(SELECT 1 FROM pending_run)", [], |r| r.get(0))?;
    let search_size = size(&root.join("search"))
        .map(|bytes| format!("{bytes} bytes"))
        .unwrap_or_else(|_| "unavailable".to_owned());
    println!(
        "SQLite: {} bytes, WAL: {} bytes, search: {search_size}; {pages} pages, {free} free ({} reclaimable bytes), pending: {pending}",
        size(&root.join(storage::FILE))?,
        size(&root.join("archive.sqlite3-wal"))?,
        free * page_size
    );
    report_external_backups(root);
    if apply {
        ensure!(
            fs2::available_space(root)? >= pages.saturating_mul(page_size).saturating_mul(2),
            "insufficient space to vacuum archive"
        );
        storage::validate_all(&db, &storage::rooms(&db)?)?;
        let busy: i64 = db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
        ensure!(busy == 0, "archive readers are busy; retry compaction");
        db.execute_batch("VACUUM; PRAGMA optimize;")?;
        let busy: i64 = db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
        ensure!(
            busy == 0,
            "archive compacted, but readers prevent WAL truncation"
        );
        println!("SQLite compaction completed successfully.");
        if let Err(error) = crate::search::cleanup_local(root) {
            eprintln!(
                "Warning: search index generation cleanup could not be completed: {error:#}. Run ./matrix-export index rebuild with the same archive options."
            );
        }
    }
    Ok(())
}
