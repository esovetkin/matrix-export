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

pub fn compact(root: &Path, account: Option<&str>, apply: bool) -> Result<()> {
    let _lock = if apply {
        Some(writer_lock(root)?)
    } else {
        None
    };
    let db = storage::open(root, apply)?;
    storage::identity(&db, account, None)?;
    let pages: u64 = db.pragma_query_value(None, "page_count", |r| r.get(0))?;
    let free: u64 = db.pragma_query_value(None, "freelist_count", |r| r.get(0))?;
    let page_size: u64 = db.pragma_query_value(None, "page_size", |r| r.get(0))?;
    let pending: bool =
        db.query_row("SELECT EXISTS(SELECT 1 FROM pending_run)", [], |r| r.get(0))?;
    println!(
        "SQLite: {} bytes, WAL: {} bytes, search: {} bytes; {pages} pages, {free} free ({} reclaimable bytes), pending: {pending}",
        size(&root.join(storage::FILE))?,
        size(&root.join("archive.sqlite3-wal"))?,
        size(&root.join("search"))?,
        free * page_size
    );
    if let Some(parent) = root.parent() {
        let parent = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        for entry in fs::read_dir(parent)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if entry.file_type()?.is_dir()
                && (name.starts_with("data.legacy-") || name.starts_with(".v4-backup-"))
            {
                println!(
                    "External backup {}: {} bytes",
                    entry.path().display(),
                    size(&entry.path())?
                );
            }
        }
    }
    if apply {
        ensure!(
            fs2::available_space(root)? >= pages.saturating_mul(page_size).saturating_mul(2),
            "insufficient space to vacuum archive"
        );
        let reader = storage::PublishedRead::open(root, account)?;
        reader.validate_all()?;
        drop(reader);
        let busy: i64 = db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
        ensure!(busy == 0, "archive readers are busy; retry compaction");
        db.execute_batch("VACUUM; PRAGMA optimize;")?;
        let busy: i64 = db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
        ensure!(
            busy == 0,
            "archive compacted, but readers prevent WAL truncation"
        );
        crate::search::cleanup_local(root)?;
    }
    Ok(())
}
