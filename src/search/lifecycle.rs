use std::{
    fs::{self, File},
    io::ErrorKind,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::xapian;
use crate::archive::{self, PublishedStamp};

pub(super) const VERSION: u32 = 7;
pub(super) const METADATA: &str = "matrix_export";

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Catalog {
    pub(super) version: u32,
    #[serde(flatten)]
    pub(super) stamp: PublishedStamp,
}

impl Catalog {
    pub fn decode(state: &xapian::State) -> Result<Self> {
        serde_json::from_slice(&state.value).context("reading Xapian catalog")
    }
}

impl From<&PublishedStamp> for Catalog {
    fn from(stamp: &PublishedStamp) -> Self {
        Self {
            version: VERSION,
            stamp: stamp.clone(),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(super) struct Pointer {
    pub(super) generation: Uuid,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct Revision {
    pub(super) generation: Uuid,
    pub(super) native: u64,
}

#[cfg(test)]
impl Revision {
    pub fn same_generation(self, other: Self) -> bool {
        self.generation == other.generation
    }
}

pub(super) fn index_root(root: &Path) -> PathBuf {
    root.join("search")
}

pub(super) fn writer_root(root: &Path) -> Result<PathBuf> {
    archive::private_dir(root)?;
    let path = index_root(root);
    archive::private_dir(&path)?;
    Ok(path)
}

pub(super) fn generation(path: &Path, id: Uuid) -> PathBuf {
    path.join(format!("generation-{id}"))
}

pub(super) fn pointer(path: &Path) -> Result<Option<Pointer>> {
    let file = match File::open(path.join("current.json")) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).context("opening Xapian index pointer"),
    };
    serde_json::from_reader(file)
        .map(Some)
        .context("reading Xapian index pointer")
}

pub(super) fn require_stamp(root: &Path, account: Option<&str>) -> Result<PublishedStamp> {
    PublishedStamp::load(root, account)?
        .context("no published Matrix archive; run ./matrix-export sync")
}

pub(super) fn validated_source(root: &Path, expected: &PublishedStamp) -> Result<()> {
    ensure!(
        require_stamp(root, Some(expected.identity.account.as_str()))? == *expected,
        "published archive changed while indexing"
    );
    Ok(())
}

pub(super) struct OpenedIndex {
    pub db: xapian::Reader,
    _lease: File,
    pub catalog: Catalog,
    pub revision: Revision,
}

impl OpenedIndex {
    pub fn pointer(&self) -> Pointer {
        Pointer {
            generation: self.revision.generation,
        }
    }
}

pub(super) enum IndexState {
    Current(OpenedIndex),
    Stale(OpenedIndex),
    Missing,
    Incompatible(&'static str),
    ForeignAccount(anyhow::Error),
    Unusable(anyhow::Error),
}

impl IndexState {
    pub fn into_current(self) -> Result<OpenedIndex> {
        match self {
            Self::Current(index) => Ok(index),
            Self::Stale(_) => anyhow::bail!("search index is stale"),
            Self::Missing => anyhow::bail!("no search index"),
            Self::Incompatible(reason) => anyhow::bail!(reason),
            Self::ForeignAccount(error) | Self::Unusable(error) => Err(error),
        }
    }
}

pub(super) fn inspect_index(root: &Path, stamp: &PublishedStamp) -> Result<IndexState> {
    let index = match open_index(root) {
        Ok(Some(index)) => index,
        Ok(None) => return Ok(IndexState::Missing),
        Err(error) if error.is::<xapian::Modified>() => return Err(error),
        Err(error) => return Ok(IndexState::Unusable(error)),
    };
    if let Err(error) = index.catalog.stamp.identity.require_account(
        Some(stamp.identity.account.as_str()),
        Some(&stamp.identity.homeserver),
    ) {
        return Ok(IndexState::ForeignAccount(error.context(
            "Xapian index belongs to a different account or homeserver",
        )));
    }
    if index.catalog.stamp.identity != stamp.identity {
        return Ok(IndexState::Incompatible(
            "search index belongs to another archive",
        ));
    }
    if index.catalog.version != VERSION {
        return Ok(IndexState::Incompatible(
            "search index format is incompatible",
        ));
    }
    if index.catalog.stamp == *stamp {
        Ok(IndexState::Current(index))
    } else {
        Ok(IndexState::Stale(index))
    }
}

fn open_index(root: &Path) -> Result<Option<OpenedIndex>> {
    archive::verify_private_dir(root)?;
    let path = index_root(root);
    if !path.try_exists()? {
        return Ok(None);
    }
    archive::verify_private_dir(&path)?;
    for _ in 0..3 {
        let Some(current) = pointer(&path)? else {
            return Ok(None);
        };
        let directory = generation(&path, current.generation);
        let lease = match File::open(directory.join("lease")) {
            Ok(lease) => lease,
            Err(error)
                if error.kind() == ErrorKind::NotFound && pointer(&path)? != Some(current) =>
            {
                continue;
            }
            Err(error) => return Err(error).context("opening search generation lease"),
        };
        match FileExt::try_lock_shared(&lease) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::WouldBlock => continue,
            Err(error) => return Err(error).context("locking search generation lease"),
        }
        if pointer(&path)? != Some(current) {
            continue;
        }
        archive::verify_private_dir(&directory)?;
        let db_path = directory.join("db");
        archive::verify_private_dir(&db_path)?;
        let db = xapian::Reader::open(&db_path)?;
        let state = db.state(METADATA)?;
        let catalog = Catalog::decode(&state)?;
        if pointer(&path)? != Some(current) {
            continue;
        }
        return Ok(Some(OpenedIndex {
            db,
            _lease: lease,
            catalog,
            revision: Revision {
                generation: current.generation,
                native: state.revision,
            },
        }));
    }
    Err(xapian::Modified.into())
}

pub(crate) fn cleanup_local(root: &Path) -> Result<()> {
    let path = index_root(root);
    if let Some(active) = pointer(&path)? {
        cleanup(&path, active)?;
    }
    Ok(())
}

fn cleanup(path: &Path, active: Pointer) -> Result<()> {
    for entry in fs::read_dir(path).with_context(|| format!("listing {}", path.display()))? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(id) = name
            .to_str()
            .and_then(|name| name.strip_prefix("generation-"))
            .and_then(|name| Uuid::parse_str(name).ok())
        else {
            continue;
        };
        if id == active.generation || !entry.file_type()?.is_dir() {
            continue;
        }
        let directory = entry.path();
        let remove = || {
            fs::remove_dir_all(&directory)
                .with_context(|| format!("removing retired generation {}", directory.display()))
        };
        match File::open(directory.join("lease")) {
            Ok(lease) => match FileExt::try_lock_exclusive(&lease) {
                Ok(()) => remove()?,
                Err(error) if error.kind() == ErrorKind::WouldBlock => {}
                Err(error) => return Err(error).context("locking retired generation"),
            },
            Err(error) if error.kind() == ErrorKind::NotFound => remove()?,
            Err(error) => return Err(error).context("opening retired generation lease"),
        }
    }
    Ok(())
}

pub(super) fn retire_generations(path: &Path, active: Pointer) {
    if let Err(error) = cleanup(path, active) {
        eprintln!(
            "Warning: search index is current, but retired generation cleanup could not be completed: {error:#}"
        );
    }
}

pub(super) fn install_generation(path: &Path, active: Pointer) -> Result<()> {
    let directory = generation(path, active.generation);
    let db = directory.join("db");
    File::open(&db)?.sync_all()?;
    File::open(directory)?.sync_all()?;
    File::open(path)?.sync_all()?;
    archive::atomic_write(&path.join("current.json"), |file| {
        serde_json::to_writer(file, &active)?;
        Ok(())
    })?;
    Ok(())
}
