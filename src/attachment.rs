use std::{
    fs,
    io::{ErrorKind, Write},
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use matrix_sdk::{
    Error as SdkError,
    media::{MediaFormat, MediaRequestParameters},
    ruma::{EventId, RoomId, events::room::MediaSource},
};
use serde::Deserialize;
use tempfile::NamedTempFile;
use url::Url;

use crate::{
    Args, LocalArgs,
    archive::{Attachment, MAX_MEDIA_BYTES, PublishedArchive, PublishedRoom, verify_private_dir},
    auth::Auth,
    matrix::{self, Event, EventStatus},
};

pub async fn run(
    local: LocalArgs,
    homeserver: Option<Url>,
    room: &RoomId,
    event: &EventId,
    directory: Option<&Path>,
) -> Result<PathBuf> {
    run_with_auth(
        local,
        homeserver,
        room,
        event,
        directory,
        Auth::open_for_attachment,
    )
    .await
}

async fn run_with_auth(
    local: LocalArgs,
    homeserver: Option<Url>,
    room: &RoomId,
    event: &EventId,
    directory: Option<&Path>,
    open_auth: impl AsyncFnOnce(&Args) -> Result<Auth>,
) -> Result<PathBuf> {
    let root = local
        .output
        .canonicalize()
        .context("opening archive directory")?;
    verify_private_dir(&root)?;
    let snapshot = PublishedArchive::load(&root, local.user.as_deref().map(|id| id.as_str()))?
        .context("no published Matrix archive")?;
    let mut attachment = resolve_attachment(&root, &snapshot, room, event)?;
    let directory = match directory {
        Some(directory) => std::path::absolute(directory)?,
        None => dirs::download_dir()
            .or_else(|| dirs::home_dir().map(|home| home.join("downloads")))
            .context("no Downloads directory is available; specify --directory")?
            .join("matrix-export"),
    };
    let directory = resolve_directory(&directory)?;
    ensure!(
        !directory.starts_with(&root),
        "download directory must be outside the archive"
    );
    if let Some(bytes) = attachment.retained_bytes(&root, &snapshot) {
        return save(
            &root,
            &directory,
            attachment.record.display_name.as_deref(),
            &bytes,
        );
    }
    let account = snapshot
        .account
        .parse()
        .context("invalid archive account")?;
    let args = Args {
        user: account,
        output: root.clone(),
        homeserver,
        non_interactive: true,
        recover_keys: false,
        full: false,
    };
    let auth = open_auth(&args).await?;
    let current = PublishedArchive::load(&root, Some(args.user.as_str()))?
        .context("no published Matrix archive")?;
    if !snapshot.same_source(&current) {
        attachment = resolve_attachment(&root, &current, room, event)?;
        if let Some(bytes) = attachment.retained_bytes(&root, &current) {
            return save(
                &root,
                &directory,
                attachment.record.display_name.as_deref(),
                &bytes,
            );
        }
    }
    let client = auth
        .connect(false)
        .await
        .context("opening the Matrix session saved by sync")?;
    ensure!(
        client.homeserver().as_str() == current.homeserver,
        "saved Matrix session uses a different homeserver"
    );
    let client = &client;
    let bytes = download(&attachment.event, |request| async move {
        matrix::retry(|| async { client.media().get_media_content(&request, false).await }).await
    })
    .await
    .map_err(|error| match error.downcast_ref::<SdkError>() {
        Some(error) => anyhow::anyhow!(
            "downloading Matrix attachment: {}",
            matrix::safe_error(error)
        ),
        None => error,
    })?;
    save(
        &root,
        &directory,
        attachment.record.display_name.as_deref(),
        &bytes,
    )
}

struct ResolvedAttachment {
    event: Event,
    record: Attachment,
    previous_records: Vec<Attachment>,
}

impl ResolvedAttachment {
    fn retained_bytes(&self, root: &Path, snapshot: &PublishedArchive) -> Option<Vec<u8>> {
        std::iter::once(&self.record)
            .chain(&self.previous_records)
            .find_map(|record| snapshot.retained_attachment(root, record))
    }
}

fn resolve_attachment(
    root: &Path,
    snapshot: &PublishedArchive,
    room: &RoomId,
    event: &EventId,
) -> Result<ResolvedAttachment> {
    let room = snapshot
        .rooms
        .iter()
        .find(|entry| entry.room.id == room)
        .context("room is unavailable in the local archive")?;
    let (event, previous) = attachment_event(root, room, event)?;
    let record = Attachment::from_event(&event).context("no attachment on this message")?;
    let previous_records = previous
        .iter()
        .filter(|earlier| Attachment::same_media_source(earlier, &event))
        .filter_map(Attachment::from_event)
        .collect();
    Ok(ResolvedAttachment {
        event,
        record,
        previous_records,
    })
}

fn attachment_event(
    root: &Path,
    room: &PublishedRoom,
    id: &EventId,
) -> Result<(Event, Vec<Event>)> {
    let mut original = None;
    let mut edits = Vec::new();
    room.visit_events(root, |event| {
        if event.event_id == id {
            original = Some(event);
        } else if event.replacement().is_some_and(|(target, _)| target == id) {
            edits.push(event);
        }
        Ok(())
    })?;
    let original = original.context("message is unavailable in the local archive")?;
    ensure!(
        original.status == EventStatus::Readable,
        "message has no readable attachment"
    );
    if original
        .raw
        .pointer("/content/m.relates_to/rel_type")
        .and_then(serde_json::Value::as_str)
        == Some("m.replace")
    {
        return Ok((original, Vec::new()));
    }
    edits.retain(|edit| edit.sender == original.sender && edit.event_type == original.event_type);
    edits.sort_unstable_by(|left, right| {
        (left.origin_server_ts, &left.event_id).cmp(&(right.origin_server_ts, &right.event_id))
    });
    let Some(latest) = edits.pop() else {
        return Ok((original, edits));
    };
    edits.reverse();
    edits.push(original);
    Ok((latest, edits))
}

pub(crate) async fn download<F, Fut>(event: &Event, fetch: F) -> Result<Vec<u8>>
where
    F: FnOnce(MediaRequestParameters) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, SdkError>>,
{
    let content = Attachment::content(event);
    const TOO_LARGE: &str = "attachment exceeds the 32 MiB limit";
    ensure!(
        content
            .pointer("/info/size")
            .and_then(serde_json::Value::as_u64)
            .is_none_or(|size| size <= MAX_MEDIA_BYTES as u64),
        "{TOO_LARGE}"
    );
    let source = MediaSource::deserialize(content)
        .map_err(|_| anyhow::anyhow!("invalid Matrix media descriptor"))?;
    let request = MediaRequestParameters {
        source,
        format: MediaFormat::File,
    };
    match tokio::time::timeout(Duration::from_secs(120), fetch(request)).await {
        Ok(Ok(bytes)) if bytes.len() <= MAX_MEDIA_BYTES => Ok(bytes),
        Ok(Ok(_)) => bail!("{TOO_LARGE}"),
        Ok(Err(error)) if matrix::unknown_token(&error) => Err(error.into()),
        Ok(Err(error)) => bail!("{}", matrix::safe_error(&error)),
        Err(_) => bail!("attachment download timed out"),
    }
}

fn resolve_directory(path: &Path) -> Result<PathBuf> {
    match path.canonicalize() {
        Ok(path) => Ok(path),
        Err(error) if error.kind() == ErrorKind::NotFound => {
            if fs::symlink_metadata(path).is_ok() {
                return Err(error).with_context(|| format!("resolving {}", path.display()));
            }
            let name = path.file_name().context("invalid download directory")?;
            let parent = path.parent().context("invalid download directory")?;
            Ok(resolve_directory(parent)?.join(name))
        }
        Err(error) => Err(error).with_context(|| format!("resolving {}", path.display())),
    }
}

fn save(root: &Path, directory: &Path, name: Option<&str>, bytes: &[u8]) -> Result<PathBuf> {
    ensure!(
        !directory.starts_with(root),
        "download directory must be outside the archive"
    );
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(directory)?;
    let directory = directory.canonicalize()?;
    ensure!(
        !directory.starts_with(root),
        "download directory must be outside the archive"
    );
    let name = name
        .and_then(|name| name.rsplit(['/', '\\']).next())
        .map(crate::search::presentation::single_line)
        .filter(|name| !matches!(name.as_str(), "" | "." | ".."))
        .unwrap_or_else(|| "attachment".into());
    let name = Path::new(&name);
    let stem = name
        .file_stem()
        .and_then(|name| name.to_str())
        .unwrap_or("attachment");
    let stem = &stem[..stem.floor_char_boundary(160)];
    let extension = name
        .extension()
        .and_then(|ext| ext.to_str())
        .filter(|ext| ext.len() <= 40 && !ext.is_empty())
        .map_or_else(String::new, |ext| format!(".{ext}"));
    let mut temp = NamedTempFile::new_in(&directory)?;
    temp.write_all(bytes)?;
    temp.as_file().sync_all()?;
    for suffix in 0.. {
        let name = if suffix == 0 {
            format!("{stem}{extension}")
        } else {
            format!("{stem} ({suffix}){extension}")
        };
        let path = directory.join(name);
        match temp.persist_noclobber(&path) {
            Ok(_) => return Ok(path),
            Err(error) if error.error.kind() == ErrorKind::AlreadyExists => temp = error.file,
            Err(error) => {
                return Err(error.error).with_context(|| format!("saving {}", path.display()));
            }
        }
    }
    unreachable!()
}

#[cfg(test)]
mod tests {
    use std::{future::ready, os::unix::fs::symlink};

    use matrix_sdk::ruma::event_id;
    use serde_json::json;

    use super::*;
    use crate::{
        archive::Archive,
        matrix::{Membership, RoomInfo},
    };

    #[tokio::test]
    async fn renamed_attachment_reuses_verified_earlier_event_with_same_descriptor() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let directory = temp.path().join("downloads");
        let account = "@alice:example.test";
        let room: RoomInfo = serde_json::from_value(json!({
            "id": "!room:example.test", "name": "Room", "membership": Membership::Joined,
        }))
        .unwrap();
        let mut archive = Archive::open_legacy(&root, account, "https://example.test/").unwrap();
        let run = archive
            .start(std::slice::from_ref(&room), true, false, None)
            .unwrap();
        let plain = json!({"url": "mxc://example.test/plain"});
        let old = json!({"url": "mxc://example.test/old"});
        let encrypted = |iv| {
            json!({"file": {
                "url": "mxc://example.test/encrypted",
                "key": {"kty": "oct", "key_ops": ["encrypt", "decrypt"], "alg": "A256CTR",
                        "k": "AA", "ext": true},
                "iv": iv, "hashes": {"sha256": "AA"}, "v": "v2",
            }})
        };
        let cases = [
            ("plain", plain.clone(), None, plain.clone(), true),
            ("encrypted", encrypted("AA"), None, encrypted("AA"), true),
            ("changed-iv", encrypted("AA"), None, encrypted("AQ"), false),
            (
                "earlier-edit",
                old.clone(),
                Some(plain.clone()),
                plain,
                true,
            ),
            (
                "earlier-changed-iv",
                old,
                Some(encrypted("AA")),
                encrypted("AQ"),
                false,
            ),
        ];
        let make_event = |id, timestamp, content| {
            Event::from_raw(
                &room.id,
                json!({
                    "event_id": id, "sender": account, "origin_server_ts": timestamp,
                    "type": "m.room.message", "content": content,
                }),
            )
            .unwrap()
            .unwrap()
        };
        let mut events = Vec::new();
        for (name, original, earlier, edited, _) in &cases {
            let id = format!("${name}");
            let file = |mut source: serde_json::Value, filename: String| {
                source["msgtype"] = json!("m.file");
                source["body"] = json!(filename);
                source
            };
            let original = make_event(id.clone(), 0, file(original.clone(), "original.pdf".into()));
            let edit = |suffix, when, source, filename| {
                make_event(
                    format!("${name}-{suffix}"),
                    when,
                    json!({
                        "msgtype": "m.text", "body": "* edited",
                        "m.relates_to": {"rel_type": "m.replace", "event_id": id},
                        "m.new_content": file(source, filename),
                    }),
                )
            };
            let earlier = earlier
                .as_ref()
                .map(|source| edit("earlier", 1, source.clone(), "replacement.pdf".into()));
            let mut record = Attachment::from_event(earlier.as_ref().unwrap_or(&original)).unwrap();
            record.path = Some(archive.write_attachment(&run, name.as_bytes()).unwrap());
            archive.save_attachment(&run, &record).unwrap();
            events.push(original);
            events.extend(earlier);
            events.push(edit("latest", 2, edited.clone(), format!("{name}.pdf")));
        }
        archive.commit_page(&run, &room.id, &events, None).unwrap();
        let manifest = archive.publish(&run, None).unwrap();
        assert!(manifest.media_index.is_some());
        drop(archive);
        fs::remove_file(root.join(".export/staging.sqlite3")).unwrap();
        for (name, _, _, _, reusable) in cases {
            let event = EventId::parse(format!("${name}")).unwrap();
            let result = run_with_auth(
                LocalArgs {
                    user: None,
                    output: root.clone(),
                },
                None,
                &room.id,
                &event,
                Some(&directory),
                async |_| bail!("Matrix session required"),
            )
            .await;
            if reusable {
                let saved = result.unwrap();
                assert_eq!(saved, directory.join(format!("{name}.pdf")));
                assert_eq!(fs::read(saved).unwrap(), name.as_bytes());
            } else {
                assert_eq!(result.unwrap_err().to_string(), "Matrix session required");
                assert!(!directory.join(format!("{name}.pdf")).exists());
            }
        }
    }

    #[tokio::test]
    async fn queued_download_rejects_attachment_redacted_by_sync() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let state = temp.path().join("state");
        let directory = temp.path().join("downloads");
        let account = "@alice:example.test";
        let homeserver = Url::parse("https://example.test/").unwrap();
        let room: RoomInfo = serde_json::from_value(json!({
            "id": "!room:example.test", "name": "Room", "membership": Membership::Joined,
        }))
        .unwrap();
        let mut archive = Archive::open(&root, account, homeserver.as_str()).unwrap();
        let publish = |archive: &mut Archive, id, timestamp, kind, content| {
            let run = archive
                .start(std::slice::from_ref(&room), false, false, None)
                .unwrap();
            let event = Event::from_raw(
                &room.id,
                json!({
                    "event_id": id, "sender": account, "origin_server_ts": timestamp,
                    "type": kind, "content": content,
                }),
            )
            .unwrap()
            .unwrap();
            archive.commit_page(&run, &room.id, &[event], None).unwrap();
            archive.publish(&run, None).unwrap().run_id
        };
        let before = publish(
            &mut archive,
            "$file",
            1,
            "m.room.message",
            json!({"msgtype": "m.file", "body": "file.pdf", "url": "mxc://example.test/file"}),
        );
        let args = Args {
            user: account.parse().unwrap(),
            output: root.clone(),
            homeserver: Some(homeserver.clone()),
            non_interactive: true,
            recover_keys: false,
            full: false,
        };
        let sync_auth = Auth::open_at(&args, state.clone(), false).unwrap();
        let error = run_with_auth(
            LocalArgs {
                user: Some(args.user),
                output: root.clone(),
            },
            Some(homeserver),
            &room.id,
            event_id!("$file"),
            Some(&directory),
            async |args| {
                assert!(Auth::open_at(args, state.clone(), false).is_err());
                let after = publish(
                    &mut archive,
                    "$redaction",
                    2,
                    "m.room.redaction",
                    json!({"redacts": "$file"}),
                );
                assert_ne!(before, after);
                drop(sync_auth);
                Auth::open_at(args, state, false)
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.to_string(), "message has no readable attachment");
        assert!(!directory.exists());
    }

    #[tokio::test]
    async fn downloads_latest_same_sender_attachment_outside_archive() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let account = "@alice:example.test";
        let room: RoomInfo = serde_json::from_value(json!({
            "id": "!room:example.test", "name": "Room", "membership": Membership::Joined,
        }))
        .unwrap();
        let mut archive = Archive::open(&root, account, "https://example.test/").unwrap();
        let run = archive
            .start(std::slice::from_ref(&room), false, false, None)
            .unwrap();
        let plain = json!({"msgtype": "m.file", "body": "original.pdf", "url": "mxc://example.test/original"});
        let edit = |target: &str, url: &str| {
            json!({
                "msgtype": "m.text", "body": "* edited",
                "m.relates_to": {"rel_type": "m.replace", "event_id": target},
                "m.new_content": {"msgtype":"m.file", "body":"../../report.pdf", "url": url},
            })
        };
        let events = [
            ("$original", 0, account, plain),
            (
                "$replacement",
                1,
                account,
                edit("$original", "mxc://example.test/replacement"),
            ),
            (
                "$other",
                2,
                "@bob:example.test",
                edit("$original", "mxc://example.test/other"),
            ),
        ]
        .map(|(id, timestamp, sender, content)| {
            Event::from_raw(
                &room.id,
                json!({
                    "event_id": id, "sender": sender, "origin_server_ts": timestamp,
                    "type": "m.room.message", "content": content,
                }),
            )
            .unwrap()
            .unwrap()
        });
        archive.commit_page(&run, &room.id, &events, None).unwrap();
        archive.publish(&run, None).unwrap();
        let snapshot = archive.published_snapshot().unwrap().unwrap();
        let (event, _) =
            attachment_event(&root, &snapshot.rooms[0], event_id!("$original")).unwrap();
        assert_eq!(event.event_id, "$replacement");
        let attachment = Attachment::from_event(&event).unwrap();
        let bytes = download(&event, |request| {
            assert!(matches!(request.source, MediaSource::Plain(url) if url.as_str() == "mxc://example.test/replacement"));
            ready(Ok(b"downloaded".to_vec()))
        }).await.unwrap();
        let directory = temp.path().join("Downloads/matrix-export");
        let name = attachment.display_name.as_deref();
        let saved = save(&root, &directory, name, &bytes).unwrap();
        assert_eq!(saved, directory.join("report.pdf"));
        assert_eq!(fs::read(saved).unwrap(), bytes);
        assert_eq!(
            save(&root, &directory, name, &bytes).unwrap(),
            directory.join("report (1).pdf")
        );
        let alias = temp.path().join("alias");
        symlink(&root, &alias).unwrap();
        let inside = resolve_directory(&alias.join("uncreated")).unwrap();
        assert!(save(&root, &inside, name, &bytes).is_err());
        assert!(!inside.exists());
        assert!(!root.join("objects/media").exists());
    }
}
