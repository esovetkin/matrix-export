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
    archive::{PublishedArchive, PublishedRoom, verify_private_dir},
    auth::Auth,
    event::{Event, EventStatus, MessageContent, ReplacementDecision},
    matrix,
};

const MAX_MEDIA_BYTES: usize = 32 * 1024 * 1024;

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
    resolve_attachment(&snapshot, room, event)?;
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
    drop(snapshot);
    let auth = open_auth(&args).await?;
    let current = PublishedArchive::load(&root, Some(args.user.as_str()))?
        .context("no published Matrix archive")?;
    let resolved = resolve_attachment(&current, room, event)?;
    let source_homeserver = current.homeserver.clone();
    drop(current);
    let client = auth
        .connect()
        .await
        .context("opening the Matrix session saved by sync")?;
    ensure!(
        client.homeserver().as_str() == source_homeserver,
        "saved Matrix session uses a different homeserver"
    );
    let client = &client;
    let bytes = download(&resolved, |request| async move {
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
        resolved.content().attachment_name(),
        &bytes,
    )
}

fn resolve_attachment(
    snapshot: &PublishedArchive,
    room: &RoomId,
    event: &EventId,
) -> Result<ResolvedMessage> {
    let room = snapshot
        .rooms
        .iter()
        .find(|entry| entry.room.id == room)
        .context("room is unavailable in the local archive")?;
    let event = attachment_event(snapshot.reader(), room, event)?;
    ensure!(
        event.content().attachment(),
        "no attachment on this message"
    );
    Ok(event)
}

struct ResolvedMessage {
    event: Event,
    edited: bool,
}

impl ResolvedMessage {
    fn content(&self) -> MessageContent<'_> {
        if self.edited {
            self.event.replacement().unwrap().1
        } else {
            self.event.message_content().unwrap()
        }
    }
}

fn attachment_event(
    reader: &crate::archive::storage::PublishedRead,
    room: &PublishedRoom,
    id: &EventId,
) -> Result<ResolvedMessage> {
    let original = reader
        .event(&room.room.id, id)?
        .context("message is unavailable in the local archive")?;
    ensure!(
        original.status == EventStatus::Readable,
        "message has no readable attachment"
    );
    if let Some((target, _)) = original.replacement()
        && let Some(target) = reader.event(&room.room.id, &target)?
        && target.edit_identity().accepts(&original.edit_identity())
    {
        return Ok(ResolvedMessage {
            event: original,
            edited: true,
        });
    }
    let identity = original.edit_identity();
    let mut latest = None;
    reader.visit_edits(&room.room.id, id, |event| {
        let candidate = event.edit_identity();
        if identity.select_replacement(&candidate, latest.as_ref().map(|(_, identity)| identity))
            == ReplacementDecision::Latest
        {
            latest = Some((event, candidate));
        }
        Ok(())
    })?;
    Ok(match latest {
        Some((event, _)) => ResolvedMessage {
            event,
            edited: true,
        },
        None => ResolvedMessage {
            event: original,
            edited: false,
        },
    })
}

async fn download<F, Fut>(event: &ResolvedMessage, fetch: F) -> Result<Vec<u8>>
where
    F: FnOnce(MediaRequestParameters) -> Fut,
    Fut: Future<Output = Result<Vec<u8>, SdkError>>,
{
    let content = event.content().raw;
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
    use std::{
        future::ready,
        io::{Cursor, Read},
        os::unix::fs::symlink,
    };

    use matrix_sdk::ruma::{event_id, room_id};
    use matrix_sdk_crypto::{AttachmentDecryptor, AttachmentEncryptor};
    use serde_json::json;

    use super::*;
    use crate::{
        archive::Archive,
        matrix::{Membership, RoomInfo},
    };

    #[tokio::test]
    async fn downloads_encrypted_media_and_rejects_oversized_descriptors() {
        let event = |content| {
            Event::from_raw(
                &room_id!("!room:example.test").to_owned(),
                json!({
                    "event_id": "$file", "sender": "@alice:example.test", "origin_server_ts": 1,
                    "type": "m.room.message", "content": content,
                }),
            )
            .unwrap()
            .unwrap()
        };
        let bytes = b"attachment contents";
        let mut clear = Cursor::new(bytes);
        let mut encryptor = AttachmentEncryptor::new(&mut clear);
        let mut ciphertext = Vec::new();
        encryptor.read_to_end(&mut ciphertext).unwrap();
        let descriptor = encryptor.finish();
        let mut file = serde_json::to_value(&descriptor).unwrap();
        file["url"] = json!("mxc://example.test/encrypted");
        let encrypted = ResolvedMessage {
            event: event(json!({"msgtype": "m.file", "file": file})),
            edited: false,
        };
        let downloaded = download(&encrypted, |request| async move {
            assert!(matches!(request.source, MediaSource::Encrypted(_)));
            let mut read = Cursor::new(ciphertext);
            let mut decryptor = AttachmentDecryptor::new(&mut read, descriptor).unwrap();
            let mut clear = Vec::new();
            decryptor.read_to_end(&mut clear).unwrap();
            Ok(clear)
        })
        .await
        .unwrap();
        assert_eq!(downloaded, bytes);

        let too_large = ResolvedMessage {
            event: event(json!({
                "msgtype": "m.file", "url": "mxc://example.test/large",
                "info": {"size": MAX_MEDIA_BYTES + 1}
            })),
            edited: false,
        };
        let error = download(&too_large, |_| async {
            panic!("Oversized attachment must be rejected before downloading");
        })
        .await
        .unwrap_err();
        assert!(error.to_string().contains("32 MiB"));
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
            "via": [], "space_children": [], "member_names": {},
        }))
        .unwrap();
        let mut archive = Archive::open(&root, account, homeserver.as_str()).unwrap();
        let publish = |archive: &mut Archive, id, timestamp, kind, content| {
            let run = archive
                .start(std::slice::from_ref(&room), false, None)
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
            "via": [], "space_children": [], "member_names": {},
        }))
        .unwrap();
        let mut archive = Archive::open(&root, account, "https://example.test/").unwrap();
        let run = archive
            .start(std::slice::from_ref(&room), false, None)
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
        let event = resolve_attachment(&snapshot, &room.id, event_id!("$original")).unwrap();
        assert_eq!(event.event.event_id, "$replacement");
        let bytes = download(&event, |request| {
            assert!(matches!(request.source, MediaSource::Plain(url) if url.as_str() == "mxc://example.test/replacement"));
            ready(Ok(b"downloaded".to_vec()))
        }).await.unwrap();
        let directory = temp.path().join("Downloads/matrix-export");
        let name = event.content().attachment_name();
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
    #[test]
    fn indexed_and_downloadable_content_agree_across_edits_and_redactions() {
        use crate::search;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("archive");
        let account = "@alice:example.test";
        let room: RoomInfo = serde_json::from_value(json!({
            "id": "!room:example.test", "name":"Room","membership":"joined",
            "via":[],"space_children":[],"member_names":{}
        }))
        .unwrap();
        let event = |id: &str, time: i64, sender: &str, kind: &str, content| {
            Event::from_raw(&room.id,json!({
                "event_id":id,"sender":sender,"origin_server_ts":time,"type":kind,"content":content
            })).unwrap().unwrap()
        };
        let attachment = |name: &str| json!({"msgtype":"m.file","body":name,"url":format!("mxc://example.test/{name}")});
        let edit = |name: &str, replacement| {
            let mut content = attachment(name);
            content["m.relates_to"] = json!({"rel_type":"m.replace","event_id":"$root"});
            content["m.new_content"] = replacement;
            content
        };
        let mut archive = Archive::open(&root, account, "https://example.test/").unwrap();
        let apply = |archive: &mut Archive, events: &[Event]| {
            let before = archive.published_snapshot().unwrap();
            let run = archive
                .start(std::slice::from_ref(&room), false, None)
                .unwrap();
            archive.commit_page(&run, &room.id, events, None).unwrap();
            archive.publish(&run, None).unwrap();
            let snapshot = archive.published_snapshot().unwrap().unwrap();
            search::advance_to(archive, before.as_ref(), &snapshot, None).unwrap();
            snapshot
        };
        let snapshot = apply(
            &mut archive,
            &[
                event(
                    "$root",
                    1,
                    account,
                    "m.room.message",
                    attachment("original"),
                ),
                event(
                    "$a",
                    2,
                    account,
                    "m.room.message",
                    edit("a-fallback", attachment("a")),
                ),
                event(
                    "$z",
                    2,
                    account,
                    "m.room.message",
                    edit("z-fallback", attachment("z")),
                ),
                event(
                    "$spoofed",
                    4,
                    "@bob:example.test",
                    "m.room.message",
                    edit("spoofed-fallback", attachment("spoofed")),
                ),
                event(
                    "$malformed",
                    5,
                    account,
                    "m.room.message",
                    edit("malformed-fallback", json!({"msgtype":"m.file"})),
                ),
                event(
                    "$wrong-type",
                    6,
                    account,
                    "m.sticker",
                    edit("sticker-fallback", attachment("sticker")),
                ),
            ],
        );
        let assert_attachment =
            |snapshot: &PublishedArchive, id: &EventId, selected: &str, name: &str| {
                let resolved = resolve_attachment(snapshot, &room.id, id).unwrap();
                assert_eq!(resolved.event.event_id.as_str(), selected);
                let content = resolved.content();
                assert_eq!(content.attachment_name(), Some(name));
                assert_eq!(content.raw["url"], format!("mxc://example.test/{name}"));
                let indexed = search::Reader::open(&root, None)
                    .unwrap()
                    .message(&room.id, id)
                    .unwrap()
                    .unwrap();
                assert!(indexed.attachment);
                assert_eq!(indexed.attachment_name.as_deref(), Some(name));
                assert_eq!(indexed.body, content.body());
            };
        assert_attachment(&snapshot, event_id!("$root"), "$z", "z");
        for (id, name) in [
            (event_id!("$spoofed"), "spoofed-fallback"),
            (event_id!("$malformed"), "malformed-fallback"),
            (event_id!("$wrong-type"), "sticker-fallback"),
        ] {
            assert_attachment(&snapshot, id, id.as_str(), name);
        }
        let snapshot = apply(
            &mut archive,
            &[event(
                "$redact-z",
                7,
                account,
                "m.room.redaction",
                json!({"redacts":"$z"}),
            )],
        );
        assert_attachment(&snapshot, event_id!("$root"), "$a", "a");
        let snapshot = apply(
            &mut archive,
            &[event(
                "$text",
                8,
                account,
                "m.room.message",
                edit(
                    "text-fallback",
                    json!({"msgtype":"m.text","body":"no attachment now"}),
                ),
            )],
        );
        assert!(resolve_attachment(&snapshot, &room.id, event_id!("$root")).is_err());
        let reader = search::Reader::open(&root, None).unwrap();
        let indexed = reader
            .message(&room.id, event_id!("$root"))
            .unwrap()
            .unwrap();
        assert!(indexed.edited && !indexed.attachment);
        assert_eq!(indexed.body, "no attachment now");
        drop(reader);
        let snapshot = apply(
            &mut archive,
            &[event(
                "$redact-root",
                9,
                account,
                "m.room.redaction",
                json!({"redacts":"$root"}),
            )],
        );
        assert!(resolve_attachment(&snapshot, &room.id, event_id!("$root")).is_err());
        let reader = search::Reader::open(&root, None).unwrap();
        let root_message = reader
            .message(&room.id, event_id!("$root"))
            .unwrap()
            .unwrap();
        assert_eq!(root_message.status, EventStatus::Redacted);
        assert!(root_message.body.is_empty() && !root_message.attachment);
        assert_attachment(&snapshot, event_id!("$a"), "$a", "a-fallback");
        let before = reader.timeline(&room.id, None, None).unwrap();
        drop(archive);
        search::rebuild_local(&root, None).unwrap();
        assert_eq!(
            search::Reader::open(&root, None)
                .unwrap()
                .timeline(&room.id, None, None)
                .unwrap(),
            before
        );
    }
}
