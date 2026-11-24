# matrix-export

Export the accessible history of a Matrix account to local files. One command discovers joined rooms and discoverable rooms you've left, including DMs and group rooms. Each room file includes messages from all senders, including retained edits and thread replies.

## Install and run

Build on Linux with Rust 1.92, C and C++17 toolchains, SQLite development libraries, `pkg-config`, and the Xapian development library. On Debian or Ubuntu, install `build-essential pkg-config libsqlite3-dev libxapian-dev`. On Arch Linux, install `base-devel sqlite xapian-core`.

```sh
cargo install --path . --locked
matrix-export
```

By default, the CLI reads `matrix-export.toml` in the current directory. Set the Matrix account and archive directory with these keys.

```toml
user = "@you:your-homeserver"
output = "./matrix-archive"
```

Use `--config path/to/export.toml` to select another file. A relative `output` in the file is resolved from that file's directory. The `--user` and `--output` flags override the corresponding settings. A relative `--output` is resolved from the current directory. If the default file is absent, supply both flags.

The first run prompts for the login supported by your homeserver. For browser sign-in, complete the sign-in in your browser and return to the terminal. Use `--homeserver https://matrix.example.org` if discovery cannot find the server. The command creates the output directory with private permissions. An existing output directory must be private.

Ordinary exports use the SDK's saved room keys and download available keys from an already unlocked Matrix backup. When a room rotates its encryption key, the exporter can use the new room key as soon as the device receives it through sync or can download it from that backup.

If you replace the backup recovery key or the export reports missing room keys, run `matrix-export --recover-keys --full`. Choose `b` to unlock the current backup or `i` to import a passphrase-protected room-key export from Element or another device. The SDK stores the recovered keys in its encrypted local store. `--full` retries old history after recovery. Use `--non-interactive` for unattended runs with a saved session.

Use `--include-media` to download attachments through Matrix. Downloads run one at a time with a two-minute budget per attachment. The CLI skips attachments whose declared size exceeds 32 MiB and rejects oversized responses before saving them. The SDK buffers response bodies in memory, so downloads with missing or inaccurate size metadata can temporarily exceed that amount.

Rerun the same command and options after Ctrl+C to resume. With an existing archive, repeat exports are incremental by default. The exporter saves the Matrix sync token in its local staging database. Once a token is available, it fetches history only for rooms with timeline or membership changes, new rooms, and rooms that need a retry. Older archives do one boundary-based pass to acquire their first token. Each published snapshot contains cumulative history, and earlier snapshots remain available.

```sh
matrix-export --non-interactive
```

Run `matrix-export sync` for the same incremental export and search-index update. Use `--full` to look for older events that arrived behind the saved boundary or to retry historical decryption after importing keys. The manifest records the base run ID for incremental exports.

## Search and browse locally

```sh
matrix-export index rebuild   # Backfill or repair from the published archive
matrix-export tui
```

Both commands work offline using `--config` and `--output`. With an explicit output directory, an account setting is optional. An ordinary sync builds a missing index and updates it after each publication. The index includes messages and threads in the current cumulative archive, including rooms you have left that are still present. It shows metadata placeholders for redacted messages and encrypted events the exporter could not decrypt.

The TUI starts with a room picker. Press **Enter** to open a room or show details for a selected message. Use **↑/↓** or **j/k** to scroll and **Page Up/Page Down** to load more. Use **F** in the room picker to filter by name or room ID. Use **/** for global search, **s** for the current room, and **f** to filter by an exact Matrix sender ID. Search supports quoted phrases and uppercase `AND`, `OR`, and `NOT`.

Press **r** to see the message in its room timeline and **t** to open its thread. The details show the room, the thread where applicable, and the selected message's own Matrix permalink. Press **y** to copy the permalink in terminals that support OSC 52, or select the URL in the details. **Tab** switches between the list and details, **Esc** goes back, **g** opens the room picker, **F5** refreshes, and **q** or **Ctrl+C** exits.

The Xapian index is stored under `<output>/.export/search/`. Treat it as private because readable messages from encrypted rooms are searchable. If the archive publishes before indexing finishes or indexing fails, the TUI detects the stale index. A subsequent sync or `matrix-export index rebuild` repairs it from the published archive.

## Browse in Emacs

Load `matrix-export.el` in Emacs 27 or later and run `M-x matrix-export`. If the binary or TOML config is outside the current directory, set their paths in your Emacs init file.

```elisp
(load-file "/path/to/matrix_export/matrix-export.el")
(setq matrix-export-program "/path/to/matrix_export/matrix-export"
      matrix-export-config-file "/path/to/matrix_export/matrix-export.toml")
```

The list opens in threaded view with all messages. The room column shows a space path when the archived room metadata includes one. The mode uses the same local index as the TUI and works offline. Results appear as they arrive, so you can browse the newest rows while older rows are still loading.

Threaded view orders groups by their latest message, displays each root above its replies, and marks reply rows with `->`. Thread messages show their position and the total, such as `[1/15]`. Press **Tab** on a thread to fold or unfold its replies. Threads stay folded when results refresh. A search in this view includes the full local thread for each match. Press **t** to toggle to a collapsed view with one row per thread root, newest first.

The **From** column shows the sender's room display name when available. The preview shows both the display name and Matrix ID. When a name is unavailable, both views show the Matrix ID. Press **g** to collect display names for an existing archive.

Unread messages appear in bold. Preview a message or press **r** to mark it as read. With a region selected, **r** marks the selected rows. Use **C-x h** then **r** to mark all loaded results, including folded replies. The local read state persists across sessions in `matrix-export-read.jsonl` under `user-emacs-directory`. Set `matrix-export-read-state-file` to use another path.

Press **s** to search, **Enter** to open the preview, and **g** to sync in the background and reload the current search. Sync failures and incomplete results show a short message in the minibuffer. Press **C-c l** to open the latest sync log and **q** to return. The current row is highlighted. **Up** and **Down** update the open preview while focus stays in the list. Use **C-x o** to focus the preview. **q** closes the preview from either pane. With the preview closed, **q** returns filtered results to All Messages and leaves All Messages open.

## Search queries

Use these queries in Emacs with **s**, in the TUI search prompt, or with `./matrix-export search --query '…'`.

| Query | Matches |
|---|---|
| `from:"alice"` | A case-insensitive substring of the sender's display name or Matrix ID |
| `from:"@alice:example.org"` | Messages from that Matrix ID |
| `date:"2026-11-24"` | Messages on November 24 in your local time zone |
| `date:"yesterday..today"` | Messages on either of those two days |
| `date:"last week"` | Messages during the previous calendar week |
| `date:"two weeks ago.."` | Messages from the start of the calendar week two weeks ago onward |
| `date:"..2026-11"` | Messages up to and including the whole of November 2026 |
| `"meeting notes" from:"alice" date:"2026-11"` | Messages that match all three conditions |

`date:` uses the Matrix event timestamp. A single expression covers the time it describes. Range bounds include the full named day, month, year, or other time unit, and either bound may be omitted. ISO timestamps with an offset and Unix timestamps such as `date:@1700000000` are also accepted. [Notmuch date and time search](https://notmuchmail.org/doc/latest/man7/notmuch-search-terms.html#date-and-time-search)

`from:` and `date:` are top-level filters. Combine them with spaces or `AND`. Body expressions can still use grouping, such as `(agenda OR minutes) from:"alice"`. In Emacs a thread appears if any one message matches all conditions, and its other messages remain available in the thread.

## Read the archive

Open `matrix-archive/manifest.json` for room membership, date ranges, counts, output paths, and problems. Follow its relative paths to the room JSON Lines files. Records are ordered by server timestamp in milliseconds, then by event ID. Each record includes the Matrix event and an export status. A redacted record may contain only the surviving metadata. An undecryptable record preserves the encrypted event. With media enabled, the manifest links to a media index that maps room and event IDs to local files or download errors.

History depends on what your account can access and what the homeserver retains. Pending invites and knocks are reported as skipped. The session and crypto store are outside the archive under the user's application state directory. The exporter uses the system keyring when `secret-tool` is available and falls back to a private session file.

| Exit status | Meaning |
|---|---|
| 0 | All attempted rooms and requested downloads completed. |
| 1 | Fatal error or invalid arguments. |
| 2 | The archive was published with inaccessible rooms, missing keys, or other incomplete results. |
| 130 | Interrupted. Run the same command to resume. |

## Verify locally

```sh
cargo fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo test --locked unix_http_fixture_exports_rooms_and_reuses_session -- --ignored
```

The final command runs the local Matrix HTTP fixture on a Unix-domain socket. Live account acceptance additionally requires the exporting account's sign-in and access to the homeserver.
