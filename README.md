# matrix-export: xapian index of your matrix messages and an MCP server

![Matrix Search in Emacs](screenshot.jpg)

Export the accessible history of a Matrix account locally and index it with the [xapian index](https://en.wikipedia.org/wiki/Xapian).

It discovers joined rooms and discoverable rooms you've left, including DMs and group rooms. The SQLite archive retains events from all senders, including edits and thread replies.

The tool includes matrix-search major mode for emacs, that can be used in a similar way notmuch works for mails.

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

Sync exports message history and attachment references. Download individual attachments on demand in Emacs or with `matrix-export attachment --room='!room:example.org' --event='$event'`. The command fetches the attachment from the homeserver using the saved Matrix session. Files go to `matrix-export` under the system Downloads directory, with `~/downloads` as the fallback. Use `--directory` to pick a different location outside the archive. Downloads have a two-minute budget and a 32 MiB size limit. The SDK buffers response bodies in memory, so downloads with missing or inaccurate size metadata can temporarily exceed that amount.

Network attachment requests wait up to three minutes for another download or sync using the same Matrix account profile.

Rerun the same command and options after Ctrl+C to resume. The exporter stores the Matrix sync token in its authoritative SQLite database. Once a token is available, it fetches history only for rooms with timeline or membership changes, new rooms, and rooms that need a retry. A sync without a saved token fetches a fresh room inventory and can stop history pagination at an archived boundary. Published history is visible through a consistent SQLite read transaction.

```sh
matrix-export --non-interactive
```

Run `matrix-export sync` for the same incremental export and search-index update. Use `--full` to look for older events that arrived behind the saved boundary or to retry historical decryption after importing keys. If a room scan fails or a refreshed room inventory omits an archived room, its previously published history stays available in the archive and search index. Invites skip history fetching and keep previously archived messages searchable. The published room summaries report rooms whose history could not be refreshed. Completed full room rescans can remove events no longer returned by the server, but retain previously decrypted content for events that are returned and cannot currently be decrypted. The latest valid advertised thread reply count is retained independently of the best-known decrypted content, with an older count used when the new observation has none. If a newly observed root has no valid count and an exhausted relations scan confirms no surviving replies, its historical fallback count is reset to zero. An explicit current positive count still requires that many replies. Only a validated numeric count is kept from bundled aggregations. Embedded event copies (including bundled edits and latest thread replies) are not retained in another event's metadata. Unknown counts and explicit zero counts remain distinct. Redactions always take precedence.

## Archive storage and maintenance

The archive stores committed events, room metadata, permanent redaction tombstones, the sync checkpoint and interrupted-run progress in `<output>/archive.sqlite3`. SQLite commits publish all visible changes and the checkpoint atomically. A token-only sync keeps the published revision and matching search index unchanged, as does a rescan whose effective event records differ only in JSON object key order. The database uses WAL mode; journal sidecars are normal while connections are active. Archive identity and the published revision can be inspected independently of event and room data. Export retains only room metadata from the previous publication while fetching history; after the commit, the explicit publication change set and a consistent read snapshot guide index advancement under the archive writer lock. Metadata-only changes do not reproject room events.

The current archive schema is **v8**. It stores a nullable thread count and validated thread-root and replacement-target facts separately from retained event records. In a pending run, a count is current only when a count was observed or reconciled during that run; the published count can be used as historical evidence without being copied into a pending observation. Content selection prefers redacted over readable over encrypted representations, with the latest observation winning ties. Thread counts do not participate in content ranking. The same relationship, replacement and attachment rules are used for search and attachment lookup.

Pending rooms persist a scan plan (preserve existing history, incremental with an optional archived boundary, or full) and a separate progress state. History starts without a cursor and advances with each committed page. Reaching the boundary or exhausting history transitions to thread backfill, not to completion. One rejected history cursor can restart pagination from the beginning, replaying the original sync timeline and retaining redaction tombstones. Thread pages remain staged on interruption; the active thread root stays durable until its relations query is exhausted. Resumption restarts that query and checks remaining gaps, even if a previous page already satisfied the advertised count. Only a successful thread completeness check marks a scanned room finished. An unchanged room is finished without a scan; inaccessible membership is skipped, while missing inventory or failed history records an error. Refreshed inventory can invalidate a previously finished pending scan if access or membership changes. Publication rejects unfinished rooms. Only a finished full scan replaces the archived event set; incremental and failed scans inherit and merge history, and skipped or unchanged rooms preserve history (including any newly observed redactions).

A v6 or v7 SQLite archive upgrades transactionally under the archive writer lock on the next sync, or offline on `matrix-export index rebuild` (`archive compact --apply` also upgrades). The v6-to-v7 step normalizes existing records and pending sync timeline checkpoints, derives event facts, and removes obsolete embedded aggregation payloads. The v7-to-v8 step replaces the pending-room flags with constrained scan plans and states. Legacy pagination-complete scans that required history resume at thread backfill, since v7 did not durably distinguish thread completion. Both steps retain the archive ID, published revision, sync token, pending run ID, pending cursor history and redaction tombstones. A failed migration transaction rolls back its changes; rerun the command after resolving the error. Published v7 archives remain readable without a migration because their published schema has not changed. Read-only commands on v6 report how to upgrade. Back up the database before upgrading if you need to return to an older binary, which cannot read v8. The existing v7 Xapian index format is unchanged. The older manifest/room-file formats are not supported by this exporter.

First-time initialization creates and commits a private temporary database before installing `archive.sqlite3` without replacing an existing file. Rerun the same sync command after an interruption; leftover `.archive-initializing-*` directories are ignored and can be removed or moved aside once all archive writers are stopped. Do not open those temporary databases as archives. If an older exporter left an empty or uninitialized `archive.sqlite3`, the exporter refuses to overwrite it or orphaned journal files. Stop all archive writers. Only if you have verified that the interrupted archive was brand new and contains no recoverable history, move the entire output directory to a separate private backup location and rerun sync with the original output path. If there is any doubt, preserve the directory and recover from a validated backup or use a new output directory.

```sh
matrix-export archive compact --dry-run
matrix-export archive compact --apply
```

Both commands work offline. Dry run reports SQLite and search sizes, page counts, reclaimable SQLite space and pending history. External backup sizes are reported on a best-effort basis for readable sibling directories named `<archive-directory>.legacy-*`; unscoped older backups are not attributed to the archive. Apply checkpoints and vacuums SQLite, preserving published and pending data. A stale search index or inaccessible external backup does not prevent compaction. If optional index-generation cleanup fails, compaction reports success and warns that the derived index should be rebuilt.

For a backup, stop writers and checkpoint the database before copying it, or use SQLite's online backup mechanism. A consistent `archive.sqlite3` is sufficient to rebuild search offline using `matrix-export index rebuild`. Keep the SDK profile and keyring separately if transferring authentication and encryption state. SQLite transaction recovery does not replace independent backups for physical corruption or deletion. Redactions remove readable content from the logical archive and index; older bytes may remain in retained backups, filesystem snapshots, WAL frames or free pages. Physical erasure requires a separate retention policy.


## Search and browse locally

```sh
matrix-export index rebuild   # Backfill or repair from the published archive
matrix-export search --query 'date:"yesterday"'
matrix-export message --room='!room:example.org' --event='$event'
```

These commands work offline using `--config` and `--output`. With an explicit output directory, an account setting is optional. An ordinary sync builds a missing index and updates it after each publication. The index includes messages and threads in the current cumulative archive, including rooms you have left that are still present. It shows metadata placeholders for redacted messages and encrypted events the exporter could not decrypt. Encrypted placeholders appear in threads when a valid thread relationship is visible in the encrypted event's metadata; that relationship is not authenticated decrypted content, and no encrypted body, edit, attachment or explicit reply preview is inferred from it.

The Xapian index is stored under `<output>/search/`. Treat it as private because readable messages from encrypted rooms are searchable. If the archive publishes before indexing finishes or indexing fails, local searches report a stale index. A subsequent sync or `matrix-export index rebuild` repairs it from the published archive. Failure to remove retired index generations after a successful build or update produces a warning without invalidating the current index.

Search requires index format v7. Use `matrix-export index rebuild` to rebuild an older index offline from a current archive, or let the next sync rebuild it. Synchronization reuses an already-current index without writing it, applies a delta only if the index matches the exact previous publication, and otherwise rebuilds a generation. An index for another account or homeserver requires explicit repair rather than automatic replacement.

Search validates the lightweight archive stamp and Xapian generation/native revision before and after each consistent read. Non-streaming reads may retry before returning a result; MCP continuations require their original revision. CLI streaming keeps one leased reader, validates before its first batch and at completion, and reports an index change rather than restarting the stream. Retired generations remain available to readers until their leases are released. Room metadata is loaded lazily and reused only within that read.

## Search from an agent with MCP

Register `matrix-export mcp` as a local stdio MCP server. Use absolute paths so the host can start it from any directory. For hosts that use an `mcpServers` configuration, add this entry.

```json
{
  "mcpServers": {
    "matrix-archive": {
      "command": "/absolute/path/to/matrix-export",
      "args": ["--config", "/absolute/path/to/matrix-export.toml", "mcp"]
    }
  }
}
```

You can also use `--output /absolute/path/to/matrix-archive` in place of `--config`. The server searches the local Xapian index and works offline. Sync the archive separately with `matrix-export sync`. New tool calls pick up the published index once indexing finishes. If the index is missing or remains stale, run `matrix-export index rebuild` with the same configuration. An account mismatch requires correcting the configured Matrix user or archive path.

| Tool | Arguments and results |
|---|---|
| `search_messages` | Pass `query`, an optional `limit` from 1 to 50 (default 20), and an optional `cursor`. Returns matching messages newest first. Each hit includes a room label and ID, sender name and ID, timestamp in milliseconds, thread root ID when applicable, and the message's permalink. |
| `get_message` | Pass the hit's `room_id` and `event_id`. Returns its indexed text and status. Long bodies set `body_truncated`. |

For example, pass `{"query":"decision room:\"Release Planning\" from:\"Alice\" date:\"last week\"","limit":10}` to `search_messages`. Use an empty query for the newest messages across all rooms. Pass a response's `next_cursor` with the same query to read the next page. A null cursor means the search is complete. If the server returns `stale_cursor` after an index update, repeat the query without the cursor.

The server accepts concurrent tool calls and queues them when its workers are occupied. Xapian operations run one at a time within the server process. The ten-second request deadline includes queue time.

The tools are read-only. The host and its model provider can receive the returned chat text, including decrypted messages and DMs. Register the archive with hosts you trust with that content.

## Browse in Emacs

Load `matrix-export.el` in Emacs 27 or later and run `M-x matrix-export`. If the binary or TOML config is outside the current directory, set their paths in your Emacs init file.

```elisp
(load-file "/path/to/matrix_export/matrix-export.el")
(setq matrix-export-program "/path/to/matrix_export/matrix-export"
      matrix-export-config-file "/path/to/matrix_export/matrix-export.toml")
```

The list opens in threaded view with all messages. The room column shows a space path when the archived room metadata includes one. Emacs uses the local index and works offline. Results appear as they arrive, so you can browse the newest rows while older rows are still loading.

Threaded view orders groups by their latest message, displays each root above its replies, and marks reply rows with `->`. Thread messages show their position and the total, such as `[1/15]`. Press **Tab** on a thread to fold or unfold its replies. Threads stay folded when results refresh. A search in this view includes the full local thread for each match. Press **t** to toggle to a collapsed view with one row per thread root, ordered by the root's timestamp (or the newest matching reply when the root is unavailable). Groups with equal ordering timestamps use descending room ID, then descending root event ID. Both indexed narrow lookups and chronological browsing follow this same ordering; MCP continues to return individual matching messages instead of expanding threads.

Press **n** in the results list to show the neighboring messages from the selected message’s room, including messages outside the thread or search. Newer context appears above the result group and older context below it. Each press expands the context one message farther in both directions.

Press **f** to replace the current search with all archived messages from the selected message’s room. The results use threaded view and keep saved folds.

The **From** column shows the sender's room display name when available. The preview shows both the display name and Matrix ID. When a name is unavailable, both views show the Matrix ID. Press **g** to collect display names for an existing archive.

Explicit reply previews show the referenced message above the reply, including replies within threads. Click the sender in the quote heading to open the referenced message.

Press **v** on a message in the results or preview to choose a viewer, download its attachment in the background, and open the file. Press Enter at the viewer prompt to use the suggested system opener. Set `matrix-export-download-directory` to change where the files are saved. If you signed in using `--homeserver`, set `matrix-export-homeserver` to the same URL.

Unread messages appear in bold. Preview a message or press **r** to mark it as read. Press **r** on a folded thread to mark its root and loaded replies as read. With a region selected, **r** marks the selected rows. Use **C-x h** then **r** to mark all loaded results, including folded replies. The local read state persists across sessions in `matrix-export-read.jsonl` under `user-emacs-directory`. Set `matrix-export-read-state-file` to use another path.

Press **s** to search, **Enter** to open the preview, and **g** to sync in the background and reload the current search. Sync failures and incomplete results show a short message in the minibuffer. Press **C-c l** to open the latest sync log and **q** to return. The current row is highlighted. **Up** and **Down** update the open preview while focus stays in the list. Use **C-x o** to focus the preview. **q** closes the preview from either pane. With the preview closed, **q** returns filtered results to All Messages and leaves All Messages open.

## Search queries

Use these queries in Emacs with **s** or with `./matrix-export search --query '…'`.
Press **Tab** in the Emacs search prompt to complete filter names and query operators.

| Query | Matches |
|---|---|
| `2026FL*` | Message text containing an indexed term that starts with `2026FL`, ignoring case |
| `from:"alice"` | A case-insensitive substring of the sender's display name or Matrix ID |
| `from:"@alice:example.org"` | Exact, case-sensitive Matrix sender ID |
| `room:"release planning"` | Rooms whose name contains that phrase, ignoring case |
| `room:!room:example.org` | The room with that exact Matrix room ID |
| `attachment:` | Messages with attachments |
| `attachment:"quarterly plan"` | Messages whose attachment filename contains that phrase, ignoring case |
| `attachment: report` | Messages with attachments whose indexed text matches `report` |
| `date:"2026-11-24"` | Messages on November 24 in your local time zone |
| `date:"yesterday..today"` | Messages on either of those two days |
| `date:"last week"` | Messages during the previous calendar week |
| `date:"two weeks ago.."` | Messages from the start of the calendar week two weeks ago onward |
| `date:"..2026-11"` | Messages up to and including the whole of November 2026 |
| `"meeting notes" from:"alice" date:"2026-11"` | Messages that match all three conditions |

`date:` uses the Matrix event timestamp. A single expression covers the time it describes. Range bounds include the full named day, month, year, or other time unit, and either bound may be omitted. ISO timestamps with an offset and Unix timestamps such as `date:@1700000000` are also accepted. Leap-second timestamps are rejected because Matrix event timestamps use Unix milliseconds. [Notmuch date and time search](https://notmuchmail.org/doc/latest/man7/notmuch-search-terms.html#date-and-time-search)

Adjacent calendar periods meet at midnight. If midnight repeats, they meet at its first occurrence. If the clocks skip midnight, they meet at the transition instant. A query for a repeated minute covers the interval from the start of its first occurrence through the end of its second. Add an explicit offset to select one occurrence.

`from:`, `date:`, `room:`, and `attachment:` are top-level filters. Filter names and operators are case-insensitive. Combine filters with spaces or `and`. Body expressions can use grouping, such as `(agenda or minutes) FROM:"alice" ROOM:"release planning"`. Quote words such as `"and"` to search for them literally. In Emacs a thread appears if any one message matches all conditions, and its other messages remain available in the thread.

Add a trailing `*` to an unquoted body term for prefix matching. For example, `2026FL* room:planning` combines a wildcard with a room filter. Each query can expand its wildcards to at most 256 indexed terms in total. Use longer prefixes or fewer wildcards if the query exceeds that limit.

Trailing wildcards on CJK and other text indexed as character n-grams return an error. Use a quoted phrase such as `"東京都"` to match contiguous characters.

A quoted room filter such as `room:"!alerts"` searches room names when the index has no room with that exact ID.

The search parser retains the original body spans for Xapian rather than reparsing its phrase or proximity grammar. Removing custom filter conjunctions requires a separate native syntax check of the original expression with filter operands. Date filters are resolved to half-open millisecond intervals against one reference time; MCP continuations retain that reference.

The native wildcard expansion deliberately retains Xapian's normalized wildcard leaves, including its checked query-description format, to preserve the linked library's case-folding, quoting and Unicode behavior. Replacing this with an independent prefix lexer would require a compatibility decision. Expansion remains explicitly bounded across the entire query, and tests cover the exact aggregate limit and n-gram rejection.

## Read the archive

The `rooms` table in `archive.sqlite3` contains room membership, date ranges, counts and problems. The `events` table stores normalized event records, ordered for traversal by server timestamp in milliseconds, then event ID. Each record includes the Matrix event and an export status. A redacted record may contain only the surviving metadata. An undecryptable record preserves the encrypted event.

History depends on what your account can access and what the homeserver retains. Pending invites and knocks are reported as skipped. The session and crypto store are outside the archive under the user's application state directory. The exporter uses the system keyring when `secret-tool` is available and falls back to a private session file.

| Exit status | Meaning |
|---|---|
| 0 | All attempted rooms were exported. |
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
