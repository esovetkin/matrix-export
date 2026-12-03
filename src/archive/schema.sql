CREATE TABLE archive_state (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    archive_id TEXT NOT NULL UNIQUE,
    account TEXT NOT NULL,
    homeserver TEXT NOT NULL,
    revision TEXT,
    sync_token TEXT,
    recovery_error TEXT,
    published_at_ms INTEGER
);
CREATE TABLE rooms (
    room_id TEXT PRIMARY KEY,
    info TEXT NOT NULL,
    status TEXT NOT NULL,
    error TEXT,
    done INTEGER NOT NULL CHECK (done IN (0,1)),
    events INTEGER NOT NULL CHECK (events >= 0),
    messages INTEGER NOT NULL CHECK (messages >= 0),
    undecryptable INTEGER NOT NULL CHECK (undecryptable >= 0),
    oldest_event_ts INTEGER,
    newest_event_ts INTEGER
) WITHOUT ROWID;
CREATE TABLE events (
    room_id TEXT NOT NULL REFERENCES rooms(room_id),
    event_id TEXT NOT NULL,
    timestamp INTEGER NOT NULL,
    rank INTEGER NOT NULL CHECK (rank IN (0,1,2)),
    record TEXT NOT NULL CHECK (json_valid(record)),
    thread_count INTEGER CHECK (thread_count IS NULL OR (rank<2 AND typeof(thread_count)='integer' AND thread_count>=0)),
    thread_root TEXT CHECK (thread_root IS NULL OR (rank<2 AND thread_root<>event_id)),
    replacement_target TEXT CHECK (replacement_target IS NULL OR (rank=1 AND replacement_target<>event_id)),
    PRIMARY KEY (room_id,event_id)
) WITHOUT ROWID;
CREATE INDEX event_order ON events(room_id,timestamp,event_id);
CREATE INDEX event_replacements ON events(room_id,replacement_target) WHERE replacement_target IS NOT NULL;
CREATE TABLE redactions (
    room_id TEXT NOT NULL REFERENCES rooms(room_id),
    target TEXT NOT NULL,
    PRIMARY KEY (room_id,target)
) WITHOUT ROWID;
CREATE TABLE pending_run (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    run_id TEXT NOT NULL UNIQUE,
    base_revision TEXT,
    started_at_ms INTEGER NOT NULL,
    full_scan INTEGER NOT NULL CHECK (full_scan IN (0,1)),
    sync_token TEXT
);
CREATE TABLE pending_rooms (
    room_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES pending_run(run_id) ON DELETE CASCADE,
    info TEXT NOT NULL,
    plan TEXT NOT NULL CHECK (plan IN ('preserve','incremental','full')),
    boundary TEXT CHECK (boundary IS NULL OR plan='incremental'),
    state TEXT NOT NULL CHECK (state IN ('history','threads','finished','skipped','failed')),
    cursor TEXT CHECK (cursor IS NULL OR state='history'),
    thread_root TEXT CHECK (thread_root IS NULL OR state='threads'),
    restart_used INTEGER NOT NULL DEFAULT 0 CHECK (restart_used IN (0,1) AND (restart_used=0 OR state='history')),
    error TEXT CHECK ((error IS NOT NULL) = (state='failed')),
    sync_events TEXT NOT NULL DEFAULT '[]',
    CHECK (plan!='preserve' OR state NOT IN ('history','threads')),
    CHECK (state!='skipped' OR plan='preserve')
) WITHOUT ROWID;
CREATE TABLE pending_events (
    room_id TEXT NOT NULL REFERENCES pending_rooms(room_id) ON DELETE CASCADE,
    event_id TEXT NOT NULL,
    timestamp INTEGER NOT NULL,
    rank INTEGER NOT NULL CHECK (rank IN (0,1,2)),
    record TEXT NOT NULL CHECK (json_valid(record)),
    thread_count INTEGER CHECK (thread_count IS NULL OR (rank<2 AND typeof(thread_count)='integer' AND thread_count>=0)),
    thread_root TEXT CHECK (thread_root IS NULL OR (rank<2 AND thread_root<>event_id)),
    replacement_target TEXT CHECK (replacement_target IS NULL OR (rank=1 AND replacement_target<>event_id)),
    PRIMARY KEY (room_id,event_id)
) WITHOUT ROWID;
CREATE INDEX pending_event_order ON pending_events(room_id,timestamp,event_id);
CREATE TABLE pending_redactions (
    room_id TEXT NOT NULL REFERENCES pending_rooms(room_id) ON DELETE CASCADE,
    target TEXT NOT NULL,
    PRIMARY KEY (room_id,target)
) WITHOUT ROWID;
CREATE TABLE pending_cursors (
    room_id TEXT NOT NULL REFERENCES pending_rooms(room_id) ON DELETE CASCADE,
    token TEXT NOT NULL,
    PRIMARY KEY (room_id,token)
) WITHOUT ROWID;
