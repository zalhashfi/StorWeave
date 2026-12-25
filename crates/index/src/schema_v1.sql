-- StorWeave index schema v1.
-- All timestamps are unix seconds. `id` is the backend-native id or a local UUID.

CREATE TABLE IF NOT EXISTS accounts (
    id            TEXT PRIMARY KEY,
    backend       TEXT NOT NULL CHECK (backend IN ('gdrive', 'telegram')),
    label         TEXT NOT NULL,
    email         TEXT,
    needs_reauth  INTEGER NOT NULL DEFAULT 0,
    quota_limit   INTEGER,
    quota_usage   INTEGER,
    quota_checked_at INTEGER,
    created_at    INTEGER NOT NULL DEFAULT (unixepoch())
);

CREATE TABLE IF NOT EXISTS files (
    id            TEXT PRIMARY KEY,
    parent_id     TEXT REFERENCES files(id) ON DELETE CASCADE,
    name          TEXT NOT NULL,
    kind          TEXT NOT NULL CHECK (kind IN ('file', 'dir')),
    size          INTEGER NOT NULL DEFAULT 0,
    mime          TEXT,
    etag          TEXT,
    backend       TEXT NOT NULL,
    account_id    TEXT REFERENCES accounts(id),
    modified_at   INTEGER,
    trashed       INTEGER NOT NULL DEFAULT 0,
    updated_at    INTEGER NOT NULL DEFAULT (unixepoch())
);
CREATE INDEX IF NOT EXISTS files_parent_idx ON files(parent_id);
CREATE INDEX IF NOT EXISTS files_backend_idx ON files(backend);

CREATE TABLE IF NOT EXISTS chunks (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    file_id       TEXT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    part_idx      INTEGER NOT NULL,
    byte_offset   INTEGER NOT NULL,
    size          INTEGER NOT NULL,
    backend       TEXT NOT NULL,
    account_id    TEXT REFERENCES accounts(id),
    remote_ref    TEXT NOT NULL,
    checksum      TEXT,
    UNIQUE (file_id, part_idx)
);

CREATE TABLE IF NOT EXISTS cache_entries (
    path          TEXT PRIMARY KEY,
    size          INTEGER NOT NULL,
    last_access   INTEGER NOT NULL,
    pinned        INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS offline_marks (
    file_id       TEXT PRIMARY KEY REFERENCES files(id) ON DELETE CASCADE,
    local_path    TEXT NOT NULL,
    remote_etag   TEXT,
    pinned_at     INTEGER NOT NULL DEFAULT (unixepoch())
);

CREATE TABLE IF NOT EXISTS sync_state (
    scope         TEXT PRIMARY KEY,
    page_token    TEXT,
    last_sync_at  INTEGER,
    last_error    TEXT
);

CREATE TABLE IF NOT EXISTS upload_queue (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    file_id       TEXT NOT NULL REFERENCES files(id) ON DELETE CASCADE,
    state         TEXT NOT NULL DEFAULT 'pending'
                  CHECK (state IN ('pending', 'running', 'failed', 'done')),
    attempts      INTEGER NOT NULL DEFAULT 0,
    last_error    TEXT,
    created_at    INTEGER NOT NULL DEFAULT (unixepoch()),
    updated_at    INTEGER NOT NULL DEFAULT (unixepoch())
);

CREATE TABLE IF NOT EXISTS orphan_gc_queue (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    backend       TEXT NOT NULL,
    account_id    TEXT REFERENCES accounts(id),
    remote_ref    TEXT NOT NULL,
    created_at    INTEGER NOT NULL DEFAULT (unixepoch())
);
