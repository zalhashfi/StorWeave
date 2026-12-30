-- StorWeave index schema v3: durable upload state for locally modified files.
-- One row per inode that has staged bytes or metadata changes waiting to be
-- uploaded. The bytes themselves live in the staging store on disk; this table
-- is the work list (and survives a crash/restart).

CREATE TABLE IF NOT EXISTS dirty_files (
    ino           INTEGER PRIMARY KEY,
    remote_id     TEXT,
    name          TEXT NOT NULL,
    size          INTEGER NOT NULL,
    -- 1 when bytes changed locally (create/write/truncate); 0 for a rename-only
    -- edit of an existing remote file.
    content_dirty INTEGER NOT NULL DEFAULT 0,
    -- Size of the remote file when the local edit started. Blocks past this
    -- length are zeros; blocks before it (not staged locally) are fetched
    -- from the remote when uploading a truncate/extend.
    base_size     INTEGER,
    -- Remote version (Drive md5Checksum/modifiedTime) at edit start, used to
    -- detect a remote change before overwriting (conflict copy).
    base_etag     TEXT,
    state         TEXT NOT NULL DEFAULT 'pending'
                  CHECK (state IN ('pending', 'running', 'failed', 'done')),
    attempts      INTEGER NOT NULL DEFAULT 0,
    last_error    TEXT,
    upload_url    TEXT,
    -- Bytes the server confirmed for the resumable session in upload_url.
    upload_offset INTEGER NOT NULL DEFAULT 0,
    updated_at    INTEGER NOT NULL DEFAULT (unixepoch())
);
CREATE INDEX IF NOT EXISTS dirty_files_state_idx ON dirty_files(state);
