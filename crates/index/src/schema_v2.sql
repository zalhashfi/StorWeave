-- StorWeave index schema v2: persistent write-back queue.
-- Every local write through FUSE is recorded here before it is uploaded.

CREATE TABLE IF NOT EXISTS write_ops (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    op            TEXT NOT NULL
                  CHECK (op IN ('create', 'write', 'truncate', 'rename', 'unlink', 'mkdir', 'rmdir')),
    file_id       TEXT NOT NULL,
    parent        TEXT,
    name          TEXT,
    offset        INTEGER,
    size          INTEGER,
    state         TEXT NOT NULL DEFAULT 'pending'
                  CHECK (state IN ('pending', 'running', 'failed', 'done')),
    created_at    INTEGER NOT NULL DEFAULT (unixepoch())
);
CREATE INDEX IF NOT EXISTS write_ops_state_idx ON write_ops(state);
