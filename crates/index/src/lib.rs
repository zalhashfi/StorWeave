//! SQLite WAL index: one dedicated writer thread (mpsc channel) plus a pool of
//! read-only connections. Forward-only migrations with a pre-migration backup.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rusqlite::Connection;
use tokio::sync::{mpsc, oneshot};

pub use schema::LruBound;

mod migrations;
mod schema;

/// Latest schema version known to this build.
pub const SCHEMA_VERSION: i32 = 3;

/// Default number of inode entries kept in RAM by the LRU cache.
pub const DEFAULT_LRU_INODES: usize = 50_000;

type Job = Box<dyn FnOnce(&mut Connection) + Send>;

/// Writer side: every mutation goes through the single writer thread.
#[derive(Clone)]
pub struct Writer {
    tx: mpsc::UnboundedSender<Job>,
}

impl Writer {
    /// Run `f` on the writer thread with the exclusive connection.
    pub async fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> T + Send + 'static,
    ) -> T {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(Box::new(move |conn| {
                let _ = reply_tx.send(f(conn));
            }))
            .expect("writer thread is gone");
        reply_rx.await.expect("writer dropped the reply")
    }

    /// Blocking variant for sync callers (the FUSE callbacks). Do not call
    /// this from inside a Tokio worker thread.
    pub fn call_blocking<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> T + Send + 'static,
    ) -> T {
        let (reply_tx, reply_rx) = std::sync::mpsc::sync_channel(1);
        self.tx
            .send(Box::new(move |conn| {
                let _ = reply_tx.send(f(conn));
            }))
            .expect("writer thread is gone");
        reply_rx.recv().expect("writer dropped the reply")
    }
}

/// One queued local write, recorded before it is uploaded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteOp {
    pub op: String,
    pub file_id: String,
    pub parent: Option<String>,
    pub name: Option<String>,
    pub offset: Option<u64>,
    pub size: Option<u64>,
}

impl WriteOp {
    /// Persist this op as `pending`. Returns the row id.
    pub fn enqueue(&self, writer: &Writer) -> i64 {
        let op = self.clone();
        writer.call_blocking(move |conn| {
            conn.execute(
                "INSERT INTO write_ops (op, file_id, parent, name, offset, size) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                rusqlite::params![
                    op.op,
                    op.file_id,
                    op.parent,
                    op.name,
                    op.offset.map(|v| v as i64),
                    op.size.map(|v| v as i64)
                ],
            )
            .expect("insert write_ops");
            conn.last_insert_rowid()
        })
    }

    /// Pending ops in insertion order, oldest first.
    pub fn pending(reader: &Reader) -> Vec<(i64, WriteOp)> {
        reader.call(|conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT id, op, file_id, parent, name, offset, size \
                     FROM write_ops WHERE state = 'pending' ORDER BY id",
                )
                .expect("prepare pending write_ops");
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        WriteOp {
                            op: row.get(1)?,
                            file_id: row.get(2)?,
                            parent: row.get(3)?,
                            name: row.get(4)?,
                            offset: row.get::<_, Option<i64>>(5)?.map(|v| v as u64),
                            size: row.get::<_, Option<i64>>(6)?.map(|v| v as u64),
                        },
                    ))
                })
                .expect("query pending write_ops");
            rows.map(Result::unwrap).collect()
        })
    }

    /// Mark one op done (after the upload succeeded).
    pub fn mark_done(writer: &Writer, id: i64) {
        writer.call_blocking(move |conn| {
            conn.execute("UPDATE write_ops SET state = 'done' WHERE id = ?1", [id])
                .expect("mark write_op done");
        });
    }
}

/// One locally modified file waiting to be uploaded. The bytes live in the
/// staging store on disk; this row is the durable work list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirtyFile {
    pub ino: u64,
    /// Remote file id when this is an edit of an existing file; `None` for a
    /// file created locally.
    pub remote_id: Option<String>,
    pub name: String,
    pub size: u64,
    /// True when bytes changed locally (create/write/truncate); false for a
    /// rename-only edit of an existing remote file.
    pub content_dirty: bool,
    /// Remote size when the local edit started (blocks past this are zeros).
    pub base_size: Option<u64>,
    /// Remote version marker at edit start (conflict detection).
    pub base_etag: Option<String>,
    pub state: String,
    pub attempts: i64,
    pub last_error: Option<String>,
    /// Resumable upload session URL (Drive), persisted so a restart resumes.
    pub upload_url: Option<String>,
    /// Bytes already confirmed for that session.
    pub upload_offset: u64,
}

impl DirtyFile {
    /// Insert or update the row for `ino` as a content edit (`pending`).
    /// Keeps `upload_url` only when the same remote id is edited again.
    pub fn upsert_content(writer: &Writer, row: &DirtyFile) {
        let row = row.clone();
        writer.call_blocking(move |conn| {
            conn.execute(
                "INSERT INTO dirty_files \
                   (ino, remote_id, name, size, content_dirty, base_size, base_etag, state, upload_url) \
                 VALUES (?1, ?2, ?3, ?4, 1, ?5, ?6, 'pending', ?7) \
                 ON CONFLICT(ino) DO UPDATE SET \
                   remote_id = excluded.remote_id, \
                   name = excluded.name, \
                   size = excluded.size, \
                   content_dirty = 1, \
                   base_size = COALESCE(dirty_files.base_size, excluded.base_size), \
                   base_etag = COALESCE(dirty_files.base_etag, excluded.base_etag), \
                   state = 'pending', \
                   upload_url = NULL, \
                   upload_offset = 0, \
                   updated_at = unixepoch()",
                rusqlite::params![
                    row.ino as i64,
                    row.remote_id,
                    row.name,
                    row.size as i64,
                    row.base_size.map(|v| v as i64),
                    row.base_etag,
                    row.upload_url
                ],
            )
            .expect("upsert dirty_files");
        });
    }

    /// Record a rename of an existing remote file. If a content edit is
    /// already queued the new name is applied to it; otherwise a metadata-only
    /// row (`content_dirty = 0`) is created.
    pub fn upsert_meta(writer: &Writer, ino: u64, remote_id: Option<&str>, name: &str, size: u64) {
        let remote_id = remote_id.map(str::to_string);
        let name = name.to_string();
        writer.call_blocking(move |conn| {
            conn.execute(
                "INSERT INTO dirty_files (ino, remote_id, name, size, content_dirty, state) \
                 VALUES (?1, ?2, ?3, ?4, 0, 'pending') \
                 ON CONFLICT(ino) DO UPDATE SET \
                   remote_id = COALESCE(excluded.remote_id, dirty_files.remote_id), \
                   name = excluded.name, \
                   size = CASE WHEN dirty_files.content_dirty = 0 \
                               THEN excluded.size ELSE dirty_files.size END, \
                   state = 'pending', \
                   updated_at = unixepoch()",
                rusqlite::params![ino as i64, remote_id, name, size as i64],
            )
            .expect("upsert dirty_files meta");
        });
    }

    /// Remove the row (file was deleted locally or the upload committed).
    pub fn remove(writer: &Writer, ino: u64) {
        writer.call_blocking(move |conn| {
            conn.execute("DELETE FROM dirty_files WHERE ino = ?1", [ino as i64])
                .expect("delete dirty_files");
        });
    }

    /// Rows in `pending` state, oldest first.
    pub fn pending(reader: &Reader) -> Vec<DirtyFile> {
        reader.call(|conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT ino, remote_id, name, size, content_dirty, base_size, base_etag, \
                            state, attempts, last_error, upload_url, upload_offset \
                     FROM dirty_files WHERE state = 'pending' ORDER BY updated_at, ino",
                )
                .expect("prepare pending dirty_files");
            let rows = stmt
                .query_map([], |row| {
                    Ok(DirtyFile {
                        ino: row.get::<_, i64>(0)? as u64,
                        remote_id: row.get(1)?,
                        name: row.get(2)?,
                        size: row.get::<_, i64>(3)? as u64,
                        content_dirty: row.get::<_, i64>(4)? != 0,
                        base_size: row.get::<_, Option<i64>>(5)?.map(|v| v as u64),
                        base_etag: row.get(6)?,
                        state: row.get(7)?,
                        attempts: row.get(8)?,
                        last_error: row.get(9)?,
                        upload_url: row.get(10)?,
                        upload_offset: row.get::<_, i64>(11)? as u64,
                    })
                })
                .expect("query pending dirty_files");
            rows.map(Result::unwrap).collect()
        })
    }

    /// Rows that still need work (`pending`, `failed` or a crashed `running`).
    /// Used on mount start to restore the tree and staging entries.
    pub fn unfinished(reader: &Reader) -> Vec<DirtyFile> {
        reader.call(|conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT ino, remote_id, name, size, content_dirty, base_size, base_etag, \
                            state, attempts, last_error, upload_url, upload_offset \
                     FROM dirty_files WHERE state IN ('pending', 'failed', 'running') \
                     ORDER BY updated_at, ino",
                )
                .expect("prepare unfinished dirty_files");
            let rows = stmt
                .query_map([], |row| {
                    Ok(DirtyFile {
                        ino: row.get::<_, i64>(0)? as u64,
                        remote_id: row.get(1)?,
                        name: row.get(2)?,
                        size: row.get::<_, i64>(3)? as u64,
                        content_dirty: row.get::<_, i64>(4)? != 0,
                        base_size: row.get::<_, Option<i64>>(5)?.map(|v| v as u64),
                        base_etag: row.get(6)?,
                        state: row.get(7)?,
                        attempts: row.get(8)?,
                        last_error: row.get(9)?,
                        upload_url: row.get(10)?,
                        upload_offset: row.get::<_, i64>(11)? as u64,
                    })
                })
                .expect("query unfinished dirty_files");
            rows.map(Result::unwrap).collect()
        })
    }

    /// Reset rows left `running` by a crashed process back to `pending`.
    /// Returns the number reset.
    pub fn recover_running(writer: &Writer) -> usize {
        writer.call_blocking(|conn| {
            conn.execute(
                "UPDATE dirty_files SET state = 'pending', updated_at = unixepoch() \
                 WHERE state = 'running'",
                [],
            )
            .expect("recover dirty_files")
        })
    }

    /// Put a row back to `pending` (transient failure, will retry).
    pub fn mark_pending(writer: &Writer, ino: u64) {
        writer.call_blocking(move |conn| {
            conn.execute(
                "UPDATE dirty_files SET state = 'pending', updated_at = unixepoch() \
                 WHERE ino = ?1",
                [ino as i64],
            )
            .expect("mark dirty_file pending");
        });
    }

    /// Mark one row `running` (an upload attempt is starting).
    pub fn mark_running(writer: &Writer, ino: u64) {
        writer.call_blocking(move |conn| {
            conn.execute(
                "UPDATE dirty_files SET state = 'running', attempts = attempts + 1, \
                 updated_at = unixepoch() WHERE ino = ?1",
                [ino as i64],
            )
            .expect("mark dirty_file running");
        });
    }

    /// Record the last error without changing the state (a transient failure
    /// stays `pending` so the next pass retries it).
    pub fn set_error(writer: &Writer, ino: u64, err: &str) {
        let err = err.to_string();
        writer.call_blocking(move |conn| {
            conn.execute(
                "UPDATE dirty_files SET last_error = ?2, updated_at = unixepoch() \
                 WHERE ino = ?1",
                rusqlite::params![ino as i64, err],
            )
            .expect("set dirty_file error");
        });
    }

    /// Mark one row `failed` with the last error (retryable later).
    pub fn mark_failed(writer: &Writer, ino: u64, err: &str) {
        let err = err.to_string();
        writer.call_blocking(move |conn| {
            conn.execute(
                "UPDATE dirty_files SET state = 'failed', last_error = ?2, \
                 updated_at = unixepoch() WHERE ino = ?1",
                rusqlite::params![ino as i64, err],
            )
            .expect("mark dirty_file failed");
        });
    }

    /// Persist the resumable upload session (URL + confirmed offset).
    pub fn set_upload_session(writer: &Writer, ino: u64, url: Option<&str>, offset: u64) {
        let url = url.map(str::to_string);
        writer.call_blocking(move |conn| {
            conn.execute(
                "UPDATE dirty_files SET upload_url = ?2, upload_offset = ?3 WHERE ino = ?1",
                rusqlite::params![ino as i64, url, offset as i64],
            )
            .expect("set upload session");
        });
    }

    /// Re-key a row to a new inode (staged blocks were moved to match).
    pub fn rekey(writer: &Writer, old_ino: u64, new_ino: u64) {
        writer.call_blocking(move |conn| {
            conn.execute(
                "UPDATE dirty_files SET ino = ?1 WHERE ino = ?2",
                rusqlite::params![new_ino as i64, old_ino as i64],
            )
            .expect("rekey dirty_file");
        });
    }

    /// Record the remote id after a create (so later edits update it).
    pub fn set_remote(writer: &Writer, ino: u64, remote_id: &str) {
        let remote_id = remote_id.to_string();
        writer.call_blocking(move |conn| {
            conn.execute(
                "UPDATE dirty_files SET remote_id = ?2 WHERE ino = ?1",
                rusqlite::params![ino as i64, remote_id],
            )
            .expect("set remote id");
        });
    }
}

/// One part of a multi-part Telegram upload (`chunks` table, schema v1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chunk {
    pub file_id: String,
    pub part_idx: i64,
    pub byte_offset: u64,
    pub size: u64,
    pub remote_ref: String,
}

impl Chunk {
    /// Replace every stored part of `file_id` with `parts` in one transaction.
    /// Also ensures the parent `files` row exists (chunks reference it).
    pub fn replace(writer: &Writer, file_id: &str, name: &str, total_size: u64, parts: &[Chunk]) {
        let file_id = file_id.to_string();
        let name = name.to_string();
        let parts = parts.to_vec();
        writer.call_blocking(move |conn| {
            let tx = conn.transaction().expect("chunks tx");
            tx.execute(
                "INSERT INTO files (id, name, kind, size, backend) \
                 VALUES (?1, ?2, 'file', ?3, 'telegram') \
                 ON CONFLICT(id) DO UPDATE SET name = excluded.name, size = excluded.size",
                rusqlite::params![file_id, name, total_size as i64],
            )
            .expect("upsert chunk parent file");
            tx.execute("DELETE FROM chunks WHERE file_id = ?1", [&file_id])
                .expect("delete chunks");
            for part in &parts {
                tx.execute(
                    "INSERT INTO chunks \
                       (file_id, part_idx, byte_offset, size, backend, remote_ref) \
                     VALUES (?1, ?2, ?3, ?4, 'telegram', ?5)",
                    rusqlite::params![
                        file_id,
                        part.part_idx,
                        part.byte_offset as i64,
                        part.size as i64,
                        part.remote_ref
                    ],
                )
                .expect("insert chunk");
            }
            tx.commit().expect("commit chunks");
        });
    }

    /// Parts of `file_id`, ascending by `part_idx`.
    pub fn list(reader: &Reader, file_id: &str) -> Vec<Chunk> {
        let file_id = file_id.to_string();
        reader.call(|conn| {
            let mut stmt = conn
                .prepare(
                    "SELECT file_id, part_idx, byte_offset, size, remote_ref \
                     FROM chunks WHERE file_id = ?1 ORDER BY part_idx",
                )
                .expect("prepare chunks");
            let rows = stmt
                .query_map([&file_id], |row| {
                    Ok(Chunk {
                        file_id: row.get(0)?,
                        part_idx: row.get(1)?,
                        byte_offset: row.get::<_, i64>(2)? as u64,
                        size: row.get::<_, i64>(3)? as u64,
                        remote_ref: row.get(4)?,
                    })
                })
                .expect("query chunks");
            rows.map(Result::unwrap).collect()
        })
    }

    /// Drop all parts of `file_id` (delete / copy-on-write cleanup).
    pub fn remove(writer: &Writer, file_id: &str) {
        let file_id = file_id.to_string();
        writer.call_blocking(move |conn| {
            conn.execute("DELETE FROM chunks WHERE file_id = ?1", [&file_id])
                .expect("remove chunks");
        });
    }
}

/// One entry of the orphan cleanup queue (remote files to delete after a
/// copy-on-write replace or a failed upload).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Orphan {
    pub id: i64,
    pub backend: String,
    pub remote_ref: String,
}

impl Orphan {
    /// Queue a remote reference for deletion. Duplicates are kept (harmless)
    /// because a failed delete leaves the row for the next pass.
    pub fn enqueue(writer: &Writer, backend: &str, remote_ref: &str) {
        let backend = backend.to_string();
        let remote_ref = remote_ref.to_string();
        writer.call_blocking(move |conn| {
            conn.execute(
                "INSERT INTO orphan_gc_queue (backend, remote_ref) VALUES (?1, ?2)",
                rusqlite::params![backend, remote_ref],
            )
            .expect("enqueue orphan");
        });
    }

    /// All queued orphans, oldest first.
    pub fn list(reader: &Reader) -> Vec<Orphan> {
        reader.call(|conn| {
            let mut stmt = conn
                .prepare("SELECT id, backend, remote_ref FROM orphan_gc_queue ORDER BY id")
                .expect("prepare orphan_gc_queue");
            let rows = stmt
                .query_map([], |row| {
                    Ok(Orphan {
                        id: row.get(0)?,
                        backend: row.get(1)?,
                        remote_ref: row.get(2)?,
                    })
                })
                .expect("query orphan_gc_queue");
            rows.map(Result::unwrap).collect()
        })
    }

    /// Delete one processed row.
    pub fn remove(writer: &Writer, id: i64) {
        writer.call_blocking(move |conn| {
            conn.execute("DELETE FROM orphan_gc_queue WHERE id = ?1", [id])
                .expect("delete orphan");
        });
    }
}

/// Reader side: a small pool of read-only connections.
#[derive(Clone)]
pub struct Reader {
    pool: Arc<Mutex<Vec<Connection>>>,
    cond: Arc<std::sync::Condvar>,
}

impl Reader {
    /// Run `f` on a pooled read-only connection, waiting for one to be free
    /// instead of panicking when the pool is exhausted.
    pub fn call<T>(&self, f: impl FnOnce(&Connection) -> T) -> T {
        let conn = {
            let mut pool = self.pool.lock().expect("reader pool poisoned");
            while pool.is_empty() {
                pool = self.cond.wait(pool).expect("reader pool poisoned");
            }
            pool.pop().expect("pool was non-empty")
        };
        let out = f(&conn);
        let mut pool = self.pool.lock().expect("reader pool poisoned");
        pool.push(conn);
        self.cond.notify_one();
        out
    }
}

/// Handle to the opened index. Cloning is cheap; the writer thread lives until
/// every clone is dropped.
#[derive(Clone)]
pub struct Index {
    writer: Writer,
    reader: Reader,
    path: Arc<PathBuf>,
}

impl Index {
    /// Open (or create) the database at `path`, apply forward-only migrations,
    /// and start the single writer thread plus `readers` read-only connections.
    pub fn open(path: impl AsRef<Path>, readers: usize) -> Result<Self, IndexError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut conn = Connection::open(&path)?;
        configure(&conn)?;
        migrations::migrate(&mut conn, &path)?;

        let (tx, mut rx) = mpsc::unbounded_channel::<Job>();
        std::thread::Builder::new()
            .name("storweave-index-writer".into())
            .spawn(move || {
                while let Some(job) = rx.blocking_recv() {
                    job(&mut conn);
                }
            })?;

        let mut pool = Vec::with_capacity(readers.max(1));
        for _ in 0..readers.max(1) {
            let conn = Connection::open(&path)?;
            conn.execute_batch("PRAGMA query_only = ON;")?;
            conn.busy_timeout(Duration::from_secs(5))?;
            pool.push(conn);
        }

        Ok(Self {
            writer: Writer { tx },
            reader: Reader {
                pool: Arc::new(Mutex::new(pool)),
                cond: Arc::new(std::sync::Condvar::new()),
            },
            path: Arc::new(path),
        })
    }

    pub fn writer(&self) -> &Writer {
        &self.writer
    }

    pub fn reader(&self) -> &Reader {
        &self.reader
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

fn configure(conn: &Connection) -> Result<(), IndexError> {
    conn.busy_timeout(Duration::from_secs(5))?;
    conn.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = NORMAL;
         PRAGMA foreign_keys = ON;",
    )?;
    Ok(())
}

#[derive(Debug, thiserror::Error)]
pub enum IndexError {
    #[error("sqlite: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("schema version {found} is newer than this build supports ({supported})")]
    SchemaTooNew { found: i32, supported: i32 },
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::params;

    fn tmp_db(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("storweave-index-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("index.db")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn concurrent_readers_and_writer_burst() {
        let path = tmp_db("concurrent");
        let index = Index::open(&path, 4).unwrap();

        let writer = index.writer().clone();
        let reader = index.reader().clone();

        let mut readers = Vec::new();
        for r in 0..4 {
            let reader = reader.clone();
            readers.push(tokio::spawn(async move {
                for _ in 0..200 {
                    let n: i64 = reader.call(|c| {
                        c.query_row("SELECT COUNT(*) FROM files", [], |row| row.get(0))
                            .unwrap()
                    });
                    assert!(n >= 0, "reader {r} saw {n}");
                }
            }));
        }

        for i in 0..200 {
            writer
                .call(move |c| {
                    c.execute(
                        "INSERT INTO files (id, parent_id, name, kind, size, backend) VALUES (?1, NULL, ?2, 'file', 0, 'local')",
                        params![format!("f{i}"), format!("file-{i}")],
                    )
                    .unwrap();
                })
                .await;
        }

        for r in readers {
            r.await.unwrap();
        }
        let n: i64 = reader.call(|c| {
            c.query_row("SELECT COUNT(*) FROM files", [], |row| row.get(0))
                .unwrap()
        });
        assert_eq!(n, 200);
    }

    #[test]
    fn migration_creates_backup_and_rejects_downgrade() {
        let path = tmp_db("migration");
        // v0: an existing database with no schema_version yet.
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch("CREATE TABLE legacy (id INTEGER PRIMARY KEY);")
                .unwrap();
        }
        let mut conn = Connection::open(&path).unwrap();
        configure(&conn).unwrap();
        migrations::migrate(&mut conn, &path).unwrap();

        let version: i32 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
        assert!(
            path.with_extension("db.bak-v0").exists(),
            "backup .db.bak missing"
        );

        // A newer database must be rejected rather than downgraded.
        let newer = tmp_db("newer");
        {
            let conn = Connection::open(&newer).unwrap();
            conn.execute_batch("PRAGMA user_version = 99;").unwrap();
        }
        let mut conn = Connection::open(&newer).unwrap();
        let err = migrations::migrate(&mut conn, &newer).unwrap_err();
        assert!(matches!(err, IndexError::SchemaTooNew { found: 99, .. }));
    }

    #[test]
    fn schema_has_all_core_tables() {
        let path = tmp_db("tables");
        let index = Index::open(&path, 1).unwrap();
        let names: Vec<String> = index.reader().call(|c| {
            let mut stmt = c
                .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
                .unwrap();
            let rows = stmt.query_map([], |row| row.get::<_, String>(0)).unwrap();
            rows.map(Result::unwrap).collect()
        });
        for table in [
            "accounts",
            "files",
            "chunks",
            "cache_entries",
            "offline_marks",
            "sync_state",
            "upload_queue",
            "orphan_gc_queue",
        ] {
            assert!(names.iter().any(|n| n == table), "missing table {table}");
        }
        assert_eq!(LruBound::default().max_entries, DEFAULT_LRU_INODES);
    }
}
