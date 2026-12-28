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
pub const SCHEMA_VERSION: i32 = 2;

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
        let dir = std::env::temp_dir().join(format!("storweave-index-{name}-{}", std::process::id()));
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
            conn.execute_batch("CREATE TABLE legacy (id INTEGER PRIMARY KEY);").unwrap();
        }
        let mut conn = Connection::open(&path).unwrap();
        configure(&conn).unwrap();
        migrations::migrate(&mut conn, &path).unwrap();

        let version: i32 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
        assert!(path.with_extension("db.bak-v0").exists(), "backup .db.bak missing");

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
