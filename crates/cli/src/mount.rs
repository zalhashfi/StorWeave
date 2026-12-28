//! `mount`: expose one backend as a read-only FUSE tree at `--mountpoint`.
//!
//! `--backend gdrive` (or `telegram`) selects the root of the tree. File bytes
//! are fetched lazily: the tree holds names and sizes only, and each read goes
//! through the block cache to a sync→async bridge (one worker task owns the
//! backend client). The Drive delta loop mutates the shared tree so remote
//! changes to mounted files appear without remounting.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

use storweave_backend_gdrive::ChangedFile;
use storweave_cache::DiskCache;
use storweave_core::dispatch::Dispatcher;
use storweave_core::error::StorWeaveError;
use storweave_core::scheduler::{Lane, Scheduler};
use storweave_fs_linux::lru::InodeCache;
use storweave_fs_linux::{ReadOnlyFs, VirtualTree, mount_readonly};

use crate::bridge::{BlockBridge, FetchRequest};

/// Options for `storweave mount`.
#[derive(Default)]
pub struct MountOptions {
    pub backend: String,
    pub mountpoint: PathBuf,
    pub drive_id: Option<String>,
    pub gdrive_secret: Option<PathBuf>,
    pub tg_session: Option<PathBuf>,
    pub tg_channel: Option<String>,
    pub tg_message: Option<i32>,
    pub tg_api_id: Option<i32>,
    pub tg_api_hash: Option<String>,
    pub lru_inodes: Option<usize>,
    pub cache_dir: Option<PathBuf>,
    pub cache_bytes: Option<u64>,
    pub writable: bool,
    pub db: Option<PathBuf>,
}

/// One root-level entry: the backend file id, its display name and its size.
/// No bytes are held in memory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub file_id: String,
    pub name: String,
    pub size: u64,
}

/// Block size used for the read-cache key and for backend range reads.
pub const BLOCK: u64 = 1024 * 1024;

/// Read `[offset, offset+size)` of one file through the block cache.
///
/// Blocks are `BLOCK` bytes, keyed by `(file_id, block_index)`; a miss is
/// filled from `fetch_block` and cached, so a partial read never pulls the
/// whole file into memory.
pub fn read_cached<B>(
    cache: Option<&DiskCache>,
    file_id: &str,
    size: u64,
    offset: u64,
    want: u32,
    fetch_block: B,
) -> Result<Vec<u8>, StorWeaveError>
where
    B: Fn(&str, u64, u64) -> Result<Vec<u8>, StorWeaveError>,
{
    if offset >= size || want == 0 {
        return Ok(Vec::new());
    }
    let end = (offset + want as u64).min(size);
    let mut out = Vec::with_capacity((end - offset) as usize);
    let mut cursor = offset;
    while cursor < end {
        let block_idx = cursor / BLOCK;
        let block_start = block_idx * BLOCK;
        let block_len = (size - block_start).min(BLOCK);
        let key = storweave_cache::BlockKey {
            file_id: file_id.to_string(),
            offset: block_idx,
        };
        let block = match cache.and_then(|c| c.get(&key)) {
            Some(bytes) => bytes,
            None => {
                let bytes = fetch_block(file_id, block_start, block_len)?;
                if let Some(cache) = cache {
                    let _ = cache.put(key, &bytes);
                }
                bytes
            }
        };
        let from = (cursor - block_start) as usize;
        let take_end = ((end - block_start) as usize).min(block.len());
        if from >= take_end {
            break;
        }
        out.extend_from_slice(&block[from..take_end]);
        cursor = block_start + take_end as u64;
    }
    Ok(out)
}

/// State shared between the FUSE read path and the delta loop.
pub struct Shared {
    pub tree: Arc<RwLock<VirtualTree>>,
    /// inode → backend file id
    pub by_ino: RwLock<HashMap<u64, String>>,
    /// backend file id → inode
    pub by_id: RwLock<HashMap<String, u64>>,
}

impl Shared {
    pub fn new(tree: Arc<RwLock<VirtualTree>>) -> Self {
        Self {
            tree,
            by_ino: RwLock::new(HashMap::new()),
            by_id: RwLock::new(HashMap::new()),
        }
    }

    /// Insert or update a mounted file under root, keeping the inode stable.
    pub fn upsert(&self, file_id: &str, name: &str, size: u64) -> u64 {
        let ino = {
            let mut tree = self.tree.write().expect("tree lock");
            tree.upsert_file(1, name, size)
        };
        self.by_ino
            .write()
            .expect("by_ino")
            .insert(ino, file_id.to_string());
        self.by_id
            .write()
            .expect("by_id")
            .insert(file_id.to_string(), ino);
        ino
    }

    /// Apply one delta batch to the mounted files. Changes to files that are
    /// not part of this mount are ignored; removals/trash remove the node.
    pub fn apply_delta(&self, changed: &[ChangedFile]) {
        for change in changed {
            let Some(ino) = self.by_id.read().expect("by_id").get(&change.id).copied() else {
                continue;
            };
            if change.removed || change.trashed {
                self.tree.write().expect("tree lock").remove(ino);
                self.by_ino.write().expect("by_ino").remove(&ino);
                self.by_id.write().expect("by_id").remove(&change.id);
                continue;
            }
            let size = change.size.and_then(|s| u64::try_from(s).ok()).unwrap_or(0);
            let name = change.name.clone().or_else(|| {
                let tree = self.tree.read().expect("tree lock");
                tree.node(ino).map(|n| n.name.clone())
            });
            if let Some(name) = name {
                // In-place update keeps the inode (open handles stay valid)
                // even when the file was renamed remotely.
                self.tree
                    .write()
                    .expect("tree lock")
                    .update_file(ino, &name, size);
            }
        }
    }
}

/// Build the virtual tree from root entries and mount it.
///
/// Reads go through `read_cached` (block granularity) to the bridge worker;
/// the optional `DiskCache` sits in front. `shared.tree` is shared so a delta
/// refresher can upsert/remove nodes while the mount is live.
pub async fn build_and_mount(
    entries: Vec<Entry>,
    bridge: BlockBridge,
    shared: Arc<Shared>,
    opts: &MountOptions,
) -> Result<(), StorWeaveError> {
    let mut dispatcher = Dispatcher::new();
    let prefix = match opts.backend.as_str() {
        "gdrive" => "GoogleDrive",
        "telegram" => "Telegram",
        other => {
            return Err(StorWeaveError::InvalidInput(format!(
                "unknown backend {other:?} (expected gdrive|telegram)"
            )));
        }
    };
    dispatcher.mount(prefix, opts.backend.clone());

    let mut total = 0u64;
    for entry in &entries {
        let virtual_path = format!("/{prefix}/{}", entry.name);
        let route = dispatcher.route(&virtual_path).ok_or_else(|| {
            StorWeaveError::InvalidInput(format!("no mount for {virtual_path}"))
        })?;
        let name = route.rest.rsplit('/').next().unwrap_or(route.backend);
        total += entry.size;
        shared.upsert(&entry.file_id, name, entry.size);
    }

    let cache = match &opts.cache_dir {
        Some(dir) => Some(Arc::new(
            DiskCache::open(
                dir,
                opts.cache_bytes
                    .unwrap_or(storweave_cache::DEFAULT_MAX_BYTES),
                storweave_cache::DEFAULT_TTL,
            )
            .map_err(|e| StorWeaveError::Transient(format!("cache open: {e}")))?,
        )),
        None => None,
    };

    let read_shared = Arc::clone(&shared);
    let fs = ReadOnlyFs::new_shared(
        Arc::clone(&shared.tree),
        move |ino, offset, size| {
            let file_id = read_shared
                .by_ino
                .read()
                .expect("by_ino")
                .get(&ino)
                .cloned()
                .ok_or_else(|| StorWeaveError::NotFound(format!("inode {ino}")))?;
            let total = read_shared
                .tree
                .read()
                .expect("tree lock")
                .node(ino)
                .map(|n| n.size)
                .unwrap_or(0);
            read_cached(
                cache.as_deref(),
                &file_id,
                total,
                offset,
                size,
                |id, start, len| bridge.fetch(id, start, len),
            )
        },
        total,
    )
    .with_inode_cache(InodeCache::new(
        opts.lru_inodes
            .unwrap_or(storweave_index::DEFAULT_LRU_INODES),
    ));

    let fs = if opts.writable {
        let db = opts.db.clone().ok_or_else(|| {
            StorWeaveError::InvalidInput("--db is required with --writable".into())
        })?;
        let index = storweave_index::Index::open(&db, 2)
            .map_err(|e| StorWeaveError::Transient(format!("open index: {e}")))?;
        let hook = write_hook(Arc::clone(&shared), index);
        fs.with_write_hook(hook)
    } else {
        fs
    };

    mount_readonly(fs, opts.mountpoint.clone())
        .await
        .map_err(|e| StorWeaveError::Transient(format!("mount: {e}")))
}

/// Build the write hook: translate each FUSE mutation into a durable
/// `write_ops` row before the caller sees success. Uploads happen later.
pub fn write_hook(
    shared: Arc<Shared>,
    index: storweave_index::Index,
) -> storweave_fs_linux::WriteHook {
    use storweave_fs_linux::WriteEvent;
    Arc::new(move |event: WriteEvent| {
        let writer = index.writer().clone();
        let (op, ino, parent, name, offset, size) = match &event {
            WriteEvent::Create { ino, parent, name } => {
                ("create", *ino, Some(*parent), Some(name.clone()), None, None)
            }
            WriteEvent::Write { ino, offset, len } => {
                ("write", *ino, None, None, Some(*offset), Some(*len))
            }
            WriteEvent::Truncate { ino, size } => ("write", *ino, None, None, Some(0), Some(*size)),
            WriteEvent::Rename {
                ino,
                newparent,
                newname,
            } => ("rename", *ino, Some(*newparent), Some(newname.clone()), None, None),
            WriteEvent::Unlink { ino, parent, name } => {
                ("unlink", *ino, Some(*parent), Some(name.clone()), None, None)
            }
            WriteEvent::Mkdir { ino, parent, name } => {
                ("mkdir", *ino, Some(*parent), Some(name.clone()), None, None)
            }
            WriteEvent::Rmdir { ino, parent, name } => {
                ("rmdir", *ino, Some(*parent), Some(name.clone()), None, None)
            }
        };
        let file_id = shared
            .by_ino
            .read()
            .expect("by_ino")
            .get(&ino)
            .cloned()
            .unwrap_or_else(|| format!("local-{ino}"));
        let op = storweave_index::WriteOp {
            op: op.to_string(),
            file_id,
            parent: parent.map(|p| p.to_string()),
            name,
            offset,
            size,
        };
        op.enqueue(&writer);
    })
}

/// Build a live Drive bridge worker plus the metadata needed for the tree.
async fn drive_live(
    opts: &MountOptions,
) -> Result<(Vec<Entry>, BlockBridge, Option<String>), StorWeaveError> {
    let Some(id) = &opts.drive_id else {
        return Ok((Vec::new(), empty_bridge(), None));
    };
    let mut config = storweave_backend_gdrive::OAuthConfig::drive_readonly();
    if let Some(secret) = &opts.gdrive_secret {
        config.client_secret_path = secret.clone();
    }
    let hub = storweave_backend_gdrive::build_hub(&config).await?;
    // `startPageToken` is taken BEFORE any listing so the delta loop can
    // resume from the first consistent point (DRV-04).
    let token = storweave_backend_gdrive::fetch_start_page_token(&hub).await?;
    let meta = storweave_backend_gdrive::file_metadata(&hub, id).await?;
    let entries = vec![Entry {
        file_id: meta.id.clone(),
        name: meta.name.clone(),
        size: meta.size,
    }];
    let bridge = BlockBridge::spawn(Scheduler::new(4, 2), move |req: FetchRequest| {
        let hub = hub.clone();
        async move {
            storweave_backend_gdrive::read_block(&hub, &req.file_id, req.start, req.len).await
        }
    });
    Ok((entries, bridge, Some(token)))
}

/// Build a live Telegram bridge worker plus metadata (no full download).
async fn telegram_live(
    opts: &MountOptions,
) -> Result<(Vec<Entry>, BlockBridge), StorWeaveError> {
    let (Some(session), Some(channel), Some(api_id)) =
        (&opts.tg_session, &opts.tg_channel, opts.tg_api_id)
    else {
        return Ok((Vec::new(), empty_bridge()));
    };
    if opts.tg_api_hash.is_none() {
        return Err(StorWeaveError::InvalidInput(
            "--tg-api-hash (or TG_API_HASH) is required for live Telegram".into(),
        ));
    }
    let message_id = opts.tg_message.ok_or_else(|| {
        StorWeaveError::InvalidInput("--tg-message is required for live Telegram".into())
    })?;
    let telegram = storweave_backend_telegram::Telegram::connect(session, api_id).await?;
    if !telegram.is_authorized().await? {
        return Err(StorWeaveError::Unauthorized(format!(
            "telegram session {session:?} is not signed in"
        )));
    }
    let peer = telegram.resolve_channel(channel).await?;
    let (name, size) = telegram.document_info(peer, message_id).await?;
    let entries = vec![Entry {
        file_id: message_id.to_string(),
        name,
        size,
    }];
    let telegram = Arc::new(telegram);
    let bridge = BlockBridge::spawn(Scheduler::new(4, 2), move |req: FetchRequest| {
        let telegram = Arc::clone(&telegram);
        async move {
            let id: i32 = req
                .file_id
                .parse()
                .map_err(|_| StorWeaveError::InvalidInput(format!("message id {}", req.file_id)))?;
            telegram.download_range(peer, id, req.start, req.len).await
        }
    });
    Ok((entries, bridge))
}

fn empty_bridge() -> BlockBridge {
    BlockBridge::spawn(Scheduler::new(1, 1), |_req| async { Ok(Vec::new()) })
}

/// Mount `opts.mountpoint`. A live Drive mount also runs the delta loop for
/// the lifetime of the mount; it mutates the shared tree on `Apply` and
/// re-anchors the token on `410`, and is aborted when the mount returns.
pub async fn run(opts: MountOptions) -> Result<(), StorWeaveError> {
    let tree = Arc::new(RwLock::new(VirtualTree::new()));
    let shared = Arc::new(Shared::new(tree));
    let (entries, bridge, token) = match opts.backend.as_str() {
        "gdrive" => drive_live(&opts).await?,
        "telegram" => {
            let (entries, bridge) = telegram_live(&opts).await?;
            (entries, bridge, None)
        }
        other => {
            return Err(StorWeaveError::InvalidInput(format!(
                "unknown backend {other:?} (expected gdrive|telegram)"
            )));
        }
    };
    let _delta = spawn_delta_loop(&opts, token, Arc::clone(&shared)).await?;
    let result = build_and_mount(entries, bridge, shared, &opts).await;
    if let Some(task) = _delta {
        task.abort();
    }
    result
}

/// Spawn the Drive delta loop when a live Drive mount has credentials.
/// `Apply` mutates the shared tree for mounted files; `410` re-anchors the
/// token and local state is kept.
pub async fn spawn_delta_loop(
    opts: &MountOptions,
    token: Option<String>,
    shared: Arc<Shared>,
) -> Result<Option<tokio::task::JoinHandle<()>>, StorWeaveError> {
    let (Some(token), true) = (token, opts.backend == "gdrive") else {
        return Ok(None);
    };
    let mut config = storweave_backend_gdrive::OAuthConfig::drive_readonly();
    if let Some(secret) = &opts.gdrive_secret {
        config.client_secret_path = secret.clone();
    }
    let hub = storweave_backend_gdrive::build_hub(&config).await?;
    let scheduler = Scheduler::new(4, 2);
    Ok(Some(tokio::spawn(async move {
        let _ = storweave_backend_gdrive::run_delta_loop(
            &hub,
            token,
            std::future::pending::<()>(),
            |outcome| {
                if let storweave_backend_gdrive::PollOutcome::Apply { changed, .. } = outcome {
                    // Background lane: a delta refresh must never take an
                    // interactive slot away from a read.
                    let _permit = scheduler.try_acquire(Lane::Background);
                    shared.apply_delta(&changed);
                }
            },
        )
        .await;
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn changed(id: &str, name: Option<&str>, size: Option<i64>, removed: bool) -> ChangedFile {
        ChangedFile {
            id: id.into(),
            name: name.map(str::to_string),
            parent_id: None,
            size,
            mime: None,
            trashed: false,
            removed,
            modified_at: None,
        }
    }

    fn shared() -> Arc<Shared> {
        Arc::new(Shared::new(Arc::new(RwLock::new(VirtualTree::new()))))
    }

    #[test]
    fn apply_delta_updates_size_and_removes_mounted_file() {
        let s = shared();
        let ino = s.upsert("f1", "a.txt", 10);
        s.apply_delta(&[changed("f1", Some("a.txt"), Some(42), false)]);
        assert_eq!(s.tree.read().unwrap().node(ino).unwrap().size, 42);

        s.apply_delta(&[changed("f1", None, None, true)]);
        assert!(s.tree.read().unwrap().node(ino).is_none());
        assert!(s.by_id.read().unwrap().is_empty());
    }

    #[test]
    fn apply_delta_ignores_unmounted_files() {
        let s = shared();
        let ino = s.upsert("f1", "a.txt", 10);
        s.apply_delta(&[changed("other", Some("b.txt"), Some(1), false)]);
        assert_eq!(s.tree.read().unwrap().children(1), &[ino]);
    }

    #[test]
    fn apply_delta_renames_keeps_inode() {
        let s = shared();
        let ino = s.upsert("f1", "old.txt", 10);
        s.apply_delta(&[changed("f1", Some("new.txt"), Some(10), false)]);
        let tree = s.tree.read().unwrap();
        assert_eq!(tree.node(ino).unwrap().name, "new.txt");
        assert_eq!(tree.lookup(1, "old.txt"), None);
    }

    #[test]
    fn partial_read_never_fetches_the_whole_file() {
        // 3 MiB file; ask for 10 bytes. Only the first 1 MiB block is fetched.
        let size = 3 * BLOCK;
        let fetches = std::cell::RefCell::new(Vec::new());
        let got = read_cached(None, "f1", size, 0, 10, |id, start, len| {
            fetches.borrow_mut().push((id.to_string(), start, len));
            Ok(vec![7u8; len as usize])
        })
        .unwrap();
        assert_eq!(got, vec![7u8; 10]);
        let fetches = fetches.borrow();
        assert_eq!(fetches.len(), 1, "only one block for a 10-byte read");
        assert_eq!(fetches[0].1, 0);
        assert_eq!(fetches[0].2, BLOCK);
    }

    #[test]
    fn cached_block_serves_second_read_without_refetch() {
        let dir = std::env::temp_dir().join(format!("sw-mount-cache-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cache = DiskCache::open(&dir, 8 * BLOCK, std::time::Duration::from_secs(60)).unwrap();
        let size = BLOCK * 2;
        let fetches = std::cell::RefCell::new(0u32);
        let fetch = |_: &str, _: u64, len: u64| {
            *fetches.borrow_mut() += 1;
            Ok(vec![9u8; len as usize])
        };

        let first = read_cached(Some(&cache), "f1", size, 4, 16, fetch).unwrap();
        let second = read_cached(Some(&cache), "f1", size, 8, 8, fetch).unwrap();
        assert_eq!(first, vec![9u8; 16]);
        assert_eq!(second, vec![9u8; 8]);
        assert_eq!(*fetches.borrow(), 1, "second read must hit the cache");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_past_end_returns_empty() {
        let got = read_cached(None, "f1", 10, 100, 10, |_, _, _| unreachable!()).unwrap();
        assert!(got.is_empty());
    }

    #[test]
    fn dispatcher_routes_entries_into_tree() {
        let mut d = Dispatcher::new();
        d.mount("GoogleDrive", "gdrive");
        let mut tree = VirtualTree::new();
        let virtual_path = "/GoogleDrive/a.txt";
        let route = d.route(virtual_path).unwrap();
        let name = route.rest.rsplit('/').next().unwrap_or(route.backend);
        let ino = tree.upsert_file(1, name, 2);
        let node = tree.node(ino).unwrap();
        assert_eq!(node.name, "a.txt");
        assert_eq!(node.size, 2);
        assert!(d.route("/Nope/a.txt").is_none());
    }

    #[test]
    fn write_hook_persists_ops_in_order_and_marks_done() {
        let dir = std::env::temp_dir().join(format!("sw-writehook-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let index = storweave_index::Index::open(dir.join("i.db"), 1).unwrap();
        let s = shared();
        let ino = s.upsert("f1", "a.txt", 4);
        let hook = write_hook(Arc::clone(&s), index.clone());
        hook(storweave_fs_linux::WriteEvent::Write {
            ino,
            offset: 0,
            len: 4,
        });
        hook(storweave_fs_linux::WriteEvent::Rename {
            ino,
            newparent: 1,
            newname: "b.txt".into(),
        });
        let pending = storweave_index::WriteOp::pending(index.reader());
        assert_eq!(pending.len(), 2);
        assert_eq!(pending[0].1.op, "write");
        assert_eq!(pending[0].1.file_id, "f1");
        assert_eq!(pending[0].1.offset, Some(0));
        assert_eq!(pending[0].1.size, Some(4));
        assert_eq!(pending[1].1.op, "rename");
        assert_eq!(pending[1].1.name.as_deref(), Some("b.txt"));
        storweave_index::WriteOp::mark_done(index.writer(), pending[0].0);
        assert_eq!(storweave_index::WriteOp::pending(index.reader()).len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn unknown_backend_is_rejected() {
        let opts = MountOptions {
            backend: "dropbox".into(),
            mountpoint: PathBuf::from("/tmp/x"),
            ..Default::default()
        };
        let err = run(opts).await.unwrap_err();
        assert!(matches!(err, StorWeaveError::InvalidInput(_)));
    }
}
