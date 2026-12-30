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
    /// Version marker for conflict detection (`None` for Telegram).
    pub etag: Option<String>,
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
    /// backend file id → version marker (etag) captured at mount/list time,
    /// used as `base_etag` for conflict detection.
    pub etags: RwLock<HashMap<String, String>>,
}

impl Shared {
    pub fn new(tree: Arc<RwLock<VirtualTree>>) -> Self {
        Self {
            tree,
            by_ino: RwLock::new(HashMap::new()),
            by_id: RwLock::new(HashMap::new()),
            etags: RwLock::new(HashMap::new()),
        }
    }

    /// Map an existing inode to a backend file id (used when restoring a
    /// dirty file after a restart).
    pub fn bind(&self, ino: u64, file_id: &str) {
        self.by_ino
            .write()
            .expect("by_ino")
            .insert(ino, file_id.to_string());
        self.by_id
            .write()
            .expect("by_id")
            .insert(file_id.to_string(), ino);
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

    /// Reflect an upload commit: re-bind the inode to the new remote id
    /// (Telegram copy-on-write / conflict copy), refresh its etag, and apply
    /// a new name/size (conflict copies are renamed to `<name> (conflict ...)`).
    pub fn apply_commit(&self, commit: &crate::upload::Commit) {
        let mut by_ino = self.by_ino.write().expect("by_ino");
        let mut by_id = self.by_id.write().expect("by_id");
        if let Some(old) = &commit.old_remote_id {
            if old != &commit.remote_id {
                by_id.remove(old);
                self.etags.write().expect("etags").remove(old);
            }
        }
        by_ino.insert(commit.ino, commit.remote_id.clone());
        by_id.insert(commit.remote_id.clone(), commit.ino);
        if let Some(etag) = &commit.etag {
            self.etags
                .write()
                .expect("etags")
                .insert(commit.remote_id.clone(), etag.clone());
        }
        self.tree
            .write()
            .expect("tree lock")
            .update_file(commit.ino, &commit.name, commit.size);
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
    live: LiveBackend,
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
        let route = dispatcher
            .route(&virtual_path)
            .ok_or_else(|| StorWeaveError::InvalidInput(format!("no mount for {virtual_path}")))?;
        let name = route.rest.rsplit('/').next().unwrap_or(route.backend);
        total += entry.size;
        shared.upsert(&entry.file_id, name, entry.size);
        if let Some(etag) = &entry.etag {
            shared
                .etags
                .write()
                .expect("etags")
                .insert(entry.file_id.clone(), etag.clone());
        }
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
    let read_cache = cache.clone();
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
                read_cache.as_deref(),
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

    let mut fs = fs;
    let mut worker: Option<tokio::task::JoinHandle<()>> = None;
    if opts.writable {
        let db = opts.db.clone().ok_or_else(|| {
            StorWeaveError::InvalidInput("--db is required with --writable".into())
        })?;
        let index = storweave_index::Index::open(&db, 2)
            .map_err(|e| StorWeaveError::Transient(format!("open index: {e}")))?;
        let staging = storweave_cache::StagingStore::open(
            crate::upload::staging_dir(&db),
            storweave_fs_linux::LOCAL_BLOCK,
        )
        .map_err(|e| StorWeaveError::Transient(format!("staging open: {e}")))?;

        // Crash recovery: rows left `running` go back to `pending`, then
        // every unfinished row is re-attached to the tree and staging store.
        storweave_index::DirtyFile::recover_running(index.writer());
        restore_dirty_files(&shared, &staging, &index, &fs);
        fs = fs.with_dirty_store(Arc::new(staging.clone()));
        let backend_name: &'static str = match opts.backend.as_str() {
            "telegram" => "telegram",
            _ => "gdrive",
        };
        let hook = write_hook(
            Arc::clone(&shared),
            index.clone(),
            staging.clone(),
            backend_name,
        );
        fs = fs.with_write_hook(hook);

        let backend = upload_backend(live, &index);
        if let Some(backend) = backend {
            let cache_for_worker = cache.clone();
            let index = index.clone();
            let worker_shared = Arc::clone(&shared);
            worker = Some(tokio::spawn(async move {
                loop {
                    let commits = crate::upload::run_pass(
                        &index,
                        backend.as_ref(),
                        &staging,
                        cache_for_worker.as_deref(),
                        crate::upload::now_unix(),
                    )
                    .await;
                    for commit in &commits {
                        worker_shared.apply_commit(commit);
                    }
                    crate::upload::drain_orphans(&index, backend.as_ref()).await;
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                }
            }));
        }
    }

    let result = mount_readonly(fs, opts.mountpoint.clone())
        .await
        .map_err(|e| StorWeaveError::Transient(format!("mount: {e}")));
    if let Some(worker) = worker {
        worker.abort();
    }
    result
}

/// Re-attach unfinished `dirty_files` rows after a restart: restore the tree
/// node with its original inode, bind the remote id, and mark the local
/// bytes as staged. A restored inode that collides with a remote entry is
/// re-keyed (staging dir + row) so nothing is overwritten.
fn restore_dirty_files(
    shared: &Shared,
    staging: &storweave_cache::StagingStore,
    index: &storweave_index::Index,
    fs: &ReadOnlyFs<impl Fn(u64, u64, u32) -> Result<Vec<u8>, StorWeaveError> + Send + Sync>,
) {
    for row in storweave_index::DirtyFile::unfinished(index.reader()) {
        let mut ino = row.ino;
        // The same remote file may already be listed in the fresh tree under
        // a different inode. Re-key the staged bytes to that inode so the
        // restored edit attaches to the visible entry instead of shadowing it.
        if let Some(remote_id) = &row.remote_id {
            if let Some(listed) = shared.by_id.read().expect("by_id").get(remote_id).copied() {
                if listed != ino {
                    let _ = staging.rename_file(ino, listed);
                    storweave_index::DirtyFile::rekey(index.writer(), ino, listed);
                    ino = listed;
                }
            }
        }
        // Collision with an unrelated tree node: allocate a fresh inode and
        // move the staged bytes + row to it.
        let collides = {
            let tree = shared.tree.read().expect("tree lock");
            tree.node(ino).is_some()
        } && shared.by_ino.read().expect("by_ino").get(&ino)
            != row.remote_id.as_ref();
        if collides {
            let fresh = shared.tree.write().expect("tree lock").alloc_ino();
            let _ = staging.rename_file(ino, fresh);
            storweave_index::DirtyFile::rekey(index.writer(), ino, fresh);
            ino = fresh;
        }
        {
            let mut tree = shared.tree.write().expect("tree lock");
            tree.restore_file(ino, 1, &row.name, row.size);
        }
        if let Some(remote_id) = &row.remote_id {
            shared.bind(ino, remote_id);
        }
        fs.restore_local(ino, row.base_size);
    }
}

/// Build the upload backend for a writable mount from the live client
/// handles already created for the mount. `None` when the mount is offline
/// (no live credentials): writes stay staged.
fn upload_backend(
    live: LiveBackend,
    index: &storweave_index::Index,
) -> Option<Arc<dyn crate::upload::UploadBackend>> {
    match live {
        LiveBackend::None => None,
        LiveBackend::Drive(hub, parent) => Some(Arc::new(crate::upload::DriveBackend::new(
            *hub,
            index.clone(),
            parent,
        ))),
        LiveBackend::Telegram(telegram, peer) => Some(Arc::new(
            crate::upload::TelegramBackend::new(telegram, peer, index.clone()),
        )),
    }
}

/// Build the write hook: translate each FUSE mutation into a durable
/// `write_ops` row and a `dirty_files` row before the caller sees success.
/// Uploads happen later in the background worker.
pub fn write_hook(
    shared: Arc<Shared>,
    index: storweave_index::Index,
    staging: storweave_cache::StagingStore,
    backend_name: &'static str,
) -> storweave_fs_linux::WriteHook {
    use storweave_fs_linux::WriteEvent;
    use storweave_index::DirtyFile;
    Arc::new(move |event: WriteEvent| {
        let writer = index.writer().clone();
        let (op, ino, parent, name, offset, size) = match &event {
            WriteEvent::Create { ino, parent, name } => (
                "create",
                *ino,
                Some(*parent),
                Some(name.clone()),
                None,
                None,
            ),
            WriteEvent::Write {
                ino, offset, len, ..
            } => ("write", *ino, None, None, Some(*offset), Some(*len)),
            WriteEvent::Truncate { ino, size, .. } => {
                ("truncate", *ino, None, None, None, Some(*size))
            }
            WriteEvent::Rename {
                ino,
                newparent,
                newname,
            } => (
                "rename",
                *ino,
                Some(*newparent),
                Some(newname.clone()),
                None,
                None,
            ),
            WriteEvent::Unlink { ino, parent, name } => (
                "unlink",
                *ino,
                Some(*parent),
                Some(name.clone()),
                None,
                None,
            ),
            WriteEvent::Mkdir { ino, parent, name } => {
                ("mkdir", *ino, Some(*parent), Some(name.clone()), None, None)
            }
            WriteEvent::Rmdir { ino, parent, name } => {
                ("rmdir", *ino, Some(*parent), Some(name.clone()), None, None)
            }
        };
        let remote_id = shared.by_ino.read().expect("by_ino").get(&ino).cloned();
        let node = shared.tree.read().expect("tree lock").node(ino).cloned();
        let file_id = remote_id.clone().unwrap_or_else(|| format!("local-{ino}"));
        let write_op = storweave_index::WriteOp {
            op: op.to_string(),
            file_id,
            parent: parent.map(|p| p.to_string()),
            name: name.clone(),
            offset,
            size,
        };
        write_op.enqueue(&writer);

        // The upload work list: one row per inode, carrying the staged bytes'
        // metadata. `base_size`/`base_etag` are captured once (COALESCE in
        // upsert_content keeps the original base across repeated edits).
        match &event {
            WriteEvent::Create { ino, name, .. } => {
                DirtyFile::upsert_content(
                    &writer,
                    &DirtyFile {
                        ino: *ino,
                        remote_id: None,
                        name: name.clone(),
                        size: 0,
                        content_dirty: true,
                        base_size: Some(0),
                        base_etag: None,
                        state: "pending".into(),
                        attempts: 0,
                        last_error: None,
                        upload_url: None,
                        upload_offset: 0,
                    },
                );
            }
            WriteEvent::Write { ino, old_size, .. }
            | WriteEvent::Truncate { ino, old_size, .. } => {
                let current = node.clone();
                let (name, size) = match &current {
                    Some(n) => (n.name.clone(), n.size),
                    None => (format!("file-{ino}"), *old_size),
                };
                // Capture the remote version at the first edit so a later
                // remote change is detected before overwriting.
                let base_etag = remote_id
                    .as_deref()
                    .and_then(|id| shared.etags.read().expect("etags").get(id).cloned());
                DirtyFile::upsert_content(
                    &writer,
                    &DirtyFile {
                        ino: *ino,
                        remote_id: remote_id.clone(),
                        name,
                        size,
                        content_dirty: true,
                        base_size: Some(*old_size),
                        base_etag,
                        state: "pending".into(),
                        attempts: 0,
                        last_error: None,
                        upload_url: None,
                        upload_offset: 0,
                    },
                );
            }
            WriteEvent::Rename { ino, newname, .. } => {
                let size = node.as_ref().map(|n| n.size).unwrap_or(0);
                DirtyFile::upsert_meta(&writer, *ino, remote_id.as_deref(), newname, size);
            }
            WriteEvent::Unlink { ino, .. } | WriteEvent::Rmdir { ino, .. } => {
                DirtyFile::remove(&writer, *ino);
                let _ = staging.remove_file(*ino);
                if let Some(remote_id) = &remote_id {
                    // Remote object must be deleted after the local unlink;
                    // queued as an orphan so a crash still cleans it up. A
                    // multi-part Telegram file has one message per part.
                    let refs = if backend_name == "telegram" {
                        let parts = storweave_index::Chunk::list(index.reader(), remote_id);
                        if parts.is_empty() {
                            vec![remote_id.clone()]
                        } else {
                            parts.into_iter().map(|p| p.remote_ref).collect()
                        }
                    } else {
                        vec![remote_id.clone()]
                    };
                    for reference in refs {
                        storweave_index::Orphan::enqueue(&writer, backend_name, &reference);
                    }
                }
            }
            WriteEvent::Mkdir { .. } => {}
        }
    })
}

/// Live client handles built once per mount and reused by the upload worker
/// (a second Telegram connect would open a second session/pool).
pub enum LiveBackend {
    None,
    Drive(Box<storweave_backend_gdrive::DriveHubT>, Option<String>),
    Telegram(
        Arc<storweave_backend_telegram::Telegram>,
        storweave_backend_telegram::PeerRef,
    ),
}

/// Build a live Drive bridge worker plus the metadata needed for the tree.
async fn drive_live(
    opts: &MountOptions,
) -> Result<(Vec<Entry>, BlockBridge, Option<String>, LiveBackend), StorWeaveError> {
    let Some(id) = &opts.drive_id else {
        return Ok((Vec::new(), empty_bridge(), None, LiveBackend::None));
    };
    let mut config = if opts.writable {
        storweave_backend_gdrive::OAuthConfig::drive_rw()
    } else {
        storweave_backend_gdrive::OAuthConfig::drive_readonly()
    };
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
        etag: meta.etag.clone(),
    }];
    let live_hub = Box::new(hub.clone());
    let live_parent = meta.parent.clone();
    let bridge = BlockBridge::spawn(Scheduler::new(4, 2), move |req: FetchRequest| {
        let hub = hub.clone();
        async move { storweave_backend_gdrive::read_block(&hub, &req.file_id, req.start, req.len).await }
    });
    Ok((
        entries,
        bridge,
        Some(token),
        LiveBackend::Drive(live_hub, live_parent),
    ))
}

/// Build a live Telegram bridge worker plus metadata (no full download).
async fn telegram_live(
    opts: &MountOptions,
) -> Result<(Vec<Entry>, BlockBridge, LiveBackend), StorWeaveError> {
    let (Some(session), Some(channel), Some(api_id)) =
        (&opts.tg_session, &opts.tg_channel, opts.tg_api_id)
    else {
        return Ok((Vec::new(), empty_bridge(), LiveBackend::None));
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
        etag: None,
    }];
    let telegram = Arc::new(telegram);
    let bridge_telegram = Arc::clone(&telegram);
    let bridge = BlockBridge::spawn(Scheduler::new(4, 2), move |req: FetchRequest| {
        let telegram = Arc::clone(&bridge_telegram);
        async move {
            let id: i32 = req
                .file_id
                .parse()
                .map_err(|_| StorWeaveError::InvalidInput(format!("message id {}", req.file_id)))?;
            telegram.download_range(peer, id, req.start, req.len).await
        }
    });
    Ok((entries, bridge, LiveBackend::Telegram(telegram, peer)))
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
    let (entries, bridge, token, live) = match opts.backend.as_str() {
        "gdrive" => drive_live(&opts).await?,
        "telegram" => {
            let (entries, bridge, live) = telegram_live(&opts).await?;
            (entries, bridge, None, live)
        }
        other => {
            return Err(StorWeaveError::InvalidInput(format!(
                "unknown backend {other:?} (expected gdrive|telegram)"
            )));
        }
    };
    let _delta = spawn_delta_loop(&opts, token, Arc::clone(&shared)).await?;
    let result = build_and_mount(entries, bridge, shared, &opts, live).await;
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
    let mut config = if opts.writable {
        storweave_backend_gdrive::OAuthConfig::drive_rw()
    } else {
        storweave_backend_gdrive::OAuthConfig::drive_readonly()
    };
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
        let staging = storweave_cache::StagingStore::open(
            dir.join("staging"),
            storweave_fs_linux::LOCAL_BLOCK,
        )
        .unwrap();
        let s = shared();
        let ino = s.upsert("f1", "a.txt", 4);
        let hook = write_hook(Arc::clone(&s), index.clone(), staging, "gdrive");
        hook(storweave_fs_linux::WriteEvent::Write {
            ino,
            offset: 0,
            len: 4,
            old_size: 4,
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

    #[test]
    fn restore_dirty_files_reattaches_inode_and_staged_bytes() {
        let dir = std::env::temp_dir().join(format!("sw-restore-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let index = storweave_index::Index::open(dir.join("i.db"), 1).unwrap();
        let staging = storweave_cache::StagingStore::open(
            dir.join("staging"),
            storweave_fs_linux::LOCAL_BLOCK,
        )
        .unwrap();
        // Simulate a crash mid-upload: row `running`, staged bytes on disk.
        let row = storweave_index::DirtyFile {
            ino: 42,
            remote_id: Some("remote-42".into()),
            name: "edited.txt".into(),
            size: 5,
            content_dirty: true,
            base_size: Some(5),
            base_etag: Some("etag-1".into()),
            state: "pending".into(),
            attempts: 0,
            last_error: None,
            upload_url: None,
            upload_offset: 0,
        };
        storweave_index::DirtyFile::upsert_content(index.writer(), &row);
        storweave_index::DirtyFile::mark_running(index.writer(), 42);
        staging.write_block(42, 0, b"hello").unwrap();

        let s = shared();
        // Fresh tree already lists the same remote file under a new inode.
        let listed = s.upsert("remote-42", "edited.txt", 5);
        assert_ne!(listed, 42);
        let fs = ReadOnlyFs::new_shared(
            Arc::clone(&s.tree),
            |_ino, _off, _want| Ok(vec![b'R'; 5]),
            5,
        )
        .with_dirty_store(Arc::new(staging.clone()));
        storweave_index::DirtyFile::recover_running(index.writer());
        restore_dirty_files(&s, &staging, &index, &fs);
        let node = s
            .tree
            .read()
            .unwrap()
            .node(listed)
            .cloned()
            .expect("listed node");
        assert_eq!(node.name, "edited.txt");
        assert_eq!(node.size, 5);
        assert!(s.tree.read().unwrap().node(42).is_none(), "no shadow node");
        assert_eq!(s.tree.read().unwrap().children(1), &[listed]);
        // Staged bytes moved to the listed inode and are visible there.
        assert!(staging.blocks(42).unwrap().is_empty());
        assert!(!staging.blocks(listed).unwrap().is_empty());
        assert_eq!(fs.read_merged(listed, 0, 5).unwrap(), b"hello");
        // The row was re-keyed too.
        let pending = storweave_index::DirtyFile::pending(index.reader());
        assert_eq!(pending[0].ino, listed);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn write_hook_queues_dirty_file_for_write_and_rename() {
        let dir = std::env::temp_dir().join(format!("sw-dirtyhook-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let index = storweave_index::Index::open(dir.join("i.db"), 1).unwrap();
        let staging = storweave_cache::StagingStore::open(
            dir.join("staging"),
            storweave_fs_linux::LOCAL_BLOCK,
        )
        .unwrap();
        let s = shared();
        let ino = s.upsert("f1", "a.txt", 4);
        s.etags
            .write()
            .unwrap()
            .insert("f1".into(), "etag-1".into());
        let hook = write_hook(Arc::clone(&s), index.clone(), staging, "gdrive");
        hook(storweave_fs_linux::WriteEvent::Write {
            ino,
            offset: 0,
            len: 4,
            old_size: 4,
        });
        let pending = storweave_index::DirtyFile::pending(index.reader());
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].remote_id.as_deref(), Some("f1"));
        assert_eq!(pending[0].base_etag.as_deref(), Some("etag-1"));
        assert_eq!(pending[0].size, 4);

        hook(storweave_fs_linux::WriteEvent::Rename {
            ino,
            newparent: 1,
            newname: "b.txt".into(),
        });
        let pending = storweave_index::DirtyFile::pending(index.reader());
        assert_eq!(pending.len(), 1, "rename merges into the same row");
        assert_eq!(pending[0].name, "b.txt");
        assert!(pending[0].content_dirty, "content edit is kept");

        // Unlink removes the row and queues the remote object for GC.
        hook(storweave_fs_linux::WriteEvent::Unlink {
            ino,
            parent: 1,
            name: "b.txt".into(),
        });
        assert!(storweave_index::DirtyFile::pending(index.reader()).is_empty());
        let orphans = storweave_index::Orphan::list(index.reader());
        assert_eq!(orphans.len(), 1);
        assert_eq!(orphans[0].remote_ref, "f1");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn apply_commit_rebinds_inode_after_copy_on_write() {
        let s = shared();
        let ino = s.upsert("old-id", "a.txt", 4);
        s.etags
            .write()
            .unwrap()
            .insert("old-id".into(), "e1".into());
        s.apply_commit(&crate::upload::Commit {
            ino,
            old_remote_id: Some("old-id".into()),
            remote_id: "new-id".into(),
            etag: Some("e2".into()),
            name: "a (conflict 1700).txt".into(),
            size: 6,
        });
        assert_eq!(
            s.by_ino.read().unwrap().get(&ino).map(String::as_str),
            Some("new-id")
        );
        assert!(s.by_id.read().unwrap().get("old-id").is_none());
        assert_eq!(s.by_id.read().unwrap().get("new-id").copied(), Some(ino));
        assert_eq!(
            s.etags.read().unwrap().get("new-id").map(String::as_str),
            Some("e2")
        );
        assert!(s.etags.read().unwrap().get("old-id").is_none());
        let tree = s.tree.read().unwrap();
        let node = tree.node(ino).unwrap();
        assert_eq!(node.name, "a (conflict 1700).txt");
        assert_eq!(node.size, 6);
    }

    #[test]
    fn rename_over_target_emits_unlink_for_replaced_inode() {
        let mut tree = VirtualTree::new();
        let a = tree.add_file_size(1, "a", 1);
        let b = tree.add_file_size(1, "b", 2);
        // Same path as the FUSE rename handler: look up target, rename, then
        // the hook sees an Unlink for the replaced inode.
        let replaced = tree.lookup(1, "b").filter(|&e| e != a);
        assert!(tree.rename(a, 1, "b"));
        assert_eq!(replaced, Some(b));
        assert!(tree.node(b).is_none());
        assert_eq!(tree.lookup(1, "b"), Some(a));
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
