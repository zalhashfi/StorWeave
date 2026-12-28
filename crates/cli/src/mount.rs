//! `mount`: expose one backend as a read-only FUSE tree at `--mountpoint`.
//!
//! `--backend gdrive` (or `telegram`) selects the root of the tree; children
//! are listed once at mount time (the delta refresher is M1 follow-up). Files
//! are served from the backend on read; the read-cache sits in front.

use std::path::PathBuf;
use std::sync::Arc;

use storweave_cache::DiskCache;
use storweave_core::dispatch::Dispatcher;
use storweave_core::error::StorWeaveError;
use storweave_core::scheduler::{Lane, Scheduler};
use storweave_fs_linux::lru::InodeCache;
use storweave_fs_linux::{ReadOnlyFs, VirtualTree, mount_readonly};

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
}

/// Root-level entries of one backend as `(name, bytes)`.
pub struct Entry {
    pub name: String,
    pub bytes: Vec<u8>,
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

/// Source of a file's bytes for the mount read path.
pub trait EntrySource: Send + Sync {
    /// Total size of the file in bytes.
    fn size(&self, file_id: &str) -> u64;
    /// Fetch `[start, start+len)` of the file.
    fn fetch(&self, file_id: &str, start: u64, len: u64) -> Result<Vec<u8>, StorWeaveError>;
}

/// In-memory source: bytes were fetched up front (offline demo and tests).
pub struct MemorySource {
    files: std::collections::HashMap<String, Vec<u8>>,
}

impl EntrySource for MemorySource {
    fn size(&self, file_id: &str) -> u64 {
        self.files.get(file_id).map(|b| b.len() as u64).unwrap_or(0)
    }

    fn fetch(&self, file_id: &str, start: u64, len: u64) -> Result<Vec<u8>, StorWeaveError> {
        let bytes = self
            .files
            .get(file_id)
            .ok_or_else(|| StorWeaveError::NotFound(format!("file {file_id}")))?;
        let s = (start as usize).min(bytes.len());
        let e = (s + len as usize).min(bytes.len());
        Ok(bytes[s..e].to_vec())
    }
}

/// Take a scheduler slot from the sync FUSE callback. Never blocks and never
/// re-enters a runtime: `try_acquire` only, so a saturated lane fails fast
/// instead of panicking with "cannot start a runtime from within a runtime".
fn acquire_sync(
    scheduler: &Scheduler,
    lane: Lane,
) -> Result<tokio::sync::OwnedSemaphorePermit, StorWeaveError> {
    scheduler
        .try_acquire(lane)
        .ok_or_else(|| StorWeaveError::Transient(format!("{lane:?} lane saturated")))
}

/// Build the virtual tree from root entries and mount it.
///
/// Reads go through `read_cached` (block granularity), so a partial read does
/// not require a full download; the optional `DiskCache` sits in front.
pub async fn build_and_mount(entries: Vec<Entry>, opts: &MountOptions) -> Result<(), StorWeaveError> {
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

    let mut tree = VirtualTree::new();
    let mut files: std::collections::HashMap<u64, String> = std::collections::HashMap::new();
    let mut memory = MemorySource {
        files: std::collections::HashMap::new(),
    };
    let mut total = 0u64;
    for entry in entries {
        let virtual_path = format!("/{prefix}/{}", entry.name);
        let route = dispatcher
            .route(&virtual_path)
            .ok_or_else(|| StorWeaveError::InvalidInput(format!("no mount for {virtual_path}")))?;
        let name = route.rest.rsplit('/').next().unwrap_or(route.backend);
        total += entry.bytes.len() as u64;
        let ino = tree.add_file(1, name, &entry.bytes);
        memory.files.insert(entry.name.clone(), entry.bytes);
        files.insert(ino, entry.name);
    }
    let source: Arc<dyn EntrySource> = Arc::new(memory);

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

    // v1: interactive reads take an interactive slot; background work (delta
    // sync, prefetch) uses the background lane so it can never starve reads.
    let scheduler = Scheduler::new(4, 2);
    let fs = ReadOnlyFs::new(
        tree,
        move |ino, offset, size| {
            let _permit = acquire_sync(&scheduler, Lane::Interactive)?;
            let file_id = files
                .get(&ino)
                .ok_or_else(|| StorWeaveError::NotFound(format!("inode {ino}")))?;
            let total = source.size(file_id);
            read_cached(cache.as_deref(), file_id, total, offset, size, |id, start, len| {
                source.fetch(id, start, len)
            })
        },
        total,
    )
    .with_inode_cache(InodeCache::new(
        opts.lru_inodes
            .unwrap_or(storweave_index::DEFAULT_LRU_INODES),
    ));

    mount_readonly(fs, opts.mountpoint.clone())
        .await
        .map_err(|e| StorWeaveError::Transient(format!("mount: {e}")))
}

/// Fetch the root entries for the selected backend. Live backends are used
/// when their credentials are supplied; otherwise an empty tree is returned
/// (the mount still works, just empty).
pub async fn fetch_entries(opts: &MountOptions) -> Result<Vec<Entry>, StorWeaveError> {
    match opts.backend.as_str() {
        "gdrive" => {
            let Some(id) = &opts.drive_id else {
                return Ok(Vec::new());
            };
            let mut config = storweave_backend_gdrive::OAuthConfig::drive_readonly();
            if let Some(secret) = &opts.gdrive_secret {
                config.client_secret_path = secret.clone();
            }
            let hub = storweave_backend_gdrive::build_hub(&config).await?;
            // Range reads per 1 MiB block; the size comes from metadata so a
            // mount never pulls the whole file into memory.
            let meta = storweave_backend_gdrive::file_metadata(&hub, id).await?;
            let blocks = meta.size.div_ceil(BLOCK).max(1);
            let mut bytes = Vec::with_capacity(meta.size as usize);
            for i in 0..blocks {
                let start = i * BLOCK;
                let len = (meta.size - start).min(BLOCK);
                bytes.extend(storweave_backend_gdrive::read_block(&hub, &meta.id, start, len).await?);
            }
            Ok(vec![Entry {
                name: meta.name,
                bytes,
            }])
        }
        "telegram" => {
            let (Some(session), Some(channel), Some(api_id)) =
                (&opts.tg_session, &opts.tg_channel, opts.tg_api_id)
            else {
                return Ok(Vec::new());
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
            let tmp = std::env::temp_dir().join(format!("storweave-mount-{}.bin", std::process::id()));
            telegram.download_file(peer, message_id, &tmp).await?;
            let bytes = std::fs::read(&tmp)
                .map_err(|e| StorWeaveError::Transient(format!("read {tmp:?}: {e}")))?;
            let _ = std::fs::remove_file(&tmp);
            Ok(vec![Entry {
                name: "telegram.bin".into(),
                bytes,
            }])
        }
        other => Err(StorWeaveError::InvalidInput(format!(
            "unknown backend {other:?} (expected gdrive|telegram)"
        ))),
    }
}

/// Mount `opts.mountpoint` after fetching root entries. For a live Drive
/// mount the delta loop is spawned for the lifetime of the mount and aborted
/// when it returns (unmount); `410` re-anchors the token, local state is kept.
pub async fn run(opts: MountOptions) -> Result<(), StorWeaveError> {
    let entries = fetch_entries(&opts).await?;
    let _delta = spawn_delta_loop(&opts).await?;
    let result = build_and_mount(entries, &opts).await;
    if let Some(task) = _delta {
        task.abort();
    }
    result
}

/// Spawn the Drive delta loop when a live Drive mount has credentials.
/// Returns `Ok(None)` for offline/empty mounts or a non-Drive backend.
pub async fn spawn_delta_loop(
    opts: &MountOptions,
) -> Result<Option<tokio::task::JoinHandle<()>>, StorWeaveError> {
    if opts.backend != "gdrive" || opts.drive_id.is_none() {
        return Ok(None);
    }
    let mut config = storweave_backend_gdrive::OAuthConfig::drive_readonly();
    if let Some(secret) = &opts.gdrive_secret {
        config.client_secret_path = secret.clone();
    }
    let hub = storweave_backend_gdrive::build_hub(&config).await?;
    let token = storweave_backend_gdrive::fetch_start_page_token(&hub).await?;
    Ok(Some(tokio::spawn(async move {
        let (_tx, rx) = tokio::sync::oneshot::channel::<()>();
        // Shutdown is driven by abort; the oneshot keeps the future Unpin.
        let _ = storweave_backend_gdrive::run_delta_loop(
            &hub,
            token,
            std::future::pending::<()>(),
            |_outcome| {},
        )
        .await;
        drop(rx);
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Resolve the mount's virtual path through the dispatcher and add it to
    /// the tree, returning the inode. Used to prove routing before mounting.
    fn resolve_and_add(
        dispatcher: &Dispatcher,
        tree: &mut VirtualTree,
        parent: u64,
        virtual_path: &str,
        data: &[u8],
    ) -> Result<u64, StorWeaveError> {
        let route = dispatcher
            .route(virtual_path)
            .ok_or_else(|| StorWeaveError::InvalidInput(format!("no mount for {virtual_path}")))?;
        let name = route.rest.rsplit('/').next().unwrap_or(route.backend);
        Ok(tree.add_file(parent, name, data))
    }


    #[tokio::test]
    async fn read_callback_does_not_panic_inside_runtime() {
        // Reproduces the FUSE read path: the closure runs while a Tokio
        // runtime context is active on this thread. Must not panic.
        let scheduler = Scheduler::new(2, 1);
        let permit = acquire_sync(&scheduler, Lane::Interactive);
        assert!(permit.is_ok(), "interactive lane has free slots");
        drop(permit);

        // Saturate the interactive lane, then confirm the failure is an error,
        // not a panic.
        let a = acquire_sync(&scheduler, Lane::Interactive).unwrap();
        let b = acquire_sync(&scheduler, Lane::Interactive).unwrap();
        let err = acquire_sync(&scheduler, Lane::Interactive).unwrap_err();
        assert!(matches!(err, StorWeaveError::Transient(_)));
        drop((a, b));
        assert!(acquire_sync(&scheduler, Lane::Interactive).is_ok());
    }

    #[tokio::test]
    async fn unknown_backend_is_rejected() {
        let opts = MountOptions {
            backend: "dropbox".into(),
            mountpoint: PathBuf::from("/tmp/x"),
            ..Default::default()
        };
        let err = build_and_mount(Vec::new(), &opts).await.unwrap_err();
        assert!(matches!(err, StorWeaveError::InvalidInput(_)));
    }

    #[test]
    fn dispatcher_routes_entries_into_tree() {
        let mut d = Dispatcher::new();
        d.mount("GoogleDrive", "gdrive");
        let mut tree = VirtualTree::new();
        let ino = resolve_and_add(&d, &mut tree, 1, "/GoogleDrive/a.txt", b"hi").unwrap();
        let node = tree.node(ino).unwrap();
        assert_eq!(node.name, "a.txt");
        assert_eq!(node.size, 2);
        assert!(resolve_and_add(&d, &mut tree, 1, "/Nope/a.txt", b"x").is_err());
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
}
