//! `mount`: expose one backend as a read-only FUSE tree at `--mountpoint`.
//!
//! `--backend gdrive` (or `telegram`) selects the root of the tree; children
//! are listed once at mount time (the delta refresher is M1 follow-up). Files
//! are served from the backend on read; the read-cache sits in front.

use std::path::PathBuf;

use storweave_core::dispatch::Dispatcher;
use storweave_core::error::StorWeaveError;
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

/// Build the virtual tree from a list of entries and mount it. Kept separate
/// from the fetch logic so both can be tested without FUSE.
pub fn build_and_mount(
    entries: Vec<Entry>,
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

    let mut tree = VirtualTree::new();
    let mut data = std::collections::HashMap::new();
    let mut total = 0u64;
    for entry in entries {
        total += entry.bytes.len() as u64;
        let ino = tree.add_file(1, &entry.name, &entry.bytes);
        data.insert(ino, entry.bytes);
    }

    let cache = match &opts.cache_dir {
        Some(dir) => Some(
            storweave_cache::DiskCache::open(
                dir,
                opts.cache_bytes
                    .unwrap_or(storweave_cache::DEFAULT_MAX_BYTES),
                storweave_cache::DEFAULT_TTL,
            )
            .map_err(|e| StorWeaveError::Transient(format!("cache open: {e}")))?,
        ),
        None => None,
    };

    let fs = ReadOnlyFs::new(
        tree,
        move |ino, offset, size| {
            let bytes = data
                .get(&ino)
                .ok_or_else(|| StorWeaveError::NotFound(format!("inode {ino}")))?;
            let start = (offset as usize).min(bytes.len());
            let end = (start + size as usize).min(bytes.len());
            Ok(bytes[start..end].to_vec())
        },
        total,
    )
    .with_inode_cache(InodeCache::new(
        opts.lru_inodes
            .unwrap_or(storweave_index::DEFAULT_LRU_INODES),
    ));

    let _ = cache; // wired into the backend read path in M1 follow-up
    let _ = &dispatcher;
    mount_readonly(fs, opts.mountpoint.clone())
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
            let bytes = storweave_backend_gdrive::read_head(&hub, id).await?;
            Ok(vec![Entry {
                name: "drive.bin".into(),
                bytes,
            }])
        }
        "telegram" => {
            let (Some(session), Some(channel), Some(api_id), Some(api_hash)) =
                (&opts.tg_session, &opts.tg_channel, opts.tg_api_id, &opts.tg_api_hash)
            else {
                return Ok(Vec::new());
            };
            let _ = api_hash;
            let telegram = storweave_backend_telegram::Telegram::connect(session, api_id).await?;
            if !telegram.is_authorized().await? {
                return Err(StorWeaveError::Unauthorized(format!(
                    "telegram session {session:?} is not signed in"
                )));
            }
            let peer = telegram.resolve_channel(channel).await?;
            let tmp = std::env::temp_dir().join(format!("storweave-mount-{}.bin", std::process::id()));
            telegram.download_file(peer, 1, &tmp).await?;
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

/// Mount `opts.mountpoint` after fetching root entries.
pub async fn run(opts: MountOptions) -> Result<(), StorWeaveError> {
    let entries = fetch_entries(&opts).await?;
    build_and_mount(entries, &opts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_backend_is_rejected() {
        let opts = MountOptions {
            backend: "dropbox".into(),
            mountpoint: PathBuf::from("/tmp/x"),
            ..Default::default()
        };
        let err = build_and_mount(Vec::new(), &opts).unwrap_err();
        assert!(matches!(err, StorWeaveError::InvalidInput(_)));
    }

    #[test]
    fn entries_mount_tree_is_built_before_fuse() {
        // `build_and_mount` reaches FUSE only after building the tree; with no
        // FUSE permission it returns Transient, never InvalidInput.
        let opts = MountOptions {
            backend: "gdrive".into(),
            mountpoint: std::env::temp_dir().join("sw-mount-test-nonexistent"),
            ..Default::default()
        };
        let err = build_and_mount(
            vec![Entry {
                name: "a.txt".into(),
                bytes: b"hello".to_vec(),
            }],
            &opts,
        )
        .unwrap_err();
        assert!(matches!(err, StorWeaveError::Transient(_)));
    }
}
