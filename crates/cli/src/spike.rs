//! `spike-mount`: expose one file from Google Drive and one from Telegram as a
//! read-only FUSE tree.
//!
//! Two modes:
//! - `--drive-file` / `--telegram-file`: local files, no credentials needed
//!   (offline demo and test harness).
//! - `--drive-id` + `--gdrive-secret`: live Google Drive, first 1 MiB fetched
//!   once at mount time and served from memory.
//!
//! - `--tg-session` + `--tg-channel` + `--tg-message`: live Telegram, one
//!   document downloaded once at mount time and served from memory.

use std::path::{Path, PathBuf};

use storweave_core::error::StorWeaveError;
use storweave_fs_linux::{ReadOnlyFs, VirtualTree, mount_readonly};

/// Everything `spike-mount` needs to build the tree.
#[derive(Default)]
pub struct Options {
    pub drive_file: Option<PathBuf>,
    pub telegram_file: Option<PathBuf>,
    pub drive_id: Option<String>,
    pub gdrive_secret: Option<PathBuf>,
    pub tg_session: Option<PathBuf>,
    pub tg_channel: Option<String>,
    pub tg_message: Option<i32>,
    pub tg_api_id: Option<i32>,
    pub tg_api_hash: Option<String>,
}

pub async fn run(mountpoint: &Path, opts: Options) -> Result<(), StorWeaveError> {
    let mut tree = VirtualTree::new();
    let mut data: std::collections::HashMap<u64, Vec<u8>> = std::collections::HashMap::new();
    let mut total = 0u64;

    let drive_bytes = match (&opts.drive_file, &opts.drive_id) {
        (Some(path), _) => Some(read_local(path)?),
        (None, Some(id)) => Some(fetch_drive(id, opts.gdrive_secret.as_deref()).await?),
        (None, None) => None,
    };
    if let Some(bytes) = drive_bytes {
        total += bytes.len() as u64;
        let ino = tree.add_file(1, "drive.bin", &bytes);
        data.insert(ino, bytes);
    }

    let telegram_bytes = match (&opts.telegram_file, &opts.tg_session, &opts.tg_channel, opts.tg_message) {
        (Some(path), _, _, _) => Some(read_local(path)?),
        (None, Some(session), Some(channel), Some(message)) => {
            Some(fetch_telegram(session, channel, message, &opts).await?)
        }
        _ => None,
    };
    if let Some(bytes) = telegram_bytes {
        total += bytes.len() as u64;
        let ino = tree.add_file(1, "telegram.bin", &bytes);
        data.insert(ino, bytes);
    }

    if data.is_empty() {
        return Err(StorWeaveError::InvalidInput(
            "spike-mount needs --drive-file/--drive-id and/or --telegram-file/--tg-session".into(),
        ));
    }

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
    );

    mount_readonly(fs, PathBuf::from(mountpoint))
        .await
        .map_err(|e| StorWeaveError::Transient(format!("mount: {e}")))
}

fn read_local(path: &Path) -> Result<Vec<u8>, StorWeaveError> {
    std::fs::read(path).map_err(|e| StorWeaveError::Transient(format!("read {path:?}: {e}")))
}

async fn fetch_drive(id: &str, secret: Option<&Path>) -> Result<Vec<u8>, StorWeaveError> {
    let mut config = storweave_backend_gdrive::OAuthConfig::drive_readonly();
    if let Some(secret) = secret {
        config.client_secret_path = secret.to_path_buf();
    }
    let hub = storweave_backend_gdrive::build_hub(&config).await?;
    storweave_backend_gdrive::read_head(&hub, id).await
}

async fn fetch_telegram(
    session: &Path,
    channel: &str,
    message: i32,
    opts: &Options,
) -> Result<Vec<u8>, StorWeaveError> {
    let api_id = opts
        .tg_api_id
        .ok_or_else(|| StorWeaveError::InvalidInput("--tg-api-id (or TG_API_ID) missing".into()))?;
    let _api_hash = opts
        .tg_api_hash
        .as_deref()
        .ok_or_else(|| StorWeaveError::InvalidInput("--tg-api-hash (or TG_API_HASH) missing".into()))?;
    let telegram = storweave_backend_telegram::Telegram::connect(session, api_id).await?;
    if !telegram.is_authorized().await? {
        return Err(StorWeaveError::Unauthorized(format!(
            "telegram session {session:?} is not signed in (run the login flow first)"
        )));
    }
    let peer = telegram.resolve_channel(channel).await?;
    let tmp = std::env::temp_dir().join(format!("storweave-spike-{}.bin", std::process::id()));
    telegram.download_file(peer, message, &tmp).await?;
    let bytes = read_local(&tmp)?;
    let _ = std::fs::remove_file(&tmp);
    Ok(bytes)
}
