//! `spike-mount`: expose two local files as a read-only FUSE tree so the
//! end-to-end mount path can be exercised without cloud credentials.

use std::path::{Path, PathBuf};

use storweave_core::error::StorWeaveError;
use storweave_fs_linux::{ReadOnlyFs, VirtualTree, mount_readonly};

pub fn run(
    mountpoint: &Path,
    drive_file: Option<&Path>,
    telegram_file: Option<&Path>,
) -> Result<(), StorWeaveError> {
    let mut tree = VirtualTree::new();
    let mut data: std::collections::HashMap<u64, Vec<u8>> = std::collections::HashMap::new();
    let mut total = 0u64;

    for (name, file) in [("drive.bin", drive_file), ("telegram.bin", telegram_file)] {
        if let Some(path) = file {
            let bytes = std::fs::read(path)
                .map_err(|e| StorWeaveError::Transient(format!("read {path:?}: {e}")))?;
            total += bytes.len() as u64;
            let ino = tree.add_file(1, name, &bytes);
            data.insert(ino, bytes);
        }
    }
    if data.is_empty() {
        return Err(StorWeaveError::InvalidInput(
            "spike-mount needs --drive-file and/or --telegram-file".into(),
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
        .map_err(|e| StorWeaveError::Transient(format!("mount: {e}")))
}
