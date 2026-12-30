//! Durable staging store for locally modified blocks (write-back).
//!
//! Every block written through a `--writable` mount is persisted here before
//! the FUSE reply succeeds, so a crash leaves the bytes on disk next to the
//! `write_ops` row that says what to upload. One directory per inode, one
//! file per block; writes go through a temp file + `fsync` + rename.

use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// Directory of block files keyed by inode. Cheap to clone.
#[derive(Debug, Clone)]
pub struct StagingStore {
    dir: PathBuf,
    block_size: u64,
}

impl StagingStore {
    /// Open (or create) the staging directory. `block_size` must match the
    /// filesystem's local block size so block indices line up.
    pub fn open(dir: impl AsRef<Path>, block_size: u64) -> io::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        Ok(Self {
            dir,
            block_size: block_size.max(1),
        })
    }

    pub fn block_size(&self) -> u64 {
        self.block_size
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn file_dir(&self, ino: u64) -> PathBuf {
        self.dir.join(ino.to_string())
    }

    fn block_path(&self, ino: u64, block: u64) -> PathBuf {
        self.file_dir(ino).join(format!("{block}.blk"))
    }

    /// True when `block` of `ino` has been written locally.
    pub fn has_block(&self, ino: u64, block: u64) -> bool {
        self.block_path(ino, block).exists()
    }

    /// Read one block, or `None` when it was never written locally.
    pub fn read_block(&self, ino: u64, block: u64) -> io::Result<Option<Vec<u8>>> {
        match fs::read(self.block_path(ino, block)) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Persist one block durably (temp file → `fsync` → rename).
    pub fn write_block(&self, ino: u64, block: u64, data: &[u8]) -> io::Result<()> {
        let dir = self.file_dir(ino);
        fs::create_dir_all(&dir)?;
        let tmp = dir.join(format!("{block}.tmp"));
        {
            let mut file = File::create(&tmp)?;
            file.write_all(data)?;
            file.sync_all()?;
        }
        fs::rename(&tmp, self.block_path(ino, block))?;
        Ok(())
    }

    /// Delete one block if it exists.
    pub fn remove_block(&self, ino: u64, block: u64) -> io::Result<()> {
        match fs::remove_file(self.block_path(ino, block)) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Remove every staged block for `ino` (unlink/rmdir).
    pub fn remove_file(&self, ino: u64) -> io::Result<()> {
        match fs::remove_dir_all(self.file_dir(ino)) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Block indices present for `ino`, ascending.
    pub fn blocks(&self, ino: u64) -> io::Result<Vec<u64>> {
        let mut out = Vec::new();
        match fs::read_dir(self.file_dir(ino)) {
            Ok(items) => {
                for item in items {
                    let item = item?;
                    let path = item.path();
                    if path.extension().and_then(|e| e.to_str()) != Some("blk") {
                        continue;
                    }
                    if let Some(stem) = path.file_stem().and_then(|s| s.to_str()) {
                        if let Ok(idx) = stem.parse::<u64>() {
                            out.push(idx);
                        }
                    }
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        out.sort_unstable();
        Ok(out)
    }

    /// Move all staged blocks of `old_ino` to `new_ino` (inode re-key after a
    /// restart when the inode assigned to the remote file differs).
    pub fn rename_file(&self, old_ino: u64, new_ino: u64) -> io::Result<()> {
        if old_ino == new_ino {
            return Ok(());
        }
        let from = self.file_dir(old_ino);
        if !from.exists() {
            return Ok(());
        }
        let to = self.file_dir(new_ino);
        if to.exists() {
            fs::remove_dir_all(&to)?;
        }
        fs::rename(from, to)
    }

    /// Remove every block with index `>= keep` (truncate).
    pub fn truncate_blocks(&self, ino: u64, keep: u64) -> io::Result<()> {
        for block in self.blocks(ino)? {
            if block >= keep {
                self.remove_block(ino, block)?;
            }
        }
        Ok(())
    }
}

/// Sequential reader over the staged blocks of one inode, presenting the file
/// as a contiguous `size`-byte stream. Used to feed uploads without copying
/// the whole file into memory.
pub struct StagingReader {
    store: StagingStore,
    ino: u64,
    size: u64,
    pos: u64,
}

impl StagingReader {
    pub fn new(store: StagingStore, ino: u64, size: u64) -> Self {
        Self {
            store,
            ino,
            size,
            pos: 0,
        }
    }

    /// Read one logical block (zero-filled when absent).
    fn read_block_at(&self, block: u64) -> io::Result<Vec<u8>> {
        let bs = self.store.block_size as usize;
        let mut buf = vec![0u8; bs];
        if let Some(bytes) = self.store.read_block(self.ino, block)? {
            let n = bytes.len().min(bs);
            buf[..n].copy_from_slice(&bytes[..n]);
        }
        Ok(buf)
    }
}

impl Read for StagingReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos >= self.size || buf.is_empty() {
            return Ok(0);
        }
        let bs = self.store.block_size;
        let block = self.pos / bs;
        let in_block = (self.pos % bs) as usize;
        let block = self.read_block_at(block)?;
        let remaining_in_block = bs as usize - in_block;
        let remaining_in_file = (self.size - self.pos) as usize;
        let n = buf.len().min(remaining_in_block).min(remaining_in_file);
        buf[..n].copy_from_slice(&block[in_block..in_block + n]);
        self.pos += n as u64;
        Ok(n)
    }
}

impl Seek for StagingReader {
    fn seek(&mut self, from: SeekFrom) -> io::Result<u64> {
        let next = match from {
            SeekFrom::Start(p) => p as i128,
            SeekFrom::End(d) => self.size as i128 + d as i128,
            SeekFrom::Current(d) => self.pos as i128 + d as i128,
        };
        if next < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "seek before start of staged file",
            ));
        }
        self.pos = (next as u64).min(self.size);
        Ok(self.pos)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("sw-staging-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn write_read_truncate_and_remove_blocks() {
        let dir = tmp_dir("blocks");
        let store = StagingStore::open(&dir, 8).unwrap();
        assert!(store.read_block(7, 0).unwrap().is_none());
        store.write_block(7, 0, b"abcdefgh").unwrap();
        store.write_block(7, 2, b"ijklmnop").unwrap();
        assert!(store.has_block(7, 0) && store.has_block(7, 2));
        assert_eq!(store.blocks(7).unwrap(), vec![0, 2]);

        store.truncate_blocks(7, 2).unwrap();
        assert_eq!(store.blocks(7).unwrap(), vec![0]);

        store.remove_file(7).unwrap();
        assert!(store.blocks(7).unwrap().is_empty());
        assert!(store.read_block(7, 0).unwrap().is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn reader_spans_blocks_and_zero_fills_gaps() {
        let dir = tmp_dir("reader");
        let store = StagingStore::open(&dir, 4).unwrap();
        store.write_block(3, 0, b"abcd").unwrap();
        store.write_block(3, 2, b"wxyz").unwrap();
        let mut reader = StagingReader::new(store, 3, 12);
        let mut out = Vec::new();
        reader.read_to_end(&mut out).unwrap();
        assert_eq!(out, b"abcd\0\0\0\0wxyz");

        reader.seek(SeekFrom::Start(3)).unwrap();
        let mut tail = Vec::new();
        reader.read_to_end(&mut tail).unwrap();
        assert_eq!(tail, b"d\0\0\0\0wxyz");

        reader.seek(SeekFrom::End(-4)).unwrap();
        let mut end = [0u8; 4];
        reader.read_exact(&mut end).unwrap();
        assert_eq!(&end, b"wxyz");
        let _ = fs::remove_dir_all(&dir);
    }
}
