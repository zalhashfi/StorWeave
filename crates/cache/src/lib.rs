//! Disk read-cache (L2): bounded total size with LRU eviction. L1 is the
//! page cache the OS already keeps; this crate only persists blocks.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

/// Default cache budget: 1 GiB.
pub const DEFAULT_MAX_BYTES: u64 = 1024 * 1024 * 1024;

/// Default idle TTL: 5 minutes.
pub const DEFAULT_TTL: Duration = Duration::from_secs(300);

/// Key for one cached block: file identity + byte offset.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BlockKey {
    pub file_id: String,
    pub offset: u64,
}

#[derive(Debug, Clone)]
struct Entry {
    path: PathBuf,
    size: u64,
    last_access: SystemTime,
}

/// Bounded disk cache. One file per block; metadata lives in memory and is
/// rebuilt lazily by scanning the directory on open.
pub struct DiskCache {
    dir: PathBuf,
    max_bytes: u64,
    ttl: Duration,
    entries: Mutex<HashMap<BlockKey, Entry>>,
    total_bytes: Mutex<u64>,
}

impl DiskCache {
    /// Open (or create) the cache directory. Existing files are adopted with
    /// their mtime as `last_access`.
    pub fn open(dir: impl AsRef<Path>, max_bytes: u64, ttl: Duration) -> std::io::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)?;
        let cache = Self {
            dir,
            max_bytes,
            ttl,
            entries: Mutex::new(HashMap::new()),
            total_bytes: Mutex::new(0),
        };
        cache.scan()?;
        Ok(cache)
    }

    fn scan(&self) -> std::io::Result<()> {
        let mut entries = self.entries.lock().expect("cache lock");
        let mut total = self.total_bytes.lock().expect("cache lock");
        for item in std::fs::read_dir(&self.dir)? {
            let item = item?;
            let path = item.path();
            let Some(key) = parse_key(&path) else {
                continue;
            };
            let meta = item.metadata()?;
            let last_access = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
            *total += meta.len();
            entries.insert(
                key,
                Entry {
                    path,
                    size: meta.len(),
                    last_access,
                },
            );
        }
        Ok(())
    }

    /// Look up a block, refreshing its access time. Returns `None` when
    /// missing or older than the TTL.
    pub fn get(&self, key: &BlockKey) -> Option<Vec<u8>> {
        let mut entries = self.entries.lock().expect("cache lock");
        let entry = entries.get_mut(key)?;
        if entry.last_access.elapsed().unwrap_or(Duration::ZERO) > self.ttl {
            let path = entry.path.clone();
            let size = entry.size;
            entries.remove(key);
            drop(entries);
            let _ = std::fs::remove_file(path);
            let mut total = self.total_bytes.lock().expect("cache lock");
            *total = total.saturating_sub(size);
            return None;
        }
        entry.last_access = SystemTime::now();
        let path = entry.path.clone();
        drop(entries);
        std::fs::read(path).ok()
    }

    /// Insert a block, evicting least-recently-used entries until it fits.
    pub fn put(&self, key: BlockKey, data: &[u8]) -> std::io::Result<()> {
        if data.len() as u64 > self.max_bytes {
            return Ok(()); // larger than the whole cache: never cache
        }
        self.evict_to_fit(data.len() as u64)?;

        let path = self.path_for(&key);
        std::fs::write(&path, data)?;
        let mut entries = self.entries.lock().expect("cache lock");
        let mut total = self.total_bytes.lock().expect("cache lock");
        if let Some(old) = entries.insert(
            key,
            Entry {
                path,
                size: data.len() as u64,
                last_access: SystemTime::now(),
            },
        ) {
            *total = total.saturating_sub(old.size);
        }
        *total += data.len() as u64;
        Ok(())
    }

    fn evict_to_fit(&self, incoming: u64) -> std::io::Result<()> {
        let mut entries = self.entries.lock().expect("cache lock");
        let mut total = self.total_bytes.lock().expect("cache lock");
        while *total + incoming > self.max_bytes {
            let Some((victim_key, victim)) = entries
                .iter()
                .min_by_key(|(_, e)| e.last_access)
                .map(|(k, e)| (k.clone(), e.clone()))
            else {
                break;
            };
            entries.remove(&victim_key);
            let _ = std::fs::remove_file(&victim.path);
            *total = total.saturating_sub(victim.size);
        }
        Ok(())
    }

    /// Drop every cached block belonging to `file_id` (after an upload
    /// replaced the remote content).
    pub fn remove_file(&self, file_id: &str) {
        let mut entries = self.entries.lock().expect("cache lock");
        let mut total = self.total_bytes.lock().expect("cache lock");
        let victims: Vec<BlockKey> = entries
            .keys()
            .filter(|k| k.file_id == file_id)
            .cloned()
            .collect();
        for key in victims {
            if let Some(entry) = entries.remove(&key) {
                let _ = std::fs::remove_file(&entry.path);
                *total = total.saturating_sub(entry.size);
            }
        }
    }

    pub fn total_bytes(&self) -> u64 {
        *self.total_bytes.lock().expect("cache lock")
    }

    pub fn entry_count(&self) -> usize {
        self.entries.lock().expect("cache lock").len()
    }

    /// File name for a block: `<sanitized file_id>-<offset>.blk`.
    fn path_for(&self, key: &BlockKey) -> PathBuf {
        let safe: String = key
            .file_id
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        self.dir.join(format!("{safe}-{}.blk", key.offset))
    }
}

fn parse_key(path: &Path) -> Option<BlockKey> {
    let name = path.file_name()?.to_str()?;
    let stem = name.strip_suffix(".blk")?;
    let (file_id, offset) = stem.rsplit_once('-')?;
    Some(BlockKey {
        file_id: file_id.to_string(),
        offset: offset.parse().ok()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("sw-cache-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    fn key(id: &str, offset: u64) -> BlockKey {
        BlockKey {
            file_id: id.into(),
            offset,
        }
    }

    #[test]
    fn put_get_and_ttl_expiry() {
        let dir = tmp_dir("ttl");
        let cache = DiskCache::open(&dir, 1024, Duration::from_millis(30)).unwrap();
        cache.put(key("f1", 0), b"hello").unwrap();
        assert_eq!(cache.get(&key("f1", 0)).unwrap(), b"hello");

        std::thread::sleep(Duration::from_millis(45));
        assert!(cache.get(&key("f1", 0)).is_none());
        assert_eq!(cache.total_bytes(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn evicts_lru_when_over_budget() {
        let dir = tmp_dir("lru");
        let cache = DiskCache::open(&dir, 10, Duration::from_secs(60)).unwrap();
        cache.put(key("a", 0), b"12345").unwrap();
        std::thread::sleep(Duration::from_millis(5));
        cache.put(key("b", 0), b"12345").unwrap();
        assert_eq!(cache.total_bytes(), 10);

        // Touch "a" so "b" becomes the least recently used.
        std::thread::sleep(Duration::from_millis(5));
        assert!(cache.get(&key("a", 0)).is_some());
        std::thread::sleep(Duration::from_millis(5));

        cache.put(key("c", 0), b"12345").unwrap();
        assert_eq!(cache.total_bytes(), 10);
        assert!(cache.get(&key("b", 0)).is_none(), "b should be evicted");
        assert!(cache.get(&key("a", 0)).is_some());
        assert!(cache.get(&key("c", 0)).is_some());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn oversized_block_is_not_cached() {
        let dir = tmp_dir("oversize");
        let cache = DiskCache::open(&dir, 4, Duration::from_secs(60)).unwrap();
        cache.put(key("big", 0), b"12345").unwrap();
        assert_eq!(cache.entry_count(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reopens_and_adopts_existing_files() {
        let dir = tmp_dir("reopen");
        {
            let cache = DiskCache::open(&dir, 1024, Duration::from_secs(60)).unwrap();
            cache.put(key("f1", 1024), b"data").unwrap();
        }
        let cache = DiskCache::open(&dir, 1024, Duration::from_secs(60)).unwrap();
        assert_eq!(cache.total_bytes(), 4);
        assert_eq!(cache.get(&key("f1", 1024)).unwrap(), b"data");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

pub mod staging;
pub use staging::{StagingReader, StagingStore};
