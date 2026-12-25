//! LRU inode cache: bounds the number of inode entries kept in RAM (50k by
//! default) and evicts the least recently used. Inodes stay stable for the
//! lifetime of a node; an evicted inode is re-created on next lookup.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;


/// One cached inode: the virtual path plus its parent inode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachedNode {
    pub ino: u64,
    pub parent: u64,
    pub path: String,
    pub size: u64,
    pub is_dir: bool,
}

struct Node {
    value: CachedNode,
    last_used: u64,
}

/// Bounded LRU map keyed by inode.
pub struct InodeCache {
    max_entries: usize,
    clock: AtomicU64,
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    by_ino: HashMap<u64, Node>,
    by_path: HashMap<String, u64>,
}

impl InodeCache {
    pub fn new(max_entries: usize) -> Self {
        Self {
            max_entries: max_entries.max(1),
            clock: AtomicU64::new(0),
            inner: Mutex::new(Inner::default()),
        }
    }

    pub fn len(&self) -> usize {
        self.inner.lock().expect("inode cache").by_ino.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Insert or refresh `node`. Evicts the least recently used entry when
    /// the cache is full.
    pub fn insert(&self, node: CachedNode) {
        let mut inner = self.inner.lock().expect("inode cache");
        let clock = self.clock.fetch_add(1, Ordering::Relaxed);

        if let Some(existing) = inner.by_ino.get_mut(&node.ino) {
            existing.last_used = clock;
            existing.value = node;
            return;
        }

        while inner.by_ino.len() >= self.max_entries {
            let Some((&victim_ino, _)) = inner
                .by_ino
                .iter()
                .min_by_key(|(_, node)| node.last_used)
            else {
                break;
            };
            if let Some(victim) = inner.by_ino.remove(&victim_ino) {
                inner.by_path.remove(&victim.value.path);
            }
        }

        inner.by_path.insert(node.path.clone(), node.ino);
        inner.by_ino.insert(
            node.ino,
            Node {
                value: node,
                last_used: clock,
            },
        );
    }

    /// Look up by inode, refreshing its recency.
    pub fn get(&self, ino: u64) -> Option<CachedNode> {
        let mut inner = self.inner.lock().expect("inode cache");
        let clock = self.clock.fetch_add(1, Ordering::Relaxed);
        let node = inner.by_ino.get_mut(&ino)?;
        node.last_used = clock;
        Some(node.value.clone())
    }

    /// Look up by virtual path, refreshing its recency.
    pub fn get_by_path(&self, path: &str) -> Option<CachedNode> {
        let mut inner = self.inner.lock().expect("inode cache");
        let ino = *inner.by_path.get(path)?;
        let clock = self.clock.fetch_add(1, Ordering::Relaxed);
        let node = inner.by_ino.get_mut(&ino)?;
        node.last_used = clock;
        Some(node.value.clone())
    }

    /// Remove one entry by inode.
    pub fn remove(&self, ino: u64) -> Option<CachedNode> {
        let mut inner = self.inner.lock().expect("inode cache");
        let victim = inner.by_ino.remove(&ino)?;
        inner.by_path.remove(&victim.value.path);
        Some(victim.value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(ino: u64, name: &str) -> CachedNode {
        CachedNode {
            ino,
            parent: 1,
            path: name.to_string(),
            size: 0,
            is_dir: false,
        }
    }

    #[test]
    fn evicts_least_recently_used() {
        let cache = InodeCache::new(2);
        cache.insert(node(1, "a"));
        cache.insert(node(2, "b"));
        assert_eq!(cache.len(), 2);

        // Touch "a" so "b" is the LRU entry.
        assert!(cache.get(1).is_some());
        cache.insert(node(3, "c"));

        assert!(cache.get(1).is_some());
        assert!(cache.get(2).is_none(), "b must be evicted");
        assert!(cache.get(3).is_some());
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn lookup_by_path_stays_in_sync_with_eviction() {
        let cache = InodeCache::new(2);
        cache.insert(node(1, "a"));
        cache.insert(node(2, "b"));
        cache.insert(node(3, "c"));

        assert!(cache.get_by_path("a").is_none());
        assert_eq!(cache.get_by_path("c").unwrap().ino, 3);
    }

    #[test]
    fn reinsert_refreshes_without_growing() {
        let cache = InodeCache::new(2);
        cache.insert(node(1, "a"));
        cache.insert(node(1, "a2"));
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.get(1).unwrap().path, "a2");
    }

    #[test]
    fn remove_clears_both_indexes() {
        let cache = InodeCache::new(2);
        cache.insert(node(1, "a"));
        assert!(cache.remove(1).is_some());
        assert!(cache.get(1).is_none());
        assert!(cache.get_by_path("a").is_none());
    }
}
