//! Boundary constants and helpers shared with the in-RAM caches.

/// Size limits for the in-RAM LRU inode cache (ADR 10).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LruBound {
    pub max_entries: usize,
}

impl Default for LruBound {
    fn default() -> Self {
        Self {
            max_entries: crate::DEFAULT_LRU_INODES,
        }
    }
}

impl LruBound {
    /// True when `len` entries still fit this bound.
    pub const fn fits(&self, len: usize) -> bool {
        len <= self.max_entries
    }
}
