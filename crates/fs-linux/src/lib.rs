//! Linux FUSE mount (read-only spike): a virtual tree served from an in-memory
//! map, proving mount/getattr/readdir/open/read/statfs and the clean `ENOTSUP`
//! rejection of the POSIX operations the Archive/Media profile does not support.

use std::collections::{BTreeMap, HashMap};
use std::ffi::OsStr;
use std::io;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub mod lru;

use fuser::{
    Config, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation, INodeNo,
    KernelConfig, MountOption, OpenFlags, ReplyAttr, ReplyData, ReplyDirectory, ReplyEntry,
    ReplyOpen, ReplyStatfs, Request, SetAttr,
};
use storweave_core::error::{StorWeaveError, errno};

const TTL: Duration = Duration::from_secs(1);
const ROOT: u64 = 1;
const BLOCK_SIZE: u32 = 4096;

/// One in-memory node.
#[derive(Debug, Clone)]
pub struct Node {
    pub ino: u64,
    pub parent: u64,
    pub name: String,
    pub kind: NodeKind,
    pub size: u64,
    pub mtime: SystemTime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeKind {
    File,
    Dir,
}

/// Read-only tree held entirely in memory. `ino` 1 is the root.
#[derive(Debug, Default)]
pub struct VirtualTree {
    nodes: BTreeMap<u64, Node>,
    children: BTreeMap<u64, Vec<u64>>,
    next_ino: u64,
}

impl VirtualTree {
    pub fn new() -> Self {
        let mut tree = Self {
            nodes: BTreeMap::new(),
            children: BTreeMap::new(),
            next_ino: 2,
        };
        tree.nodes.insert(
            ROOT,
            Node {
                ino: ROOT,
                parent: ROOT,
                name: String::from("/"),
                kind: NodeKind::Dir,
                size: 0,
                mtime: UNIX_EPOCH,
            },
        );
        tree
    }

    /// Add a directory under `parent`. Returns its inode.
    pub fn add_dir(&mut self, parent: u64, name: &str) -> u64 {
        let ino = self.next_ino;
        self.next_ino += 1;
        let node = Node {
            ino,
            parent,
            name: name.to_string(),
            kind: NodeKind::Dir,
            size: 0,
            mtime: SystemTime::now(),
        };
        self.nodes.insert(ino, node);
        self.children.entry(parent).or_default().push(ino);
        ino
    }

    /// Add a file under `parent`. Returns its inode.
    pub fn add_file(&mut self, parent: u64, name: &str, data: &[u8]) -> u64 {
        self.add_file_size(parent, name, data.len() as u64)
    }

    /// Add a file whose bytes are not held in memory (lazy backend source).
    pub fn add_file_size(&mut self, parent: u64, name: &str, size: u64) -> u64 {
        let ino = self.next_ino;
        self.next_ino += 1;
        let node = Node {
            ino,
            parent,
            name: name.to_string(),
            kind: NodeKind::File,
            size,
            mtime: SystemTime::now(),
        };
        self.nodes.insert(ino, node);
        self.children.entry(parent).or_default().push(ino);
        ino
    }

    /// Insert or update a file by name under `parent`. Keeps the existing
    /// inode when the name is unchanged, so open file handles stay valid
    /// across a delta refresh.
    pub fn upsert_file(&mut self, parent: u64, name: &str, size: u64) -> u64 {
        if let Some(ino) = self.lookup(parent, name) {
            if let Some(node) = self.nodes.get_mut(&ino) {
                node.size = size;
                node.mtime = SystemTime::now();
            }
            return ino;
        }
        self.add_file_size(parent, name, size)
    }

    /// Update an existing file's name and size in place (delta refresh keeps
    /// the inode stable so open handles stay valid). If another node under
    /// the same parent already holds `name`, that node is removed so names
    /// stay unique within a directory.
    pub fn update_file(&mut self, ino: u64, name: &str, size: u64) -> bool {
        let Some(parent) = self
            .nodes
            .get(&ino)
            .and_then(|n| (n.kind == NodeKind::File).then_some(n.parent))
        else {
            return false;
        };
        let collide = self
            .children(parent)
            .iter()
            .copied()
            .find(|&c| c != ino && self.nodes.get(&c).is_some_and(|n| n.name == name));
        if let Some(old) = collide {
            self.remove(old);
        }
        match self.nodes.get_mut(&ino) {
            Some(node) => {
                node.name = name.to_string();
                node.size = size;
                node.mtime = SystemTime::now();
                true
            }
            None => false,
        }
    }

    /// Move `ino` to `newparent` under `newname`, replacing an existing entry
    /// with that name. Returns false when `ino` or `newparent` is missing, or
    /// when moving a directory into its own subtree.
    pub fn rename(&mut self, ino: u64, newparent: u64, newname: &str) -> bool {
        if ino == ROOT || !self.nodes.contains_key(&ino) {
            return false;
        }
        match self.nodes.get(&newparent) {
            Some(n) if n.kind == NodeKind::Dir => {}
            _ => return false,
        }
        // Refuse to move a directory into itself or one of its descendants.
        let mut cursor = newparent;
        while cursor != ROOT {
            if cursor == ino {
                return false;
            }
            let Some(n) = self.nodes.get(&cursor) else {
                break;
            };
            cursor = n.parent;
        }
        if let Some(existing) = self.lookup(newparent, newname) {
            if existing != ino {
                self.remove(existing);
            }
        }
        let Some(node) = self.nodes.get_mut(&ino) else {
            return false;
        };
        let oldparent = node.parent;
        if oldparent != newparent {
            if let Some(siblings) = self.children.get_mut(&oldparent) {
                siblings.retain(|&c| c != ino);
            }
            self.children.entry(newparent).or_default().push(ino);
            node.parent = newparent;
        }
        node.name = newname.to_string();
        node.mtime = SystemTime::now();
        true
    }

    /// Truncate or extend a file to `size`.
    pub fn set_size(&mut self, ino: u64, size: u64) -> bool {
        match self.nodes.get_mut(&ino) {
            Some(n) if n.kind == NodeKind::File => {
                n.size = size;
                n.mtime = SystemTime::now();
                true
            }
            _ => false,
        }
    }

    /// Remove `ino` and any descendants. Returns true when something existed.
    pub fn remove(&mut self, ino: u64) -> bool {
        if ino == ROOT {
            return false;
        }
        if !self.nodes.contains_key(&ino) {
            return false;
        }
        let mut stack = vec![ino];
        while let Some(cur) = stack.pop() {
            if let Some(n) = self.nodes.remove(&cur) {
                if let Some(kids) = self.children.remove(&cur) {
                    stack.extend(kids);
                }
                if let Some(siblings) = self.children.get_mut(&n.parent) {
                    siblings.retain(|&c| c != cur);
                }
            }
        }
        true
    }

    /// Reserve a fresh inode number (used to re-key a restored dirty file
    /// whose inode collides with a remote entry).
    pub fn alloc_ino(&mut self) -> u64 {
        let ino = self.next_ino;
        self.next_ino += 1;
        ino
    }

    /// Re-create a node with an explicit inode after a restart (the staged
    /// bytes are keyed by inode, so the inode must survive). Keeps `next_ino`
    /// above every restored inode.
    pub fn restore_file(&mut self, ino: u64, parent: u64, name: &str, size: u64) {
        self.next_ino = self.next_ino.max(ino + 1);
        if let Some(node) = self.nodes.get_mut(&ino) {
            node.name = name.to_string();
            node.size = size;
            node.mtime = SystemTime::now();
            return;
        }
        let node = Node {
            ino,
            parent,
            name: name.to_string(),
            kind: NodeKind::File,
            size,
            mtime: SystemTime::now(),
        };
        self.nodes.insert(ino, node);
        self.children.entry(parent).or_default().push(ino);
    }

    pub fn node(&self, ino: u64) -> Option<&Node> {
        self.nodes.get(&ino)
    }

    pub fn node_mut(&mut self, ino: u64) -> Option<&mut Node> {
        self.nodes.get_mut(&ino)
    }

    pub fn children(&self, ino: u64) -> &[u64] {
        self.children.get(&ino).map(Vec::as_slice).unwrap_or(&[])
    }

    pub fn lookup(&self, parent: u64, name: &str) -> Option<u64> {
        self.children(parent)
            .iter()
            .copied()
            .find(|ino| self.nodes.get(ino).is_some_and(|n| n.name == name))
    }

    /// Read a byte range `[offset, offset+size)` of a file, clamped to its size.
    pub fn read_range(
        &self,
        ino: u64,
        offset: u64,
        size: u32,
        data: &[u8],
    ) -> Result<Vec<u8>, StorWeaveError> {
        let node = self
            .node(ino)
            .ok_or_else(|| StorWeaveError::NotFound(format!("inode {ino}")))?;
        match node.kind {
            NodeKind::Dir => Err(StorWeaveError::Unsupported("read on directory")),
            NodeKind::File => {
                if offset >= node.size {
                    return Ok(Vec::new());
                }
                let start = (offset as usize).min(data.len());
                let end = (start + size as usize).min(data.len());
                Ok(data[start..end].to_vec())
            }
        }
    }
}

/// Resolve a child name on `parent` and return the errno the FUSE layer reports.
pub fn lookup_errno(tree: &VirtualTree, parent: u64, name: &str) -> Result<u64, i32> {
    match tree.node(parent) {
        None => Err(errno::ENOENT),
        Some(node) if node.kind != NodeKind::Dir => Err(errno::ENOTDIR),
        Some(_) => tree.lookup(parent, name).ok_or(errno::ENOENT),
    }
}

#[cfg(test)]
fn attr(node: &Node) -> FileAttr {
    attr_with_mode(node, false)
}

/// uid/gid reported for every node: the mount process's effective ids (from
/// `/proc/self`), so a non-root `--writable` mount with `DefaultPermissions`
/// can write the files it reports as 0644. Without `unsafe` we cannot call
/// `geteuid`; `/proc/self` is owned by the effective uid/gid on Linux.
fn owner_ids() -> (u32, u32) {
    use std::os::unix::fs::MetadataExt;
    use std::sync::OnceLock;
    static IDS: OnceLock<(u32, u32)> = OnceLock::new();
    *IDS.get_or_init(|| match std::fs::metadata("/proc/self") {
        Ok(m) => (m.uid(), m.gid()),
        Err(_) => (0, 0),
    })
}

/// `writable` selects 0644/0755 instead of 0444/0555 so a non-root user can
/// write through a `--writable` mount (with `DefaultPermissions`, the kernel
/// enforces these mode bits).
fn attr_with_mode(node: &Node, writable: bool) -> FileAttr {
    let (file_mode, dir_mode) = if writable {
        (0o644, 0o755)
    } else {
        (0o444, 0o555)
    };
    FileAttr {
        ino: INodeNo(node.ino),
        size: node.size,
        blocks: node.size.div_ceil(BLOCK_SIZE as u64),
        atime: node.mtime,
        mtime: node.mtime,
        ctime: node.mtime,
        crtime: node.mtime,
        kind: match node.kind {
            NodeKind::File => FileType::RegularFile,
            NodeKind::Dir => FileType::Directory,
        },
        perm: match node.kind {
            NodeKind::File => file_mode,
            NodeKind::Dir => dir_mode,
        },
        nlink: match node.kind {
            NodeKind::File => 1,
            NodeKind::Dir => 2,
        },
        uid: owner_ids().0,
        gid: owner_ids().1,
        rdev: 0,
        blksize: BLOCK_SIZE,
        flags: 0,
    }
}

/// One local mutation, reported to the write-back queue before the in-memory
/// tree is updated. The hook is synchronous (FUSE callbacks are sync) and is
/// expected to persist the op; the upload happens asynchronously later.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteEvent {
    Create {
        ino: u64,
        parent: u64,
        name: String,
    },
    /// `old_size` is the size before this write (the remote size for the first
    /// local mutation), needed to rebuild unstaged blocks on upload.
    Write {
        ino: u64,
        offset: u64,
        len: u64,
        old_size: u64,
    },
    Truncate {
        ino: u64,
        size: u64,
        old_size: u64,
    },
    Rename {
        ino: u64,
        newparent: u64,
        newname: String,
    },
    Unlink {
        ino: u64,
        parent: u64,
        name: String,
    },
    Mkdir {
        ino: u64,
        parent: u64,
        name: String,
    },
    Rmdir {
        ino: u64,
        parent: u64,
        name: String,
    },
}

/// Persistence hook for local writes. `None` on the filesystem means the
/// mount is read-only and every mutating operation fails with `EROFS`.
pub type WriteHook = Arc<dyn Fn(WriteEvent) + Send + Sync>;

/// Durable staging store for locally modified blocks. A block is written here
/// before the FUSE write is acknowledged, so a crash leaves the bytes on disk
/// next to the `write_ops`/`dirty_files` row that says what to upload.
pub trait DirtyStore: Send + Sync {
    fn write_block(&self, ino: u64, block: u64, data: &[u8]) -> io::Result<()>;
    fn read_block(&self, ino: u64, block: u64) -> io::Result<Option<Vec<u8>>>;
    fn blocks(&self, ino: u64) -> io::Result<Vec<u64>>;
    fn truncate_blocks(&self, ino: u64, keep: u64) -> io::Result<()>;
    fn remove_file(&self, ino: u64) -> io::Result<()>;
}

impl DirtyStore for storweave_cache::StagingStore {
    fn write_block(&self, ino: u64, block: u64, data: &[u8]) -> io::Result<()> {
        storweave_cache::StagingStore::write_block(self, ino, block, data)
    }

    fn read_block(&self, ino: u64, block: u64) -> io::Result<Option<Vec<u8>>> {
        storweave_cache::StagingStore::read_block(self, ino, block)
    }

    fn blocks(&self, ino: u64) -> io::Result<Vec<u64>> {
        storweave_cache::StagingStore::blocks(self, ino)
    }

    fn truncate_blocks(&self, ino: u64, keep: u64) -> io::Result<()> {
        storweave_cache::StagingStore::truncate_blocks(self, ino, keep)
    }

    fn remove_file(&self, ino: u64) -> io::Result<()> {
        storweave_cache::StagingStore::remove_file(self, ino)
    }
}

/// Local block size for the write buffer. Every block stored here is exactly
/// `LOCAL_BLOCK` bytes (zero-padded), so a read slice is always valid.
pub const LOCAL_BLOCK: u64 = BLOCK_SIZE as u64;

/// Sparse local bytes for one file touched through this mount.
#[derive(Debug, Default)]
struct LocalFile {
    /// Length of the remote file when it was first mutated. `None` means the
    /// file was created locally (no remote backing, missing blocks are zeros).
    remote_len: Option<u64>,
    /// `block_idx -> LOCAL_BLOCK bytes`; only blocks that were written exist.
    blocks: BTreeMap<u64, Vec<u8>>,
}

/// Read-only FUSE adapter over a [`VirtualTree`]. Data bytes are supplied by a
/// closure keyed by inode so the same adapter serves both the in-memory spike
/// and the CLI demo (where data comes from a backend). With a [`WriteHook`]
/// attached the mount accepts local writes and queues them for upload.
pub struct ReadOnlyFs<F: Fn(u64, u64, u32) -> Result<Vec<u8>, StorWeaveError> + Send + Sync> {
    pub tree: Arc<RwLock<VirtualTree>>,
    pub read: F,
    pub total_bytes: u64,
    pub inodes: lru::InodeCache,
    pub write_hook: Option<WriteHook>,
    /// Durable staging store for dirty blocks (write-back); `None` keeps
    /// writes in memory only (tests / read-only mounts).
    pub dirty_store: Option<Arc<dyn DirtyStore>>,
    /// Sparse local blocks for files created or written through this mount.
    /// Blocks not stored here fall back to the backend closure.
    local_data: RwLock<HashMap<u64, LocalFile>>,
}

impl<F> ReadOnlyFs<F>
where
    F: Fn(u64, u64, u32) -> Result<Vec<u8>, StorWeaveError> + Send + Sync,
{
    pub fn new(tree: VirtualTree, read: F, total_bytes: u64) -> Self {
        Self::new_shared(Arc::new(RwLock::new(tree)), read, total_bytes)
    }

    /// Wrap an already-shared tree so a delta refresher can mutate it while
    /// the mount serves reads.
    pub fn new_shared(tree: Arc<RwLock<VirtualTree>>, read: F, total_bytes: u64) -> Self {
        Self {
            tree,
            read,
            total_bytes,
            inodes: lru::InodeCache::new(storweave_index::DEFAULT_LRU_INODES),
            write_hook: None,
            dirty_store: None,
            local_data: RwLock::new(HashMap::new()),
        }
    }

    /// Accept local writes and report them to `hook` (the write-back queue).
    pub fn with_write_hook(mut self, hook: WriteHook) -> Self {
        self.write_hook = Some(hook);
        self
    }

    /// Persist dirty blocks to `store` before acking a write.
    pub fn with_dirty_store(mut self, store: Arc<dyn DirtyStore>) -> Self {
        self.dirty_store = Some(store);
        self
    }

    /// True when the mount accepts local writes.
    fn writable(&self) -> bool {
        self.write_hook.is_some()
    }

    /// Apply a local write at `offset`, seeding only the partially covered
    /// blocks from the backend closure (never the whole file). Returns an
    /// error when the inode is missing or not a regular file.
    fn local_write(&self, ino: u64, offset: u64, data: &[u8]) -> Result<(), StorWeaveError> {
        let size = {
            let tree = self.tree.read().expect("tree lock");
            match tree.node(ino) {
                Some(n) if n.kind == NodeKind::File => n.size,
                Some(_) => return Err(StorWeaveError::Unsupported("write on directory")),
                None => return Err(StorWeaveError::NotFound(format!("inode {ino}"))),
            }
        };
        let end = offset + data.len() as u64;
        let first_block = offset / LOCAL_BLOCK;
        let last_block = if end == 0 {
            first_block
        } else {
            (end - 1) / LOCAL_BLOCK
        };
        // Record remote_len once for a pre-existing file, then find which
        // touched blocks are only partially covered and must be seeded.
        let (remote_len, missing) = {
            let mut local = self.local_data.write().expect("local data");
            let entry = local.entry(ino).or_insert_with(|| LocalFile {
                remote_len: Some(size),
                blocks: BTreeMap::new(),
            });
            let missing: Vec<u64> = (first_block..=last_block)
                .filter(|&b| {
                    let block_start = b * LOCAL_BLOCK;
                    let fully_covered = offset <= block_start && end >= block_start + LOCAL_BLOCK;
                    !fully_covered && !entry.blocks.contains_key(&b)
                })
                .collect();
            (entry.remote_len, missing)
        };
        // Seed each partially covered block: from the staging store when the
        // file was restored after a restart, otherwise from the backend. At
        // most one LOCAL_BLOCK per touched block, never the whole file.
        let mut seeds: Vec<(u64, Vec<u8>)> = Vec::with_capacity(missing.len());
        for block in missing {
            let mut buf = vec![0u8; LOCAL_BLOCK as usize];
            let staged = self
                .dirty_store
                .as_ref()
                .and_then(|store| store.read_block(ino, block).ok().flatten());
            if let Some(bytes) = staged {
                let n = bytes.len().min(LOCAL_BLOCK as usize);
                buf[..n].copy_from_slice(&bytes[..n]);
                seeds.push((block, buf));
                continue;
            }
            let block_start = block * LOCAL_BLOCK;
            let fill = match remote_len {
                Some(len) if block_start < len => (len - block_start).min(LOCAL_BLOCK) as usize,
                _ => 0,
            };
            if fill > 0 {
                let bytes = (self.read)(ino, block_start, fill as u32)?;
                let n = bytes.len().min(fill);
                buf[..n].copy_from_slice(&bytes[..n]);
            }
            seeds.push((block, buf));
        }
        {
            let mut local = self.local_data.write().expect("local data");
            let entry = local.entry(ino).or_default();
            for (block, buf) in seeds {
                entry.blocks.entry(block).or_insert(buf);
            }
            let mut cursor = offset;
            let mut src = 0usize;
            while cursor < end {
                let block = cursor / LOCAL_BLOCK;
                let block_start = block * LOCAL_BLOCK;
                let in_block = (cursor - block_start) as usize;
                let take = ((end - cursor) as usize).min((LOCAL_BLOCK as usize) - in_block);
                let buf = entry
                    .blocks
                    .entry(block)
                    .or_insert_with(|| vec![0u8; LOCAL_BLOCK as usize]);
                buf[in_block..in_block + take].copy_from_slice(&data[src..src + take]);
                cursor += take as u64;
                src += take;
            }
        }
        // Persist the touched blocks before the caller sees success.
        if let Some(store) = &self.dirty_store {
            let local = self.local_data.read().expect("local data");
            if let Some(entry) = local.get(&ino) {
                for block in first_block..=last_block {
                    if let Some(buf) = entry.blocks.get(&block) {
                        store
                            .write_block(ino, block, buf)
                            .map_err(|e| StorWeaveError::Transient(format!("stage block: {e}")))?;
                    }
                }
            }
        }
        let mut tree = self.tree.write().expect("tree lock");
        if let Some(node) = tree.node_mut(ino) {
            node.size = node.size.max(end);
            node.mtime = SystemTime::now();
        }
        Ok(())
    }

    /// Truncate/extend the sparse local buffer to `size` so a later read sees
    /// zeros past the new end and never stale bytes.
    fn truncate_local(&self, ino: u64, size: u64, old_size: u64) {
        let mut local = self.local_data.write().expect("local data");
        // A remote file that was never written locally has no entry yet; record
        // its length so blocks past it read as zeros without fetching. Shrinking
        // lowers `remote_len` so bytes past the new end are never fetched.
        let entry = local.entry(ino).or_insert_with(|| LocalFile {
            remote_len: Some(old_size),
            blocks: BTreeMap::new(),
        });
        if let Some(rl) = entry.remote_len {
            entry.remote_len = Some(rl.min(size));
        }
        let keep = size.div_ceil(LOCAL_BLOCK);
        entry.blocks.retain(|&b, _| b < keep);
        if size % LOCAL_BLOCK != 0 {
            if let Some(block) = entry.blocks.get_mut(&(size / LOCAL_BLOCK)) {
                let keep_bytes = (size % LOCAL_BLOCK) as usize;
                if block.len() > keep_bytes {
                    block[keep_bytes..].fill(0);
                }
            }
        }
        let tail = entry.blocks.get(&(size / LOCAL_BLOCK)).cloned();
        drop(local);
        if let Some(store) = &self.dirty_store {
            let _ = store.truncate_blocks(ino, keep);
            // The partial tail block changed (zero-filled past `size`).
            if let Some(buf) = tail {
                if size % LOCAL_BLOCK != 0 {
                    let _ = store.write_block(ino, size / LOCAL_BLOCK, &buf);
                }
            }
        }
    }

    /// Read `[offset, offset+want)` merging local blocks over the backend
    /// closure. A block present locally is served from memory; a missing block
    /// comes from the closure, or zeros past the recorded remote length (or for
    /// a locally created file).
    pub fn read_merged(&self, ino: u64, offset: u64, want: u32) -> Result<Vec<u8>, StorWeaveError> {
        let end = offset + want as u64;
        let first_block = offset / LOCAL_BLOCK;
        let last_block = (end - 1) / LOCAL_BLOCK;
        let mut out = Vec::with_capacity(want as usize);
        // Snapshot the needed local slices, then drop the lock before any
        // backend call.
        let (remote_len, slices) = {
            let local = self.local_data.read().expect("local data");
            match local.get(&ino) {
                Some(entry) => {
                    let mut slices = Vec::with_capacity((last_block - first_block + 1) as usize);
                    for block in first_block..=last_block {
                        let block_start = block * LOCAL_BLOCK;
                        let in_block = (offset.max(block_start) - block_start) as usize;
                        let to = (end.min(block_start + LOCAL_BLOCK) - block_start) as usize;
                        let slice = entry
                            .blocks
                            .get(&block)
                            .map(|b| b[in_block..to.min(b.len())].to_vec());
                        slices.push((block, in_block, to - in_block, slice));
                    }
                    (entry.remote_len, slices)
                }
                // Never written locally: every byte comes from the backend.
                None => return (self.read)(ino, offset, want),
            }
        };
        for (block, in_block, len, slice) in slices {
            let block_start = block * LOCAL_BLOCK;
            let from = block_start + in_block as u64;
            let to = from + len as u64;
            // A restored file keeps its bytes in the staging store.
            let staged = match slice {
                Some(bytes) => Some(bytes),
                None => self
                    .dirty_store
                    .as_ref()
                    .and_then(|store| store.read_block(ino, block).ok().flatten())
                    .map(|buf| {
                        let to = (in_block + len).min(buf.len());
                        buf[in_block.min(buf.len())..to].to_vec()
                    }),
            };
            match staged {
                Some(bytes) => {
                    out.extend_from_slice(&bytes[..bytes.len().min(len)]);
                    if bytes.len() < len {
                        out.resize(out.len() + (len - bytes.len()), 0);
                    }
                }
                None => {
                    // Missing local block: zeros past the remote end (or for a
                    // locally created file), otherwise fetch from the backend.
                    let past_remote = match remote_len {
                        Some(rl) => block_start >= rl,
                        None => true,
                    };
                    if past_remote {
                        out.resize(out.len() + len, 0);
                    } else {
                        let fetch_len = match remote_len {
                            Some(rl) => (to.min(rl).saturating_sub(from)) as u32,
                            None => len as u32,
                        };
                        if fetch_len > 0 {
                            let bytes = (self.read)(ino, from, fetch_len)?;
                            let n = bytes.len().min(len);
                            out.extend_from_slice(&bytes[..n]);
                            if n < len {
                                out.resize(out.len() + (len - n), 0);
                            }
                        } else {
                            out.resize(out.len() + len, 0);
                        }
                    }
                }
            }
        }
        Ok(out)
    }

    fn notify(&self, event: WriteEvent) {
        if let Some(hook) = &self.write_hook {
            hook(event);
        }
    }

    /// Replace the inode cache (tests and `--lru-inodes`).
    pub fn with_inode_cache(mut self, inodes: lru::InodeCache) -> Self {
        self.inodes = inodes;
        self
    }

    /// Re-attach a locally modified file after a restart: its blocks live in
    /// the staging store and `remote_len` is the remote size the edit started
    /// from (`None` for a file created locally).
    pub fn restore_local(&self, ino: u64, remote_len: Option<u64>) {
        self.local_data
            .write()
            .expect("local data")
            .entry(ino)
            .or_insert_with(|| LocalFile {
                remote_len,
                blocks: BTreeMap::new(),
            });
    }
}

impl<F> Filesystem for ReadOnlyFs<F>
where
    F: Fn(u64, u64, u32) -> Result<Vec<u8>, StorWeaveError> + Send + Sync + 'static,
{
    fn init(&mut self, _req: &Request, _config: &mut KernelConfig) -> io::Result<()> {
        Ok(())
    }

    fn lookup(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let tree = self.tree.read().expect("tree lock");
        match tree.node(parent.into()) {
            Some(node) if node.kind != NodeKind::Dir => {
                reply.error(Errno::ENOTDIR);
                return;
            }
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
            Some(_) => {}
        }
        match tree.lookup(parent.into(), &name.to_string_lossy()) {
            Some(ino) => {
                let node = tree.node(ino).expect("lookup returned a missing node");
                self.inodes.insert(crate::lru::CachedNode {
                    ino: node.ino,
                    parent: node.parent,
                    path: node.name.clone(),
                    size: node.size,
                    is_dir: node.kind == NodeKind::Dir,
                });
                reply.entry(&TTL, &attr_with_mode(node, self.writable()), Generation(0));
            }
            None => reply.error(Errno::ENOENT),
        }
    }

    fn getattr(&self, _req: &Request, ino: INodeNo, _fh: Option<FileHandle>, reply: ReplyAttr) {
        let ino = u64::from(ino);
        // LRU hit refreshes recency; miss falls through to the authoritative tree.
        let _hit = self.inodes.get(ino);
        let tree = self.tree.read().expect("tree lock");
        match tree.node(ino) {
            Some(node) => reply.attr(&TTL, &attr_with_mode(node, self.writable())),
            None => reply.error(Errno::ENOENT),
        }
    }

    fn open(
        &self,
        _req: &Request,
        ino: INodeNo,
        _flags: OpenFlags,
        _kill_suid_gid: bool,
        reply: ReplyOpen,
    ) {
        let tree = self.tree.read().expect("tree lock");
        match tree.node(ino.into()) {
            Some(node) if node.kind == NodeKind::File => {
                let writable_open = _flags.acc_mode() != fuser::OpenAccMode::O_RDONLY;
                if writable_open && !self.writable() {
                    reply.error(Errno::EROFS);
                } else {
                    reply.opened(FileHandle(node.ino), FopenFlags::empty())
                }
            }
            Some(_) => reply.error(Errno::EISDIR),
            None => reply.error(Errno::ENOENT),
        }
    }

    fn read(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        size: u32,
        _flags: OpenFlags,
        _lock_owner: Option<fuser::LockOwner>,
        reply: ReplyData,
    ) {
        let ino = u64::from(ino);
        let (kind, file_size) = {
            let tree = self.tree.read().expect("tree lock");
            let Some(node) = tree.node(ino) else {
                reply.error(Errno::ENOENT);
                return;
            };
            (node.kind, node.size)
        };
        if kind != NodeKind::File {
            reply.error(Errno::EISDIR);
            return;
        }
        if offset >= file_size {
            reply.data(&[]);
            return;
        }
        let want = size.min((file_size - offset).min(u32::MAX as u64) as u32);
        if want == 0 {
            reply.data(&[]);
            return;
        }
        match self.read_merged(ino, offset, want) {
            Ok(data) => reply.data(&data),
            Err(e) => reply.error(errno_to_fuser(e)),
        }
    }

    fn readdir(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        let ino = u64::from(ino);
        let tree = self.tree.read().expect("tree lock");
        let Some(node) = tree.node(ino) else {
            reply.error(Errno::ENOENT);
            return;
        };
        if node.kind != NodeKind::Dir {
            reply.error(Errno::ENOTDIR);
            return;
        }

        let mut entries: Vec<(u64, FileType, String)> = vec![
            (ino, FileType::Directory, ".".into()),
            (node.parent, FileType::Directory, "..".into()),
        ];
        for &child in tree.children(ino) {
            if let Some(c) = tree.node(child) {
                let kind = match c.kind {
                    NodeKind::File => FileType::RegularFile,
                    NodeKind::Dir => FileType::Directory,
                };
                entries.push((child, kind, c.name.clone()));
            }
        }
        for (i, (child, kind, name)) in entries.into_iter().enumerate().skip(offset as usize) {
            if reply.add(INodeNo(child), (i + 1) as u64, kind, name) {
                break;
            }
        }
        reply.ok();
    }

    fn statfs(&self, _req: &Request, _ino: INodeNo, reply: ReplyStatfs) {
        let blocks = self.total_bytes.div_ceil(BLOCK_SIZE as u64);
        reply.statfs(blocks, 0, 0, 0, 0, BLOCK_SIZE, 255, 0);
    }

    fn setattr(
        &self,
        _req: &Request,
        ino: INodeNo,
        changes: SetAttr,
        _fh: Option<FileHandle>,
        _kill_suid_gid: bool,
        reply: ReplyAttr,
    ) {
        if !self.writable() {
            reply.error(Errno::EROFS);
            return;
        }
        if changes.mode.is_some()
            || changes.uid.is_some()
            || changes.gid.is_some()
            || changes.atime.is_some()
            || changes.mtime.is_some()
            || changes.ctime.is_some()
        {
            reply.error(Errno::ENOTSUP);
            return;
        }
        let ino = u64::from(ino);
        let mut tree = self.tree.write().expect("tree lock");
        if let Some(size) = changes.size {
            let old_size = tree.node(ino).map(|n| n.size).unwrap_or(size);
            if !tree.set_size(ino, size) {
                reply.error(Errno::ENOENT);
                return;
            }
            self.truncate_local(ino, size, old_size);
            drop(tree);
            self.notify(WriteEvent::Truncate {
                ino,
                size,
                old_size,
            });
            let tree = self.tree.read().expect("tree lock");
            return match tree.node(ino) {
                Some(node) => reply.attr(&TTL, &attr_with_mode(node, self.writable())),
                None => reply.error(Errno::ENOENT),
            };
        }
        match tree.node(ino) {
            Some(node) => reply.attr(&TTL, &attr_with_mode(node, self.writable())),
            None => reply.error(Errno::ENOENT),
        }
    }

    // --- Unsupported POSIX operations: fail with ENOTSUP, never emulate. ---

    fn link(
        &self,
        _req: &Request,
        _ino: INodeNo,
        _newparent: INodeNo,
        _newname: &OsStr,
        reply: ReplyEntry,
    ) {
        reply.error(Errno::ENOTSUP);
    }

    fn setlk(
        &self,
        _req: &Request,
        _ino: INodeNo,
        _fh: FileHandle,
        _lock_owner: fuser::LockOwner,
        _start: u64,
        _end: u64,
        _lock_type: fuser::LockType,
        _pid: u32,
        _sleep: bool,
        reply: fuser::ReplyEmpty,
    ) {
        reply.error(Errno::ENOTSUP);
    }

    fn create(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        _mode: fuser::Mode,
        _umask: fuser::Mode,
        _flags: OpenFlags,
        _kill_suid_gid: bool,
        _owner: fuser::Owner,
        _security_contexts: &[fuser::SecurityContext<'_>],
        reply: fuser::ReplyCreate,
    ) {
        if !self.writable() {
            reply.error(Errno::EROFS);
            return;
        }
        let parent = u64::from(parent);
        let name = name.to_string_lossy().to_string();
        let mut tree = self.tree.write().expect("tree lock");
        if let Err(e) = check_parent(&tree, parent) {
            reply.error(errno_to_fuser(e));
            return;
        }
        if tree.lookup(parent, &name).is_some() {
            reply.error(Errno::EEXIST);
            return;
        }
        let ino = tree.add_file_size(parent, &name, 0);
        self.local_data
            .write()
            .expect("local data")
            .insert(ino, LocalFile::default());
        let node = tree.node(ino).expect("new node");
        let attr = attr_with_mode(node, self.writable());
        drop(tree);
        self.notify(WriteEvent::Create { ino, parent, name });
        reply.created(
            &TTL,
            &attr,
            Generation(0),
            FileHandle(ino),
            FopenFlags::empty(),
        );
    }

    fn mkdir(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        _mode: fuser::Mode,
        _umask: fuser::Mode,
        _owner: fuser::Owner,
        _security_contexts: &[fuser::SecurityContext<'_>],
        reply: ReplyEntry,
    ) {
        if !self.writable() {
            reply.error(Errno::EROFS);
            return;
        }
        let parent = u64::from(parent);
        let name = name.to_string_lossy().to_string();
        let mut tree = self.tree.write().expect("tree lock");
        if let Err(e) = check_parent(&tree, parent) {
            reply.error(errno_to_fuser(e));
            return;
        }
        if tree.lookup(parent, &name).is_some() {
            reply.error(Errno::EEXIST);
            return;
        }
        let ino = tree.add_dir(parent, &name);
        let node = tree.node(ino).expect("new dir");
        let attr = attr_with_mode(node, self.writable());
        drop(tree);
        self.notify(WriteEvent::Mkdir { ino, parent, name });
        reply.entry(&TTL, &attr, Generation(0));
    }

    fn unlink(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: fuser::ReplyEmpty) {
        if !self.writable() {
            reply.error(Errno::EROFS);
            return;
        }
        let parent = u64::from(parent);
        let name = name.to_string_lossy().to_string();
        let mut tree = self.tree.write().expect("tree lock");
        let Some(ino) = tree.lookup(parent, &name) else {
            reply.error(Errno::ENOENT);
            return;
        };
        match tree.node(ino).map(|n| n.kind) {
            Some(NodeKind::File) => {}
            Some(NodeKind::Dir) => {
                reply.error(Errno::EISDIR);
                return;
            }
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        }
        tree.remove(ino);
        self.local_data.write().expect("local data").remove(&ino);
        if let Some(store) = &self.dirty_store {
            let _ = store.remove_file(ino);
        }
        drop(tree);
        self.notify(WriteEvent::Unlink { ino, parent, name });
        reply.ok();
    }

    fn rmdir(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: fuser::ReplyEmpty) {
        if !self.writable() {
            reply.error(Errno::EROFS);
            return;
        }
        let parent = u64::from(parent);
        let name = name.to_string_lossy().to_string();
        let mut tree = self.tree.write().expect("tree lock");
        let Some(ino) = tree.lookup(parent, &name) else {
            reply.error(Errno::ENOENT);
            return;
        };
        if tree.node(ino).map(|n| n.kind) != Some(NodeKind::Dir) {
            reply.error(Errno::ENOTDIR);
            return;
        }
        if !tree.children(ino).is_empty() {
            reply.error(Errno::ENOTEMPTY);
            return;
        }
        tree.remove(ino);
        drop(tree);
        self.notify(WriteEvent::Rmdir { ino, parent, name });
        reply.ok();
    }

    fn rename(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        _flags: fuser::RenameFlags,
        _owner: Option<fuser::Owner>,
        reply: fuser::ReplyEmpty,
    ) {
        if !self.writable() {
            reply.error(Errno::EROFS);
            return;
        }
        let parent = u64::from(parent);
        let newparent = u64::from(newparent);
        let name = name.to_string_lossy().to_string();
        let newname = newname.to_string_lossy().to_string();
        let mut tree = self.tree.write().expect("tree lock");
        let Some(ino) = tree.lookup(parent, &name) else {
            reply.error(Errno::ENOENT);
            return;
        };
        match tree.node(newparent) {
            Some(n) if n.kind == NodeKind::Dir => {}
            Some(_) => {
                reply.error(Errno::ENOTDIR);
                return;
            }
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        }
        let replaced = tree
            .lookup(newparent, &newname)
            .filter(|&existing| existing != ino);
        if !tree.rename(ino, newparent, &newname) {
            reply.error(Errno::EINVAL);
            return;
        }
        if let Some(existing) = replaced {
            self.local_data
                .write()
                .expect("local data")
                .remove(&existing);
            if let Some(store) = &self.dirty_store {
                let _ = store.remove_file(existing);
            }
        }
        drop(tree);
        if let Some(existing) = replaced {
            // The replaced target is gone: record it like an unlink so the
            // write-back queue drops its row and deletes its remote object.
            self.notify(WriteEvent::Unlink {
                ino: existing,
                parent: newparent,
                name: newname.clone(),
            });
        }
        self.notify(WriteEvent::Rename {
            ino,
            newparent,
            newname,
        });
        reply.ok();
    }

    fn write(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        data: &[u8],
        _write_flags: fuser::WriteFlags,
        _flags: OpenFlags,
        _lock_owner: Option<fuser::LockOwner>,
        reply: fuser::ReplyWrite,
    ) {
        if !self.writable() {
            reply.error(Errno::EROFS);
            return;
        }
        let ino = u64::from(ino);
        let old_size = {
            let tree = self.tree.read().expect("tree lock");
            tree.node(ino).map(|n| n.size).unwrap_or(0)
        };
        match self.local_write(ino, offset, data) {
            Ok(()) => {
                self.notify(WriteEvent::Write {
                    ino,
                    offset,
                    len: data.len() as u64,
                    old_size,
                });
                reply.written(data.len() as u32);
            }
            Err(e) => reply.error(errno_to_fuser(e)),
        }
    }
}

fn check_parent(tree: &VirtualTree, parent: u64) -> Result<(), StorWeaveError> {
    match tree.node(parent) {
        Some(n) if n.kind == NodeKind::Dir => Ok(()),
        Some(_) => Err(StorWeaveError::InvalidInput(
            "parent is not a directory".into(),
        )),
        None => Err(StorWeaveError::NotFound(format!("parent inode {parent}"))),
    }
}

fn errno_to_fuser(e: StorWeaveError) -> Errno {
    match e.errno() {
        n if n == errno::EACCES => Errno::EACCES,
        n if n == errno::EAGAIN => Errno::EAGAIN,
        n if n == errno::EIO => Errno::EIO,
        n if n == errno::ENOENT => Errno::ENOENT,
        n if n == errno::ENOSPC => Errno::ENOSPC,
        n if n == errno::ENOTSUP => Errno::ENOTSUP,
        n if n == errno::ETIMEDOUT => Errno::ETIMEDOUT,
        _ => Errno::EIO,
    }
}

/// Mount options for the read-only spike mount.
pub fn mount_options() -> Config {
    let mut config = Config::default();
    config.mount_options = vec![MountOption::RO, MountOption::FSName("storweave".into())];
    config
}

/// Mount options for a writable mount (write-back queue attached).
pub fn mount_options_rw() -> Config {
    let mut config = Config::default();
    config.mount_options = vec![
        MountOption::RW,
        MountOption::FSName("storweave".into()),
        MountOption::DefaultPermissions,
    ];
    config
}

/// Mount `fs` at `mountpoint` and wait until it is unmounted. `SIGINT` and
/// `SIGTERM` trigger a clean unmount (no stale mount left behind).
///
/// Async: the caller awaits it inside its runtime; no nested `block_on`.
pub async fn mount_readonly<F>(fs: ReadOnlyFs<F>, mountpoint: PathBuf) -> io::Result<()>
where
    F: Fn(u64, u64, u32) -> Result<Vec<u8>, StorWeaveError> + Send + Sync + 'static,
{
    let writable = fs.writable();
    mount_with(fs, mountpoint, writable).await
}

/// Mount `fs` at `mountpoint`, waiting for unmount. Writable mounts use `RW`
/// mount options; read-only mounts use `RO`.
pub async fn mount_with<F>(fs: ReadOnlyFs<F>, mountpoint: PathBuf, writable: bool) -> io::Result<()>
where
    F: Fn(u64, u64, u32) -> Result<Vec<u8>, StorWeaveError> + Send + Sync + 'static,
{
    std::fs::create_dir_all(&mountpoint)?;
    let options = if writable {
        mount_options_rw()
    } else {
        mount_options()
    };
    let session = fuser::spawn_mount(fs, &mountpoint, &options)?;
    let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = sigint.recv() => {}
        _ = sigterm.recv() => {}
    }
    session.umount_and_join()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tree_lookup_and_attrs() {
        let mut tree = VirtualTree::new();
        let dir = tree.add_dir(ROOT, "media");
        let file = tree.add_file(dir, "a.txt", b"hello");
        assert_eq!(tree.lookup(ROOT, "media"), Some(dir));
        assert_eq!(tree.lookup(dir, "a.txt"), Some(file));
        assert_eq!(tree.lookup(dir, "missing"), None);

        let node = tree.node(file).unwrap();
        assert_eq!(node.kind, NodeKind::File);
        let a = attr(node);
        assert_eq!(a.size, 5);
        assert_eq!(a.kind, FileType::RegularFile);
        assert_eq!(a.perm, 0o444);
        assert_eq!(a.blocks, 1);

        let d = attr(tree.node(dir).unwrap());
        assert_eq!(d.kind, FileType::Directory);
        assert_eq!(d.perm, 0o555);
        assert_eq!(d.nlink, 2);
    }

    #[test]
    fn children_are_listed_in_insertion_order() {
        let mut tree = VirtualTree::new();
        let a = tree.add_file(ROOT, "a", b"1");
        let b = tree.add_dir(ROOT, "b");
        assert_eq!(tree.children(ROOT), &[a, b]);
    }

    #[test]
    fn lookup_and_read_semantics() {
        let mut tree = VirtualTree::new();
        let dir = tree.add_dir(ROOT, "media");
        let file = tree.add_file(dir, "a.txt", b"hello world");

        assert_eq!(lookup_errno(&tree, dir, "a.txt"), Ok(file));
        assert_eq!(lookup_errno(&tree, dir, "missing"), Err(errno::ENOENT));
        assert_eq!(lookup_errno(&tree, ROOT, "missing"), Err(errno::ENOENT));
        assert_eq!(lookup_errno(&tree, file, "x"), Err(errno::ENOTDIR));
        assert_eq!(lookup_errno(&tree, 999, "x"), Err(errno::ENOENT));

        let data = b"hello world";
        assert_eq!(tree.read_range(file, 0, 5, data).unwrap(), b"hello");
        assert_eq!(tree.read_range(file, 6, 100, data).unwrap(), b"world");
        assert_eq!(tree.read_range(file, 11, 5, data).unwrap(), b"");
        assert_eq!(tree.read_range(file, 999, 5, data).unwrap(), b"");
        assert!(tree.read_range(dir, 0, 1, data).is_err());
        assert!(tree.read_range(999, 0, 1, data).is_err());
    }

    #[test]
    fn upsert_keeps_inode_and_remove_prunes_subtree() {
        let mut tree = VirtualTree::new();
        let dir = tree.add_dir(ROOT, "d");
        let f = tree.add_file_size(dir, "a", 10);
        assert_eq!(tree.upsert_file(dir, "a", 20), f, "upsert keeps the inode");
        assert_eq!(tree.node(f).unwrap().size, 20);
        let f2 = tree.upsert_file(dir, "b", 5);
        assert_ne!(f2, f);
        assert_eq!(tree.children(dir).len(), 2);

        assert!(tree.remove(dir));
        assert!(tree.node(dir).is_none());
        assert!(tree.node(f).is_none(), "descendants go with the directory");
        assert!(tree.node(f2).is_none());
        assert!(tree.children(ROOT).is_empty());
        assert!(!tree.remove(ROOT), "root cannot be removed");
    }

    #[test]
    fn remove_prunes_nested_children_maps() {
        let mut tree = VirtualTree::new();
        let a = tree.add_dir(ROOT, "a");
        let b = tree.add_dir(a, "b");
        let f = tree.add_file_size(b, "f", 1);
        assert!(tree.remove(a));
        assert!(tree.node(a).is_none() && tree.node(b).is_none() && tree.node(f).is_none());
        assert!(tree.children(ROOT).is_empty());
        assert!(tree.children(a).is_empty() && tree.children(b).is_empty());
    }

    #[test]
    fn update_file_resolves_name_collision_by_removing_old_node() {
        let mut tree = VirtualTree::new();
        let f1 = tree.add_file_size(ROOT, "a.txt", 1);
        let f2 = tree.add_file_size(ROOT, "b.txt", 2);
        assert!(tree.update_file(f2, "a.txt", 3));
        assert_eq!(tree.lookup(ROOT, "a.txt"), Some(f2));
        assert!(tree.node(f1).is_none(), "colliding old node is removed");
        assert_eq!(tree.children(ROOT), &[f2]);
        assert_eq!(tree.node(f2).unwrap().size, 3);
    }

    #[test]
    fn rename_moves_and_rejects_cycles() {
        let mut tree = VirtualTree::new();
        let a = tree.add_dir(ROOT, "a");
        let b = tree.add_dir(a, "b");
        let f = tree.add_file_size(b, "f.txt", 3);
        assert!(tree.rename(f, ROOT, "g.txt"));
        assert_eq!(tree.lookup(ROOT, "g.txt"), Some(f));
        assert!(tree.lookup(b, "f.txt").is_none());
        assert!(tree.children(b).is_empty());

        assert!(
            !tree.rename(a, b, "x"),
            "cannot move a dir into its own subtree"
        );
        assert!(!tree.rename(ROOT, ROOT, "x"), "root cannot move");
        assert!(!tree.rename(f, 999, "x"), "missing parent");
    }

    #[test]
    fn rename_replaces_existing_target() {
        let mut tree = VirtualTree::new();
        let a = tree.add_file_size(ROOT, "a", 1);
        let b = tree.add_file_size(ROOT, "b", 2);
        assert!(tree.rename(a, ROOT, "b"));
        assert!(tree.node(b).is_none(), "target is replaced");
        assert_eq!(tree.lookup(ROOT, "b"), Some(a));
        assert_eq!(tree.children(ROOT), &[a]);
    }

    #[test]
    fn set_size_truncates_files_only() {
        let mut tree = VirtualTree::new();
        let f = tree.add_file_size(ROOT, "f", 10);
        let d = tree.add_dir(ROOT, "d");
        assert!(tree.set_size(f, 3));
        assert_eq!(tree.node(f).unwrap().size, 3);
        assert!(!tree.set_size(d, 0));
        assert!(!tree.set_size(999, 0));
    }

    #[test]
    fn local_write_seeds_only_touched_blocks() {
        // 3 MiB remote file served by a counting closure.
        let size = 3 * LOCAL_BLOCK;
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let calls_for_closure = Arc::clone(&calls);
        let tree = {
            let mut t = VirtualTree::new();
            t.add_file_size(ROOT, "big.bin", size);
            t
        };
        let fs = ReadOnlyFs::new(
            tree,
            move |_ino, offset, want| {
                calls_for_closure.lock().unwrap().push((offset, want));
                Ok((0..want as u64)
                    .map(|i| ((offset + i) % 251) as u8)
                    .collect())
            },
            size,
        )
        .with_write_hook(Arc::new(|_| {}));
        let ino = fs.tree.read().unwrap().lookup(ROOT, "big.bin").unwrap();
        // Write 4 bytes at offset 100: only block 0 is partially covered.
        fs.local_write(ino, 100, &[9, 9, 9, 9]).unwrap();
        assert_eq!(
            calls.lock().unwrap().as_slice(),
            &[(0, LOCAL_BLOCK as u32)],
            "only the touched block is seeded"
        );
        // Read back across the written bytes.
        let got = fs.read_merged(ino, 96, 12).unwrap();
        assert_eq!(&got[4..8], &[9, 9, 9, 9]);
        assert_eq!(got[0], 96u8);
        assert_eq!(got[11], 107u8);
    }

    #[test]
    fn local_write_full_block_does_not_seed() {
        let size = 2 * LOCAL_BLOCK;
        let calls = Arc::new(std::sync::Mutex::new(0u32));
        let calls_for_closure = Arc::clone(&calls);
        let tree = {
            let mut t = VirtualTree::new();
            t.add_file_size(ROOT, "f", size);
            t
        };
        let fs = ReadOnlyFs::new(
            tree,
            move |_ino, _o, want| {
                *calls_for_closure.lock().unwrap() += 1;
                Ok(vec![0u8; want as usize])
            },
            size,
        )
        .with_write_hook(Arc::new(|_| {}));
        let ino = fs.tree.read().unwrap().lookup(ROOT, "f").unwrap();
        fs.local_write(ino, 0, &vec![1u8; LOCAL_BLOCK as usize])
            .unwrap();
        assert_eq!(*calls.lock().unwrap(), 0, "a full block needs no seed");
    }

    #[test]
    fn truncate_shrinks_and_extends_reads_as_zeros() {
        let tree = {
            let mut t = VirtualTree::new();
            t.add_file_size(ROOT, "f", 0);
            t
        };
        let fs = ReadOnlyFs::new(tree, |_ino, _o, _w| unreachable!(), 0)
            .with_write_hook(Arc::new(|_| {}));
        let ino = fs.tree.read().unwrap().lookup(ROOT, "f").unwrap();
        fs.local_write(ino, 0, b"hello world").unwrap();
        assert_eq!(fs.read_merged(ino, 0, 11).unwrap(), b"hello world");

        // Shrink to 5, then extend to 8: the tail must read as zeros.
        fs.tree.write().unwrap().set_size(ino, 5);
        fs.truncate_local(ino, 5, 11);
        fs.tree.write().unwrap().set_size(ino, 8);
        fs.truncate_local(ino, 8, 5);
        assert_eq!(fs.read_merged(ino, 0, 8).unwrap(), b"hello\0\0\0");
    }

    #[test]
    fn writable_mount_reports_writable_permissions() {
        let mut tree = VirtualTree::new();
        let f = tree.add_file_size(ROOT, "f", 1);
        let d = tree.add_dir(ROOT, "d");
        assert_eq!(attr_with_mode(tree.node(f).unwrap(), false).perm, 0o444);
        assert_eq!(attr_with_mode(tree.node(d).unwrap(), false).perm, 0o555);
        assert_eq!(attr_with_mode(tree.node(f).unwrap(), true).perm, 0o644);
        assert_eq!(attr_with_mode(tree.node(d).unwrap(), true).perm, 0o755);
    }

    #[test]
    fn errno_mapping_covers_core_variants() {
        assert_eq!(errno_to_fuser(StorWeaveError::QuotaExceeded), Errno::ENOSPC);
        assert_eq!(
            errno_to_fuser(StorWeaveError::NotFound("x".into())),
            Errno::ENOENT
        );
        assert_eq!(
            errno_to_fuser(StorWeaveError::Unsupported("x")),
            Errno::ENOTSUP
        );
        assert_eq!(errno_to_fuser(StorWeaveError::Offline), Errno::EIO);
    }

    #[test]
    fn read_merged_without_local_entry_fetches_remote_bytes() {
        // Regression: a file never written locally has no `local_data` entry;
        // read_merged must still fetch from the backend closure.
        let tree = {
            let mut t = VirtualTree::new();
            t.add_file(ROOT, "remote.txt", b"remote payload");
            t
        };
        let fs = ReadOnlyFs::new(
            tree,
            |_ino, offset, want| {
                let data = b"remote payload";
                let start = (offset as usize).min(data.len());
                let end = (start + want as usize).min(data.len());
                Ok(data[start..end].to_vec())
            },
            14,
        );
        let ino = fs.tree.read().unwrap().lookup(ROOT, "remote.txt").unwrap();
        assert_eq!(fs.read_merged(ino, 0, 6).unwrap(), b"remote");
        assert_eq!(fs.read_merged(ino, 7, 7).unwrap(), b"payload");
    }

    #[test]
    fn truncate_remote_file_never_written_locally_never_fetches_past_end() {
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let calls_for_closure = Arc::clone(&calls);
        let tree = {
            let mut t = VirtualTree::new();
            t.add_file_size(ROOT, "remote.bin", 2 * LOCAL_BLOCK);
            t
        };
        let fs = ReadOnlyFs::new(
            tree,
            move |_ino, offset, want| {
                calls_for_closure.lock().unwrap().push((offset, want));
                Ok(vec![7u8; want as usize])
            },
            2 * LOCAL_BLOCK,
        )
        .with_write_hook(Arc::new(|_| {}));
        let ino = fs.tree.read().unwrap().lookup(ROOT, "remote.bin").unwrap();

        // Shrink to 100 bytes, then extend to 200: only bytes < 100 may be
        // fetched; the tail must read as zeros.
        fs.tree.write().unwrap().set_size(ino, 100);
        fs.truncate_local(ino, 100, 2 * LOCAL_BLOCK);
        fs.tree.write().unwrap().set_size(ino, 200);
        fs.truncate_local(ino, 200, 100);

        let got = fs.read_merged(ino, 0, 200).unwrap();
        assert_eq!(got.len(), 200);
        assert!(got[..100].iter().all(|&b| b == 7));
        assert!(got[100..].iter().all(|&b| b == 0), "tail must be zeros");
        let fetched_end: u64 = calls
            .lock()
            .unwrap()
            .iter()
            .map(|(o, w)| o + *w as u64)
            .max()
            .unwrap_or(0);
        assert!(fetched_end <= 100, "must not fetch past the truncate point");
    }
}
