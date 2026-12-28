//! Linux FUSE mount (read-only spike): a virtual tree served from an in-memory
//! map, proving mount/getattr/readdir/open/read/statfs and the clean `ENOTSUP`
//! rejection of the POSIX operations the Archive/Media profile does not support.

use std::collections::BTreeMap;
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
use storweave_core::error::{errno, StorWeaveError};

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
    /// the inode stable so open handles stay valid).
    pub fn update_file(&mut self, ino: u64, name: &str, size: u64) -> bool {
        let Some(node) = self.nodes.get_mut(&ino) else {
            return false;
        };
        if node.kind != NodeKind::File {
            return false;
        }
        node.name = name.to_string();
        node.size = size;
        node.mtime = SystemTime::now();
        true
    }

    /// Remove `ino` and any descendants. Returns true when something existed.
    pub fn remove(&mut self, ino: u64) -> bool {
        if ino == ROOT {
            return false;
        }
        let Some(node) = self.nodes.get(&ino) else {
            return false;
        };
        let parent = node.parent;
        let mut stack = vec![ino];
        while let Some(cur) = stack.pop() {
            if let Some(n) = self.nodes.remove(&cur) {
                if let Some(kids) = self.children.remove(&cur) {
                    stack.extend(kids);
                }
                if let Some(siblings) = self.children.get_mut(&parent) {
                    siblings.retain(|&c| c != cur);
                }
                let _ = n;
            }
        }
        true
    }

    pub fn node(&self, ino: u64) -> Option<&Node> {
        self.nodes.get(&ino)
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
    pub fn read_range(&self, ino: u64, offset: u64, size: u32, data: &[u8]) -> Result<Vec<u8>, StorWeaveError> {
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

fn attr(node: &Node) -> FileAttr {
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
            NodeKind::File => 0o444,
            NodeKind::Dir => 0o555,
        },
        nlink: match node.kind {
            NodeKind::File => 1,
            NodeKind::Dir => 2,
        },
        uid: 0,
        gid: 0,
        rdev: 0,
        blksize: BLOCK_SIZE,
        flags: 0,
    }
}

/// Read-only FUSE adapter over a [`VirtualTree`]. Data bytes are supplied by a
/// closure keyed by inode so the same adapter serves both the in-memory spike
/// and the CLI demo (where data comes from a backend).
pub struct ReadOnlyFs<F: Fn(u64, u64, u32) -> Result<Vec<u8>, StorWeaveError> + Send + Sync> {
    pub tree: Arc<RwLock<VirtualTree>>,
    pub read: F,
    pub total_bytes: u64,
    pub inodes: lru::InodeCache,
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
        }
    }

    /// Replace the inode cache (tests and `--lru-inodes`).
    pub fn with_inode_cache(mut self, inodes: lru::InodeCache) -> Self {
        self.inodes = inodes;
        self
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
                reply.entry(&TTL, &attr(node), Generation(0));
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
            Some(node) => reply.attr(&TTL, &attr(node)),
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
                if _flags.acc_mode() != fuser::OpenAccMode::O_RDONLY {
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
        match (self.read)(ino, offset, want) {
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

    fn setattr(
        &self,
        _req: &Request,
        _ino: INodeNo,
        _changes: SetAttr,
        _fh: Option<FileHandle>,
        _kill_suid_gid: bool,
        reply: ReplyAttr,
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
        _parent: INodeNo,
        _name: &OsStr,
        _mode: fuser::Mode,
        _umask: fuser::Mode,
        _flags: OpenFlags,
        _kill_suid_gid: bool,
        _owner: fuser::Owner,
        _security_contexts: &[fuser::SecurityContext<'_>],
        reply: fuser::ReplyCreate,
    ) {
        reply.error(Errno::ENOTSUP);
    }

    fn mkdir(
        &self,
        _req: &Request,
        _parent: INodeNo,
        _name: &OsStr,
        _mode: fuser::Mode,
        _umask: fuser::Mode,
        _owner: fuser::Owner,
        _security_contexts: &[fuser::SecurityContext<'_>],
        reply: ReplyEntry,
    ) {
        reply.error(Errno::ENOTSUP);
    }

    fn unlink(&self, _req: &Request, _parent: INodeNo, _name: &OsStr, reply: fuser::ReplyEmpty) {
        reply.error(Errno::ENOTSUP);
    }

    fn rmdir(&self, _req: &Request, _parent: INodeNo, _name: &OsStr, reply: fuser::ReplyEmpty) {
        reply.error(Errno::ENOTSUP);
    }

    fn rename(
        &self,
        _req: &Request,
        _parent: INodeNo,
        _name: &OsStr,
        _newparent: INodeNo,
        _newname: &OsStr,
        _flags: fuser::RenameFlags,
        _owner: Option<fuser::Owner>,
        reply: fuser::ReplyEmpty,
    ) {
        reply.error(Errno::ENOTSUP);
    }

    fn write(
        &self,
        _req: &Request,
        _ino: INodeNo,
        _fh: FileHandle,
        _offset: u64,
        _data: &[u8],
        _write_flags: fuser::WriteFlags,
        _flags: OpenFlags,
        _lock_owner: Option<fuser::LockOwner>,
        reply: fuser::ReplyWrite,
    ) {
        reply.error(Errno::ENOTSUP);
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

/// Mount `fs` at `mountpoint` and wait until it is unmounted. `SIGINT` and
/// `SIGTERM` trigger a clean unmount (no stale mount left behind).
///
/// Async: the caller awaits it inside its runtime; no nested `block_on`.
pub async fn mount_readonly<F>(fs: ReadOnlyFs<F>, mountpoint: PathBuf) -> io::Result<()>
where
    F: Fn(u64, u64, u32) -> Result<Vec<u8>, StorWeaveError> + Send + Sync + 'static,
{
    std::fs::create_dir_all(&mountpoint)?;
    let session = fuser::spawn_mount(fs, &mountpoint, &mount_options())?;
    let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let mut sigterm =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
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
    fn errno_mapping_covers_core_variants() {
        assert_eq!(errno_to_fuser(StorWeaveError::QuotaExceeded), Errno::ENOSPC);
        assert_eq!(errno_to_fuser(StorWeaveError::NotFound("x".into())), Errno::ENOENT);
        assert_eq!(errno_to_fuser(StorWeaveError::Unsupported("x")), Errno::ENOTSUP);
        assert_eq!(errno_to_fuser(StorWeaveError::Offline), Errno::EIO);
    }
}
