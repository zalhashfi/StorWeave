//! Write-back worker: uploads locally modified files to the backend.
//!
//! Source of truth for *what* to upload is the `dirty_files` table plus the
//! staging store on disk (blocks staged by `fs-linux` before the FUSE write
//! was acknowledged). The worker is idempotent: each pass reads `pending`
//! rows, uploads each one, then removes the row and its staged blocks.
//!
//! A file is uploaded as the merge of its staged blocks over the remote base
//! (`base_size` bytes) with zeros past the end, so a partial edit never loses
//! untouched remote blocks and never buffers the whole file in memory.
//!
//! Conflict handling (ADR 5): before overwriting a remote file the worker
//! compares the remote version marker with `base_etag`. A mismatch means the
//! remote changed under us: the local version is uploaded as a **conflict
//! copy** (`<name> (conflict <ts>).<ext>`) and the original remote file is
//! left untouched — never a silent last-write-wins.
//!
//! Copy-on-write (Telegram): the new message is sent first, the index is
//! committed, and only then is the old message queued in `orphan_gc_queue`.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use storweave_backend_gdrive::{
    DriveHubT, UploadSession, UploadTarget, delete_file, file_metadata, read_block, rename_file,
    upload_resumable,
};
use storweave_backend_telegram::{PeerRef, Telegram};
use storweave_cache::{DiskCache, StagingStore};
use storweave_core::error::{Retry, StorWeaveError};
use storweave_index::{Chunk, DirtyFile, Index, Orphan};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Backend operations the worker needs. Kept as a trait so the worker can be
/// tested with a fake backend and no network.
pub trait UploadBackend: Send + Sync {
    /// Backend key used in `orphan_gc_queue` (`gdrive` / `telegram`).
    fn name(&self) -> &'static str;

    /// Upload `target` (name / remote id / size) with the bytes merged from
    /// the staged blocks over the remote base described by `base` (the
    /// original row; a conflict copy has `target.remote_id = None` but still
    /// merges over the original remote file).
    fn upload<'a>(
        &'a self,
        target: &'a DirtyFile,
        base: &'a DirtyFile,
        staging: &'a StagingStore,
    ) -> BoxFuture<'a, Result<UploadedFile, StorWeaveError>>;

    /// Fetch `[start, start+len)` of a remote file (the base of a merge).
    fn read_remote<'a>(
        &'a self,
        remote_id: &'a str,
        start: u64,
        len: u64,
    ) -> BoxFuture<'a, Result<Vec<u8>, StorWeaveError>>;

    /// Rename an existing remote file without re-uploading content.
    fn rename<'a>(
        &'a self,
        remote_id: &'a str,
        new_name: &'a str,
    ) -> BoxFuture<'a, Result<(), StorWeaveError>>;

    /// Delete a remote file (unlink / copy-on-write cleanup).
    fn delete<'a>(&'a self, remote_id: &'a str) -> BoxFuture<'a, Result<(), StorWeaveError>>;

    /// Current version marker of a remote file (`None` when it is gone).
    fn remote_version<'a>(
        &'a self,
        remote_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<String>, StorWeaveError>>;

    /// Every remote object that makes up the file `remote_id` (multi-part
    /// Telegram uploads have one message per part; Drive has a single file).
    fn remote_refs(&self, remote_id: &str) -> Vec<String> {
        vec![remote_id.to_string()]
    }
}

/// Result of one upload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadedFile {
    pub remote_id: String,
    pub etag: Option<String>,
}

/// What the mount must update after a row commits: the inode now points at
/// `remote_id` (new id on Telegram copy-on-write or a conflict copy) and may
/// have a new name/size.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Commit {
    pub ino: u64,
    pub old_remote_id: Option<String>,
    pub remote_id: String,
    pub etag: Option<String>,
    pub name: String,
    pub size: u64,
}

/// Conflict copy name per ADR 5: `<name> (conflict <ts>).<ext>`.
pub fn conflict_name(name: &str, ts: u64) -> String {
    match name.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() && !ext.is_empty() => {
            format!("{stem} (conflict {ts}).{ext}")
        }
        _ => format!("{name} (conflict {ts})"),
    }
}

/// Read `[start, start+len)` of the merged local file: staged block if
/// present, else remote base bytes when the block lies below `base_size`, else
/// zeros.
/// Where the untouched blocks of a merge come from (the file as it was
/// before the local edit).
#[derive(Debug, Clone, Copy)]
pub struct MergeBase<'a> {
    pub ino: u64,
    pub remote_id: Option<&'a str>,
    pub size: Option<u64>,
}

pub async fn read_merged_chunk(
    staging: &StagingStore,
    backend: &dyn UploadBackend,
    base: MergeBase<'_>,
    start: u64,
    len: u64,
) -> Result<Vec<u8>, StorWeaveError> {
    let ino = base.ino;
    let base_remote_id = base.remote_id;
    let base_size = base.size;
    let bs = staging.block_size();
    let mut out = Vec::with_capacity(len as usize);
    let end = start + len;
    let mut pos = start;
    while pos < end {
        let block = pos / bs;
        let block_start = block * bs;
        let in_block = (pos - block_start) as usize;
        let take = ((end - pos) as usize).min(bs as usize - in_block);
        let staged = staging
            .read_block(ino, block)
            .map_err(|e| StorWeaveError::Transient(format!("staging read: {e}")))?;
        if let Some(bytes) = staged {
            let mut buf = vec![0u8; take];
            if in_block < bytes.len() {
                let n = (in_block + take).min(bytes.len()) - in_block;
                buf[..n].copy_from_slice(&bytes[in_block..in_block + n]);
            }
            out.extend_from_slice(&buf);
        } else {
            let base = base_size.unwrap_or(0);
            let base_block = if block_start < base {
                (base - block_start).min(bs) as usize
            } else {
                0
            };
            let available = base_block.saturating_sub(in_block).min(take);
            match base_remote_id {
                Some(remote_id) if available > 0 => {
                    let bytes = backend
                        .read_remote(remote_id, pos, available as u64)
                        .await?;
                    let n = bytes.len().min(available);
                    out.extend_from_slice(&bytes[..n]);
                    if n < take {
                        out.resize(out.len() + (take - n), 0);
                    }
                }
                _ => out.resize(out.len() + take, 0),
            }
        }
        pos += take as u64;
    }
    Ok(out)
}

/// One pass over the pending dirty files. Returns the number of rows
/// committed (uploaded or renamed).
///
/// `now` supplies the conflict-copy timestamp.
pub async fn run_pass(
    index: &Index,
    backend: &dyn UploadBackend,
    staging: &StagingStore,
    cache: Option<&DiskCache>,
    now: u64,
) -> Vec<Commit> {
    let mut commits = Vec::new();
    for row in DirtyFile::pending(index.reader()) {
        if let Some(commit) = process_one(index, backend, staging, cache, &row, now).await {
            commits.push(commit);
        }
    }
    commits
}

async fn process_one(
    index: &Index,
    backend: &dyn UploadBackend,
    staging: &StagingStore,
    cache: Option<&DiskCache>,
    row: &DirtyFile,
    now: u64,
) -> Option<Commit> {
    DirtyFile::mark_running(index.writer(), row.ino);
    let result = if row.content_dirty {
        upload_content(index, backend, staging, cache, row, now).await
    } else {
        rename_only(backend, row).await.map(|()| None)
    };
    match result {
        Ok(commit) => {
            DirtyFile::remove(index.writer(), row.ino);
            let _ = staging.remove_file(row.ino);
            commit.or_else(|| {
                row.remote_id.as_ref().map(|remote_id| Commit {
                    ino: row.ino,
                    old_remote_id: Some(remote_id.clone()),
                    remote_id: remote_id.clone(),
                    etag: row.base_etag.clone(),
                    name: row.name.clone(),
                    size: row.size,
                })
            })
        }
        Err(e) if e.retry() == Retry::Transient => {
            // Keep it pending for the next pass; record the error.
            DirtyFile::mark_pending(index.writer(), row.ino);
            DirtyFile::set_error(index.writer(), row.ino, &e.to_string());
            None
        }
        Err(e) => {
            DirtyFile::mark_failed(index.writer(), row.ino, &e.to_string());
            None
        }
    }
}

async fn rename_only(backend: &dyn UploadBackend, row: &DirtyFile) -> Result<(), StorWeaveError> {
    match &row.remote_id {
        Some(remote_id) => backend.rename(remote_id, &row.name).await,
        // A rename of a file that was never uploaded: nothing remote to do.
        None => Ok(()),
    }
}

async fn upload_content(
    index: &Index,
    backend: &dyn UploadBackend,
    staging: &StagingStore,
    cache: Option<&DiskCache>,
    row: &DirtyFile,
    now: u64,
) -> Result<Option<Commit>, StorWeaveError> {
    let mut target = row.clone();

    // Conflict check: only when editing an existing remote file and we know
    // the version it started from.
    if let (Some(remote_id), Some(base)) = (&row.remote_id, &row.base_etag) {
        if let Some(current) = backend.remote_version(remote_id).await? {
            if &current != base {
                // Remote changed: keep both. Upload under a conflict name and
                // never touch the remote original.
                target.name = conflict_name(&row.name, now);
                target.remote_id = None;
                target.base_etag = None;
            }
        }
    }

    // The merged bytes always use the original remote base (even for a
    // conflict copy: the local view was base + local edits).
    let uploaded = backend.upload(&target, row, staging).await?;

    // Commit the new remote identity, then drop any resumable session state.
    DirtyFile::set_remote(index.writer(), row.ino, &uploaded.remote_id);
    DirtyFile::set_upload_session(index.writer(), row.ino, None, 0);

    // Cached remote blocks for the old/new id are stale now.
    if let Some(cache) = cache {
        if let Some(old_id) = &row.remote_id {
            cache.remove_file(old_id);
        }
        cache.remove_file(&uploaded.remote_id);
    }

    // Copy-on-write replace: only when the upload actually replaced the old
    // remote object (`target.remote_id` was Some). A conflict copy keeps the
    // original remote file untouched, so it is never queued as an orphan.
    if target.remote_id.is_some() {
        if let Some(old_id) = &row.remote_id {
            if old_id != &uploaded.remote_id {
                for reference in backend.remote_refs(old_id) {
                    Orphan::enqueue(index.writer(), backend.name(), &reference);
                }
            }
        }
    }
    Ok(Some(Commit {
        ino: row.ino,
        old_remote_id: row.remote_id.clone(),
        remote_id: uploaded.remote_id,
        etag: uploaded.etag,
        name: target.name,
        size: row.size,
    }))
}

/// Drain `orphan_gc_queue`: delete each queued remote object and drop the row
/// when the delete succeeds (or when the object is already gone).
pub async fn drain_orphans(index: &Index, backend: &dyn UploadBackend) -> usize {
    let mut cleaned = 0;
    for orphan in Orphan::list(index.reader()) {
        match backend.delete(&orphan.remote_ref).await {
            Ok(()) => {
                Orphan::remove(index.writer(), orphan.id);
                cleaned += 1;
            }
            Err(StorWeaveError::NotFound(_)) => {
                Orphan::remove(index.writer(), orphan.id);
                cleaned += 1;
            }
            Err(_) => {}
        }
    }
    cleaned
}

/// Name of the staged-bytes directory for a database at `db`: `<db>.staging`.
pub fn staging_dir(db: &std::path::Path) -> std::path::PathBuf {
    let mut os = db.as_os_str().to_os_string();
    os.push(".staging");
    std::path::PathBuf::from(os)
}

/// Timestamp used in conflict copy names (unix seconds).
pub fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Drive upload backend: resumable upload (8 MiB chunks, session persisted in
/// `dirty_files.upload_url`/`upload_offset` so a restart resumes).
pub struct DriveBackend {
    hub: DriveHubT,
    index: Index,
    /// Parent folder for newly created files (conflict copies).
    parent: Option<String>,
}

impl DriveBackend {
    pub fn new(hub: DriveHubT, index: Index, parent: Option<String>) -> Self {
        Self { hub, index, parent }
    }
}

impl UploadBackend for DriveBackend {
    fn name(&self) -> &'static str {
        "gdrive"
    }

    fn upload<'a>(
        &'a self,
        target: &'a DirtyFile,
        base: &'a DirtyFile,
        staging: &'a StagingStore,
    ) -> BoxFuture<'a, Result<UploadedFile, StorWeaveError>> {
        Box::pin(async move {
            let upload_target = match &target.remote_id {
                Some(id) => UploadTarget::Update { file_id: id },
                None => UploadTarget::Create {
                    name: &target.name,
                    parent: self.parent.as_deref(),
                },
            };
            let session = UploadSession {
                url: target.upload_url.clone(),
                offset: target.upload_offset,
            };
            let uploaded = upload_resumable(
                &self.hub,
                upload_target,
                "application/octet-stream",
                target.size,
                session,
                |offset, len| {
                    Box::pin(read_merged_chunk(
                        staging,
                        self,
                        MergeBase {
                            ino: base.ino,
                            remote_id: base.remote_id.as_deref(),
                            size: base.base_size,
                        },
                        offset,
                        len,
                    ))
                },
                |url, offset| {
                    DirtyFile::set_upload_session(
                        self.index.writer(),
                        target.ino,
                        Some(url),
                        offset,
                    );
                },
            )
            .await?;
            Ok(UploadedFile {
                remote_id: uploaded.id,
                etag: uploaded.etag,
            })
        })
    }

    fn read_remote<'a>(
        &'a self,
        remote_id: &'a str,
        start: u64,
        len: u64,
    ) -> BoxFuture<'a, Result<Vec<u8>, StorWeaveError>> {
        Box::pin(async move { read_block(&self.hub, remote_id, start, len).await })
    }

    fn rename<'a>(
        &'a self,
        remote_id: &'a str,
        new_name: &'a str,
    ) -> BoxFuture<'a, Result<(), StorWeaveError>> {
        Box::pin(async move { rename_file(&self.hub, remote_id, new_name).await })
    }

    fn delete<'a>(&'a self, remote_id: &'a str) -> BoxFuture<'a, Result<(), StorWeaveError>> {
        Box::pin(async move { delete_file(&self.hub, remote_id).await })
    }

    fn remote_version<'a>(
        &'a self,
        remote_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<String>, StorWeaveError>> {
        Box::pin(async move {
            match file_metadata(&self.hub, remote_id).await {
                Ok(meta) => Ok(meta.etag),
                Err(StorWeaveError::NotFound(_)) => Ok(None),
                Err(e) => Err(e),
            }
        })
    }
}

/// Telegram upload backend: files over 2000 MiB are split into 512 MiB parts
/// (`<id>.<n>.part`) recorded in `chunks`; replace is copy-on-write (new
/// message first, old message deleted later by `drain_orphans`).
pub struct TelegramBackend {
    telegram: Arc<Telegram>,
    peer: PeerRef,
    index: Index,
}

impl TelegramBackend {
    pub fn new(telegram: Arc<Telegram>, peer: PeerRef, index: Index) -> Self {
        Self {
            telegram,
            peer,
            index,
        }
    }
}

/// Merge `[start, start+len)` from the staging store and the original Telegram
/// message (base blocks), used to feed a part stream.
async fn telegram_merged_chunk(
    staging: &StagingStore,
    telegram: &Telegram,
    peer: PeerRef,
    base: MergeBase<'_>,
    start: u64,
    len: u64,
) -> Result<Vec<u8>, StorWeaveError> {
    let ino = base.ino;
    let base_remote_id = base.remote_id;
    let base_size = base.size;
    let bs = staging.block_size();
    let mut out = Vec::with_capacity(len as usize);
    let end = start + len;
    let mut pos = start;
    while pos < end {
        let block = pos / bs;
        let block_start = block * bs;
        let in_block = (pos - block_start) as usize;
        let take = ((end - pos) as usize).min(bs as usize - in_block);
        let staged = staging
            .read_block(ino, block)
            .map_err(|e| StorWeaveError::Transient(format!("staging read: {e}")))?;
        if let Some(bytes) = staged {
            let mut buf = vec![0u8; take];
            if in_block < bytes.len() {
                let n = (in_block + take).min(bytes.len()) - in_block;
                buf[..n].copy_from_slice(&bytes[in_block..in_block + n]);
            }
            out.extend_from_slice(&buf);
        } else {
            let base = base_size.unwrap_or(0);
            let base_block = if block_start < base {
                (base - block_start).min(bs) as usize
            } else {
                0
            };
            let available = base_block.saturating_sub(in_block).min(take);
            if available == 0 {
                out.resize(out.len() + take, 0);
            } else if let Some(remote_id) = base_remote_id {
                let msg_id: i32 = remote_id.parse().map_err(|_| {
                    StorWeaveError::InvalidInput(format!("telegram message id {remote_id}"))
                })?;
                let bytes = telegram
                    .download_range(peer, msg_id, pos, available as u64)
                    .await?;
                let n = bytes.len().min(available);
                out.extend_from_slice(&bytes[..n]);
                if n < take {
                    out.resize(out.len() + (take - n), 0);
                }
            } else {
                out.resize(out.len() + take, 0);
            }
        }
        pos += take as u64;
    }
    Ok(out)
}

/// Async stream over `[start, start+len)` of the merged file, backed by a
/// bounded duplex pipe fed by a task that reads 1 MiB chunks.
#[derive(Clone)]
struct PartSource {
    staging: StagingStore,
    telegram: Arc<Telegram>,
    peer: PeerRef,
    ino: u64,
    base_remote_id: Option<String>,
    base_size: Option<u64>,
}

/// Async reader over the merged file window, with a shared error slot so a
/// failed chunk fetch surfaces as an `io::Error` instead of a silent short
/// read (which would upload a truncated part).
struct PartStreamReader {
    inner: tokio::io::DuplexStream,
    error: Arc<std::sync::Mutex<Option<String>>>,
}

impl tokio::io::AsyncRead for PartStreamReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let std::task::Poll::Ready(Ok(())) = &poll {
            if buf.filled().len() == before {
                if let Some(msg) = self.error.lock().expect("part error").take() {
                    return std::task::Poll::Ready(Err(std::io::Error::other(msg)));
                }
            }
        }
        poll
    }
}

fn part_stream(source: PartSource, start: u64, len: u64) -> PartStreamReader {
    let PartSource {
        staging,
        telegram,
        peer,
        ino,
        base_remote_id,
        base_size,
    } = source;
    let (mut writer, reader) = tokio::io::duplex(1024 * 1024);
    let error = Arc::new(std::sync::Mutex::new(None));
    let error_for_task = Arc::clone(&error);
    tokio::spawn(async move {
        use tokio::io::AsyncWriteExt;
        let mut pos = 0u64;
        while pos < len {
            let want = (len - pos).min(1024 * 1024);
            match telegram_merged_chunk(
                &staging,
                &telegram,
                peer,
                MergeBase {
                    ino,
                    remote_id: base_remote_id.as_deref(),
                    size: base_size,
                },
                start + pos,
                want,
            )
            .await
            {
                Ok(bytes) if !bytes.is_empty() => {
                    if writer.write_all(&bytes).await.is_err() {
                        return;
                    }
                    pos += bytes.len() as u64;
                }
                Ok(_) => {
                    *error_for_task.lock().expect("part error") =
                        Some("staged read returned no bytes".into());
                    return;
                }
                Err(e) => {
                    *error_for_task.lock().expect("part error") = Some(e.to_string());
                    return;
                }
            }
        }
        let _ = writer.shutdown().await;
    });
    PartStreamReader {
        inner: reader,
        error,
    }
}

/// Part document name per TG-03: `<uuid>.<n>.part`. `upload_key` is drawn
/// once per upload so every part of one file shares the same prefix.
fn part_name(upload_key: u128, idx: usize, count: usize, name: &str) -> String {
    if count <= 1 {
        return name.to_string();
    }
    format!("{upload_key:032x}.{idx}.part")
}

impl UploadBackend for TelegramBackend {
    fn name(&self) -> &'static str {
        "telegram"
    }

    fn upload<'a>(
        &'a self,
        target: &'a DirtyFile,
        base: &'a DirtyFile,
        staging: &'a StagingStore,
    ) -> BoxFuture<'a, Result<UploadedFile, StorWeaveError>> {
        Box::pin(async move {
            let sizes = storweave_backend_telegram::part_sizes(target.size);
            let count = sizes.len();
            let upload_key = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
                ^ ((target.ino as u128) << 64);
            let source = PartSource {
                staging: staging.clone(),
                telegram: Arc::clone(&self.telegram),
                peer: self.peer,
                ino: base.ino,
                base_remote_id: base.remote_id.clone(),
                base_size: base.base_size,
            };
            let mut parts = Vec::with_capacity(count);
            let mut offset = 0u64;
            let mut first_id: Option<String> = None;
            for (idx, part_size) in sizes.into_iter().enumerate() {
                let name = part_name(upload_key, idx, count, &target.name);
                let start = offset;
                let size = part_size;
                let part_source = source.clone();
                let message_id = self
                    .telegram
                    .send_stream(
                        move || part_stream(part_source.clone(), start, size),
                        part_size as usize,
                        name,
                        self.peer,
                    )
                    .await?;
                let reference = message_id.to_string();
                if first_id.is_none() {
                    first_id = Some(reference.clone());
                }
                parts.push(Chunk {
                    file_id: first_id.clone().unwrap_or_default(),
                    part_idx: idx as i64,
                    byte_offset: offset,
                    size: part_size,
                    remote_ref: reference,
                });
                offset += part_size;
            }
            let file_id = first_id.ok_or_else(|| {
                StorWeaveError::Transient("telegram upload produced no part".into())
            })?;
            for part in &mut parts {
                part.file_id = file_id.clone();
            }
            Chunk::replace(
                self.index.writer(),
                &file_id,
                &target.name,
                target.size,
                &parts,
            );
            Ok(UploadedFile {
                remote_id: file_id,
                etag: None,
            })
        })
    }

    fn read_remote<'a>(
        &'a self,
        remote_id: &'a str,
        start: u64,
        len: u64,
    ) -> BoxFuture<'a, Result<Vec<u8>, StorWeaveError>> {
        Box::pin(async move {
            let msg_id: i32 = remote_id.parse().map_err(|_| {
                StorWeaveError::InvalidInput(format!("telegram message id {remote_id}"))
            })?;
            self.telegram
                .download_range(self.peer, msg_id, start, len)
                .await
        })
    }

    fn rename<'a>(
        &'a self,
        _remote_id: &'a str,
        _new_name: &'a str,
    ) -> BoxFuture<'a, Result<(), StorWeaveError>> {
        // Telegram documents are named at upload time; a channel message
        // cannot be renamed without re-uploading. Nothing remote to do.
        Box::pin(async { Ok(()) })
    }

    fn delete<'a>(&'a self, remote_id: &'a str) -> BoxFuture<'a, Result<(), StorWeaveError>> {
        Box::pin(async move {
            let msg_id: i32 = remote_id.parse().map_err(|_| {
                StorWeaveError::InvalidInput(format!("telegram message id {remote_id}"))
            })?;
            self.telegram.delete_message(self.peer, msg_id).await?;
            Chunk::remove(self.index.writer(), remote_id);
            Ok(())
        })
    }

    fn remote_version<'a>(
        &'a self,
        _remote_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<String>, StorWeaveError>> {
        // Channel messages carry no version marker; no conflict detection.
        Box::pin(async { Ok(None) })
    }

    fn remote_refs(&self, remote_id: &str) -> Vec<String> {
        let parts = Chunk::list(self.index.reader(), remote_id);
        if parts.is_empty() {
            vec![remote_id.to_string()]
        } else {
            parts.into_iter().map(|p| p.remote_ref).collect()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    struct FakeBackend {
        uploads: Mutex<Vec<(String, Vec<u8>)>>,
        renames: Mutex<Vec<(String, String)>>,
        deletes: Mutex<Vec<String>>,
        version: Mutex<Option<String>>,
        fail_uploads: Mutex<bool>,
    }

    impl UploadBackend for FakeBackend {
        fn name(&self) -> &'static str {
            "fake"
        }

        fn upload<'a>(
            &'a self,
            target: &'a DirtyFile,
            base: &'a DirtyFile,
            staging: &'a StagingStore,
        ) -> BoxFuture<'a, Result<UploadedFile, StorWeaveError>> {
            Box::pin(async move {
                if *self.fail_uploads.lock().unwrap() {
                    return Err(StorWeaveError::Transient("network down".into()));
                }
                let bytes = read_merged_chunk(
                    staging,
                    self,
                    MergeBase {
                        ino: base.ino,
                        remote_id: base.remote_id.as_deref(),
                        size: base.base_size,
                    },
                    0,
                    target.size,
                )
                .await?;
                self.uploads
                    .lock()
                    .unwrap()
                    .push((target.name.clone(), bytes));
                // Every upload yields a fresh remote id, like Telegram's
                // copy-on-write replace.
                let id = format!("new-{}", self.uploads.lock().unwrap().len());
                Ok(UploadedFile {
                    remote_id: id,
                    etag: Some("etag-new".into()),
                })
            })
        }

        fn read_remote<'a>(
            &'a self,
            _remote_id: &'a str,
            _start: u64,
            len: u64,
        ) -> BoxFuture<'a, Result<Vec<u8>, StorWeaveError>> {
            Box::pin(async move { Ok(vec![b'R'; len as usize]) })
        }

        fn rename<'a>(
            &'a self,
            remote_id: &'a str,
            new_name: &'a str,
        ) -> BoxFuture<'a, Result<(), StorWeaveError>> {
            Box::pin(async move {
                self.renames
                    .lock()
                    .unwrap()
                    .push((remote_id.to_string(), new_name.to_string()));
                Ok(())
            })
        }

        fn delete<'a>(&'a self, remote_id: &'a str) -> BoxFuture<'a, Result<(), StorWeaveError>> {
            Box::pin(async move {
                self.deletes.lock().unwrap().push(remote_id.to_string());
                Ok(())
            })
        }

        fn remote_version<'a>(
            &'a self,
            _remote_id: &'a str,
        ) -> BoxFuture<'a, Result<Option<String>, StorWeaveError>> {
            Box::pin(async move { Ok(self.version.lock().unwrap().clone()) })
        }
    }

    fn setup(name: &str) -> (Index, StagingStore, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("sw-upload-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let index = Index::open(dir.join("i.db"), 2).unwrap();
        let staging = StagingStore::open(dir.join("staging"), 8).unwrap();
        (index, staging, dir)
    }

    fn stage(staging: &StagingStore, ino: u64, bytes: &[u8]) {
        let bs = staging.block_size() as usize;
        for (i, chunk) in bytes.chunks(bs).enumerate() {
            staging.write_block(ino, i as u64, chunk).unwrap();
        }
    }

    fn row(ino: u64, remote_id: Option<&str>, name: &str, size: u64) -> DirtyFile {
        DirtyFile {
            ino,
            remote_id: remote_id.map(str::to_string),
            name: name.to_string(),
            size,
            content_dirty: true,
            base_size: Some(size),
            base_etag: remote_id.map(|_| "etag-old".to_string()),
            state: "pending".into(),
            attempts: 0,
            last_error: None,
            upload_url: None,
            upload_offset: 0,
        }
    }

    #[test]
    fn conflict_name_matches_adr() {
        assert_eq!(
            conflict_name("report.pdf", 1700),
            "report (conflict 1700).pdf"
        );
        assert_eq!(conflict_name("README", 1700), "README (conflict 1700)");
        assert_eq!(conflict_name("a.tar.gz", 7), "a.tar (conflict 7).gz");
    }

    #[tokio::test]
    async fn uploads_new_file_and_removes_row_and_staging() {
        let (index, staging, dir) = setup("new");
        let backend = FakeBackend::default();
        DirtyFile::upsert_content(index.writer(), &row(5, None, "a.txt", 5));
        stage(&staging, 5, b"hello");
        let done = run_pass(&index, &backend, &staging, None, 100).await;
        assert_eq!(done.len(), 1);
        assert!(DirtyFile::pending(index.reader()).is_empty());
        assert!(
            staging.blocks(5).unwrap().is_empty(),
            "staged blocks removed"
        );
        {
            let uploads = backend.uploads.lock().unwrap();
            assert_eq!(uploads.len(), 1);
            assert_eq!(uploads[0].0, "a.txt");
            assert_eq!(uploads[0].1, b"hello");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn conflict_copy_still_merges_over_original_remote_base() {
        let (index, staging, dir) = setup("conflict-merge");
        let backend = FakeBackend::default();
        *backend.version.lock().unwrap() = Some("etag-remote-changed".into());
        let mut r = row(12, Some("remote-7"), "f.bin", 12);
        r.base_size = Some(12);
        DirtyFile::upsert_content(index.writer(), &r);
        staging.write_block(12, 1, b"WXYZ").unwrap();
        let done = run_pass(&index, &backend, &staging, None, 1700).await;
        assert_eq!(done.len(), 1);
        {
            let uploads = backend.uploads.lock().unwrap();
            assert_eq!(uploads[0].0, "f (conflict 1700).bin");
            assert_eq!(uploads[0].1, b"RRRRRRRRWXYZ");
        }
        drain_orphans(&index, &backend).await;
        assert!(backend.deletes.lock().unwrap().is_empty());
        assert!(Orphan::list(index.reader()).is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn upload_merges_staged_blocks_over_remote_base() {
        let (index, staging, dir) = setup("merge");
        let backend = FakeBackend::default();
        // 12-byte remote file, block size 8: only block 1 was edited locally.
        let mut r = row(11, Some("remote-1"), "f.bin", 12);
        r.base_size = Some(12);
        DirtyFile::upsert_content(index.writer(), &r);
        staging.write_block(11, 1, b"WXYZ").unwrap();
        run_pass(&index, &backend, &staging, None, 1).await;
        let uploads = backend.uploads.lock().unwrap();
        assert_eq!(
            uploads[0].1, b"RRRRRRRRWXYZ",
            "untouched block comes from remote"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn conflict_uploads_copy_and_keeps_remote_original() {
        let (index, staging, dir) = setup("conflict");
        let backend = FakeBackend::default();
        *backend.version.lock().unwrap() = Some("etag-remote-changed".into());
        DirtyFile::upsert_content(index.writer(), &row(6, Some("remote-1"), "notes.txt", 3));
        stage(&staging, 6, b"new");
        let done = run_pass(&index, &backend, &staging, None, 1700).await;
        assert_eq!(done.len(), 1);
        {
            let uploads = backend.uploads.lock().unwrap();
            assert_eq!(uploads.len(), 1);
            assert_eq!(uploads[0].0, "notes (conflict 1700).txt");
        }
        // The remote original must not be deleted — not immediately, not by GC.
        drain_orphans(&index, &backend).await;
        assert!(Orphan::list(index.reader()).is_empty());
        assert!(backend.deletes.lock().unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn copy_on_write_queues_old_remote_then_gc_deletes_it() {
        let (index, staging, dir) = setup("cow");
        let backend = FakeBackend::default();
        *backend.version.lock().unwrap() = Some("etag-old".into());
        DirtyFile::upsert_content(index.writer(), &row(7, Some("remote-9"), "f.bin", 2));
        stage(&staging, 7, b"hi");
        // The fake backend returns a new id for an update, so the old remote
        // id is queued as an orphan by the worker; drain GC deletes it.
        let done = run_pass(&index, &backend, &staging, None, 1).await;
        assert_eq!(done.len(), 1);
        assert_eq!(Orphan::list(index.reader()).len(), 1);
        let cleaned = drain_orphans(&index, &backend).await;
        assert_eq!(cleaned, 1);
        assert!(Orphan::list(index.reader()).is_empty());
        assert_eq!(backend.deletes.lock().unwrap().as_slice(), &["remote-9"]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn rename_only_row_calls_rename_without_upload() {
        let (index, staging, dir) = setup("rename");
        let backend = FakeBackend::default();
        DirtyFile::upsert_meta(index.writer(), 8, Some("remote-2"), "renamed.txt", 3);
        let done = run_pass(&index, &backend, &staging, None, 1).await;
        assert_eq!(done.len(), 1);
        assert_eq!(
            backend.renames.lock().unwrap().as_slice(),
            &[("remote-2".to_string(), "renamed.txt".to_string())]
        );
        assert!(backend.uploads.lock().unwrap().is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn transient_failure_keeps_row_pending_with_error() {
        let (index, staging, dir) = setup("transient");
        let backend = FakeBackend::default();
        *backend.fail_uploads.lock().unwrap() = true;
        DirtyFile::upsert_content(index.writer(), &row(9, None, "a.bin", 1));
        stage(&staging, 9, b"x");
        let done = run_pass(&index, &backend, &staging, None, 1).await;
        assert!(done.is_empty());
        let pending = DirtyFile::pending(index.reader());
        assert_eq!(pending.len(), 1, "transient failure must stay retryable");
        assert!(pending[0].last_error.is_some());
        assert!(
            !staging.blocks(9).unwrap().is_empty(),
            "bytes kept for retry"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn chunk_manifest_round_trips_and_orphans_expand_to_parts() {
        let (index, _staging, dir) = setup("chunks");
        let parts = vec![
            Chunk {
                file_id: "100".into(),
                part_idx: 0,
                byte_offset: 0,
                size: 10,
                remote_ref: "100".into(),
            },
            Chunk {
                file_id: "100".into(),
                part_idx: 1,
                byte_offset: 10,
                size: 5,
                remote_ref: "101".into(),
            },
        ];
        Chunk::replace(index.writer(), "100", "big.bin", 15, &parts);
        assert_eq!(Chunk::list(index.reader(), "100"), parts);
        Chunk::remove(index.writer(), "100");
        assert!(Chunk::list(index.reader(), "100").is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn recover_running_resets_crashed_rows() {
        let (index, _staging, dir) = setup("recover");
        DirtyFile::upsert_meta(index.writer(), 10, Some("r"), "a", 1);
        DirtyFile::mark_running(index.writer(), 10);
        assert!(DirtyFile::pending(index.reader()).is_empty());
        assert_eq!(DirtyFile::recover_running(index.writer()), 1);
        assert_eq!(DirtyFile::pending(index.reader()).len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
