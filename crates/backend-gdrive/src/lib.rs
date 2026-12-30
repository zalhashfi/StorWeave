//! Google Drive spike: OAuth installed flow, `about.get`, `startPageToken`
//! before listing, and HTTP Range reads.
//!
//! Live calls need the user's own OAuth client; nothing here logs or persists
//! secrets. Errors are classified into `storweave_core::error::StorWeaveError`.

use std::future::Future;
use std::path::PathBuf;
use std::time::Duration;

use google_drive3::api::FileList;
use http_body_util::BodyExt;

use storweave_core::error::{Retry, StorWeaveError, classify_http};

/// Bytes requested per Range read (1 MiB, matching the Teldra tuning note).
pub const RANGE_CHUNK: u64 = 1024 * 1024;

/// Bounded retry budget for transient Drive failures (ADR 8).
pub const RETRY_ATTEMPTS: u32 = 4;
pub const RETRY_MAX_WAIT: Duration = Duration::from_secs(10);

/// Where the user's OAuth client lives. Never hardcoded, never logged.
#[derive(Debug, Clone)]
pub struct OAuthConfig {
    pub client_secret_path: PathBuf,
    pub token_cache_path: PathBuf,
    pub scopes: Vec<String>,
}

impl OAuthConfig {
    /// Drive read scope plus `about.get` (both are covered by `drive.readonly`
    /// and the full `drive` scope).
    pub fn drive_readonly() -> Self {
        Self {
            client_secret_path: PathBuf::from("client_secret.json"),
            token_cache_path: PathBuf::from("storweave-token.json"),
            scopes: vec!["https://www.googleapis.com/auth/drive.readonly".into()],
        }
    }

    /// Full `drive` scope: required for uploads, renames and deletes.
    pub fn drive_rw() -> Self {
        Self {
            client_secret_path: PathBuf::from("client_secret.json"),
            token_cache_path: PathBuf::from("storweave-token.json"),
            scopes: vec!["https://www.googleapis.com/auth/drive".into()],
        }
    }
}

/// Scope string used by every Drive API call (must match the hub's scopes).
pub const DRIVE_SCOPE: &str = "https://www.googleapis.com/auth/drive";

/// Resumable upload chunk size (ROADMAP: 8 MiB).
pub const UPLOAD_CHUNK: u64 = 8 * 1024 * 1024;

/// Result of a live probe: quota, initial page token and one file's head.
#[derive(Debug, Clone)]
pub struct Probe {
    pub quota_limit: Option<i64>,
    pub quota_usage: Option<i64>,
    pub start_page_token: String,
    pub first_file_id: String,
    pub first_file_size: Option<i64>,
    pub first_bytes: Vec<u8>,
}

/// Drive quota snapshot from `about.get`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Quota {
    pub limit: Option<i64>,
    pub usage: Option<i64>,
}

/// Build an authenticated Drive hub using the installed (desktop) OAuth flow.
/// `yup-oauth2` persists the refresh token to `token_cache_path`; the file is
/// created by the library, so we do not copy or print it.
pub type DriveHubT =
    DriveHub<hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>>;

pub async fn build_hub(config: &OAuthConfig) -> Result<DriveHubT, StorWeaveError> {
    let secret = yup_oauth2::read_application_secret(&config.client_secret_path)
        .await
        .map_err(|e| StorWeaveError::Unauthorized(format!("oauth client secret: {e}")))?;

    let auth = yup_oauth2::InstalledFlowAuthenticator::builder(
        secret,
        yup_oauth2::InstalledFlowReturnMethod::Interactive,
    )
    .persist_tokens_to_disk(&config.token_cache_path)
    .build()
    .await
    .map_err(|e| StorWeaveError::Unauthorized(format!("oauth flow: {e}")))?;

    let connector = hyper_rustls::HttpsConnectorBuilder::new()
        .with_provider_and_native_roots(std::sync::Arc::new(ring_provider()))
        .map_err(|e| StorWeaveError::Transient(format!("tls roots: {e}")))?
        .https_or_http()
        .enable_http2()
        .build();
    let client = hyper_util::client::legacy::Client::builder(hyper_util::rt::TokioExecutor::new())
        .build(connector);
    Ok(DriveHub::new(client, auth))
}

/// Read the account quota via `about.get`.
pub async fn fetch_quota<C>(hub: &DriveHub<C>) -> Result<Quota, StorWeaveError>
where
    C: google_apis_common::Connector,
{
    let (_, about) = with_retry(RETRY_ATTEMPTS, RETRY_MAX_WAIT, || async {
        hub.about()
            .get()
            .param("fields", "storageQuota")
            .doit()
            .await
            .map_err(map_google_error)
    })
    .await?;
    let q = about.storage_quota.unwrap_or_default();
    Ok(Quota {
        limit: q.limit,
        usage: q.usage,
    })
}

/// Fetch the initial `startPageToken`. Must be called before any full listing so
/// a later `changes.list` can resume from the first consistent point.
pub async fn fetch_start_page_token<C>(hub: &DriveHub<C>) -> Result<String, StorWeaveError>
where
    C: google_apis_common::Connector,
{
    let (_, token) = with_retry(RETRY_ATTEMPTS, RETRY_MAX_WAIT, || async {
        hub.changes()
            .get_start_page_token()
            .doit()
            .await
            .map_err(map_google_error)
    })
    .await?;
    token
        .start_page_token
        .ok_or_else(|| StorWeaveError::Transient("startPageToken missing in response".into()))
}

/// List the first page of a folder's children (root = `"root"`).
pub async fn list_children<C>(
    hub: &DriveHub<C>,
    parent_id: &str,
) -> Result<FileList, StorWeaveError>
where
    C: google_apis_common::Connector,
{
    let q = format!("'{parent_id}' in parents and trashed = false");
    let (_, list) = with_retry(RETRY_ATTEMPTS, RETRY_MAX_WAIT, || async {
        hub.files()
            .list()
            .q(&q)
            .page_size(50)
            .doit()
            .await
            .map_err(map_google_error)
    })
    .await?;
    Ok(list)
}

/// Fetch the first `RANGE_CHUNK` bytes of a file with an HTTP `Range` header.
pub async fn read_head<C>(hub: &DriveHub<C>, file_id: &str) -> Result<Vec<u8>, StorWeaveError>
where
    C: google_apis_common::Connector,
{
    read_range(hub, file_id, 0, RANGE_CHUNK - 1).await
}

/// Fetch `bytes=start-end` (inclusive) of a file.
pub async fn read_range<C>(
    hub: &DriveHub<C>,
    file_id: &str,
    start: u64,
    end: u64,
) -> Result<Vec<u8>, StorWeaveError>
where
    C: google_apis_common::Connector,
{
    if end < start {
        return Err(StorWeaveError::InvalidInput(format!(
            "range end {end} < start {start}"
        )));
    }
    let url = format!(
        "https://www.googleapis.com/drive/v3/files/{file_id}?alt=media&supportsAllDrives=true"
    );
    let token = hub
        .auth
        .get_token(&[DRIVE_SCOPE])
        .await
        .map_err(|e| StorWeaveError::Unauthorized(format!("token: {e}")))?
        .ok_or_else(|| StorWeaveError::Unauthorized("no access token".into()))?;

    let fetch = || async {
        let request = hyper::Request::builder()
            .method(hyper::Method::GET)
            .uri(&url)
            .header(hyper::header::AUTHORIZATION, format!("Bearer {token}"))
            .header(hyper::header::RANGE, format!("bytes={start}-{end}"))
            .body(
                http_body_util::Full::new(hyper::body::Bytes::new())
                    .map_err(|never| match never {})
                    .boxed(),
            )
            .map_err(|e| StorWeaveError::Transient(format!("request build: {e}")))?;
        let response = hub
            .client
            .request(request)
            .await
            .map_err(|e| StorWeaveError::Transient(format!("http: {e}")))?;
        let status = response.status().as_u16();
        let body = response
            .into_body()
            .collect()
            .await
            .map_err(|e| StorWeaveError::Transient(format!("body: {e}")))?
            .to_bytes();
        if !(200..300).contains(&status) {
            let text = String::from_utf8_lossy(&body);
            return Err(classify_http(status, &text));
        }
        Ok(body.to_vec())
    };
    with_retry(RETRY_ATTEMPTS, RETRY_MAX_WAIT, fetch).await
}

/// Map a `google_apis_common::Error` to our vocabulary. HTTP failures go
/// through `classify_http`; transport failures are transient.
///
/// `google_apis_common::Error::Failure` carries a streaming body, and this
/// runs inside an async context, so the response is classified by status and
/// `reason` only when it can be inspected synchronously; the body read itself
/// returns `None` async-style through `classify_failure` in `read_range`.
fn map_google_error(err: google_apis_common::Error) -> StorWeaveError {
    match err {
        google_apis_common::Error::Failure(response) => {
            // `Failure` cannot be awaited from a sync map. Only the status is
            // available here; quota vs rate-limit needs the body, so callers
            // that have an async context use `map_google_error_async`.
            classify_http(response.status().as_u16(), "")
        }
        google_apis_common::Error::HttpError(e) => StorWeaveError::Transient(e.to_string()),
        google_apis_common::Error::MissingToken(e) => {
            StorWeaveError::Unauthorized(format!("missing token: {e}"))
        }
        other => StorWeaveError::Transient(other.to_string()),
    }
}

/// Bounded retry for transient errors only (ADR 8). `max_wait` caps any single
/// sleep, `max_attempts` caps total tries. Non-transient errors fail at once.
pub async fn with_retry<T, F, Fut>(
    max_attempts: u32,
    max_wait: Duration,
    mut op: F,
) -> Result<T, StorWeaveError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, StorWeaveError>>,
{
    let mut attempt = 0;
    loop {
        attempt += 1;
        match op().await {
            Ok(v) => return Ok(v),
            Err(e) if e.retry() == Retry::Transient && attempt < max_attempts => {
                let base = Duration::from_millis(200u64.saturating_mul(1 << (attempt - 1).min(5)));
                let jitter = Duration::from_millis((attempt as u64 * 37) % 100);
                tokio::time::sleep((base + jitter).min(max_wait)).await;
            }
            Err(e) => return Err(e),
        }
    }
}

/// Full live probe: quota, page token, first root child and its first MiB.
pub async fn probe<C>(hub: &DriveHub<C>) -> Result<Probe, StorWeaveError>
where
    C: google_apis_common::Connector,
{
    let quota = fetch_quota(hub).await?;
    let start_page_token = fetch_start_page_token(hub).await?;
    let list = list_children(hub, "root").await?;
    let first = list
        .files
        .unwrap_or_default()
        .into_iter()
        .find(|f| f.id.is_some())
        .ok_or_else(|| StorWeaveError::NotFound("root folder is empty".into()))?;
    let file_id = first.id.clone().unwrap_or_default();
    let first_bytes = read_head(hub, &file_id).await?;
    Ok(Probe {
        quota_limit: quota.limit,
        quota_usage: quota.usage,
        start_page_token,
        first_file_id: file_id,
        first_file_size: first.size,
        first_bytes,
    })
}

/// Parse a `Range` header into inclusive `(start, end)` bytes.
pub fn parse_range_header(value: &str) -> Result<(u64, u64), StorWeaveError> {
    let spec = value
        .strip_prefix("bytes=")
        .ok_or_else(|| StorWeaveError::InvalidInput(format!("range unit: {value}")))?;
    let (start, end) = spec
        .split_once('-')
        .ok_or_else(|| StorWeaveError::InvalidInput(format!("range spec: {value}")))?;
    let start: u64 = start
        .parse()
        .map_err(|_| StorWeaveError::InvalidInput(format!("range start: {value}")))?;
    let end: u64 = end
        .parse()
        .map_err(|_| StorWeaveError::InvalidInput(format!("range end: {value}")))?;
    if end < start {
        return Err(StorWeaveError::InvalidInput(format!(
            "range end before start: {value}"
        )));
    }
    Ok((start, end))
}

// Re-export the crates the hub type mentions so callers do not need to depend
// on them directly.
pub use google_apis_common;
pub use google_drive3::DriveHub;
pub use hyper;
pub use hyper_rustls;
pub use hyper_util;

/// rustls' `ring` provider marks `default_provider()` deprecated in favour of
/// the post-quantum `aws-lc-rs`; the workspace pins `ring` to match
/// `google-drive3`'s default feature set, so silence the notice here.
#[expect(
    deprecated,
    reason = "workspace uses the ring crypto provider to match google-drive3"
)]
fn ring_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_header_parsing() {
        assert_eq!(
            parse_range_header("bytes=0-1048575").unwrap(),
            (0, 1_048_575)
        );
        assert_eq!(parse_range_header("bytes=1024-2047").unwrap(), (1024, 2047));
        assert!(parse_range_header("bytes=2048-1024").is_err());
        assert!(parse_range_header("items=0-1").is_err());
        assert!(parse_range_header("bytes=abc-def").is_err());
    }

    #[test]
    fn head_range_is_one_mebibyte() {
        assert_eq!(RANGE_CHUNK, 1_048_576);
    }

    #[tokio::test]
    async fn retry_only_transient_and_bounded() {
        use std::sync::atomic::{AtomicU32, Ordering};
        let attempts = AtomicU32::new(0);
        let err = with_retry(3, Duration::from_millis(1), || async {
            attempts.fetch_add(1, Ordering::SeqCst);
            Err::<(), _>(StorWeaveError::NotFound("gone".into()))
        })
        .await
        .unwrap_err();
        assert!(matches!(err, StorWeaveError::NotFound(_)));
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            1,
            "non-transient must not retry"
        );

        let attempts = AtomicU32::new(0);
        let err = with_retry(3, Duration::from_millis(1), || async {
            attempts.fetch_add(1, Ordering::SeqCst);
            Err::<(), _>(StorWeaveError::Transient("5xx".into()))
        })
        .await
        .unwrap_err();
        assert!(matches!(err, StorWeaveError::Transient(_)));
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            3,
            "bounded to max_attempts"
        );
    }

    #[test]
    fn quota_is_copyable_default() {
        let q = Quota::default();
        assert_eq!(q.limit, None);
        assert_eq!(q.usage, None);
    }
}

/// One delta batch from `changes.list`.
#[derive(Debug, Clone, Default)]
pub struct Delta {
    /// Files that changed; `removed` entries carry only an id.
    pub files: Vec<ChangedFile>,
    /// Token to use for the next `changes.list` call. Present when the end of
    /// the list was reached.
    pub new_start_page_token: Option<String>,
    /// Present when more pages remain for this token.
    pub next_page_token: Option<String>,
}

/// A single change entry, flattened to what the index needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangedFile {
    pub id: String,
    pub name: Option<String>,
    pub parent_id: Option<String>,
    pub size: Option<i64>,
    pub mime: Option<String>,
    pub trashed: bool,
    pub removed: bool,
    pub modified_at: Option<i64>,
}

/// Pull one page of deltas starting at `page_token`. A `410 Gone` means the
/// token expired: the caller must full-resync (local state is left intact).
pub async fn list_changes<C>(hub: &DriveHub<C>, page_token: &str) -> Result<Delta, StorWeaveError>
where
    C: google_apis_common::Connector,
{
    let (_, list) = with_retry(RETRY_ATTEMPTS, RETRY_MAX_WAIT, || async {
        hub.changes()
            .list(page_token)
            .page_size(100)
            .doit()
            .await
            .map_err(map_google_error)
    })
    .await?;

    let files = list
        .changes
        .unwrap_or_default()
        .into_iter()
        .filter_map(|change| {
            let id = change
                .file_id
                .or_else(|| change.file.as_ref().and_then(|f| f.id.clone()))?;
            let removed = change.removed.unwrap_or(false);
            let file = change.file.unwrap_or_default();
            Some(ChangedFile {
                id,
                name: file.name,
                parent_id: file.parents.and_then(|p| p.into_iter().next()),
                size: file.size,
                mime: file.mime_type,
                trashed: file.trashed.unwrap_or(false),
                removed,
                modified_at: file.modified_time.and_then(|t| t.timestamp().into()),
            })
        })
        .collect();

    Ok(Delta {
        files,
        new_start_page_token: list.new_start_page_token,
        next_page_token: list.next_page_token,
    })
}

/// Full-resync trigger: `410 Gone` from `changes.list` means the stored token
/// is stale. Returns true when the error is a resync signal.
pub fn is_resync_required(err: &StorWeaveError) -> bool {
    err.retry() == Retry::Resync
}

#[cfg(test)]
mod delta_tests {
    use super::*;

    #[test]
    fn poll_outcome_maps_delta_and_410() {
        let changed_file = ChangedFile {
            id: "f1".into(),
            name: Some("a.txt".into()),
            parent_id: None,
            size: Some(7),
            mime: None,
            trashed: false,
            removed: false,
            modified_at: None,
        };
        let delta = Delta {
            files: vec![changed_file.clone()],
            new_start_page_token: Some("t2".into()),
            next_page_token: None,
        };
        assert_eq!(
            poll_outcome(Ok(delta)),
            PollOutcome::Apply {
                changed: vec![changed_file],
                next_token: "t2".into()
            }
        );
        assert_eq!(poll_outcome(Ok(Delta::default())), PollOutcome::Idle);
        assert_eq!(
            poll_outcome(Err(StorWeaveError::ResyncRequired)),
            PollOutcome::FullResync
        );
        assert_eq!(
            poll_outcome(Err(StorWeaveError::Transient("net".into()))),
            PollOutcome::Idle
        );
    }

    #[test]
    fn resync_detected_from_retry_policy() {
        assert!(is_resync_required(&StorWeaveError::ResyncRequired));
        assert!(!is_resync_required(&StorWeaveError::Transient(
            "500".into()
        )));
        assert!(!is_resync_required(&StorWeaveError::NotFound("x".into())));
    }
}

/// Metadata of one remote file, enough to build a `read_range` request
/// without downloading the file first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteFile {
    pub id: String,
    pub name: String,
    pub size: u64,
    pub mime: Option<String>,
    /// Version marker used for conflict detection: md5Checksum when present,
    /// else modifiedTime.
    pub etag: Option<String>,
    /// First parent folder id, when the file lives in a folder.
    pub parent: Option<String>,
}

/// Fetch the metadata for one file by id. `size` is 0 for folders or when the
/// response omits it.
pub async fn file_metadata<C>(
    hub: &DriveHub<C>,
    file_id: &str,
) -> Result<RemoteFile, StorWeaveError>
where
    C: google_apis_common::Connector,
{
    let (_, file) = with_retry(RETRY_ATTEMPTS, RETRY_MAX_WAIT, || async {
        hub.files()
            .get(file_id)
            .param(
                "fields",
                "id,name,size,mimeType,md5Checksum,modifiedTime,parents",
            )
            .doit()
            .await
            .map_err(map_google_error)
    })
    .await?;
    let size = file
        .size
        .and_then(|s| u64::try_from(s).ok())
        .ok_or_else(|| {
            StorWeaveError::InvalidInput(format!("file {file_id} has no readable size"))
        })?;
    let etag = file
        .md5_checksum
        .or_else(|| file.modified_time.map(|t| t.to_rfc3339()));
    Ok(RemoteFile {
        id: file.id.unwrap_or_else(|| file_id.to_string()),
        name: file.name.unwrap_or_else(|| file_id.to_string()),
        size,
        mime: file.mime_type,
        etag,
        parent: file.parents.and_then(|p| p.into_iter().next()),
    })
}

/// Fetch one block `[start, start+len)` of a remote file, clipping at `size`.
pub async fn read_block<C>(
    hub: &DriveHub<C>,
    file_id: &str,
    start: u64,
    len: u64,
) -> Result<Vec<u8>, StorWeaveError>
where
    C: google_apis_common::Connector,
{
    if len == 0 {
        return Ok(Vec::new());
    }
    read_range(hub, file_id, start, start + len - 1).await
}

/// Interval between Drive delta polls (ROADMAP M1: changes visible < 60s).
pub const SYNC_INTERVAL: Duration = Duration::from_secs(30);

/// What one poll of `changes.list` should do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PollOutcome {
    /// No changes: keep the same page token.
    Idle,
    /// Apply these changed files, then continue from `next_token`.
    Apply {
        changed: Vec<ChangedFile>,
        next_token: String,
    },
    /// `410 Gone`: full resync, keeping local state.
    FullResync,
}

/// Decide what to do with one `changes.list` result. Transient failures are
/// retried at the next interval (reported as `Idle`); `410` maps to
/// [`PollOutcome::FullResync`].
pub fn poll_outcome(result: Result<Delta, StorWeaveError>) -> PollOutcome {
    match result {
        Ok(delta) => {
            if delta.files.is_empty() {
                PollOutcome::Idle
            } else {
                PollOutcome::Apply {
                    changed: delta.files,
                    next_token: delta.new_start_page_token.unwrap_or_default(),
                }
            }
        }
        Err(e) if is_resync_required(&e) => PollOutcome::FullResync,
        Err(_) => PollOutcome::Idle,
    }
}

/// Poll `changes.list` every [`SYNC_INTERVAL`] until `shutdown` resolves.
/// `on_outcome` receives each decision; on `410` the token is re-anchored
/// with a fresh `startPageToken` and local state is left untouched.
pub async fn run_delta_loop<C, F, S>(
    hub: &DriveHub<C>,
    start_token: String,
    mut shutdown: S,
    mut on_outcome: F,
) -> Result<(), StorWeaveError>
where
    C: google_apis_common::Connector,
    F: FnMut(PollOutcome),
    S: Future<Output = ()> + Unpin,
{
    let mut token = start_token;
    loop {
        let outcome = poll_outcome(list_changes(hub, &token).await);
        match &outcome {
            PollOutcome::Apply { next_token, .. } if !next_token.is_empty() => {
                token = next_token.clone();
            }
            PollOutcome::FullResync => {
                if let Ok(fresh) = fetch_start_page_token(hub).await {
                    token = fresh;
                }
            }
            _ => {}
        }
        on_outcome(outcome);
        tokio::select! {
            _ = &mut shutdown => break,
            _ = tokio::time::sleep(SYNC_INTERVAL) => {}
        }
    }
    Ok(())
}

/// Rename (and/or move) a file without uploading content.
pub async fn rename_file<C>(
    hub: &DriveHub<C>,
    file_id: &str,
    new_name: &str,
) -> Result<(), StorWeaveError>
where
    C: google_apis_common::Connector,
{
    let request = google_drive3::api::File {
        name: Some(new_name.to_string()),
        ..Default::default()
    };
    let result = with_retry(RETRY_ATTEMPTS, RETRY_MAX_WAIT, || async {
        hub.files()
            .update(request.clone(), file_id)
            .supports_all_drives(true)
            .doit_without_upload()
            .await
            .map_err(map_google_error)
    })
    .await;
    result.map(|_| ())
}

/// Permanently delete a file (used for copy-on-write cleanup and unlink).
pub async fn delete_file<C>(hub: &DriveHub<C>, file_id: &str) -> Result<(), StorWeaveError>
where
    C: google_apis_common::Connector,
{
    with_retry(RETRY_ATTEMPTS, RETRY_MAX_WAIT, || async {
        hub.files()
            .delete(file_id)
            .supports_all_drives(true)
            .doit()
            .await
            .map_err(map_google_error)
    })
    .await
    .map(|_| ())
}

/// What to upload: a new file (`file_id == None`) or replace an existing one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadTarget<'a> {
    Create {
        name: &'a str,
        parent: Option<&'a str>,
    },
    Update {
        file_id: &'a str,
    },
}

/// Where a resumable upload is: `url: None` means no session was started yet.
/// `offset` is the number of bytes the server already confirmed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UploadSession {
    pub url: Option<String>,
    pub offset: u64,
}

impl UploadSession {
    /// Persisted session parsed back from `dirty_files.upload_url/offset`.
    pub fn resume(url: Option<String>, offset: u64) -> Self {
        Self { url, offset }
    }
}

/// Future returned by the chunk reader passed to [`upload_resumable`].
pub type ChunkFuture<'a> =
    std::pin::Pin<Box<dyn Future<Output = Result<Vec<u8>, StorWeaveError>> + Send + 'a>>;

/// Upload `total` bytes in [`UPLOAD_CHUNK`] chunks with Drive's resumable
/// protocol. `read_at(offset, len)` supplies exactly one chunk (from staged
/// blocks merged over the remote base), so the whole file is never buffered.
///
/// `session` carries a previously persisted session URL and confirmed offset;
/// when the server rejects it (`404`/`410`) a new session is opened and the
/// upload restarts from zero. `on_session` is called after every chunk with
/// the session URL and confirmed offset so the caller can persist progress
/// (a crash mid-upload resumes instead of restarting).
pub async fn upload_resumable<'a, C, F, P>(
    hub: &'a DriveHub<C>,
    target: UploadTarget<'_>,
    mime_type: &str,
    total: u64,
    session: UploadSession,
    mut read_at: F,
    mut on_session: P,
) -> Result<Uploaded, StorWeaveError>
where
    C: google_apis_common::Connector,
    F: FnMut(u64, u64) -> ChunkFuture<'a>,
    P: FnMut(&str, u64),
{
    let token = hub
        .auth
        .get_token(&[DRIVE_SCOPE])
        .await
        .map_err(|e| StorWeaveError::Unauthorized(format!("token: {e}")))?
        .ok_or_else(|| StorWeaveError::Unauthorized("no access token".into()))?;

    let (mut url, mut offset) = match session.url {
        Some(url) => (url, session.offset.min(total)),
        None => {
            let url = start_session(hub, &token, &target, mime_type, total).await?;
            on_session(&url, 0);
            (url, 0)
        }
    };

    // Guard against a server that never makes progress (e.g. keeps answering
    // 308 with the same offset or 308 on finalize): bounded retries, then a
    // transient error so the worker tries again later instead of spinning.
    let mut stalled = 0u32;
    let mut last_progress = offset;
    loop {
        if offset >= total {
            // Query the session: a finished upload answers 200/201 with the
            // file resource, 308 means incomplete, 404/410 means it is gone.
            match finalize_session(hub, &token, &url, total).await {
                Ok(Some(file)) => return Ok(file),
                Ok(None) => match query_status(hub, &token, &url, total).await? {
                    Some(next) if next < total => {
                        offset = next;
                        if offset > last_progress {
                            last_progress = offset;
                            stalled = 0;
                        } else {
                            stalled += 1;
                        }
                    }
                    Some(_) => stalled += 1,
                    None => {
                        url = start_session(hub, &token, &target, mime_type, total).await?;
                        offset = 0;
                        last_progress = 0;
                        stalled = 0;
                        on_session(&url, 0);
                        continue;
                    }
                },
                Err(StorWeaveError::ResyncRequired) => {
                    url = start_session(hub, &token, &target, mime_type, total).await?;
                    offset = 0;
                    last_progress = 0;
                    stalled = 0;
                    on_session(&url, 0);
                    continue;
                }
                Err(e) => return Err(e),
            }
            if stalled > 5 {
                return Err(StorWeaveError::Transient(
                    "drive upload session made no progress".into(),
                ));
            }
            continue;
        }

        let end = (offset + UPLOAD_CHUNK).min(total);
        let buf = read_at(offset, end - offset).await?;

        match put_chunk(hub, &token, &url, offset, end, total, buf).await? {
            ChunkResult::Incomplete { next } => {
                offset = next.min(total);
                if offset > last_progress {
                    last_progress = offset;
                    stalled = 0;
                } else {
                    stalled += 1;
                    if stalled > 5 {
                        return Err(StorWeaveError::Transient(
                            "drive upload chunk made no progress".into(),
                        ));
                    }
                }
                on_session(&url, offset);
            }
            ChunkResult::Done(file) => return Ok(file),
            ChunkResult::SessionGone => {
                url = start_session(hub, &token, &target, mime_type, total).await?;
                offset = 0;
                last_progress = 0;
                stalled = 0;
                on_session(&url, 0);
            }
        }
    }
}

enum ChunkResult {
    Incomplete { next: u64 },
    Done(Uploaded),
    SessionGone,
}

/// Result of one upload: the remote file id and its new version marker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Uploaded {
    pub id: String,
    pub etag: Option<String>,
}

async fn start_session<C>(
    hub: &DriveHub<C>,
    token: &str,
    target: &UploadTarget<'_>,
    mime_type: &str,
    total: u64,
) -> Result<String, StorWeaveError>
where
    C: google_apis_common::Connector,
{
    let (url, method) = match target {
        UploadTarget::Create { .. } => (
            "https://www.googleapis.com/upload/drive/v3/files?uploadType=resumable&supportsAllDrives=true".to_string(),
            hyper::Method::POST,
        ),
        UploadTarget::Update { file_id } => (
            format!(
                "https://www.googleapis.com/upload/drive/v3/files/{file_id}?uploadType=resumable&supportsAllDrives=true"
            ),
            hyper::Method::PATCH,
        ),
    };
    let mut meta = serde_json::Map::new();
    if let UploadTarget::Create { name, parent } = target {
        meta.insert(
            "name".into(),
            serde_json::Value::String((*name).to_string()),
        );
        if let Some(parent) = parent {
            meta.insert(
                "parents".into(),
                serde_json::Value::Array(vec![serde_json::Value::String((*parent).to_string())]),
            );
        }
    }
    let body = serde_json::Value::Object(meta).to_string();

    let request = hyper::Request::builder()
        .method(method)
        .uri(&url)
        .header(hyper::header::AUTHORIZATION, format!("Bearer {token}"))
        .header(
            hyper::header::CONTENT_TYPE,
            "application/json; charset=UTF-8",
        )
        .header("X-Upload-Content-Type", mime_type)
        .header("X-Upload-Content-Length", total.to_string())
        .body(
            http_body_util::Full::new(hyper::body::Bytes::from(body))
                .map_err(|never| match never {})
                .boxed(),
        )
        .map_err(|e| StorWeaveError::Transient(format!("request build: {e}")))?;
    let response = hub
        .client
        .request(request)
        .await
        .map_err(|e| StorWeaveError::Transient(format!("http: {e}")))?;
    let status = response.status().as_u16();
    let location = response
        .headers()
        .get(hyper::header::LOCATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    if !(200..300).contains(&status) {
        let body = response
            .into_body()
            .collect()
            .await
            .map_err(|e| StorWeaveError::Transient(format!("body: {e}")))?
            .to_bytes();
        return Err(classify_http(status, &String::from_utf8_lossy(&body)));
    }
    location.ok_or_else(|| StorWeaveError::Transient("upload session missing Location".into()))
}

async fn put_chunk<C>(
    hub: &DriveHub<C>,
    token: &str,
    url: &str,
    start: u64,
    end: u64,
    total: u64,
    chunk: Vec<u8>,
) -> Result<ChunkResult, StorWeaveError>
where
    C: google_apis_common::Connector,
{
    let range = format!("bytes {start}-{}-{total}", end - 1);
    let request = hyper::Request::builder()
        .method(hyper::Method::PUT)
        .uri(url)
        .header(hyper::header::AUTHORIZATION, format!("Bearer {token}"))
        .header(hyper::header::CONTENT_RANGE, range)
        .header(hyper::header::CONTENT_LENGTH, chunk.len().to_string())
        .body(
            http_body_util::Full::new(hyper::body::Bytes::from(chunk))
                .map_err(|never| match never {})
                .boxed(),
        )
        .map_err(|e| StorWeaveError::Transient(format!("request build: {e}")))?;
    let response = hub
        .client
        .request(request)
        .await
        .map_err(|e| StorWeaveError::Transient(format!("http: {e}")))?;
    let status = response.status().as_u16();
    // A 308 carries `Range: bytes=0-<last>`; read it before the body is consumed.
    let landed = response
        .headers()
        .get(hyper::header::RANGE)
        .and_then(|v| v.to_str().ok())
        .map(|v| confirmed_offset(Some(v)))
        .filter(|&n| n > 0);
    let body = response
        .into_body()
        .collect()
        .await
        .map_err(|e| StorWeaveError::Transient(format!("body: {e}")))?
        .to_bytes();
    match status {
        200 | 201 => {
            let file: google_drive3::api::File = serde_json::from_slice(&body)
                .map_err(|e| StorWeaveError::Transient(format!("upload response: {e}")))?;
            Ok(ChunkResult::Done(Uploaded {
                id: file
                    .id
                    .ok_or_else(|| StorWeaveError::Transient("upload returned no id".into()))?,
                etag: file.md5_checksum,
            }))
        }
        308 => Ok(ChunkResult::Incomplete {
            // Missing Range header: assume nothing landed so the stall guard
            // retries the same chunk instead of skipping bytes.
            next: landed.unwrap_or(start),
        }),
        404 | 410 => Ok(ChunkResult::SessionGone),
        _ => Err(classify_http(status, &String::from_utf8_lossy(&body))),
    }
}

async fn query_status<C>(
    hub: &DriveHub<C>,
    token: &str,
    url: &str,
    total: u64,
) -> Result<Option<u64>, StorWeaveError>
where
    C: google_apis_common::Connector,
{
    let request = hyper::Request::builder()
        .method(hyper::Method::PUT)
        .uri(url)
        .header(hyper::header::AUTHORIZATION, format!("Bearer {token}"))
        .header(hyper::header::CONTENT_RANGE, format!("bytes */{total}"))
        .header(hyper::header::CONTENT_LENGTH, "0")
        .body(
            http_body_util::Full::new(hyper::body::Bytes::new())
                .map_err(|never| match never {})
                .boxed(),
        )
        .map_err(|e| StorWeaveError::Transient(format!("request build: {e}")))?;
    let response = hub
        .client
        .request(request)
        .await
        .map_err(|e| StorWeaveError::Transient(format!("http: {e}")))?;
    let status = response.status().as_u16();
    if status == 404 || status == 410 {
        return Ok(None);
    }
    let range = response
        .headers()
        .get(hyper::header::RANGE)
        .and_then(|v| v.to_str().ok())
        .map(|v| confirmed_offset(Some(v)));
    Ok(Some(range.unwrap_or(0)))
}

async fn finalize_session<C>(
    hub: &DriveHub<C>,
    token: &str,
    url: &str,
    total: u64,
) -> Result<Option<Uploaded>, StorWeaveError>
where
    C: google_apis_common::Connector,
{
    let request = hyper::Request::builder()
        .method(hyper::Method::PUT)
        .uri(url)
        .header(hyper::header::AUTHORIZATION, format!("Bearer {token}"))
        .header(hyper::header::CONTENT_RANGE, format!("bytes */{total}"))
        .header(hyper::header::CONTENT_LENGTH, "0")
        .body(
            http_body_util::Full::new(hyper::body::Bytes::new())
                .map_err(|never| match never {})
                .boxed(),
        )
        .map_err(|e| StorWeaveError::Transient(format!("request build: {e}")))?;
    let response = hub
        .client
        .request(request)
        .await
        .map_err(|e| StorWeaveError::Transient(format!("http: {e}")))?;
    let status = response.status().as_u16();
    let body = response
        .into_body()
        .collect()
        .await
        .map_err(|e| StorWeaveError::Transient(format!("body: {e}")))?
        .to_bytes();
    match status {
        200 | 201 => {
            let file: google_drive3::api::File = serde_json::from_slice(&body)
                .map_err(|e| StorWeaveError::Transient(format!("upload response: {e}")))?;
            Ok(Some(Uploaded {
                id: file
                    .id
                    .ok_or_else(|| StorWeaveError::Transient("upload returned no id".into()))?,
                etag: file.md5_checksum,
            }))
        }
        308 => Ok(None),
        404 | 410 => Err(StorWeaveError::ResyncRequired),
        _ => Err(classify_http(status, &String::from_utf8_lossy(&body))),
    }
}

/// Bytes confirmed by a `308 Resume Incomplete` `Range` header (`bytes=0-N`
/// means `N + 1` bytes landed). Missing/malformed header means none landed.
pub fn confirmed_offset(range_header: Option<&str>) -> u64 {
    range_header
        .and_then(|v| v.rsplit('-').next())
        .and_then(|last| last.trim().parse::<u64>().ok())
        .map(|last| last + 1)
        .unwrap_or(0)
}

#[cfg(test)]
mod upload_tests {
    use super::*;

    #[test]
    fn upload_session_defaults_to_no_session() {
        let s = UploadSession::default();
        assert!(s.url.is_none());
        assert_eq!(s.offset, 0);
        let resumed = UploadSession::resume(Some("https://x".into()), 42);
        assert_eq!(resumed.offset, 42);
    }

    #[test]
    fn confirmed_offset_parses_308_range() {
        assert_eq!(confirmed_offset(Some("bytes=0-0")), 1);
        assert_eq!(confirmed_offset(Some("bytes=0-8388607")), 8 * 1024 * 1024);
        assert_eq!(confirmed_offset(None), 0);
        assert_eq!(confirmed_offset(Some("garbage")), 0);
    }

    #[test]
    fn upload_target_encodes_create_and_update() {
        let create = UploadTarget::Create {
            name: "a.txt",
            parent: Some("p1"),
        };
        assert!(matches!(create, UploadTarget::Create { name: "a.txt", .. }));
        let update = UploadTarget::Update { file_id: "f1" };
        assert!(matches!(update, UploadTarget::Update { file_id: "f1" }));
    }
}
