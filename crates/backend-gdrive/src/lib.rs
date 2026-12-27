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

use storweave_core::error::{classify_http, Retry, StorWeaveError};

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
}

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
pub type DriveHubT = DriveHub<
    hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>,
>;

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
        .get_token(&["https://www.googleapis.com/auth/drive.readonly"])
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
        assert_eq!(parse_range_header("bytes=0-1048575").unwrap(), (0, 1_048_575));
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
        assert_eq!(attempts.load(Ordering::SeqCst), 1, "non-transient must not retry");

        let attempts = AtomicU32::new(0);
        let err = with_retry(3, Duration::from_millis(1), || async {
            attempts.fetch_add(1, Ordering::SeqCst);
            Err::<(), _>(StorWeaveError::Transient("5xx".into()))
        })
        .await
        .unwrap_err();
        assert!(matches!(err, StorWeaveError::Transient(_)));
        assert_eq!(attempts.load(Ordering::SeqCst), 3, "bounded to max_attempts");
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
pub async fn list_changes<C>(
    hub: &DriveHub<C>,
    page_token: &str,
) -> Result<Delta, StorWeaveError>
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
            let id = change.file_id.or_else(|| {
                change
                    .file
                    .as_ref()
                    .and_then(|f| f.id.clone())
            })?;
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
        let delta = Delta {
            files: vec![ChangedFile {
                id: "f1".into(),
                name: None,
                parent_id: None,
                size: None,
                mime: None,
                trashed: false,
                removed: false,
                modified_at: None,
            }],
            new_start_page_token: Some("t2".into()),
            next_page_token: None,
        };
        assert_eq!(
            poll_outcome(Ok(delta)),
            PollOutcome::Apply {
                changed: vec!["f1".into()],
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
        assert!(!is_resync_required(&StorWeaveError::Transient("500".into())));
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
            .param("fields", "id,name,size,mimeType")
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
    Ok(RemoteFile {
        id: file.id.unwrap_or_else(|| file_id.to_string()),
        name: file.name.unwrap_or_else(|| file_id.to_string()),
        size,
        mime: file.mime_type,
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
    /// Apply these changed file ids, then continue from `next_token`.
    Apply { changed: Vec<String>, next_token: String },
    /// `410 Gone`: full resync, keeping local state.
    FullResync,
}

/// Decide what to do with one `changes.list` result. Transient failures are
/// retried at the next interval (reported as `Idle`); `410` maps to
/// [`PollOutcome::FullResync`].
pub fn poll_outcome(result: Result<Delta, StorWeaveError>) -> PollOutcome {
    match result {
        Ok(delta) => {
            let changed: Vec<String> = delta.files.into_iter().map(|f| f.id).collect();
            if changed.is_empty() {
                PollOutcome::Idle
            } else {
                PollOutcome::Apply {
                    changed,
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
