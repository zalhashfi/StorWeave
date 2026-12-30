//! Telegram MTProto spike: login with a 0600 session file, upload/download a
//! small file in a private channel, and cut `upload.getFile` requests only at
//! aligned offsets (4 KiB multiple).
//!
//! Secrets (api hash, OTP code, 2FA password, session contents) are never
//! logged. Errors are mapped into `storweave_core::error::StorWeaveError`.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

pub use grammers_client::session::types::PeerRef;
use grammers_client::{Client, SignInError};
mod session_file;
pub use session_file::{FileSession, FileSessionError};
use storweave_core::error::{Retry, StorWeaveError};

mod telegram_align;
pub use telegram_align::*;

/// Upload chunk size for files over the single-file limit (Teldra/TeleDrive
/// convention: 512 MiB per part).
pub const PART_SIZE: u64 = 512 * 1024 * 1024;

/// Telegram's single-file limit (~2000 MiB).
pub const MAX_SINGLE_FILE: u64 = 2000 * 1024 * 1024;

/// Split `size` into part sizes: whole file when it fits, otherwise 512 MiB
/// parts (last part carries the remainder).
pub fn part_sizes(size: u64) -> Vec<u64> {
    if size <= MAX_SINGLE_FILE {
        return if size == 0 { vec![0] } else { vec![size] };
    }
    let mut out = Vec::new();
    let mut left = size;
    while left > 0 {
        let part = left.min(PART_SIZE);
        out.push(part);
        left -= part;
    }
    out
}

/// Max wait for a `FLOOD_WAIT_X` sleep before giving up (bounded retry).
pub const MAX_FLOOD_WAIT: Duration = Duration::from_secs(60);

/// `FILE_REFERENCE_EXPIRED` is retried at most twice by refetching the peer.
pub const MAX_REFERENCE_REFETCH: u32 = 2;

/// An authenticated Telegram client plus the session file it persists to.
pub struct Telegram {
    client: Client,
    session_path: PathBuf,
    _pool_task: tokio::task::JoinHandle<()>,
}

/// Credentials for a user-account login. Read from env by the caller; never
/// stored in this struct's `Debug` output.
#[derive(Clone)]
pub struct Login {
    pub api_id: i32,
    pub api_hash: String,
    pub phone: String,
}

impl std::fmt::Debug for Login {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Login")
            .field("api_id", &self.api_id)
            .field("api_hash", &"<redacted>")
            .field("phone", &self.phone)
            .finish()
    }
}

impl Telegram {
    /// Connect using an existing session file. Creates the file with `0600`
    /// permissions before opening it so the on-disk session is never
    /// world-readable.
    pub async fn connect(
        session_path: impl AsRef<Path>,
        api_id: i32,
    ) -> Result<Self, StorWeaveError> {
        let session_path = session_path.as_ref().to_path_buf();
        restrict_session_file(&session_path)?;
        let session = Arc::new(
            FileSession::open(&session_path)
                .map_err(|e| StorWeaveError::Transient(format!("session open: {e}")))?,
        );
        let grammers_client::SenderPool { runner, handle, .. } =
            grammers_client::SenderPool::new(Arc::clone(&session), api_id);
        let client = Client::new(handle);
        let pool_task = tokio::spawn(async move {
            let _ = runner.run().await;
        });
        Ok(Self {
            client,
            session_path,
            _pool_task: pool_task,
        })
    }

    /// Interactive sign-in: requests a login code for `login.phone`, then calls
    /// `ask_code` to obtain the OTP. If 2FA is enabled, `ask_password` is called
    /// for the account password.
    pub async fn sign_in<F, G>(
        &self,
        login: &Login,
        ask_code: F,
        ask_password: G,
    ) -> Result<(), StorWeaveError>
    where
        F: FnOnce() -> String,
        G: FnOnce(&str) -> String,
    {
        if self.is_authorized().await? {
            return Ok(());
        }
        let token = self
            .client
            .request_login_code(&login.phone, &login.api_hash)
            .await
            .map_err(map_invocation)?;
        let code = ask_code();
        match self.client.sign_in(&token, &code).await {
            Ok(_) => Ok(()),
            Err(SignInError::PasswordRequired(password_token)) => {
                let hint = password_token.hint().unwrap_or("none");
                let password = ask_password(hint);
                self.client
                    .check_password(password_token, password.trim())
                    .await
                    .map(|_| ())
                    .map_err(|e| match e {
                        SignInError::InvalidPassword(_) => {
                            StorWeaveError::Unauthorized("invalid 2FA password".into())
                        }
                        other => map_sign_in(other),
                    })
            }
            Err(other) => Err(map_sign_in(other)),
        }
    }

    pub async fn is_authorized(&self) -> Result<bool, StorWeaveError> {
        self.client.is_authorized().await.map_err(map_invocation)
    }

    /// Find a private channel by username and return a peer reference usable
    /// for uploads and downloads.
    pub async fn resolve_channel(&self, username: &str) -> Result<PeerRef, StorWeaveError> {
        let peer = self
            .client
            .resolve_username(username)
            .await
            .map_err(map_invocation)?
            .ok_or_else(|| StorWeaveError::NotFound(format!("channel @{username}")))?;
        peer.to_ref()
            .await
            .map_err(|e| StorWeaveError::Transient(format!("peer ref: {e}")))?
            .ok_or_else(|| StorWeaveError::NotFound(format!("channel @{username} has no peer ref")))
    }

    /// Upload `data` and send it as a document to `source`, returning the
    /// message id. The returned id is half of the durable reference needed to
    /// read the file back.
    pub async fn send_file(&self, source: &Path, peer: PeerRef) -> Result<i32, StorWeaveError> {
        // `upload_file` is behind the optional `fs` feature; open the file
        // ourselves so the default feature set stays minimal.
        let size = tokio::fs::metadata(source)
            .await
            .map_err(|e| StorWeaveError::Transient(format!("stat {source:?}: {e}")))?
            .len() as usize;
        let name = source
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "file".into());
        let message = with_telegram_retry(
            MAX_FLOOD_WAIT,
            || async {
                let mut file = tokio::fs::File::open(source)
                    .await
                    .map_err(|e| StorWeaveError::Transient(format!("open {source:?}: {e}")))?;
                let uploaded = self
                    .client
                    .upload_stream(&mut file, size, name.clone())
                    .await
                    .map_err(|e| StorWeaveError::Transient(format!("upload: {e}")))?;
                self.client
                    .send_message(
                        peer,
                        grammers_client::message::InputMessage::new().document(uploaded),
                    )
                    .await
                    .map_err(map_invocation)
            },
            || async { Ok(()) },
        )
        .await?;
        Ok(message.id())
    }

    /// Upload `size` bytes as a document named `name`, returning the message
    /// id. `open` is called once per attempt so a retry starts a fresh stream
    /// (e.g. a `StagingReader` over the dirty blocks) without buffering the
    /// whole file in memory.
    pub async fn send_stream<F, S>(
        &self,
        mut open: F,
        size: usize,
        name: String,
        peer: PeerRef,
    ) -> Result<i32, StorWeaveError>
    where
        F: FnMut() -> S,
        S: tokio::io::AsyncRead + Unpin,
    {
        let mut flood_retries = 0u32;
        loop {
            let mut stream = open();
            let attempt = async {
                let uploaded = self
                    .client
                    .upload_stream(&mut stream, size, name.clone())
                    .await
                    .map_err(|e| StorWeaveError::Transient(format!("upload: {e}")))?;
                self.client
                    .send_message(
                        peer,
                        grammers_client::message::InputMessage::new().document(uploaded),
                    )
                    .await
                    .map_err(map_invocation)
            }
            .await;
            match attempt {
                Ok(message) => return Ok(message.id()),
                Err(e) if flood_wait_secs(&e).is_some() && flood_retries < 4 => {
                    let secs = flood_wait_secs(&e).unwrap_or(0);
                    let wait = Duration::from_secs(secs);
                    if wait > MAX_FLOOD_WAIT {
                        return Err(e);
                    }
                    flood_retries += 1;
                    let jitter = Duration::from_millis((secs.max(1) * 17) % 250);
                    tokio::time::sleep(wait + jitter).await;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// Delete one message (copy-on-write replace: commit new, delete old).
    pub async fn delete_message(
        &self,
        peer: PeerRef,
        message_id: i32,
    ) -> Result<(), StorWeaveError> {
        self.client
            .delete_messages(peer, &[message_id])
            .await
            .map_err(map_invocation)?;
        Ok(())
    }

    /// Metadata of the document attached to `message_id`: file name and size.
    /// Used to build a lazy `EntrySource` without downloading the file.
    pub async fn document_info(
        &self,
        peer: PeerRef,
        message_id: i32,
    ) -> Result<(String, u64), StorWeaveError> {
        let media = self.fetch_media(peer, message_id).await?;
        let size = media.size().map(|s| s as u64).unwrap_or(0);
        let name = match &media {
            grammers_client::media::Media::Document(d) => d
                .name()
                .filter(|n| !n.is_empty())
                .unwrap_or("telegram.bin")
                .to_string(),
            _ => "telegram.bin".to_string(),
        };
        Ok((name, size))
    }

    /// Fetch `[start, start+len)` of the document attached to `message_id`
    /// without downloading the whole file. `chunk_size` is aligned to the
    /// Telegram `upload.getFile` granularity (4 KiB), and `skip_chunks`
    /// positions the iterator at `start`.
    pub async fn download_range(
        &self,
        peer: PeerRef,
        message_id: i32,
        start: u64,
        len: u64,
    ) -> Result<Vec<u8>, StorWeaveError> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let media = std::sync::Mutex::new(Some(self.fetch_media(peer, message_id).await?));
        with_telegram_retry(
            MAX_FLOOD_WAIT,
            || async {
                let media = media
                    .lock()
                    .expect("media mutex")
                    .clone()
                    .expect("media refetched");
                stitch_ranges(start, len, |range| {
                    let media = media.clone();
                    async move {
                        // `skip_chunks` advances by `limit * n`, so position the
                        // iterator at 4 KiB granularity first, then widen the chunk.
                        let mut download =
                            self.client.iter_download(&media).chunk_size(ALIGN as i32);
                        let skip = i32::try_from(range.offset / ALIGN).map_err(|_| {
                            StorWeaveError::InvalidInput(format!(
                                "telegram offset {} exceeds skip_chunks range",
                                range.offset
                            ))
                        })?;
                        if skip > 0 {
                            download = download.skip_chunks(skip);
                        }
                        let mut download = download.chunk_size(range.limit as i32);
                        let mut chunk = Vec::with_capacity(range.limit as usize);
                        while (chunk.len() as u64) < range.limit as u64 {
                            match download.next().await {
                                Ok(Some(part)) => chunk.extend_from_slice(&part),
                                Ok(None) => break,
                                Err(e) => return Err(map_invocation(e)),
                            }
                        }
                        Ok(chunk)
                    }
                })
                .await
            },
            || async {
                *media.lock().expect("media mutex") =
                    Some(self.fetch_media(peer, message_id).await?);
                Ok(())
            },
        )
        .await
    }

    /// Fetch the media attached to `message_id`.
    async fn fetch_media(
        &self,
        peer: PeerRef,
        message_id: i32,
    ) -> Result<grammers_client::media::Media, StorWeaveError> {
        let messages = self
            .client
            .get_messages_by_id(peer, &[message_id])
            .await
            .map_err(map_invocation)?;
        let message = messages
            .into_iter()
            .flatten()
            .next()
            .ok_or_else(|| StorWeaveError::NotFound(format!("message {message_id}")))?;
        message
            .media()
            .ok_or_else(|| StorWeaveError::NotFound("message has no media".into()))
    }

    /// Download the document attached to `message_id` back to `out`.
    pub async fn download_file(
        &self,
        peer: PeerRef,
        message_id: i32,
        out: &Path,
    ) -> Result<(), StorWeaveError> {
        use tokio::io::AsyncWriteExt;

        let fetch_media = || async { self.fetch_media(peer, message_id).await };

        // The media reference is captured per attempt; `FILE_REFERENCE_EXPIRED`
        // triggers a fresh `get_messages_by_id` before the next attempt.
        let media = std::sync::Mutex::new(Some(fetch_media().await?));
        with_telegram_retry(
            MAX_FLOOD_WAIT,
            || async {
                let media = media
                    .lock()
                    .expect("media mutex")
                    .clone()
                    .expect("media refetched");
                let mut download = self.client.iter_download(&media);
                let mut file = tokio::fs::File::create(out)
                    .await
                    .map_err(|e| StorWeaveError::Transient(format!("create {out:?}: {e}")))?;
                loop {
                    match download.next().await {
                        Ok(Some(chunk)) => file
                            .write_all(&chunk)
                            .await
                            .map_err(|e| StorWeaveError::Transient(format!("write: {e}")))?,
                        Ok(None) => break,
                        Err(e) => return Err(map_invocation(e)),
                    }
                }
                file.flush()
                    .await
                    .map_err(|e| StorWeaveError::Transient(format!("flush: {e}")))?;
                Ok(())
            },
            || async {
                *media.lock().expect("media mutex") = Some(fetch_media().await?);
                Ok(())
            },
        )
        .await
    }

    pub fn session_path(&self) -> &Path {
        &self.session_path
    }
}

/// Create/truncate the session file with mode 0600 and verify the mode.
fn restrict_session_file(path: &Path) -> Result<(), StorWeaveError> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)
                .map_err(|e| StorWeaveError::Transient(format!("session dir: {e}")))?;
        }
    }
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(false)
        .mode(0o600)
        .open(path)
        .map_err(|e| StorWeaveError::Transient(format!("session file: {e}")))?;
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .map_err(|e| StorWeaveError::Transient(format!("session chmod: {e}")))?;
    Ok(())
}

/// Map a grammers invocation error into the shared error vocabulary.
pub fn map_invocation(err: grammers_client::InvocationError) -> StorWeaveError {
    use grammers_client::InvocationError;
    match err {
        InvocationError::Rpc(rpc) => map_rpc(&rpc.name, rpc.value, rpc.code),
        InvocationError::Io(e) => StorWeaveError::Transient(format!("io: {e}")),
        InvocationError::Session(e) => StorWeaveError::Transient(format!("session: {e}")),
        other => StorWeaveError::Transient(other.to_string()),
    }
}

/// Classify one Telegram RPC error name into `StorWeaveError`.
pub fn map_rpc(name: &str, value: Option<u32>, code: i32) -> StorWeaveError {
    match name {
        "AUTH_KEY_UNREGISTERED" | "SESSION_REVOKED" | "USER_DEACTIVATED" => {
            StorWeaveError::Unauthorized(name.to_string())
        }
        "FLOOD_WAIT" | "SLOWMODE_WAIT" => {
            let secs = value.unwrap_or(0);
            StorWeaveError::RateLimited(format!("{name}_{secs}"))
        }
        "CHANNEL_PRIVATE" | "CHANNEL_INVALID" | "MESSAGE_ID_INVALID" => {
            StorWeaveError::NotFound(name.to_string())
        }
        "FILE_REFERENCE_EXPIRED" | "FILE_REFERENCE_INVALID" => StorWeaveError::FileReferenceExpired,
        "STORAGE_QUOTA_EXCEEDED" => StorWeaveError::QuotaExceeded,
        _ if code == 500 || code == 503 => StorWeaveError::Transient(format!("{name} ({code})")),
        _ => StorWeaveError::Transient(format!("{name} ({code})")),
    }
}

fn map_sign_in(err: SignInError) -> StorWeaveError {
    match err {
        SignInError::InvalidCode => StorWeaveError::Unauthorized("invalid login code".into()),
        SignInError::InvalidPassword(_) => {
            StorWeaveError::Unauthorized("invalid 2FA password".into())
        }
        SignInError::SignUpRequired => StorWeaveError::Unauthorized("sign-up required".into()),
        SignInError::PasswordRequired(_) => {
            StorWeaveError::Unauthorized("2FA password required".into())
        }
        SignInError::Other(e) => map_invocation(e),
    }
}

/// Extract the seconds from a `FLOOD_WAIT_X` rate-limit error.
pub fn flood_wait_secs(err: &StorWeaveError) -> Option<u64> {
    let msg = match err {
        StorWeaveError::RateLimited(m) => m,
        _ => return None,
    };
    let rest = msg.split('_').next_back()?;
    rest.parse().ok()
}

/// Run `op` with Telegram's retry rules: bounded `FLOOD_WAIT` sleep (never more
/// than `max_flood_wait`), and at most `MAX_REFERENCE_REFETCH` `FILE_REFERENCE_EXPIRED`
/// refetch attempts. `refetch` is called before each reference retry.
pub async fn with_telegram_retry<T, F, Fut, R, RFut>(
    max_flood_wait: Duration,
    mut op: F,
    mut refetch: R,
) -> Result<T, StorWeaveError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, StorWeaveError>>,
    R: FnMut() -> RFut,
    RFut: Future<Output = Result<(), StorWeaveError>>,
{
    let mut reference_refetches = 0u32;
    loop {
        match op().await {
            Ok(v) => return Ok(v),
            Err(e) if e.retry() == Retry::Transient && flood_wait_secs(&e).is_some() => {
                let secs = flood_wait_secs(&e).unwrap_or(0);
                let wait = Duration::from_secs(secs);
                if wait > max_flood_wait {
                    return Err(e);
                }
                let jitter = Duration::from_millis((secs.max(1) * 17) % 250);
                tokio::time::sleep(wait + jitter).await;
            }
            Err(e) if e.retry() == Retry::RefetchReference => {
                if reference_refetches >= MAX_REFERENCE_REFETCH {
                    return Err(e);
                }
                reference_refetches += 1;
                refetch().await?;
            }
            Err(e) => return Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    #[test]
    fn part_sizes_whole_then_512mib_parts() {
        assert_eq!(part_sizes(0), vec![0]);
        assert_eq!(part_sizes(1024), vec![1024]);
        assert_eq!(part_sizes(MAX_SINGLE_FILE), vec![MAX_SINGLE_FILE]);
        let big = MAX_SINGLE_FILE + PART_SIZE;
        let sizes = part_sizes(big);
        assert_eq!(sum(&sizes), big);
        assert!(sizes.iter().all(|&s| s <= PART_SIZE));
        assert!(
            sizes.len() > 1,
            "files over the single-file limit must split"
        );
        let odd = MAX_SINGLE_FILE + 1;
        assert_eq!(sum(&part_sizes(odd)), odd);
    }

    fn sum(v: &[u64]) -> u64 {
        v.iter().sum()
    }

    #[test]
    fn rpc_classification() {
        assert!(matches!(
            map_rpc("AUTH_KEY_UNREGISTERED", None, 401),
            StorWeaveError::Unauthorized(_)
        ));
        assert_eq!(
            map_rpc("FILE_REFERENCE_EXPIRED", None, 400),
            StorWeaveError::FileReferenceExpired
        );
        assert_eq!(
            map_rpc("FILE_REFERENCE_INVALID", None, 400),
            StorWeaveError::FileReferenceExpired
        );
        assert!(matches!(
            map_rpc("CHANNEL_PRIVATE", None, 403),
            StorWeaveError::NotFound(_)
        ));
        assert!(matches!(
            map_rpc("FLOOD_WAIT", Some(7), 420),
            StorWeaveError::RateLimited(_)
        ));
        assert_eq!(
            flood_wait_secs(&map_rpc("FLOOD_WAIT", Some(42), 420)),
            Some(42)
        );
        assert!(matches!(
            map_rpc("INTERNAL", None, 500),
            StorWeaveError::Transient(_)
        ));
    }

    #[tokio::test]
    async fn flood_wait_bounded_and_reference_refetch_capped() {
        let calls = AtomicU32::new(0);
        let err = with_telegram_retry(
            Duration::from_millis(5),
            || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Err::<(), _>(StorWeaveError::RateLimited("FLOOD_WAIT_3600".into()))
            },
            || async { Ok(()) },
        )
        .await
        .unwrap_err();
        assert!(matches!(err, StorWeaveError::RateLimited(_)));
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "wait above max must fail fast"
        );

        let op_calls = AtomicU32::new(0);
        let refetches = AtomicU32::new(0);
        let err = with_telegram_retry(
            Duration::from_millis(5),
            || async {
                op_calls.fetch_add(1, Ordering::SeqCst);
                Err::<(), _>(StorWeaveError::FileReferenceExpired)
            },
            || async {
                refetches.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
        )
        .await
        .unwrap_err();
        assert_eq!(err, StorWeaveError::FileReferenceExpired);
        assert_eq!(refetches.load(Ordering::SeqCst), MAX_REFERENCE_REFETCH);
        assert_eq!(op_calls.load(Ordering::SeqCst), MAX_REFERENCE_REFETCH + 1);
    }

    #[test]
    fn login_debug_redacts_hash() {
        let login = Login {
            api_id: 1,
            api_hash: "super-secret".into(),
            phone: "+100".into(),
        };
        let s = format!("{login:?}");
        assert!(!s.contains("super-secret"));
        assert!(s.contains("<redacted>"));
    }
}

#[cfg(test)]
mod session_file_tests {
    use super::*;
    use grammers_session::Session as _;

    #[tokio::test]
    async fn file_session_roundtrip_and_0600() {
        let dir = std::env::temp_dir().join(format!("sw-session-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("session.json");
        let _ = std::fs::remove_file(&path);

        {
            let session = FileSession::open(&path).unwrap();
            session.set_home_dc_id(4).await.unwrap();
        }
        // A second open must see the persisted home_dc.
        let session = FileSession::open(&path).unwrap();
        assert_eq!(session.home_dc_id().unwrap(), 4);
        assert!(session.dc_option(1).unwrap().is_some());

        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        // Corrupt file must error, not silently reset to a fresh login.
        std::fs::write(&path, b"not json").unwrap();
        assert!(FileSession::open(&path).is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
