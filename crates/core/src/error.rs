//! Single error vocabulary for every backend, mapped to POSIX errno and HTTP
//! status per the matrix in `.planning/PROJECT.md`.

/// What the caller should do about an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Retry {
    /// Fail immediately; retrying cannot help.
    Never,
    /// Transient: backoff + jitter, bounded.
    Transient,
    /// Account/session needs user re-authentication.
    NeedsReauth,
    /// Quota exhausted on the account; pool should fail over.
    QuotaExhausted,
    /// Remote state changed under us (ETag mismatch).
    Conflict,
    /// `startPageToken` expired; full resync required.
    Resync,
    /// Telegram file reference expired; refetch message metadata (max 2x).
    RefetchReference,
}

/// Stable errno numbers (Linux). Kept as plain `i32` so `core` does not depend
/// on `libc` and can be mapped straight to `fuser::Errno` / `std::io::Error`.
pub mod errno {
    pub const EACCES: i32 = 13;
    pub const EAGAIN: i32 = 11;
    pub const EIO: i32 = 5;
    pub const ENOENT: i32 = 2;
    pub const ENOSPC: i32 = 28;
    pub const ENOTDIR: i32 = 20;
    pub const ENOTSUP: i32 = 95;
    pub const ETIMEDOUT: i32 = 110;
}

/// One variant per row of the error matrix.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StorWeaveError {
    #[error("authentication required: {0}")]
    Unauthorized(String),
    #[error("storage quota exceeded")]
    QuotaExceeded,
    #[error("rate limited: {0}")]
    RateLimited(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("startPageToken expired; full resync required")]
    ResyncRequired,
    #[error("remote changed (etag mismatch)")]
    Conflict,
    #[error("telegram file reference expired")]
    FileReferenceExpired,
    #[error("transient failure: {0}")]
    Transient(String),
    #[error("offline")]
    Offline,
    #[error("unsupported operation: {0}")]
    Unsupported(&'static str),
    #[error("invalid input: {0}")]
    InvalidInput(String),
}

impl StorWeaveError {
    /// Build an error from a raw errno reported by a backend.
    pub fn from_errno(code: i32) -> Self {
        match code {
            errno::EACCES => Self::Unauthorized("errno EACCES".into()),
            errno::ENOSPC => Self::QuotaExceeded,
            errno::EAGAIN => Self::RateLimited("errno EAGAIN".into()),
            errno::ENOENT => Self::NotFound("errno ENOENT".into()),
            errno::ENOTSUP => Self::Unsupported("errno ENOTSUP"),
            errno::ETIMEDOUT => Self::Transient("errno ETIMEDOUT".into()),
            _ => Self::Transient(format!("errno {code}")),
        }
    }

    /// Retry policy for this error.
    pub const fn retry(&self) -> Retry {
        match self {
            Self::Unauthorized(_) => Retry::NeedsReauth,
            Self::QuotaExceeded => Retry::QuotaExhausted,
            Self::RateLimited(_) => Retry::Transient,
            Self::NotFound(_) => Retry::Never,
            Self::ResyncRequired => Retry::Resync,
            Self::Conflict => Retry::Conflict,
            Self::FileReferenceExpired => Retry::RefetchReference,
            Self::Transient(_) | Self::Offline => Retry::Transient,
            Self::Unsupported(_) | Self::InvalidInput(_) => Retry::Never,
        }
    }

    /// POSIX errno for FUSE replies.
    pub const fn errno(&self) -> i32 {
        match self {
            Self::Unauthorized(_) => errno::EACCES,
            Self::QuotaExceeded => errno::ENOSPC,
            Self::RateLimited(_) => errno::EAGAIN,
            Self::NotFound(_) => errno::ENOENT,
            // Transparent to the user: the sync layer handles it.
            Self::ResyncRequired | Self::FileReferenceExpired => 0,
            Self::Conflict => errno::EAGAIN,
            Self::Transient(_) | Self::Offline => errno::EIO,
            Self::Unsupported(_) => errno::ENOTSUP,
            Self::InvalidInput(_) => errno::ENOENT,
        }
    }

    /// HTTP status for the local REST/WebDAV surface.
    pub const fn http_status(&self) -> u16 {
        match self {
            Self::Unauthorized(_) => 401,
            Self::QuotaExceeded => 507,
            Self::RateLimited(_) => 429,
            Self::NotFound(_) => 404,
            Self::ResyncRequired => 409,
            Self::Conflict => 412,
            Self::FileReferenceExpired => 500,
            Self::Transient(_) | Self::Offline => 503,
            Self::Unsupported(_) => 501,
            Self::InvalidInput(_) => 400,
        }
    }
}

/// Classify an HTTP response from a cloud backend. `status` is the HTTP status,
/// `body` the raw response body (used for Google's `reason` strings).
pub fn classify_http(status: u16, body: &str) -> StorWeaveError {
    let quota = body.contains("storageQuotaExceeded");
    let rate = body.contains("userRateLimitExceeded") || body.contains("rateLimitExceeded");
    match status {
        401 => StorWeaveError::Unauthorized("http 401".into()),
        403 if quota => StorWeaveError::QuotaExceeded,
        403 if rate => StorWeaveError::RateLimited("http 403 rate limit".into()),
        404 => StorWeaveError::NotFound("http 404".into()),
        410 => StorWeaveError::ResyncRequired,
        412 => StorWeaveError::Conflict,
        429 => StorWeaveError::RateLimited("http 429".into()),
        500..=599 => StorWeaveError::Transient(format!("http {status}")),
        _ => StorWeaveError::Transient(format!("unexpected http {status}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matrix_errno_and_http() {
        let cases: &[(StorWeaveError, i32, u16)] = &[
            (StorWeaveError::Unauthorized("x".into()), errno::EACCES, 401),
            (StorWeaveError::QuotaExceeded, errno::ENOSPC, 507),
            (StorWeaveError::RateLimited("x".into()), errno::EAGAIN, 429),
            (StorWeaveError::NotFound("x".into()), errno::ENOENT, 404),
            (StorWeaveError::ResyncRequired, 0, 409),
            (StorWeaveError::Conflict, errno::EAGAIN, 412),
            (StorWeaveError::FileReferenceExpired, 0, 500),
            (StorWeaveError::Transient("x".into()), errno::EIO, 503),
            (StorWeaveError::Offline, errno::EIO, 503),
            (StorWeaveError::Unsupported("x"), errno::ENOTSUP, 501),
            (StorWeaveError::InvalidInput("x".into()), errno::ENOENT, 400),
        ];
        for (e, err, http) in cases {
            assert_eq!(e.errno(), *err, "{e:?} errno");
            assert_eq!(e.http_status(), *http, "{e:?} http");
        }
    }

    #[test]
    fn classify_http_matrix() {
        assert!(matches!(classify_http(401, ""), StorWeaveError::Unauthorized(_)));
        assert_eq!(classify_http(403, r#"{"reason":"storageQuotaExceeded"}"#), StorWeaveError::QuotaExceeded);
        assert!(matches!(
            classify_http(403, r#"{"reason":"userRateLimitExceeded"}"#),
            StorWeaveError::RateLimited(_)
        ));
        assert!(matches!(classify_http(404, ""), StorWeaveError::NotFound(_)));
        assert_eq!(classify_http(410, ""), StorWeaveError::ResyncRequired);
        assert_eq!(classify_http(412, ""), StorWeaveError::Conflict);
        assert!(matches!(classify_http(429, ""), StorWeaveError::RateLimited(_)));
        assert!(matches!(classify_http(503, ""), StorWeaveError::Transient(_)));
    }

    #[test]
    fn retry_policy() {
        assert_eq!(StorWeaveError::QuotaExceeded.retry(), Retry::QuotaExhausted);
        assert_eq!(StorWeaveError::RateLimited("x".into()).retry(), Retry::Transient);
        assert_eq!(StorWeaveError::NotFound("x".into()).retry(), Retry::Never);
        assert_eq!(StorWeaveError::Unauthorized("x".into()).retry(), Retry::NeedsReauth);
        assert_eq!(StorWeaveError::ResyncRequired.retry(), Retry::Resync);
        assert_eq!(StorWeaveError::Conflict.retry(), Retry::Conflict);
        assert_eq!(StorWeaveError::FileReferenceExpired.retry(), Retry::RefetchReference);
        assert_eq!(StorWeaveError::Transient("x".into()).retry(), Retry::Transient);
        assert_eq!(StorWeaveError::Unsupported("x").retry(), Retry::Never);
    }
}
