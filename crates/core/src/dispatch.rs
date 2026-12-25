//! Prefix router (`Dispatcher`): maps virtual paths to backends, plus a
//! circuit breaker that fails fast when a backend is offline.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::error::StorWeaveError;

/// One backend mounted under a virtual path prefix.
#[derive(Debug, Clone)]
pub struct Mount {
    /// Virtual prefix without a leading slash, e.g. `GoogleDrive`.
    pub prefix: String,
    /// Backend key (`gdrive`, `telegram`).
    pub backend: String,
}

/// Path → backend router. Prefix match is on whole path components only.
#[derive(Debug, Clone, Default)]
pub struct Dispatcher {
    mounts: Vec<Mount>,
}

/// A resolved route: the backend plus the path inside that backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Route<'a> {
    pub backend: &'a str,
    /// Remaining path with the prefix stripped, no leading slash. Empty for
    /// the mount root.
    pub rest: &'a str,
}

impl Dispatcher {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn mount(&mut self, prefix: impl Into<String>, backend: impl Into<String>) {
        self.mounts.push(Mount {
            prefix: prefix.into().trim_matches('/').to_string(),
            backend: backend.into(),
        });
        self.mounts.sort_by_key(|m| std::cmp::Reverse(m.prefix.len()));
    }

    pub fn mounts(&self) -> &[Mount] {
        &self.mounts
    }

    /// Resolve a virtual path (with or without a leading slash).
    pub fn route<'a>(&'a self, path: &'a str) -> Option<Route<'a>> {
        let path = path.trim_start_matches('/');
        for mount in &self.mounts {
            if path == mount.prefix {
                return Some(Route {
                    backend: &mount.backend,
                    rest: "",
                });
            }
            if let Some(rest) = path
                .strip_prefix(&mount.prefix)
                .and_then(|r| r.strip_prefix('/'))
            {
                return Some(Route {
                    backend: &mount.backend,
                    rest,
                });
            }
        }
        None
    }

    /// Top-level virtual directories (mount prefixes), for `readdir` on root.
    pub fn prefixes(&self) -> Vec<&str> {
        self.mounts.iter().map(|m| m.prefix.as_str()).collect()
    }
}

/// Circuit breaker per backend: after `failure_threshold` consecutive
/// failures, calls fail fast with `Transient` for `cooldown`.
#[derive(Debug)]
pub struct CircuitBreaker {
    failure_threshold: u32,
    cooldown: Duration,
    states: Mutex<HashMap<String, BreakerState>>,
}

#[derive(Debug, Default)]
struct BreakerState {
    failures: u32,
    open_until: Option<Instant>,
}

impl CircuitBreaker {
    pub fn new(failure_threshold: u32, cooldown: Duration) -> Self {
        Self {
            failure_threshold,
            cooldown,
            states: Mutex::new(HashMap::new()),
        }
    }

    /// True when the backend is currently tripped open.
    pub fn is_open(&self, backend: &str) -> bool {
        let states = self.states.lock().expect("breaker lock");
        states
            .get(backend)
            .and_then(|s| s.open_until)
            .is_some_and(|until| Instant::now() < until)
    }

    /// Record a successful call: closes the breaker and resets the counter.
    pub fn record_success(&self, backend: &str) {
        let mut states = self.states.lock().expect("breaker lock");
        states.remove(backend);
    }

    /// Record a failed call. Only transient failures count toward opening.
    pub fn record_failure(&self, backend: &str, err: &StorWeaveError) {
        if err.retry() != crate::error::Retry::Transient {
            return;
        }
        let mut states = self.states.lock().expect("breaker lock");
        let state = states.entry(backend.to_string()).or_default();
        state.failures += 1;
        if state.failures >= self.failure_threshold {
            state.open_until = Some(Instant::now() + self.cooldown);
            state.failures = 0;
        }
    }

    /// Gate a call: fails fast when open, otherwise runs `op` and records the
    /// outcome.
    pub async fn guard<T, F, Fut>(&self, backend: &str, op: F) -> Result<T, StorWeaveError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<T, StorWeaveError>>,
    {
        if self.is_open(backend) {
            return Err(StorWeaveError::Transient(format!(
                "{backend} circuit open (fail-fast)"
            )));
        }
        match op().await {
            Ok(v) => {
                self.record_success(backend);
                Ok(v)
            }
            Err(e) => {
                self.record_failure(backend, &e);
                Err(e)
            }
        }
    }
}

/// Monotonic counter for inode assignment (stable per mount session).
#[derive(Debug, Default)]
pub struct InodeAllocator(AtomicU64);

impl InodeAllocator {
    pub fn next(&self) -> u64 {
        self.0.fetch_add(1, Ordering::Relaxed) + 1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes_on_component_boundaries() {
        let mut d = Dispatcher::new();
        d.mount("GoogleDrive", "gdrive");
        d.mount("Telegram", "telegram");

        assert_eq!(
            d.route("/GoogleDrive/a/b.txt"),
            Some(Route {
                backend: "gdrive",
                rest: "a/b.txt"
            })
        );
        assert_eq!(
            d.route("GoogleDrive"),
            Some(Route {
                backend: "gdrive",
                rest: ""
            })
        );
        // Prefix must be a whole component: "GoogleDriveX" is not a match.
        assert_eq!(d.route("/GoogleDriveX/a"), None);
        assert_eq!(d.route("/"), None);
        assert_eq!(d.prefixes(), vec!["GoogleDrive", "Telegram"]);
    }

    #[test]
    fn longest_prefix_wins() {
        let mut d = Dispatcher::new();
        d.mount("A", "short");
        d.mount("A/B", "long");
        assert_eq!(d.route("/A/B/c").unwrap().backend, "long");
        assert_eq!(d.route("/A/c").unwrap().backend, "short");
    }

    #[tokio::test]
    async fn breaker_opens_after_threshold_and_recovers() {
        let breaker = CircuitBreaker::new(2, Duration::from_millis(30));
        let fail = || async { Err::<(), _>(StorWeaveError::Transient("down".into())) };

        assert!(breaker.guard("gdrive", fail).await.is_err());
        assert!(!breaker.is_open("gdrive"));
        assert!(breaker.guard("gdrive", fail).await.is_err());
        assert!(breaker.is_open("gdrive"));

        // Fail-fast without running the op.
        let mut ran = false;
        let _ = breaker
            .guard("gdrive", || async {
                ran = true;
                Ok::<(), StorWeaveError>(())
            })
            .await;
        assert!(!ran, "open breaker must not call the backend");

        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(!breaker.is_open("gdrive"));
        breaker
            .guard("gdrive", || async { Ok::<(), StorWeaveError>(()) })
            .await
            .unwrap();
    }

    #[test]
    fn non_transient_failures_do_not_open_breaker() {
        let breaker = CircuitBreaker::new(1, Duration::from_secs(60));
        breaker.record_failure("gdrive", &StorWeaveError::NotFound("x".into()));
        assert!(!breaker.is_open("gdrive"));
    }
}
