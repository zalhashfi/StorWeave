//! Sync → async bridge for the FUSE read callback.
//!
//! The FUSE filesystem runs on `fuser`'s thread and calls the read closure
//! synchronously. Backends are async. Rather than calling `block_on` from
//! inside the runtime (which panics with "cannot start a runtime from within
//! a runtime"), one worker task owns the async work: the FUSE thread sends a
//! request over a channel and blocks on a `std` reply channel. The worker
//! awaits the backend call and takes the scheduler slot in the interactive
//! lane, so a saturated lane queues instead of failing with `EAGAIN`.

use std::sync::mpsc;
use std::sync::Arc;

use storweave_core::error::StorWeaveError;
use storweave_core::scheduler::{Lane, Scheduler};

/// One fetch request: `[start, start+len)` of `file_id`.
#[derive(Debug)]
pub struct FetchRequest {
    pub file_id: String,
    pub start: u64,
    pub len: u64,
}

type Reply = mpsc::SyncSender<Result<Vec<u8>, StorWeaveError>>;

/// Handle used by the sync read callback.
#[derive(Clone)]
pub struct BlockBridge {
    tx: mpsc::Sender<(FetchRequest, Reply)>,
}

impl BlockBridge {
    /// Start the worker task. `fetch` does the actual async backend call.
    /// Must be called from inside a Tokio runtime.
    pub fn spawn<F, Fut>(scheduler: Scheduler, fetch: F) -> Self
    where
        F: Fn(FetchRequest) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Vec<u8>, StorWeaveError>> + Send + 'static,
    {
        let (tx, rx) = mpsc::channel::<(FetchRequest, Reply)>();
        let fetch = Arc::new(fetch);
        tokio::spawn(async move {
            while let Ok((req, reply)) = rx.recv() {
                let permit = scheduler.acquire(Lane::Interactive).await;
                let result = match permit {
                    Ok(_permit) => fetch(req).await,
                    Err(_) => Err(StorWeaveError::Transient(
                        "scheduler shut down".into(),
                    )),
                };
                let _ = reply.send(result);
            }
        });
        Self { tx }
    }

    /// Blocking fetch for the sync FUSE callback. Panics only if the worker
    /// task is gone (a programming error, not a runtime condition).
    pub fn fetch(&self, file_id: &str, start: u64, len: u64) -> Result<Vec<u8>, StorWeaveError> {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        let req = FetchRequest {
            file_id: file_id.to_string(),
            start,
            len,
        };
        self.tx
            .send((req, reply_tx))
            .map_err(|_| StorWeaveError::Transient("bridge worker stopped".into()))?;
        reply_rx
            .recv()
            .map_err(|_| StorWeaveError::Transient("bridge reply dropped".into()))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn bridge_round_trips_and_takes_interactive_lane() {
        let scheduler = Scheduler::new(1, 1);
        let bridge = BlockBridge::spawn(scheduler.clone(), |req| async move {
            Ok(vec![req.len as u8; req.len as usize])
        });
        // Call from a blocking thread, like fuser does.
        let got = tokio::task::spawn_blocking(move || bridge.fetch("f", 0, 3))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got, vec![3u8; 3]);
    }

    #[tokio::test]
    async fn bridge_queues_when_lane_is_saturated_instead_of_failing() {
        let scheduler = Scheduler::new(1, 1);
        let held = scheduler.acquire(Lane::Interactive).await.unwrap();
        let bridge = BlockBridge::spawn(scheduler.clone(), |req| async move {
            Ok(vec![0u8; req.len as usize])
        });
        let waiter = tokio::task::spawn_blocking(move || bridge.fetch("f", 0, 2));
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!waiter.is_finished(), "waits for the interactive slot");
        drop(held);
        let got = waiter.await.unwrap().unwrap();
        assert_eq!(got.len(), 2);
    }

    #[tokio::test]
    async fn bridge_propagates_backend_error() {
        let bridge = BlockBridge::spawn(Scheduler::new(1, 1), |_req| async {
            Err(StorWeaveError::NotFound("nope".into()))
        });
        let err = tokio::task::spawn_blocking(move || bridge.fetch("f", 0, 1))
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(err, StorWeaveError::NotFound(_)));
    }
}
