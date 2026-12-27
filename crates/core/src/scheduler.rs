//! Two-lane priority scheduler: interactive requests (getattr/read) always win
//! over background work (upload/prefetch), with a bounded number of slots.

use std::sync::Arc;

use tokio::sync::{Semaphore, OwnedSemaphorePermit};

/// Which lane a request belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Lane {
    /// Background: uploads, prefetch, offline sync.
    Background,
    /// Interactive: getattr, read, readdir.
    Interactive,
}

/// Fixed-slot scheduler. Interactive requests reserve their capacity up front
/// (they can never be starved by background work); background requests can only
/// use slots that are not reserved for interactive traffic.
#[derive(Clone)]
pub struct Scheduler {
    interactive: Arc<Semaphore>,
    background: Arc<Semaphore>,
}

impl Scheduler {
    /// `interactive` slots are reserved for interactive work, `background` for
    /// background work; neither lane can consume the other's slots.
    pub fn new(interactive: usize, background: usize) -> Self {
        Self {
            interactive: Arc::new(Semaphore::new(interactive)),
            background: Arc::new(Semaphore::new(background)),
        }
    }

    /// Acquire a slot in the given lane. Interactive slots are never taken by
    /// background work, so this cannot deadlock against a background burst.
    pub async fn acquire(&self, lane: Lane) -> Result<OwnedSemaphorePermit, tokio::sync::AcquireError> {
        let sem = match lane {
            Lane::Interactive => &self.interactive.clone(),
            Lane::Background => &self.background.clone(),
        };
        sem.clone().acquire_owned().await
    }

    /// Non-blocking acquire for sync callbacks (FUSE read): returns `None`
    /// when the lane is saturated instead of blocking or re-entering a
    /// runtime.
    pub fn try_acquire(&self, lane: Lane) -> Option<OwnedSemaphorePermit> {
        let sem = match lane {
            Lane::Interactive => &self.interactive,
            Lane::Background => &self.background,
        };
        sem.clone().try_acquire_owned().ok()
    }

    /// Number of currently available slots in a lane (for diagnostics/tests).
    pub fn available(&self, lane: Lane) -> usize {
        match lane {
            Lane::Interactive => self.interactive.available_permits(),
            Lane::Background => self.background.available_permits(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn interactive_is_not_blocked_by_background_burst() {
        let s = Scheduler::new(1, 1);
        // Saturate the background lane.
        let bg = s.acquire(Lane::Background).await.unwrap();
        assert_eq!(s.available(Lane::Background), 0);
        // Interactive lane still has its own slot.
        let fg = s.acquire(Lane::Interactive).await.unwrap();
        assert_eq!(s.available(Lane::Interactive), 0);
        drop(fg);
        assert_eq!(s.available(Lane::Interactive), 1);
        drop(bg);
        assert_eq!(s.available(Lane::Background), 1);
    }

    #[tokio::test]
    async fn background_waits_for_background_slot_only() {
        let s = Scheduler::new(2, 1);
        let _held = s.acquire(Lane::Background).await.unwrap();
        let s2 = s.clone();
        let waiter = tokio::spawn(async move {
            let _p = s2.acquire(Lane::Background).await.unwrap();
        });
        // The waiter cannot make progress while the only background slot is held.
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiter.is_finished());
        drop(_held);
        waiter.await.unwrap();
    }
}
