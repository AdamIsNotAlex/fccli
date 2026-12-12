//! Reservations belong to queued items. Dequeue, suppression, send failure
//! and receiver drop all release the same resources through Drop.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU8, Ordering},
};
use tokio::sync::{Notify, OwnedSemaphorePermit};

use crate::{
    error::ProviderError,
    model::{ConnectionStatus, GapGeneration},
};

pub(super) enum Reservation {
    Regular {
        // Release the status key before waking senders waiting for capacity.
        _status: Option<PendingControlReservation>,
        _regular: OwnedSemaphorePermit,
        _control: Option<OwnedSemaphorePermit>,
    },
    Emergency {
        slot: u8,
        barrier: Arc<EmergencyBarrier>,
    },
}

impl Reservation {
    pub(super) fn is_suppressed(&self) -> bool {
        matches!(self, Self::Emergency{slot, barrier} if barrier.is_suppressed(*slot))
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if let Self::Emergency { slot, barrier } = self {
            barrier.dequeued(*slot);
        }
    }
}

pub(super) type StatusKey = (Option<GapGeneration>, ConnectionStatus);

pub(super) struct PendingControlReservation {
    key: StatusKey,
    pending_controls: Arc<Mutex<Vec<StatusKey>>>,
}

impl PendingControlReservation {
    pub(super) fn try_reserve(
        key: StatusKey,
        pending_controls: &Arc<Mutex<Vec<StatusKey>>>,
    ) -> Option<Self> {
        let mut pending = pending_controls.lock().expect("control mutex poisoned");
        if pending.contains(&key) {
            return None;
        }
        pending.push(key);
        Some(Self {
            key,
            pending_controls: Arc::clone(pending_controls),
        })
    }
}

impl Drop for PendingControlReservation {
    fn drop(&mut self) {
        let mut pending = self
            .pending_controls
            .lock()
            .expect("control mutex poisoned");
        if let Some(index) = pending.iter().position(|key| *key == self.key) {
            pending.swap_remove(index);
        }
    }
}

/// One bit per emergency slot. Neither a subsequent backoff pair nor the
/// final Stopped may use a slot while its prior envelope is still queued.
pub(crate) struct EmergencyBarrier {
    pending: AtomicU8,
    suppressed: AtomicU8,
    notify: Notify,
}

impl EmergencyBarrier {
    pub(super) const fn new() -> Self {
        Self {
            pending: AtomicU8::new(0),
            suppressed: AtomicU8::new(0),
            notify: Notify::const_new(),
        }
    }

    pub(super) fn begin_pair(&self) -> Result<(), ProviderError> {
        self.suppressed.store(0, Ordering::Release);
        self.pending
            .compare_exchange(0, 0b11, Ordering::AcqRel, Ordering::Acquire)
            .map(|_| ())
            .map_err(|_| ProviderError::Invariant("emergency barrier already active"))
    }

    fn dequeued(&self, slot: u8) {
        self.pending.fetch_and(!(1 << slot), Ordering::AcqRel);
        self.notify.notify_one();
    }

    pub(super) fn suppress_pending(&self) {
        self.suppressed
            .fetch_or(self.pending.load(Ordering::Acquire), Ordering::AcqRel);
        self.notify.notify_waiters();
    }

    pub(super) fn begin_shutdown(&self) {
        self.suppressed.store(0, Ordering::Release);
        self.pending.store(0b01, Ordering::Release);
    }

    fn is_suppressed(&self, slot: u8) -> bool {
        self.suppressed.load(Ordering::Acquire) & (1 << slot) != 0
    }

    #[cfg(feature = "test-transport")]
    pub(super) async fn wait_suppressed(&self, slot: u8) {
        while !self.is_suppressed(slot) {
            let notified = self.notify.notified();
            if self.is_suppressed(slot) {
                return;
            }
            notified.await;
        }
    }

    pub(crate) fn is_dequeued(&self) -> bool {
        self.pending.load(Ordering::Acquire) == 0
    }

    pub(crate) async fn wait_dequeued(&self) {
        while !self.is_dequeued() {
            let notified = self.notify.notified();
            if self.is_dequeued() {
                return;
            }
            notified.await;
        }
    }
}
