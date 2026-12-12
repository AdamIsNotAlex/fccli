//! Monotone accepted watermarks and generation-scoped reconciliation acknowledgements.

use std::sync::{Arc, Mutex};
use tokio::sync::{Notify, watch};

use crate::model::{GapGeneration, ReplayRevision};

pub type AcceptedWatermark = Option<i64>;

#[derive(Clone)]
pub struct AcceptedWatermarkSender(Arc<Mutex<watch::Sender<AcceptedWatermark>>>);

#[derive(Clone)]
pub struct AcceptedWatermarkReceiver(watch::Receiver<AcceptedWatermark>);

pub fn accepted_watermark_channel(
    initial: AcceptedWatermark,
) -> (AcceptedWatermarkSender, AcceptedWatermarkReceiver) {
    let (sender, receiver) = watch::channel(initial);
    (
        AcceptedWatermarkSender(Arc::new(Mutex::new(sender))),
        AcceptedWatermarkReceiver(receiver),
    )
}

impl AcceptedWatermarkSender {
    pub fn publish(
        &self,
        value: AcceptedWatermark,
    ) -> Result<WatermarkUpdate, AcceptedWatermarkUpdateError> {
        let sender = self.0.lock().expect("watermark mutex poisoned");
        if sender.is_closed() {
            return Err(AcceptedWatermarkUpdateError::Closed);
        }
        let current = *sender.borrow();
        if value < current {
            return Err(AcceptedWatermarkUpdateError::Regression);
        }
        if value == current {
            return Ok(WatermarkUpdate::Unchanged);
        }
        sender
            .send(value)
            .map_err(|_| AcceptedWatermarkUpdateError::Closed)?;
        Ok(WatermarkUpdate::Advanced)
    }
}

impl AcceptedWatermarkReceiver {
    pub fn current(&self) -> Result<AcceptedWatermark, AcceptedWatermarkClosed> {
        self.0.has_changed().map_err(|_| AcceptedWatermarkClosed)?;
        Ok(*self.0.borrow())
    }

    pub async fn changed(&mut self) -> Result<AcceptedWatermark, AcceptedWatermarkClosed> {
        self.0
            .changed()
            .await
            .map_err(|_| AcceptedWatermarkClosed)?;
        Ok(*self.0.borrow_and_update())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WatermarkUpdate {
    Advanced,
    Unchanged,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AcceptedWatermarkUpdateError {
    Closed,
    Regression,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AcceptedWatermarkClosed;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReconcileAck {
    pub generation: GapGeneration,
    pub revision: ReplayRevision,
    pub through: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReconcileExpectation {
    pub generation: GapGeneration,
    pub revision: ReplayRevision,
    pub target_open_time: i64,
}

impl ReconcileExpectation {
    pub(crate) fn validate_ack(self, value: ReconcileAck) -> Result<(), ReconcileAckPublishError> {
        let actual_key = (value.generation, value.revision);
        let expected_key = (self.generation, self.revision);
        if actual_key < expected_key {
            return Err(ReconcileAckPublishError::Stale);
        }
        if actual_key != expected_key {
            return Err(ReconcileAckPublishError::UnexpectedKey);
        }
        if value.through < self.target_open_time {
            return Err(ReconcileAckPublishError::ThroughBeforeTarget);
        }
        Ok(())
    }
}

#[derive(Default)]
struct AckState {
    expectation: Option<ReconcileExpectation>,
    ack: Option<ReconcileAck>,
    ack_version: u64,
    sender_count: usize,
    receiver_open: bool,
}

struct AckShared {
    state: Mutex<AckState>,
    notify: Notify,
}

pub struct ReconcileAckSender(Arc<AckShared>);

pub struct ReconcileAckReceiver {
    shared: Arc<AckShared>,
    seen_ack_version: u64,
}

pub fn reconcile_ack_channel() -> (ReconcileAckSender, ReconcileAckReceiver) {
    let shared = Arc::new(AckShared {
        state: Mutex::new(AckState {
            sender_count: 1,
            receiver_open: true,
            ..AckState::default()
        }),
        notify: Notify::new(),
    });
    (
        ReconcileAckSender(Arc::clone(&shared)),
        ReconcileAckReceiver {
            shared,
            seen_ack_version: 0,
        },
    )
}

impl Clone for ReconcileAckSender {
    fn clone(&self) -> Self {
        self.0
            .state
            .lock()
            .expect("ack mutex poisoned")
            .sender_count += 1;
        Self(Arc::clone(&self.0))
    }
}

impl Drop for ReconcileAckSender {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().expect("ack mutex poisoned");
        state.sender_count -= 1;
        let closed = state.sender_count == 0;
        drop(state);
        if closed {
            self.0.notify.notify_waiters();
        }
    }
}

impl ReconcileAckSender {
    pub fn publish(
        &self,
        value: ReconcileAck,
    ) -> Result<ReconcileAckUpdate, ReconcileAckPublishError> {
        let mut state = self.0.state.lock().expect("ack mutex poisoned");
        if !state.receiver_open {
            return Err(ReconcileAckPublishError::Closed);
        }
        let expected = state
            .expectation
            .ok_or(ReconcileAckPublishError::NoExpectation)?;
        expected.validate_ack(value)?;
        if let Some(current) = state.ack {
            if current == value {
                return Ok(ReconcileAckUpdate::Unchanged);
            }
            return Err(ReconcileAckPublishError::ConflictingThrough);
        }
        state.ack = Some(value);
        state.ack_version = state.ack_version.wrapping_add(1);
        drop(state);
        self.0.notify.notify_waiters();
        Ok(ReconcileAckUpdate::Published)
    }
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    #[doc(hidden)]
    pub fn inject_unchecked_for_test(
        &self,
        value: ReconcileAck,
    ) -> Result<(), ReconcileAckPublishError> {
        let mut state = self.0.state.lock().expect("ack mutex poisoned");
        if !state.receiver_open {
            return Err(ReconcileAckPublishError::Closed);
        }
        state.ack = Some(value);
        state.ack_version = state.ack_version.wrapping_add(1);
        drop(state);
        self.0.notify.notify_waiters();
        Ok(())
    }
}

impl ReconcileAckReceiver {
    pub fn register_expectation(
        &mut self,
        expected: ReconcileExpectation,
    ) -> Result<ExpectationUpdate, ReconcileExpectationError> {
        let mut state = self.shared.state.lock().expect("ack mutex poisoned");
        if state.sender_count == 0 {
            return Err(ReconcileExpectationError::Closed);
        }
        if let Some(current) = state.expectation {
            let current_key = (current.generation, current.revision);
            let next_key = (expected.generation, expected.revision);
            if next_key < current_key {
                return Err(ReconcileExpectationError::Regression);
            }
            if next_key == current_key {
                return if current == expected {
                    Ok(ExpectationUpdate::Unchanged)
                } else {
                    Err(ReconcileExpectationError::Conflict)
                };
            }
        }
        state.expectation = Some(expected);
        state.ack = None;
        self.seen_ack_version = state.ack_version;
        Ok(ExpectationUpdate::Registered)
    }

    pub fn current_expectation(&self) -> Result<Option<ReconcileExpectation>, ReconcileAckClosed> {
        let state = self.shared.state.lock().expect("ack mutex poisoned");
        if state.sender_count == 0 {
            return Err(ReconcileAckClosed);
        }
        Ok(state.expectation)
    }

    pub fn current(&self) -> Result<Option<ReconcileAck>, ReconcileAckClosed> {
        let state = self.shared.state.lock().expect("ack mutex poisoned");
        if state.sender_count == 0 {
            return Err(ReconcileAckClosed);
        }
        Ok(state.ack)
    }

    pub async fn changed(&mut self) -> Result<ReconcileAck, ReconcileAckClosed> {
        loop {
            let notified = self.shared.notify.notified();
            {
                let state = self.shared.state.lock().expect("ack mutex poisoned");
                if state.ack_version != self.seen_ack_version {
                    let ack = state.ack.expect("ack version requires an acknowledgement");
                    self.seen_ack_version = state.ack_version;
                    return Ok(ack);
                }
                if state.sender_count == 0 {
                    return Err(ReconcileAckClosed);
                }
            }
            notified.await;
        }
    }
}

impl Drop for ReconcileAckReceiver {
    fn drop(&mut self) {
        self.shared
            .state
            .lock()
            .expect("ack mutex poisoned")
            .receiver_open = false;
        self.shared.notify.notify_waiters();
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExpectationUpdate {
    Registered,
    Unchanged,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReconcileAckUpdate {
    Published,
    Unchanged,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReconcileAckPublishError {
    Closed,
    NoExpectation,
    Stale,
    UnexpectedKey,
    ConflictingThrough,
    ThroughBeforeTarget,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReconcileAckClosed;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReconcileExpectationError {
    Closed,
    Regression,
    Conflict,
}
