//! Bounded market-event delivery. Permits remain in each envelope until
//! dequeue or suppression, including during cancellation and invalidation.

mod reservation;
#[cfg(feature = "test-transport")]
mod testing;

use futures_util::stream;
#[cfg(feature = "test-transport")]
use std::sync::atomic::AtomicUsize;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
#[cfg(feature = "test-transport")]
use tokio::sync::Notify;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};

use crate::{
    error::{ErrorContext, ErrorOperation, ProviderError},
    model::{ConnectionStatus, GapGeneration, MarketEvent},
    provider::{CancellationToken, MarketEventStream},
};
pub(crate) use reservation::EmergencyBarrier;
use reservation::{PendingControlReservation, Reservation, StatusKey};
#[cfg(feature = "test-transport")]
use testing::ControlReservationHook;
#[cfg(feature = "test-transport")]
pub use testing::EventEmitterTestFacade;

pub const EMERGENCY_CONTROL_CAPACITY: usize = 2;

struct EventEnvelope {
    event: MarketEvent,
    connected_delivered: Arc<AtomicU64>,
    reservation: Reservation,
}

impl EventEnvelope {
    fn is_suppressed(&self) -> bool {
        self.reservation.is_suppressed()
    }

    fn invalidated(&self, invalidated_through: &AtomicU64) -> bool {
        matches!(self.reservation, Reservation::Regular { .. })
            && event_purges_with_generation(&self.event)
            && self.event.generation().is_some_and(|generation| {
                generation.0 <= invalidated_through.load(Ordering::Acquire)
            })
    }

    fn deliver(self) -> MarketEvent {
        if let MarketEvent::Status {
            generation: Some(generation),
            status: ConnectionStatus::Connected,
        } = &self.event
        {
            self.connected_delivered
                .fetch_max(generation.0, Ordering::AcqRel);
        }
        self.event
    }

    fn is_stopped(&self) -> bool {
        matches!(
            self.event,
            MarketEvent::Status {
                generation: None,
                status: ConnectionStatus::Stopped,
            }
        )
    }
}

#[derive(Clone)]
pub(crate) struct EventEmitter {
    sender: mpsc::Sender<EventEnvelope>,
    regular_permits: Arc<Semaphore>,
    control_permits: Arc<Semaphore>,
    invalidated_through: Arc<AtomicU64>,
    connected_delivered: Arc<AtomicU64>,
    pending_controls: Arc<Mutex<Vec<StatusKey>>>,
    emergency_barrier: Arc<EmergencyBarrier>,
    #[cfg(feature = "test-transport")]
    control_saturation_attempts: Arc<AtomicUsize>,
    #[cfg(feature = "test-transport")]
    control_saturation_notify: Arc<Notify>,
    #[cfg(feature = "test-transport")]
    control_reservation_hook: Arc<ControlReservationHook>,
    shutdown: Arc<AtomicBool>,
}

impl EventEmitter {
    pub(super) fn channel(
        regular_capacity: usize,
        control_capacity: usize,
        cancellation: CancellationToken,
    ) -> Result<(Self, MarketEventStream), ProviderError> {
        let (sender, receiver) = Self::queue(regular_capacity, control_capacity)?;
        // The stream must never own a sender. Otherwise the receiver cannot
        // close when the supervisor exits.
        let invalidated_through = Arc::clone(&sender.invalidated_through);
        let events = stream::unfold(receiver, move |mut receiver| {
            let invalidated_through = Arc::clone(&invalidated_through);
            let cancellation = cancellation.clone();
            async move {
                loop {
                    let cancelled = cancellation.is_cancelled();
                    let envelope = if cancelled {
                        receiver.recv().await?
                    } else {
                        tokio::select! {
                            biased;
                            () = cancellation.cancelled() => continue,
                            envelope = receiver.recv() => envelope?,
                        }
                    };
                    if cancellation.is_cancelled() && !envelope.is_stopped() {
                        drop(envelope);
                        continue;
                    }
                    if envelope.invalidated(&invalidated_through) || envelope.is_suppressed() {
                        drop(envelope);
                        continue;
                    }
                    return Some((Ok(envelope.deliver()), receiver));
                }
            }
        });
        Ok((sender, Box::pin(events)))
    }

    fn queue(
        regular_capacity: usize,
        control_capacity: usize,
    ) -> Result<(Self, mpsc::Receiver<EventEnvelope>), ProviderError> {
        let physical_capacity = regular_capacity
            .checked_add(EMERGENCY_CONTROL_CAPACITY)
            .ok_or(ProviderError::Invariant("market event capacity overflow"))?;
        let (sender, receiver) = mpsc::channel(physical_capacity);
        let emitter = Self {
            sender,
            regular_permits: Arc::new(Semaphore::new(regular_capacity)),
            control_permits: Arc::new(Semaphore::new(control_capacity)),
            invalidated_through: Arc::new(AtomicU64::new(0)),
            connected_delivered: Arc::new(AtomicU64::new(0)),
            pending_controls: Arc::new(Mutex::new(Vec::new())),
            emergency_barrier: Arc::new(EmergencyBarrier::new()),
            shutdown: Arc::new(AtomicBool::new(false)),
            #[cfg(feature = "test-transport")]
            control_saturation_attempts: Arc::new(AtomicUsize::new(0)),
            #[cfg(feature = "test-transport")]
            control_saturation_notify: Arc::new(Notify::new()),
            #[cfg(feature = "test-transport")]
            control_reservation_hook: Arc::new(ControlReservationHook::new()),
        };
        Ok((emitter, receiver))
    }

    pub(crate) async fn reserve_regular(&self) -> Result<OwnedSemaphorePermit, ProviderError> {
        if self.shutdown.load(Ordering::Acquire) {
            return Err(live_channel_closed());
        }
        Arc::clone(&self.regular_permits)
            .acquire_owned()
            .await
            .map_err(|_| live_channel_closed())
    }

    pub(crate) fn send_reserved(
        &self,
        permit: OwnedSemaphorePermit,
        event: MarketEvent,
    ) -> Result<(), ProviderError> {
        if self.shutdown.load(Ordering::Acquire) {
            return Err(live_channel_closed());
        }
        self.enqueue(
            event,
            Reservation::Regular {
                _regular: permit,
                _control: None,
                _status: None,
            },
        )
    }

    fn enqueue(&self, event: MarketEvent, reservation: Reservation) -> Result<(), ProviderError> {
        let exhausted = match reservation {
            Reservation::Regular { .. } => "reserved market event channel capacity exhausted",
            Reservation::Emergency { .. } => "emergency market event reservation exhausted",
        };
        self.sender
            .try_send(EventEnvelope {
                event,
                reservation,
                connected_delivered: Arc::clone(&self.connected_delivered),
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Closed(_) => live_channel_closed(),
                mpsc::error::TrySendError::Full(_) => ProviderError::Invariant(exhausted),
            })
    }

    fn send_emergency(&self, slot: u8, event: MarketEvent) -> Result<(), ProviderError> {
        self.enqueue(
            event,
            Reservation::Emergency {
                slot,
                barrier: Arc::clone(&self.emergency_barrier),
            },
        )
    }

    pub(crate) async fn wait_closed(&self) {
        self.sender.closed().await;
    }

    pub(crate) async fn send_regular(&self, event: MarketEvent) -> Result<(), ProviderError> {
        let control_key = status_key(&event);
        if control_key.is_some_and(|key| {
            self.pending_controls
                .lock()
                .expect("control mutex poisoned")
                .contains(&key)
        }) {
            return Ok(());
        }
        #[cfg(feature = "test-transport")]
        if control_key.is_some() {
            self.control_reservation_hook
                .hold_after_absent_fast_path()
                .await;
        }
        let control_permit = if is_control_event(&event) {
            #[cfg(feature = "test-transport")]
            if self.control_permits.available_permits() == 0 {
                self.control_saturation_attempts
                    .fetch_add(1, Ordering::AcqRel);
                self.control_saturation_notify.notify_waiters();
            }
            Some(
                Arc::clone(&self.control_permits)
                    .acquire_owned()
                    .await
                    .map_err(|_| live_channel_closed())?,
            )
        } else {
            None
        };
        let permit = self.reserve_regular().await?;
        if self.shutdown.load(Ordering::Acquire) {
            return Err(live_channel_closed());
        }
        let control_reservation = if let Some(key) = control_key {
            let Some(reservation) =
                PendingControlReservation::try_reserve(key, &self.pending_controls)
            else {
                return Ok(());
            };
            Some(reservation)
        } else {
            None
        };
        self.enqueue(
            event,
            Reservation::Regular {
                _status: control_reservation,
                _regular: permit,
                _control: control_permit,
            },
        )
    }

    pub(crate) fn connected_delivered(&self, generation: GapGeneration) -> bool {
        self.connected_delivered.load(Ordering::Acquire) >= generation.0
    }

    pub(crate) fn invalidate_generation(&self, generation: GapGeneration) {
        self.invalidated_through
            .fetch_max(generation.0, Ordering::AcqRel);
    }

    pub(crate) fn queue_emergency_pair(
        &self,
        first: MarketEvent,
        second: MarketEvent,
    ) -> Result<Arc<EmergencyBarrier>, ProviderError> {
        self.emergency_barrier.begin_pair()?;
        for (slot, event) in [first, second].into_iter().enumerate() {
            self.send_emergency(slot as u8, event)?;
        }
        Ok(Arc::clone(&self.emergency_barrier))
    }

    pub(crate) async fn queue_terminal_pair(
        &self,
        first: MarketEvent,
        second: MarketEvent,
    ) -> Result<(), ProviderError> {
        self.emergency_barrier.suppress_pending();
        self.emergency_barrier.wait_dequeued().await;
        let _ = self.queue_emergency_pair(first, second)?;
        Ok(())
    }

    pub(crate) async fn shutdown(&self) {
        if self.shutdown.swap(true, Ordering::AcqRel) {
            return;
        }
        self.invalidated_through.store(u64::MAX, Ordering::Release);
        self.emergency_barrier.suppress_pending();
        // Cancellation makes the stream discard every non-Stopped envelope. Wait until any
        // reserved saturation pair has actually left the bounded channel before reusing its
        // reservation for the sole terminal event. Receiver drop also drops the queued
        // envelopes and releases this barrier, so shutdown cannot deadlock on a closed stream.
        self.emergency_barrier.wait_dequeued().await;
        self.emergency_barrier.begin_shutdown();
        let _ = self.send_emergency(
            0,
            MarketEvent::Status {
                generation: None,
                status: ConnectionStatus::Stopped,
            },
        );
    }
}

fn is_control_event(event: &MarketEvent) -> bool {
    !matches!(
        event,
        MarketEvent::Candle { .. } | MarketEvent::ReconcileBatch { .. }
    )
}

fn event_purges_with_generation(event: &MarketEvent) -> bool {
    matches!(
        event,
        MarketEvent::Candle { .. }
            | MarketEvent::ReconcileBatch { .. }
            | MarketEvent::Status {
                generation: Some(_),
                status: ConnectionStatus::Connecting
                    | ConnectionStatus::GapSync
                    | ConnectionStatus::Connected,
            }
    )
}

fn status_key(event: &MarketEvent) -> Option<StatusKey> {
    match event {
        MarketEvent::Status { generation, status } => Some((*generation, *status)),
        _ => None,
    }
}

pub(crate) fn live_channel_closed() -> ProviderError {
    ProviderError::ChannelClosed {
        context: ErrorContext::operation(ErrorOperation::LiveFeed),
    }
}
