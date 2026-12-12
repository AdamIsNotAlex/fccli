//! Integration-test controls for queue reservations and emergency delivery.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::sync::{Notify, mpsc};

use super::{EventEmitter, EventEnvelope};
use crate::{
    error::ProviderError,
    model::{Candle, GapGeneration, MarketEvent},
    provider::runtime::live::KeyedCandleBuffer,
};

pub(super) struct ControlReservationHook {
    enabled: AtomicBool,
    arrivals: AtomicUsize,
    arrival_notify: Notify,
    released: AtomicBool,
    release_notify: Notify,
}

impl ControlReservationHook {
    pub(super) fn new() -> Self {
        Self {
            enabled: AtomicBool::new(false),
            arrivals: AtomicUsize::new(0),
            arrival_notify: Notify::new(),
            released: AtomicBool::new(false),
            release_notify: Notify::new(),
        }
    }

    pub(super) async fn hold_after_absent_fast_path(&self) {
        if !self.enabled.load(Ordering::Acquire) {
            return;
        }
        self.arrivals.fetch_add(1, Ordering::AcqRel);
        self.arrival_notify.notify_waiters();
        while !self.released.load(Ordering::Acquire) {
            let notified = self.release_notify.notified();
            if self.released.load(Ordering::Acquire) {
                return;
            }
            notified.await;
        }
    }

    async fn wait_for_arrivals(&self, expected: usize) {
        while self.arrivals.load(Ordering::Acquire) < expected {
            let notified = self.arrival_notify.notified();
            if self.arrivals.load(Ordering::Acquire) >= expected {
                return;
            }
            notified.await;
        }
    }

    fn enable(&self) {
        self.arrivals.store(0, Ordering::Release);
        self.released.store(false, Ordering::Release);
        self.enabled.store(true, Ordering::Release);
    }

    fn release(&self) {
        self.enabled.store(false, Ordering::Release);
        self.released.store(true, Ordering::Release);
        self.release_notify.notify_waiters();
    }
}

pub struct EventEmitterTestFacade {
    emitter: EventEmitter,
    receiver: mpsc::Receiver<EventEnvelope>,
    keyed: KeyedCandleBuffer,
    generation: GapGeneration,
}

#[derive(Clone)]
pub struct EventEmitterTestSender(EventEmitter);

impl EventEmitterTestSender {
    pub async fn send(&self, event: MarketEvent) -> Result<(), ProviderError> {
        self.0.send_regular(event).await
    }

    pub async fn shutdown(&self) {
        self.0.shutdown().await;
    }

    pub async fn wait_emergency_suppressed(&self, slot: u8) {
        self.0.emergency_barrier.wait_suppressed(slot).await;
    }

    pub async fn wait_control_saturation_attempts(&self, expected: usize) {
        while self.0.control_saturation_attempts.load(Ordering::Acquire) < expected {
            let notified = self.0.control_saturation_notify.notified();
            if self.0.control_saturation_attempts.load(Ordering::Acquire) >= expected {
                return;
            }
            notified.await;
        }
    }

    pub fn enable_control_reservation_hook(&self) {
        self.0.control_reservation_hook.enable();
    }

    pub async fn wait_control_reservation_arrivals(&self, expected: usize) {
        self.0
            .control_reservation_hook
            .wait_for_arrivals(expected)
            .await;
    }

    pub fn release_control_reservation_hook(&self) {
        self.0.control_reservation_hook.release();
    }

    pub fn available_regular_permits(&self) -> usize {
        self.0.regular_permits.available_permits()
    }

    pub fn available_control_permits(&self) -> usize {
        self.0.control_permits.available_permits()
    }
}

impl EventEmitterTestFacade {
    pub fn new(keyed_capacity: usize) -> Self {
        Self::with_control_capacity(keyed_capacity, 1)
    }

    pub fn with_control_capacity(keyed_capacity: usize, control_capacity: usize) -> Self {
        let (emitter, receiver) = EventEmitter::queue(keyed_capacity, control_capacity)
            .expect("test emitter capacity overflow");
        Self {
            emitter,
            receiver,
            keyed: KeyedCandleBuffer::bounded(keyed_capacity),
            generation: GapGeneration(1),
        }
    }

    pub fn queue_candle(&mut self, candle: Candle) -> Result<bool, ProviderError> {
        self.keyed.push(candle)
    }

    pub async fn flush_one(&mut self) -> Result<bool, ProviderError> {
        let Some(candle) = self.keyed.pop_first() else {
            return Ok(false);
        };
        self.emitter
            .send_regular(MarketEvent::Candle {
                generation: self.generation,
                candle,
            })
            .await?;
        Ok(true)
    }

    pub async fn send(&self, event: MarketEvent) -> Result<(), ProviderError> {
        self.emitter.send_regular(event).await
    }

    pub fn queue_emergency_pair(
        &self,
        first: MarketEvent,
        second: MarketEvent,
    ) -> Result<(), ProviderError> {
        self.emitter.queue_emergency_pair(first, second).map(|_| ())
    }

    pub async fn shutdown(&self) {
        self.emitter.shutdown().await;
    }

    pub async fn recv(&mut self) -> Option<Result<MarketEvent, ProviderError>> {
        loop {
            let envelope = self.receiver.recv().await?;
            if !envelope.is_suppressed() {
                return Some(Ok(envelope.deliver()));
            }
        }
    }

    pub fn try_recv(&mut self) -> Option<Result<MarketEvent, ProviderError>> {
        loop {
            let envelope = self.receiver.try_recv().ok()?;
            if !envelope.is_suppressed() {
                return Some(Ok(envelope.deliver()));
            }
        }
    }

    pub fn close_receiver(&mut self) {
        let (_sender, receiver) = mpsc::channel(1);
        let previous = std::mem::replace(&mut self.receiver, receiver);
        drop(previous);
    }

    pub fn clone_emitter(&self) -> EventEmitterTestSender {
        EventEmitterTestSender(self.emitter.clone())
    }
}
