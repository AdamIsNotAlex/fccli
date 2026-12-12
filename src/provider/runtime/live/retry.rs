//! Reconnect pacing and the emergency control-pair barrier.

use std::{sync::Arc, time::Duration};

use super::{
    LiveAdapter, LiveEngine, control_channel_closed, process_block_error, report_terminal,
    send_market,
};
use crate::{
    clock::checked_deadline,
    error::ProviderError,
    model::{ConnectionStatus, GapGeneration, MarketEvent, MonoInstant, RateGateState},
    provider::{
        CancellationToken, LiveRequest, RateGateClosed,
        runtime::emitter::{EmergencyBarrier, EventEmitter, live_channel_closed},
    },
};

#[derive(Default)]
pub(super) struct Backoff {
    step: usize,
}

impl Backoff {
    pub(super) fn reset(&mut self) {
        self.step = 0;
    }

    fn next_deadline(&mut self, now: MonoInstant) -> Result<MonoInstant, ProviderError> {
        const SECONDS: [u64; 6] = [1, 2, 4, 8, 16, 30];
        let delay = Duration::from_secs(SECONDS[self.step]);
        self.step = (self.step + 1).min(SECONDS.len() - 1);
        checked_deadline(now, delay)
            .map_err(|_| ProviderError::Invariant("backoff deadline overflow"))
    }
}

// Saturation needs the two reserved control slots. These events survive
// invalidation and must both leave the queue before another attempt.
async fn announce_backoff(
    sender: &EventEmitter,
    cancellation: &CancellationToken,
    generation: GapGeneration,
    error: ProviderError,
    gate_deadline: Option<MonoInstant>,
) -> Result<Option<Arc<EmergencyBarrier>>, ProviderError> {
    let saturated = matches!(error, ProviderError::QueueSaturated);
    let generation = (!saturated).then_some(generation);
    let recoverable = MarketEvent::RecoverableError {
        generation,
        error,
        rate_gate_deadline: gate_deadline,
    };
    let status = MarketEvent::Status {
        generation,
        status: ConnectionStatus::Backoff,
    };
    if saturated {
        return sender.queue_emergency_pair(recoverable, status).map(Some);
    }
    send_market(sender, cancellation, recoverable).await?;
    send_market(sender, cancellation, status).await?;
    Ok(None)
}

impl<A: LiveAdapter> LiveEngine<A> {
    async fn retry_gate(
        &self,
        state: Result<RateGateState, RateGateClosed>,
        sender: &EventEmitter,
        cancellation: &CancellationToken,
    ) -> Result<Option<MonoInstant>, ProviderError> {
        match state {
            Ok(RateGateState::Open) => Ok(None),
            Ok(RateGateState::TimedUntil(deadline)) => Ok(Some(deadline)),
            Ok(RateGateState::ProcessBlocked(_)) => Err(self.stop_blocked(sender).await),
            Err(_) => Err(report_terminal(
                sender,
                cancellation,
                ProviderError::Invariant("rate gate closed"),
            )
            .await),
        }
    }

    pub(super) async fn recover_and_backoff(
        &self,
        sender: &EventEmitter,
        request: &mut LiveRequest,
        generation: GapGeneration,
        error: ProviderError,
        backoff: &mut Backoff,
    ) -> Result<(), ProviderError> {
        let cancellation = &request.cancellation;
        let mut gate = self.gate_snapshot.clone();
        let gate_deadline = self
            .retry_gate(gate.current(), sender, cancellation)
            .await?;
        let earliest = backoff.next_deadline(self.clock.now())?;
        let mut deadline = gate_deadline.map_or(earliest, |value| value.max(earliest));
        let barrier =
            announce_backoff(sender, cancellation, generation, error, gate_deadline).await?;
        let mut deadline_elapsed = false;
        let closed = || control_channel_closed(&request.instrument, request.timeframe);
        loop {
            let dequeued = barrier.as_ref().is_none_or(|barrier| barrier.is_dequeued());
            if deadline_elapsed && dequeued {
                return Ok(());
            }
            tokio::select! {
                biased;
                () = cancellation.cancelled() => {
                    sender.shutdown().await;
                    return Ok(());
                }
                changed = request.accepted_watermark_rx.changed() => {
                    if changed.is_err() {
                        return Err(report_terminal(sender,cancellation,closed()).await);
                    }
                }
                ack = request.reconcile_ack_rx.changed() => {
                    if ack.is_err() {
                        return Err(report_terminal(sender,cancellation,closed()).await);
                    }
                }
                () = sender.wait_closed() => return Err(live_channel_closed()),
                changed = gate.changed() => {
                    if let Some(value) = self.retry_gate(changed,sender,cancellation).await? {
                        deadline = deadline.max(value);
                        deadline_elapsed = self.clock.now() >= deadline;
                    }
                }
                () = self.clock.sleep_until(deadline), if !deadline_elapsed => {
                    // A simultaneous gate extension always wins over the timer.
                    match self.retry_gate(gate.current(),sender,cancellation).await? {
                        Some(value) if value > deadline => deadline = value,
                        _ => deadline_elapsed = true,
                    }
                }
                () = async { if let Some(barrier) = &barrier { barrier.wait_dequeued().await } }, if !dequeued => {}
            }
        }
    }

    pub(super) async fn stop_blocked(&self, sender: &EventEmitter) -> ProviderError {
        let error = process_block_error(self.process_block);
        let _ = sender
            .queue_terminal_pair(
                MarketEvent::RecoverableError {
                    generation: None,
                    error: error.clone(),
                    rate_gate_deadline: None,
                },
                MarketEvent::Status {
                    generation: None,
                    status: ConnectionStatus::Stopped,
                },
            )
            .await;
        error
    }
}
