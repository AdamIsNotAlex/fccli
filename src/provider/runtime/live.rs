//! Shared live supervisor. One generation covers a connection, gap
//! reconciliation and acknowledged streaming. The supervisor owns retries
//! and invalidates queued events before another generation can begin.

mod buffer;
mod config;
mod generation;
mod reconciliation;
mod retry;
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
mod testing;

use std::{num::NonZeroU16, sync::Arc};

use crate::{
    clock::Clock,
    error::{ErrorContext, ErrorOperation, ProviderError},
    model::{
        Candle, ConnectionStatus, GapGeneration, Instrument, MarketEvent, RateGateState, Timeframe,
    },
    provider::{
        CancellationToken, LiveFeed, LiveRequest, ProviderCapabilities, RateGateSnapshot,
        runtime::emitter::EventEmitter,
    },
};

pub(super) use buffer::KeyedCandleBuffer;
pub use config::*;
use generation::ActiveRotation;
pub(crate) use reconciliation::GapCursor;
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub use reconciliation::{
    gap_target_within_generation_span_for_test, reconciliation_distinct_key_allowed_for_test,
    reconciliation_page_guard_for_test,
};
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub use testing::*;

pub(crate) fn is_terminal_live_error(error: &ProviderError) -> bool {
    matches!(
        error,
        ProviderError::Configuration(_)
            | ProviderError::WebSocketConfiguration { .. }
            | ProviderError::Invariant(_)
            | ProviderError::ClientStatus { .. }
            | ProviderError::InvalidSymbol { .. }
            | ProviderError::ChannelClosed { .. }
    )
}

pub(crate) fn process_block_error(policy: ProcessBlockPolicy) -> ProviderError {
    match policy {
        ProcessBlockPolicy::InvalidBanExpiry => ProviderError::InvalidBanExpiry,
        ProcessBlockPolicy::Forbidden(detail) => ProviderError::Invariant(detail),
    }
}

enum GenerationOutcome {
    Cancelled,
    AcknowledgedReconnect(ProviderError),
    Reconnect(ProviderError),
}

struct LiveEngine<A: LiveAdapter> {
    adapter: A,
    clock: Arc<dyn Clock>,
    config: LiveSupervisorConfig,
    gate_snapshot: RateGateSnapshot,
    process_block: ProcessBlockPolicy,
    reconciliation: ReconciliationLimits,
    rotation: ConnectionRotation,
    gap_page_limit: NonZeroU16,
    gap_cursor: GapCursor,
}

async fn send_market(
    sender: &EventEmitter,
    cancellation: &CancellationToken,
    event: MarketEvent,
) -> Result<(), ProviderError> {
    tokio::select! {
        biased;
        () = cancellation.cancelled() => Ok(()),
        result = sender.send_regular(event) => result,
    }
}

fn control_channel_closed(instrument: &Instrument, timeframe: Timeframe) -> ProviderError {
    ProviderError::ChannelClosed {
        context: ErrorContext::operation(ErrorOperation::Reconciliation)
            .with_market(instrument, timeframe),
    }
}

/// Protocol violations and peer reconnect requests use the same context at
/// every stage. The caller still decides whether to defer a recoverable error
/// while waiting for an acknowledgement.
fn socket_input(
    frame: Result<LiveSocketEvent, ProviderError>,
    instrument: &Instrument,
    timeframe: Timeframe,
) -> Result<Option<Candle>, ProviderError> {
    let detail = match frame? {
        LiveSocketEvent::Candle(candle) => return Ok(Some(candle)),
        LiveSocketEvent::Ignored => return Ok(None),
        LiveSocketEvent::DecodedError(error) => return Err(error),
        LiveSocketEvent::ReconnectRequested => "WebSocket peer requested reconnect",
        LiveSocketEvent::ProtocolViolation(detail) => detail,
    };
    Err(ProviderError::Protocol {
        context: ErrorContext::operation(ErrorOperation::WebSocket)
            .with_market(instrument, timeframe),
        detail,
    })
}

fn is_process_block_error(error: &ProviderError, policy: ProcessBlockPolicy) -> bool {
    error == &process_block_error(policy)
}

pub async fn open_live<A: LiveAdapter>(
    adapter: A,
    clock: Arc<dyn Clock>,
    capabilities: ProviderCapabilities,
    request: LiveRequest,
) -> Result<LiveFeed, ProviderError> {
    open_live_with_cursor(
        adapter,
        clock,
        capabilities,
        request,
        GapCursor::AfterMillisecond,
    )
    .await
}

pub(crate) async fn open_live_with_cursor<A: LiveAdapter>(
    adapter: A,
    clock: Arc<dyn Clock>,
    capabilities: ProviderCapabilities,
    request: LiveRequest,
    gap_cursor: GapCursor,
) -> Result<LiveFeed, ProviderError> {
    adapter.validate_request(&request.instrument, request.timeframe)?;
    let live_config = adapter.live_config();
    let config = live_config.supervisor.clone();
    let reconciliation = live_config.reconciliation;
    let rotation = adapter.connection_rotation();
    let gap_page_limit = validate_runtime_contract(
        capabilities,
        LiveConfig {
            supervisor: &config,
            reconciliation,
        },
        rotation,
    )?;
    let LiveRateGate {
        snapshot: gate_snapshot,
        process_block,
    } = adapter.rate_gate();
    let cancellation = request.cancellation.clone();
    let (sender, events) = EventEmitter::channel(
        config.market_event_capacity,
        config.control_capacity,
        cancellation.clone(),
    )?;
    let engine = LiveEngine {
        adapter,
        clock: Arc::clone(&clock),
        config,
        gate_snapshot,
        process_block,
        reconciliation,
        rotation,
        gap_page_limit,
        gap_cursor,
    };
    Ok(LiveFeed::spawn(events, cancellation, clock, async move {
        engine.supervise_live(request, sender).await
    }))
}

// Cancellation and a process-wide block during setup stop the whole feed.
// A connection error belongs to the attempted generation, even if the
// exchange never acknowledged the subscription.
enum Connection<S> {
    Cancelled,
    Blocked,
    Ready(S),
    Failed(ProviderError),
}

impl<A: LiveAdapter> LiveEngine<A> {
    async fn connect(&self, request: &mut LiveRequest) -> Connection<A::Socket> {
        let connect = self
            .adapter
            .connect_ready_socket(request.instrument.clone(), request.timeframe);
        tokio::pin!(connect);
        let mut gate = self.gate_snapshot.clone();
        let closed = || {
            Connection::Failed(control_channel_closed(
                &request.instrument,
                request.timeframe,
            ))
        };
        loop {
            tokio::select! {
                biased;
                () = request.cancellation.cancelled() => return Connection::Cancelled,
                changed = request.accepted_watermark_rx.changed() => {
                    if changed.is_err() { return closed(); }
                }
                ack = request.reconcile_ack_rx.changed() => {
                    if ack.is_err() { return closed(); }
                }
                changed = gate.changed() => match changed {
                    Err(_) => return Connection::Failed(ProviderError::Invariant("rate gate closed")),
                    Ok(RateGateState::ProcessBlocked(_)) => return Connection::Blocked,
                    Ok(RateGateState::Open | RateGateState::TimedUntil(_)) => {}
                },
                result = &mut connect => return match result {
                    Ok(socket) => Connection::Ready(socket),
                    Err(error) => Connection::Failed(error),
                },
            }
        }
    }

    async fn supervise_live(
        self,
        mut request: LiveRequest,
        sender: EventEmitter,
    ) -> Result<(), ProviderError> {
        let mut generation_number = 0_u64;
        let mut backoff = retry::Backoff::default();
        loop {
            if request.cancellation.is_cancelled() {
                sender.shutdown().await;
                return Ok(());
            }
            if matches!(
                self.gate_snapshot.current(),
                Ok(RateGateState::ProcessBlocked(_))
            ) {
                return Err(self.stop_blocked(&sender).await);
            }
            generation_number = generation_number
                .checked_add(1)
                .ok_or(ProviderError::Invariant("gap generation overflow"))?;
            let generation = GapGeneration(generation_number);
            send_market(
                &sender,
                &request.cancellation,
                MarketEvent::Status {
                    generation: Some(generation),
                    status: ConnectionStatus::Connecting,
                },
            )
            .await?;

            let outcome = match self.connect(&mut request).await {
                Connection::Cancelled => Ok(GenerationOutcome::Cancelled),
                Connection::Blocked => return Err(self.stop_blocked(&sender).await),
                Connection::Failed(error) => {
                    sender.invalidate_generation(generation);
                    Err(error)
                }
                Connection::Ready(mut socket) => {
                    let rotation = ActiveRotation::new(self.rotation, self.clock.now())?;
                    let outcome = self
                        .run_generation(&mut request, &sender, &mut socket, generation, rotation)
                        .await;
                    drop(socket);
                    if !matches!(outcome, Ok(GenerationOutcome::Cancelled)) {
                        sender.invalidate_generation(generation);
                        #[cfg(all(
                            feature = "test-transport",
                            not(feature = "production-transport")
                        ))]
                        if let Some(hook) = &self.config.generation_invalidated_test_hook {
                            hook.notify_one();
                        }
                    }
                    if matches!(&outcome, Err(error) if is_process_block_error(error, self.process_block))
                    {
                        return Err(self.stop_blocked(&sender).await);
                    }
                    outcome
                }
            };
            let failure = match outcome {
                Ok(GenerationOutcome::Cancelled) => {
                    sender.shutdown().await;
                    return Ok(());
                }
                Ok(GenerationOutcome::AcknowledgedReconnect(error)) => {
                    // A queued Connected status can be purged on invalidation.
                    // Reset pacing only if it actually reached the consumer.
                    if sender.connected_delivered(generation) {
                        backoff.reset();
                    }
                    error
                }
                Err(error) if is_terminal_live_error(&error) => {
                    return Err(report_terminal(&sender, &request.cancellation, error).await);
                }
                Ok(GenerationOutcome::Reconnect(error)) | Err(error) => error,
            };
            self.recover_and_backoff(&sender, &mut request, generation, failure, &mut backoff)
                .await?;
        }
    }
}

async fn report_terminal(
    sender: &EventEmitter,
    cancellation: &CancellationToken,
    error: ProviderError,
) -> ProviderError {
    match send_market(
        sender,
        cancellation,
        MarketEvent::TerminalError(error.clone()),
    )
    .await
    {
        Ok(()) => error,
        Err(send_error) => send_error,
    }
}
