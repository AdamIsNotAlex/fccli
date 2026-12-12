//! One socket moves from first candle to gap replay to connected delivery.
//! The ordering in each biased select is part of the live feed contract.

mod page;

use std::ops::ControlFlow::{self, Break, Continue};

use super::{
    ConnectionRotation, GenerationOutcome, KeyedCandleBuffer, LiveAdapter, LiveEngine, LiveSocket,
    LiveSocketEvent, control_channel_closed, is_terminal_live_error, process_block_error,
    reconciliation::Reconciliation, send_market, socket_input,
};
use crate::{
    clock::{Clock, checked_deadline},
    error::{ErrorContext, ErrorOperation, ProviderError, TimeoutKind},
    model::{Candle, ConnectionStatus, GapGeneration, MarketEvent, MonoInstant, RateGateState},
    provider::{
        LiveRequest, RateGateClosed, RateGateSnapshot, ReconcileExpectation,
        ReconcileExpectationError, runtime::emitter::EventEmitter,
    },
};

// Breaking a step ends just this generation. Provider errors bubble up to
// the supervisor, which distinguishes terminal failures from retryable ones.
type Step<T> = Result<ControlFlow<GenerationOutcome, T>, ProviderError>;

#[derive(Clone, Copy)]
pub(super) enum ActiveRotation {
    Never,
    At {
        deadline: MonoInstant,
        detail: &'static str,
    },
}

impl ActiveRotation {
    pub(super) fn new(policy: ConnectionRotation, now: MonoInstant) -> Result<Self, ProviderError> {
        match policy {
            ConnectionRotation::Never => Ok(Self::Never),
            ConnectionRotation::After { max_age, detail } => Ok(Self::At {
                deadline: checked_deadline(now, max_age).map_err(|_| {
                    ProviderError::Invariant("live connection age deadline overflow")
                })?,
                detail,
            }),
        }
    }

    fn elapsed(self, now: MonoInstant) -> Option<&'static str> {
        match self {
            Self::At { deadline, detail } if now >= deadline => Some(detail),
            _ => None,
        }
    }

    async fn wait(self, clock: &dyn Clock) -> &'static str {
        match self {
            Self::Never => std::future::pending().await,
            Self::At { deadline, detail } => {
                clock.sleep_until(deadline).await;
                detail
            }
        }
    }
}

struct Generation<'a, A: LiveAdapter> {
    engine: &'a LiveEngine<A>,
    request: &'a mut LiveRequest,
    sender: &'a EventEmitter,
    socket: &'a mut A::Socket,
    id: GapGeneration,
    rotation: ActiveRotation,
    gate: RateGateSnapshot,
}

enum Replay {
    Revised,
    Acknowledged,
}

impl<A: LiveAdapter> LiveEngine<A> {
    pub(super) async fn run_generation(
        &self,
        request: &mut LiveRequest,
        sender: &EventEmitter,
        socket: &mut A::Socket,
        generation: GapGeneration,
        rotation: ActiveRotation,
    ) -> Result<GenerationOutcome, ProviderError> {
        send_market(
            sender,
            &request.cancellation,
            MarketEvent::Status {
                generation: Some(generation),
                status: ConnectionStatus::GapSync,
            },
        )
        .await?;
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        tokio::select! {
            biased;
            () = request.cancellation.cancelled() => return Ok(GenerationOutcome::Cancelled),
            result = socket.after_gap_sync_test_probe() => result?,
        }

        let mut connection = Generation {
            engine: self,
            request,
            sender,
            socket,
            id: generation,
            rotation,
            gate: self.gate_snapshot.clone(),
        };
        let first = match connection.first_candle().await? {
            Continue(candle) => candle,
            Break(outcome) => return Ok(outcome),
        };
        let confirmed = connection
            .request
            .accepted_watermark_rx
            .current()
            .map_err(|_| connection.control_closed())?
            .max(connection.request.startup_watermark);
        let mut state = Reconciliation::new(
            generation,
            connection.request.timeframe,
            confirmed,
            first,
            self.reconciliation,
        )?;
        loop {
            if let Break(outcome) = connection.fill_gap(&mut state).await? {
                return Ok(outcome);
            }
            match connection.replay(&mut state).await? {
                Continue(Replay::Revised) => continue,
                Continue(Replay::Acknowledged) => return connection.connected().await,
                Break(outcome) => return Ok(outcome),
            }
        }
    }
}

impl<A: LiveAdapter> Generation<'_, A> {
    fn control_closed(&self) -> ProviderError {
        control_channel_closed(&self.request.instrument, self.request.timeframe)
    }

    fn websocket_context(&self) -> ErrorContext {
        ErrorContext::operation(ErrorOperation::WebSocket)
            .with_market(&self.request.instrument, self.request.timeframe)
    }

    fn protocol_error(&self, detail: &'static str) -> ProviderError {
        ProviderError::Protocol {
            context: self.websocket_context(),
            detail,
        }
    }

    fn check_gate(
        &self,
        state: Result<RateGateState, RateGateClosed>,
    ) -> Result<(), ProviderError> {
        match state {
            Ok(RateGateState::ProcessBlocked(_)) => {
                Err(process_block_error(self.engine.process_block))
            }
            Ok(_) => Ok(()),
            Err(_) => Err(ProviderError::Invariant("rate gate closed")),
        }
    }

    fn decode(&self, frame: Result<LiveSocketEvent, ProviderError>) -> Step<Option<Candle>> {
        match socket_input(frame, &self.request.instrument, self.request.timeframe) {
            Ok(observation) => Ok(Continue(observation)),
            Err(error) if is_terminal_live_error(&error) => Err(error),
            Err(error) => Ok(Break(GenerationOutcome::Reconnect(error))),
        }
    }

    fn first_timeout(&self) -> GenerationOutcome {
        GenerationOutcome::Reconnect(ProviderError::Timeout {
            context: self.websocket_context(),
            kind: TimeoutKind::FirstKline,
        })
    }

    async fn first_candle(&mut self) -> Step<Candle> {
        let clock = self.engine.clock.as_ref();
        let deadline = checked_deadline(clock.now(), self.engine.config.first_kline_timeout)
            .map_err(|_| ProviderError::Invariant("first-kline deadline overflow"))?;
        loop {
            tokio::select! {
                biased;
                () = self.request.cancellation.cancelled() => return Ok(Break(GenerationOutcome::Cancelled)),
                changed = self.request.accepted_watermark_rx.changed() => { changed.map_err(|_| self.control_closed())?; },
                ack = self.request.reconcile_ack_rx.changed() => { ack.map_err(|_| self.control_closed())?; },
                changed = self.gate.changed() => self.check_gate(changed)?,
                frame = self.socket.read() => match self.decode(Ok(frame?))? {
                    Continue(Some(candle)) => return Ok(Continue(candle)),
                    Continue(None) => {
                        // An always-readable stream of ignored frames must
                        // not keep the handshake alive past its deadline.
                        let now = clock.now();
                        if now >= deadline {
                            return Ok(Break(self.first_timeout()));
                        }
                        if let Some(detail) = self.rotation.elapsed(now) {
                            return Ok(Break(GenerationOutcome::Reconnect(self.protocol_error(detail))));
                        }
                    }
                    Break(outcome) => return Ok(Break(outcome)),
                },
                detail = self.rotation.wait(clock) => return Ok(Break(GenerationOutcome::Reconnect(self.protocol_error(detail)))),
                () = clock.sleep_until(deadline) => return Ok(Break(self.first_timeout())),
            }
        }
    }

    async fn replay(&mut self, state: &mut Reconciliation) -> Step<Replay> {
        let expected = state.expectation();
        self.request
            .reconcile_ack_rx
            .register_expectation(expected)
            .map_err(|error| match error {
                ReconcileExpectationError::Closed => self.control_closed(),
                ReconcileExpectationError::Regression | ReconcileExpectationError::Conflict => {
                    ProviderError::Invariant("reconciliation expectation invariant violated")
                }
            })?;
        send_market(self.sender, &self.request.cancellation, state.batch()).await?;
        let clock = self.engine.clock.as_ref();
        let deadline = checked_deadline(clock.now(), self.engine.config.reconcile_ack_timeout)
            .map_err(|_| ProviderError::Invariant("ack deadline overflow"))?;
        let mut deferred_reconnect = None;
        loop {
            tokio::select! {
                biased;
                () = self.request.cancellation.cancelled() => return Ok(Break(GenerationOutcome::Cancelled)),
                changed = self.request.accepted_watermark_rx.changed() => { changed.map_err(|_| self.control_closed())?; },
                detail = self.rotation.wait(clock) => return Ok(Break(GenerationOutcome::Reconnect(self.protocol_error(detail)))),
                changed = self.gate.changed() => self.check_gate(changed)?,
                frame = self.socket.read(), if deferred_reconnect.is_none() => {
                    let event = frame?;
                    if let LiveSocketEvent::DecodedError(error) = event {
                        if is_terminal_live_error(&error) { return Err(error); }
                        // Preserve the outstanding batch until its ack or timeout.
                        deferred_reconnect = Some(error);
                        continue;
                    }
                    match self.decode(Ok(event))? {
                        Continue(Some(candle)) => {
                            state.buffer(candle)?;
                            return Ok(Continue(Replay::Revised));
                        }
                        Continue(None) => {
                            if self.acknowledged(expected)? { break; }
                            if clock.now() >= deadline {
                                return Ok(Break(ack_timeout(expected)));
                            }
                        }
                        Break(outcome) => return Ok(Break(outcome)),
                    }
                }
                ack = self.request.reconcile_ack_rx.changed() => {
                    let ack = ack.map_err(|_| self.control_closed())?;
                    if expected.validate_ack(ack).is_ok() { break; }
                }
                () = clock.sleep_until(deadline) => {
                    // A matching ack already published at the deadline wins.
                    if self.acknowledged(expected).unwrap_or(false) { break; }
                    return Ok(Break(ack_timeout(expected)));
                }
            }
        }
        Ok(match deferred_reconnect {
            Some(error) => Break(GenerationOutcome::Reconnect(error)),
            None => Continue(Replay::Acknowledged),
        })
    }

    fn acknowledged(&self, expected: ReconcileExpectation) -> Result<bool, ProviderError> {
        let ack = self
            .request
            .reconcile_ack_rx
            .current()
            .map_err(|_| self.control_closed())?;
        Ok(ack.is_some_and(|ack| expected.validate_ack(ack).is_ok()))
    }

    async fn connected(&mut self) -> Result<GenerationOutcome, ProviderError> {
        let mut connected_queued = false;
        let mut pending = KeyedCandleBuffer::bounded(self.engine.config.keyed_candle_capacity);
        let mut gate = self.engine.gate_snapshot.clone();
        let clock = self.engine.clock.as_ref();
        let connected = MarketEvent::Status {
            generation: Some(self.id),
            status: ConnectionStatus::Connected,
        };
        loop {
            if matches!(gate.current(), Ok(RateGateState::ProcessBlocked(_))) {
                return Err(process_block_error(self.engine.process_block));
            }
            let reconnect = |error| {
                if connected_queued {
                    GenerationOutcome::AcknowledgedReconnect(error)
                } else {
                    GenerationOutcome::Reconnect(error)
                }
            };
            tokio::select! {
                biased;
                () = self.request.cancellation.cancelled() => return Ok(GenerationOutcome::Cancelled),
                changed = gate.changed() => self.check_gate(changed)?,
                changed = self.request.accepted_watermark_rx.changed() => { changed.map_err(|_| self.control_closed())?; },
                ack = self.request.reconcile_ack_rx.changed() => { ack.map_err(|_| self.control_closed())?; },
                result = send_market(self.sender, &self.request.cancellation, connected.clone()), if !connected_queued => {
                    result?;
                    connected_queued = true;
                },
                permit = self.sender.reserve_regular(), if connected_queued && !pending.is_empty() => {
                    let permit = permit?;
                    let candle = pending.pop_first().expect("pending is nonempty");
                    self.sender.send_reserved(permit, MarketEvent::Candle { generation: self.id, candle })?;
                },
                frame = self.socket.read() => {
                    if let Some(detail) = self.rotation.elapsed(clock.now()) {
                        return Ok(reconnect(self.protocol_error(detail)));
                    }
                    match socket_input(frame, &self.request.instrument, self.request.timeframe) {
                        Ok(Some(candle)) => {
                            if let Err(error) = pending.push(candle) {
                                #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
                                if let Some(hook) = &self.engine.config.saturation_test_hook {
                                    hook.notify_one();
                                }
                                return Ok(reconnect(error));
                            }
                        }
                        Ok(None) => {}
                        Err(error) if is_terminal_live_error(&error) => return Err(error),
                        Err(error) => return Ok(reconnect(error)),
                    }
                }
                detail = self.rotation.wait(clock) => return Ok(reconnect(self.protocol_error(detail))),
            }
        }
    }
}

fn ack_timeout(expected: ReconcileExpectation) -> GenerationOutcome {
    GenerationOutcome::Reconnect(ProviderError::ReconcileAckTimeout {
        generation: expected.generation,
        revision: expected.revision,
        target_open_time: expected.target_open_time,
    })
}
