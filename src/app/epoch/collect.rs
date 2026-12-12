//! Wait for one source, then drain the immediately ready input, live and
//! rate-gate queues up to their independent per-epoch quotas.

use futures_util::{FutureExt, StreamExt};
use std::{future, sync::Arc};
use tokio::sync::mpsc;

use super::{Epoch, Source};
use crate::{
    app::{
        App,
        command::{is_force_quit, is_soft_quit},
        input::InputEvent,
        terminal_size,
    },
    error::{AppError, ProviderError, SanitizedCause, TerminalError},
    model::{MarketEvent, RateGateState},
    provider::{ProducerCompletion, ProducerCompletionClosed, RateGateClosed},
    terminal::TerminalDriver,
};

impl App {
    pub(in crate::app) async fn next_epoch(
        &mut self,
        input: &mut mpsc::UnboundedReceiver<InputEvent>,
        input_open: &mut bool,
        terminal: &dyn TerminalDriver,
    ) -> Epoch {
        let mut epoch = Epoch::default();
        if std::mem::take(&mut self.market.gate.initial_pending) {
            epoch.record_gate(Ok(self.market.gate.state));
        } else {
            self.wait_for_source(&mut epoch, input, input_open, terminal)
                .await;
        }

        while *input_open && epoch.has_capacity(Source::Input) {
            let Some(event) = input.recv().now_or_never() else {
                break;
            };
            *input_open = epoch.record_input(event, terminal);
        }
        let market = &mut self.market;
        while market.live_open && epoch.has_capacity(Source::Live) {
            let Some(event) = market.tasks.live.events.next().now_or_never() else {
                break;
            };
            market.live_open = epoch.record_live(event);
        }
        while epoch.has_capacity(Source::RateGate) {
            let Some(state) = market.gate.observer.changed().now_or_never() else {
                break;
            };
            let closed = state.is_err();
            epoch.record_gate(state);
            if closed {
                break;
            }
        }

        if !*input_open && !epoch.quit && !epoch.input.keys.iter().copied().any(is_soft_quit) {
            epoch
                .failures
                .channel
                .push(AppError::Invariant("terminal input channel closed"));
        }
        if !market.live_open && !market.producer_finished {
            epoch
                .failures
                .stream
                .push(AppError::Invariant("market event stream closed"));
        }
        epoch
    }

    async fn wait_for_source(
        &mut self,
        epoch: &mut Epoch,
        input: &mut mpsc::UnboundedReceiver<InputEvent>,
        input_open: &mut bool,
        terminal: &dyn TerminalDriver,
    ) {
        let deadline = self.active_rate_gate_deadline();
        let clock = Arc::clone(&self.clock);
        let market = &mut self.market;
        let history = &mut market.tasks.history;
        let live = &mut market.tasks.live;
        let history_active = history.has_owned_task() || history.retry_deadline().is_some();

        // Ties are intentional. In particular, observe successful producer
        // completion before interpreting an empty event stream as a failure.
        tokio::select! {
            biased;
            () = self.root_cancellation.cancelled() => {
                epoch.admit(Source::Cancellation);
            }
            result = self.switches.next() => self.finish_switch(result),
            result = live.producer_completion.changed(), if !market.producer_finished => {
                market.producer_finished = epoch.record_completion(result);
            }
            event = input.recv(), if *input_open => {
                *input_open = epoch.record_input(event, terminal);
            }
            event = live.events.next(), if market.live_open => {
                market.live_open = epoch.record_live(event);
            }
            state = market.gate.observer.changed() => epoch.record_gate(state),
            () = async {
                match deadline {
                    Some(deadline) => clock.sleep_until(deadline).await,
                    None => future::pending().await,
                }
            } => { epoch.admit(Source::Timer); }
            progress = history.drive(), if history_active => epoch.record_history(progress),
        }
    }
}

impl Epoch {
    fn record_input(&mut self, input: Option<InputEvent>, terminal: &dyn TerminalDriver) -> bool {
        self.admit(Source::Input);
        match input {
            // q and Esc depend on the command editor and are resolved later.
            Some(InputEvent::Key(key)) if is_force_quit(key) => self.quit = true,
            Some(InputEvent::Key(key)) => self.input.keys.push(key),
            Some(InputEvent::Mouse(mouse)) => self.input.pointers.push(mouse),
            Some(InputEvent::ResizeRequested) => match terminal_size(terminal) {
                Ok(size) => self.input.resizes.push(size),
                Err(error) => self.failures.terminal.push(error),
            },
            Some(InputEvent::InputFailure) => self
                .failures
                .terminal
                .push(TerminalError::Input(SanitizedCause::Io).into()),
            None => return false,
        }
        true
    }

    fn record_completion(
        &mut self,
        completion: Result<ProducerCompletion, ProducerCompletionClosed>,
    ) -> bool {
        self.admit(Source::ProducerCompletion);
        match completion {
            Ok(ProducerCompletion::Running) => false,
            Ok(ProducerCompletion::Finished(Ok(()))) => true,
            Ok(ProducerCompletion::Finished(Err(error))) => {
                self.failures.producer.push(error.into());
                true
            }
            Err(_) => {
                self.failures
                    .producer
                    .push(AppError::Invariant("producer completion channel closed"));
                true
            }
        }
    }

    fn record_live(&mut self, event: Option<Result<MarketEvent, ProviderError>>) -> bool {
        self.admit(Source::Live);
        match event {
            Some(Ok(event)) => self.live.push(event),
            Some(Err(error)) => self.failures.stream.push(error.into()),
            None => return false,
        }
        true
    }

    fn record_gate(&mut self, state: Result<RateGateState, RateGateClosed>) {
        self.admit(Source::RateGate);
        match state {
            Ok(state) => self.rate_gate_states.push(state),
            Err(_) => self
                .failures
                .channel
                .push(AppError::Invariant("provider rate gate closed")),
        }
    }
}
