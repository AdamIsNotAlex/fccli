//! One page can be deferred by the rate gate, loading, or retained for
//! the next usable layout. A retained page blocks another request but owns
//! no task and therefore consumes no shutdown deadline.

use tokio::task::{JoinError, JoinHandle};

use super::{Disabled, HistoryBoundary, HistoryCoordinator, HistoryJoinError, HistoryProgress};
use crate::{
    clock::Clock,
    error::ProviderError,
    model::{Candle, MonoInstant, RateGateState},
    provider::RateGateClosed,
};

type PageResult = Result<Vec<Candle>, ProviderError>;

pub(super) enum Page {
    Idle,
    Deferred(MonoInstant),
    Loading(JoinHandle<PageResult>),
    Ready(Vec<Candle>),
}

impl Page {
    pub(super) fn take_ready(&mut self) -> Option<Vec<Candle>> {
        let Self::Ready(candles) = self else {
            return None;
        };
        let page = std::mem::take(candles);
        *self = Self::Idle;
        Some(page)
    }

    pub(super) fn disarm_retry(&mut self) {
        if matches!(self, Self::Deferred(_)) {
            *self = Self::Idle;
        }
    }

    async fn cancel(&mut self) {
        self.disarm_retry();
        if let Self::Loading(task) = self {
            // Keep the handle in place across await so a dropped drive
            // future cannot detach even an already aborted task.
            task.abort();
            let _ = task.await;
            *self = Self::Idle;
        }
    }

    pub(super) async fn join(
        &mut self,
        clock: &dyn Clock,
        deadline: MonoInstant,
    ) -> Result<(), HistoryJoinError> {
        let Self::Loading(task) = self else {
            *self = Self::Idle;
            return Ok(());
        };
        let outcome = tokio::select! {
            biased;
            result = &mut *task => match result {
                Ok(_) => Ok(()),
                Err(error) if error.is_cancelled() => Err(HistoryJoinError::Aborted),
                Err(_) => Err(HistoryJoinError::JoinFailure),
            },
            () = clock.sleep_until(deadline) => {
                task.abort();
                let _ = task.await;
                Err(HistoryJoinError::DeadlineElapsed)
            }
        };
        *self = Self::Idle;
        outcome
    }
}

impl HistoryCoordinator {
    /// Waits for the currently actionable request or gate state without borrowing App state.
    pub async fn drive(&mut self) -> HistoryProgress {
        loop {
            if self.cancellation.is_cancelled() {
                self.page.cancel().await;
                return HistoryProgress::Cancelled;
            }
            match &mut self.page {
                Page::Idle => return HistoryProgress::Idle,
                Page::Ready(_) => return HistoryProgress::PageReady,
                Page::Loading(task) => {
                    // A simultaneous cancellation or terminal gate change
                    // takes precedence even over a completed provider task.
                    let gate = tokio::select! {
                        biased;
                        () = self.cancellation.cancelled() => {
                            self.page.cancel().await;
                            return HistoryProgress::Cancelled;
                        }
                        changed = self.gate.changed() => changed,
                        result = task => return self.finish_request(result),
                    };
                    if let Err(failure) = gate_deadline(gate) {
                        self.page.cancel().await;
                        return self.fail_gate(failure);
                    }
                }
                Page::Deferred(deadline) => {
                    if self.boundary == HistoryBoundary::Outside {
                        self.page = Page::Idle;
                        return HistoryProgress::Idle;
                    }
                    match gate_deadline(self.gate.current()) {
                        Ok(Some(observed)) => *deadline = (*deadline).max(observed),
                        Ok(None) => {}
                        Err(failure) => return self.fail_gate(failure),
                    }
                    if self.clock.now() >= *deadline {
                        self.page = Page::Idle;
                        return self.try_start();
                    }
                    tokio::select! {
                        biased;
                        () = self.cancellation.cancelled() => {
                            self.page = Page::Idle;
                            return HistoryProgress::Cancelled;
                        }
                        changed = self.gate.changed() => match gate_deadline(changed) {
                            Ok(Some(extended)) => *deadline = (*deadline).max(extended),
                            Ok(None) => {}
                            Err(failure) => return self.fail_gate(failure),
                        },
                        () = self.clock.sleep_until(*deadline) => {}
                    }
                }
            }
        }
    }

    fn finish_request(&mut self, result: Result<PageResult, JoinError>) -> HistoryProgress {
        self.page = Page::Idle;
        match result {
            Ok(Ok(page)) => {
                self.page = Page::Ready(page);
                HistoryProgress::PageReady
            }
            Ok(Err(error)) => self.handle_error(error),
            Err(error) if error.is_cancelled() => HistoryProgress::Cancelled,
            Err(_) => self.terminal_failure(ProviderError::Invariant("history task failed")),
        }
    }

    fn fail_gate(&mut self, failure: GateFailure) -> HistoryProgress {
        match failure {
            GateFailure::Blocked(blocker) => {
                self.disable(Disabled::Process(blocker), ProviderError::InvalidBanExpiry)
            }
            GateFailure::Closed => {
                self.terminal_failure(ProviderError::Invariant("rate gate closed"))
            }
        }
    }
}

enum GateFailure {
    Blocked(crate::model::ProcessBlocker),
    Closed,
}

fn gate_deadline(
    state: Result<RateGateState, RateGateClosed>,
) -> Result<Option<MonoInstant>, GateFailure> {
    match state {
        Ok(RateGateState::TimedUntil(deadline)) => Ok(Some(deadline)),
        Ok(RateGateState::Open) => Ok(None),
        Ok(RateGateState::ProcessBlocked(blocker)) => Err(GateFailure::Blocked(blocker)),
        Err(_) => Err(GateFailure::Closed),
    }
}
