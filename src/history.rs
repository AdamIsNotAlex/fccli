//! Older-history request coordination for the interactive application.

mod request;

use request::Page;
use std::sync::Arc;

use crate::{
    chart::ChartViewState,
    clock::Clock,
    error::ProviderError,
    model::{
        CandleSeries, HistoryRequest, Instrument, MonoInstant, MutationSummary, ProcessBlocker,
        RateGateState, Timeframe,
    },
    provider::{CancellationToken, MarketDataProvider, RateGateSnapshot},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryBoundary {
    Outside,
    Inside,
}

#[derive(Clone, Debug, PartialEq)]
pub enum HistoryProgress {
    Idle,
    RequestStarted,
    PageReady,
    PageApplied,
    EndReached,
    RetryDeferred(MonoInstant),
    Cancelled,
    PermanentlyDisabled,
    TerminalFailure(ProviderError),
}

#[derive(Clone, Debug, PartialEq)]
pub struct HistoryApplyResult {
    pub progress: HistoryProgress,
    pub mutation: Option<MutationSummary>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryJoinError {
    DeadlineElapsed,
    Aborted,
    JoinFailure,
}

impl HistoryApplyResult {
    #[must_use]
    pub fn changed(&self) -> bool {
        self.mutation.as_ref().is_some_and(MutationSummary::changed)
    }
}

impl PartialEq<HistoryProgress> for HistoryApplyResult {
    fn eq(&self, other: &HistoryProgress) -> bool {
        &self.progress == other
    }
}

#[derive(Clone, Copy)]
enum Disabled {
    Client,
    Terminal,
    Process(ProcessBlocker),
}

/// Owns history scheduling state, but never owns the candle store or chart view.
pub struct HistoryCoordinator {
    provider: Arc<dyn MarketDataProvider>,
    instrument: Instrument,
    timeframe: Timeframe,
    clock: Arc<dyn Clock>,
    gate: RateGateSnapshot,
    cancellation: CancellationToken,
    boundary: HistoryBoundary,
    /// Allows one same-boundary re-evaluation after an accepted page changes the series.
    /// Ordinary recoverable failures leave this disarmed until a genuine re-cross.
    boundary_recheck_armed: bool,
    oldest_open_time: Option<i64>,
    page: Page,
    end_latched: bool,
    disabled: Option<Disabled>,
    last_error: Option<ProviderError>,
}

impl HistoryCoordinator {
    #[must_use]
    pub fn new(
        provider: Arc<dyn MarketDataProvider>,
        instrument: Instrument,
        timeframe: Timeframe,
        clock: Arc<dyn Clock>,
        cancellation: CancellationToken,
    ) -> Self {
        let gate = provider.rate_gate();
        Self {
            provider,
            instrument,
            timeframe,
            clock,
            gate,
            cancellation,
            boundary: HistoryBoundary::Outside,
            boundary_recheck_armed: false,
            oldest_open_time: None,
            page: Page::Idle,
            end_latched: false,
            disabled: None,
            last_error: None,
        }
    }

    #[must_use]
    pub const fn threshold(loaded_len: usize) -> usize {
        if loaded_len == 0 {
            0
        } else {
            loaded_len.div_ceil(10)
        }
    }

    #[must_use]
    pub const fn in_flight(&self) -> bool {
        self.has_owned_task() || self.has_completed_page()
    }
    #[must_use]
    pub const fn has_completed_page(&self) -> bool {
        matches!(self.page, Page::Ready(_))
    }
    /// Returns whether the coordinator still owns an actual spawned history task.
    ///
    /// This is intentionally narrower than [`Self::in_flight`], which also includes a
    /// completed page retained until the App can apply it.
    #[must_use]
    pub const fn has_owned_task(&self) -> bool {
        matches!(self.page, Page::Loading(_))
    }
    #[must_use]
    pub const fn retry_deadline(&self) -> Option<MonoInstant> {
        match self.page {
            Page::Deferred(deadline) => Some(deadline),
            _ => None,
        }
    }
    #[must_use]
    pub const fn end_latched(&self) -> bool {
        self.end_latched
    }
    #[must_use]
    pub const fn process_blocker(&self) -> Option<ProcessBlocker> {
        match self.disabled {
            Some(Disabled::Process(blocker)) => Some(blocker),
            _ => None,
        }
    }
    #[must_use]
    pub const fn client_disabled(&self) -> bool {
        matches!(self.disabled, Some(Disabled::Client))
    }
    #[must_use]
    pub const fn terminal_disabled(&self) -> bool {
        matches!(self.disabled, Some(Disabled::Terminal))
    }
    #[must_use]
    pub fn last_error(&self) -> Option<&ProviderError> {
        self.last_error.as_ref()
    }

    /// Requests shutdown without relinquishing ownership of an in-flight task.
    pub fn request_shutdown(&self) {
        self.cancellation.cancel();
    }

    /// Waits for the owned request task until an absolute injected-clock deadline.
    ///
    /// The handle remains in `self` until termination is observed, so cancelling this join
    /// future cannot detach the task. A deadline abort is also awaited before returning.
    pub async fn join(&mut self, deadline: MonoInstant) -> Result<(), HistoryJoinError> {
        self.request_shutdown();
        self.page.join(self.clock.as_ref(), deadline).await
    }

    /// Updates the visible-left boundary and starts at most one request.
    pub fn update_boundary(
        &mut self,
        visible_left_source_index: usize,
        series: &CandleSeries,
    ) -> HistoryProgress {
        let was_inside = self.boundary == HistoryBoundary::Inside;
        self.oldest_open_time = series.oldest_open_time();
        let threshold = Self::threshold(series.len());
        let next = if threshold != 0 && visible_left_source_index < threshold {
            HistoryBoundary::Inside
        } else {
            HistoryBoundary::Outside
        };
        self.boundary = next;
        if next == HistoryBoundary::Outside {
            self.boundary_recheck_armed = false;
            self.page.disarm_retry();
            return HistoryProgress::Idle;
        }
        if self.cancellation.is_cancelled() {
            return HistoryProgress::Cancelled;
        }
        if self.disabled.is_some() {
            return HistoryProgress::PermanentlyDisabled;
        }
        let crossed_inside = !was_inside;
        if !crossed_inside && !self.boundary_recheck_armed {
            return HistoryProgress::Idle;
        }
        self.boundary_recheck_armed = false;
        self.try_start()
    }

    fn try_start(&mut self) -> HistoryProgress {
        if self.cancellation.is_cancelled() {
            return HistoryProgress::Cancelled;
        }
        if self.disabled.is_some() {
            return HistoryProgress::PermanentlyDisabled;
        }
        if self.in_flight() || self.end_latched || self.boundary == HistoryBoundary::Outside {
            return HistoryProgress::Idle;
        }
        let Some(oldest) = self.oldest_open_time else {
            return HistoryProgress::Idle;
        };
        let limit = match self
            .provider
            .capabilities()
            .history_limit_for(self.instrument.market(), self.timeframe)
        {
            Ok(limit) => limit,
            Err(error) => return self.terminal_failure(error),
        };
        match self.observe_gate() {
            Ok(RateGateState::Open) => {}
            Ok(RateGateState::TimedUntil(deadline)) if deadline > self.clock.now() => {
                return self.defer_until(deadline);
            }
            Ok(RateGateState::TimedUntil(_)) => {}
            Ok(RateGateState::ProcessBlocked(blocker)) => {
                return self.disable(Disabled::Process(blocker), ProviderError::InvalidBanExpiry);
            }
            Err(error) => return self.terminal_failure(error),
        }
        let request = match HistoryRequest::older(oldest, limit) {
            Ok(request) => request,
            Err(_) => {
                return self.disable(
                    Disabled::Terminal,
                    ProviderError::Invariant("invalid older-history boundary"),
                );
            }
        };
        let provider = Arc::clone(&self.provider);
        let instrument = self.instrument.clone();
        let timeframe = self.timeframe;
        let cancellation = self.cancellation.clone();
        self.page = Page::Loading(tokio::spawn(async move {
            provider
                .history(&instrument, timeframe, request, cancellation)
                .await
        }));
        HistoryProgress::RequestStarted
    }

    /// Applies the page produced by [`Self::drive`] synchronously.
    pub fn apply_completed(
        &mut self,
        series: &mut CandleSeries,
        view: &mut ChartViewState,
        plot_width: usize,
    ) -> HistoryApplyResult {
        let Some(page) = self.page.take_ready() else {
            return HistoryApplyResult {
                progress: HistoryProgress::Idle,
                mutation: None,
            };
        };
        if self.cancellation.is_cancelled() {
            return HistoryApplyResult {
                progress: HistoryProgress::Cancelled,
                mutation: None,
            };
        }
        let previous_oldest = series.oldest_open_time();
        let summary = series.merge(page);
        view.apply_mutation(series, &summary, plot_width);
        self.oldest_open_time = series.oldest_open_time();
        self.last_error = None;
        let advanced_older = matches!(
            (previous_oldest, self.oldest_open_time),
            (Some(previous), Some(current)) if current < previous
        );
        let progress = if summary.empty_input
            || summary.duplicate_only
            || summary.no_progress
            || !advanced_older
        {
            self.end_latched = true;
            HistoryProgress::EndReached
        } else {
            self.end_latched = false;
            // The inserted page changes both the threshold and source-index mapping. Allow
            // exactly one canonical re-evaluation even when the viewport remains inside.
            self.boundary_recheck_armed = true;
            HistoryProgress::PageApplied
        };
        HistoryApplyResult {
            progress,
            mutation: Some(summary),
        }
    }

    fn handle_error(&mut self, error: ProviderError) -> HistoryProgress {
        match error {
            ProviderError::InvalidBanExpiry => {
                self.disable(Disabled::Process(ProcessBlocker::InvalidBanExpiry), error)
            }
            ProviderError::ClientStatus { .. } => self.disable(Disabled::Client, error),
            _ if error.is_recoverable_for_history() => {
                // A timed shared gate owns one bounded retry. With an open gate, do not turn
                // repeated Inside observations into an unbounded request loop: only a later
                // Outside -> Inside crossing may start again.
                self.last_error = Some(error);
                self.boundary_recheck_armed = false;
                if self.boundary == HistoryBoundary::Inside {
                    match self.observe_gate() {
                        Ok(RateGateState::TimedUntil(deadline)) => {
                            return self.defer_until(deadline);
                        }
                        Err(error) => return self.terminal_failure(error),
                        Ok(RateGateState::Open | RateGateState::ProcessBlocked(_)) => {}
                    }
                }
                HistoryProgress::Idle
            }
            _ => self.disable(Disabled::Terminal, error),
        }
    }

    fn defer_until(&mut self, deadline: MonoInstant) -> HistoryProgress {
        let until = self
            .retry_deadline()
            .map_or(deadline, |old| old.max(deadline));
        self.page = Page::Deferred(until);
        HistoryProgress::RetryDeferred(until)
    }

    fn observe_gate(&self) -> Result<RateGateState, ProviderError> {
        self.gate
            .current()
            .map_err(|_| ProviderError::Invariant("rate gate closed"))
    }

    fn disable(&mut self, reason: Disabled, error: ProviderError) -> HistoryProgress {
        self.page.disarm_retry();
        self.disabled = Some(reason);
        self.last_error = Some(error);
        HistoryProgress::PermanentlyDisabled
    }

    fn terminal_failure(&mut self, error: ProviderError) -> HistoryProgress {
        self.disable(Disabled::Terminal, error.clone());
        HistoryProgress::TerminalFailure(error)
    }
}

impl Drop for HistoryCoordinator {
    fn drop(&mut self) {
        if let Page::Loading(task) = &self.page {
            task.abort();
        }
    }
}
