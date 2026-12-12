//! Reduction order is a behavioral contract. Cancellation is checked by
//! the session first. Lifecycle failures and terminal live errors stop the
//! round before any history, live data or input can mutate the chart.

use crossterm::event::KeyCode;

use super::{
    Epoch, InteractionEvents, Source,
    live::{LiveBatch, Reconciliation},
};
#[cfg(feature = "test-transport")]
use crate::app::EpochStop;
use crate::{
    app::{App, cleanup::combine_errors, command::is_soft_quit},
    chart::{
        ChartLayoutResult, DisplayStatus, FooterPresentation, InteractionAction,
        InteractiveChartState,
    },
    error::{AppError, ProviderError},
    history::HistoryProgress,
    model::{Candle, ConnectionStatus, MonoInstant, ProcessBlocker, RateGateState},
};

impl App {
    pub(in crate::app) fn reduce(&mut self, epoch: Epoch) -> Result<(), AppError> {
        let timer_fired = epoch.count(Source::Timer) != 0;
        let live = LiveBatch::resolve(
            epoch.live,
            self.market.active_generation,
            self.market.invalidated_generation,
        );
        self.market.invalidated_generation = live.invalidated;

        if let Some(error) = epoch.failures.into_error() {
            self.market.display_status = DisplayStatus::Disconnected;
            self.dirty = true;
            #[cfg(feature = "test-transport")]
            self.observe_epoch(
                epoch.source_counts,
                live.generation,
                live.stale,
                Some(EpochStop::TerminalFailure),
            );
            return Err(error);
        }

        for observed in epoch.rate_gate_states {
            self.market.gate.state = self.market.gate.state.merge(observed);
            self.dirty = true;
        }
        self.market.accept_generation(live.generation);

        if let Some(last) = live.terminal.last() {
            self.market.display_status = DisplayStatus::TerminalError;
            self.market.status_detail = Some(last.clone());
            self.dirty = true;
            #[cfg(feature = "test-transport")]
            self.observe_epoch(
                epoch.source_counts,
                live.generation,
                live.stale,
                Some(EpochStop::LiveTerminalError),
            );
            return Err(
                combine_errors(live.terminal.into_iter().map(AppError::from))
                    .expect("at least one terminal error"),
            );
        }

        self.apply_status(live.recoverable, live.last_status);
        self.apply_history(epoch.history);
        self.apply_live_data(live.reconciliation, live.candles);
        self.apply_input(epoch.input);
        // Timer effects are display-only. The shared gate retains its deadline.
        self.dirty |= timer_fired;
        #[cfg(feature = "test-transport")]
        self.observe_epoch(epoch.source_counts, live.generation, live.stale, None);
        Ok(())
    }

    fn apply_status(
        &mut self,
        recoverable: Vec<(ProviderError, Option<MonoInstant>)>,
        last_status: Option<ConnectionStatus>,
    ) {
        for (error, deadline) in recoverable {
            let gate = &mut self.market.gate.state;
            if matches!(error, ProviderError::InvalidBanExpiry) {
                *gate = RateGateState::ProcessBlocked(ProcessBlocker::InvalidBanExpiry);
            } else if let Some(deadline) = deadline {
                *gate = gate.merge(RateGateState::TimedUntil(deadline));
            }
            self.market.status_detail = Some(error);
            self.dirty = true;
        }
        // An earlier Connected in this epoch must not clear a later backoff.
        if let Some(status) = last_status {
            self.market.connection_status = status;
            self.refresh_display_status();
            if status == ConnectionStatus::Connected {
                self.market.status_detail = None;
            }
            self.dirty = true;
        }
    }

    fn apply_history(&mut self, history: Vec<HistoryProgress>) {
        for progress in history {
            match progress {
                HistoryProgress::PageReady => {
                    self.apply_completed_history();
                }
                HistoryProgress::RequestStarted => {}
                _ => continue,
            }
            self.refresh_display_status();
            self.dirty = true;
        }
    }

    fn apply_live_data(&mut self, mut batches: Vec<Reconciliation>, candles: Vec<Candle>) {
        // Stable ordering retains arrival order for equal revisions. Each
        // batch must prove continuity before any ordinary candle is applied.
        batches.sort_by_key(|batch| (batch.generation, batch.revision));
        for batch in batches {
            self.apply_series_mutation(batch.candles);
            self.market
                .prove_reconciliation(batch.generation, batch.revision, batch.target);
        }
        for candle in candles {
            self.apply_series_mutation(vec![candle]);
        }
    }

    fn apply_input(&mut self, input: InteractionEvents) {
        // Pointer projection uses the latest layout and keyboard changes.
        for size in input.resizes {
            self.apply_resize(size);
        }
        for key in input.keys {
            if is_soft_quit(key) {
                if self.editor.is_none() {
                    self.quit_requested = true;
                    break;
                }
                // q is text in the editor. Only Esc cancels the edit.
                if key.code == KeyCode::Esc {
                    self.editor = None;
                    self.footer = FooterPresentation::Help;
                    self.dirty = true;
                    continue;
                }
            }
            if self.handle_editor_key(key) {
                continue;
            }
            if let (ChartLayoutResult::Ready { layout }, InteractiveChartState::Ready(view)) =
                (&self.layout, &mut self.market.chart_state)
            {
                match self
                    .market
                    .interaction
                    .key(key, view, &self.market.series, layout)
                {
                    InteractionAction::Redraw => self.dirty = true,
                    InteractionAction::Quit | InteractionAction::Ignored => {}
                }
            }
        }
        for pointer in input.pointers {
            if let (ChartLayoutResult::Ready { layout }, InteractiveChartState::Ready(view)) =
                (&self.layout, &mut self.market.chart_state)
                && matches!(
                    self.market
                        .interaction
                        .mouse(pointer, view, &self.market.series, layout),
                    InteractionAction::Redraw
                )
            {
                self.dirty = true;
            }
        }
    }
}
