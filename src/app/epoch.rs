//! One bounded round of application work. Collection preserves arrival
//! order, generation filtering precedes the reducer's priority ordering.

mod collect;
mod live;
mod reduce;

use crossterm::event::{KeyEvent, MouseEvent};
use ratatui::layout::Size;

use super::{App, MAX_EVENTS_PER_SOURCE_PER_EPOCH, cleanup::combine_errors, terminal_size};
use crate::{
    chart::{ChartLayoutResult, InteractiveChartState},
    error::AppError,
    history::HistoryProgress,
    model::{MarketEvent, RateGateState},
    terminal::TerminalDriver,
};

// The numeric order is part of EpochObservation::source_counts.
#[derive(Clone, Copy)]
enum Source {
    Cancellation,
    Input,
    Live,
    History,
    ProducerCompletion,
    RateGate,
    Timer,
}

#[derive(Default)]
pub(super) struct Epoch {
    source_counts: [usize; 7],
    quit: bool,
    failures: Failures,
    live: Vec<MarketEvent>,
    history: Vec<HistoryProgress>,
    rate_gate_states: Vec<RateGateState>,
    input: InteractionEvents,
}

#[derive(Default)]
struct InteractionEvents {
    resizes: Vec<Size>,
    keys: Vec<KeyEvent>,
    pointers: Vec<MouseEvent>,
}

#[derive(Default)]
struct Failures {
    terminal: Vec<AppError>,
    stream: Vec<AppError>,
    channel: Vec<AppError>,
    producer: Vec<AppError>,
    history: Vec<AppError>,
}

impl Failures {
    fn into_error(self) -> Option<AppError> {
        // Subtype order decides the primary error. Within each subtype use FIFO.
        combine_errors(
            self.terminal
                .into_iter()
                .chain(self.stream)
                .chain(self.channel)
                .chain(self.producer)
                .chain(self.history),
        )
    }
}

impl Epoch {
    fn count(&self, source: Source) -> usize {
        self.source_counts[source as usize]
    }

    fn has_capacity(&self, source: Source) -> bool {
        self.count(source) < MAX_EVENTS_PER_SOURCE_PER_EPOCH
    }

    fn admit(&mut self, source: Source) -> bool {
        if !self.has_capacity(source) {
            return false;
        }
        self.source_counts[source as usize] += 1;
        true
    }

    pub(super) fn is_cancelled(&self) -> bool {
        self.quit || self.count(Source::Cancellation) != 0
    }

    fn record_history(&mut self, progress: HistoryProgress) {
        match progress {
            HistoryProgress::RetryDeferred(_) => {
                self.admit(Source::Timer);
            }
            HistoryProgress::TerminalFailure(error) => {
                if self.admit(Source::History) {
                    self.failures.history.push(error.into());
                }
            }
            progress => {
                if self.admit(Source::History) {
                    self.history.push(progress);
                }
            }
        }
    }
}

impl App {
    pub(super) fn check_size(&mut self, terminal: &dyn TerminalDriver) -> Result<(), AppError> {
        let current = match &self.layout {
            ChartLayoutResult::LayoutPending { actual, .. } => *actual,
            ChartLayoutResult::Ready { layout } => {
                Size::new(layout.frame.width, layout.frame.height)
            }
        };
        let mut epoch = Epoch::default();
        match terminal_size(terminal) {
            Ok(sampled) if sampled == current => return Ok(()),
            Ok(sampled) => {
                epoch.admit(Source::Input);
                epoch.input.resizes.push(sampled);
            }
            Err(error) => epoch.failures.terminal.push(error),
        }
        self.reduce(epoch)
    }

    pub(super) fn update_history_boundary(&mut self) -> Result<(), AppError> {
        let (ChartLayoutResult::Ready { .. }, InteractiveChartState::Ready(view)) =
            (&self.layout, &self.market.chart_state)
        else {
            return Ok(());
        };
        let progress = self
            .market
            .tasks
            .history
            .update_boundary(view.visible_range().start, &self.market.series);
        if !matches!(progress, HistoryProgress::Idle) {
            let mut epoch = Epoch::default();
            epoch.record_history(progress);
            self.reduce(epoch)?;
        }
        Ok(())
    }
}
