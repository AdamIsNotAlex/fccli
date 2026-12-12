//! Keep the viewport, pointer projection and renderer cache in sync with
//! mutations of the active series. Output only consumes an immutable snapshot.

use ratatui::{
    buffer::Buffer,
    layout::{Rect, Size},
};
use std::{io::Write, sync::Arc};

use super::App;
#[cfg(feature = "test-transport")]
use super::{EpochObservation, EpochStop};
#[cfg(feature = "test-transport")]
use crate::model::GapGeneration;
use crate::{
    chart::{
        ChartLayoutResult, ChartViewState, ChartWidget, CurrentPriceFreshness, DisplayStatus,
        InteractiveChartState, LayoutMode, RenderMode, RenderPolicy, RendererSnapshot,
        calculate_chart_layout,
        frame::{FrameTarget, output_error, serialize_frame},
    },
    error::AppError,
    history::{HistoryApplyResult, HistoryProgress},
    model::{Candle, ConnectionStatus, MonoInstant, MutationSummary, RateGateState},
};

pub(super) fn interactive_layout(size: Size) -> ChartLayoutResult {
    calculate_chart_layout(
        Rect::new(0, 0, size.width, size.height),
        LayoutMode::Interactive,
    )
}

impl App {
    fn effective_rate_gate(&self) -> RateGateState {
        match self.market.gate.state {
            RateGateState::TimedUntil(deadline) if self.clock.now() >= deadline => {
                RateGateState::Open
            }
            state => state,
        }
    }

    pub(super) fn active_rate_gate_deadline(&self) -> Option<MonoInstant> {
        match self.effective_rate_gate() {
            RateGateState::TimedUntil(deadline) => Some(deadline),
            RateGateState::Open | RateGateState::ProcessBlocked(_) => None,
        }
    }

    fn snapshot(&self) -> RendererSnapshot {
        RendererSnapshot {
            mode: RenderMode::Interactive,
            display_status: self.market.display_status,
            status_detail: self.market.status_detail.clone(),
            rate_gate: self.effective_rate_gate(),
            instrument: self.market.instrument.clone(),
            timeframe: self.market.timeframe,
            candles: Arc::clone(&self.market.renderer_candles),
            current_price_freshness: if self.market.connection_status == ConnectionStatus::Connected
            {
                CurrentPriceFreshness::Fresh
            } else {
                CurrentPriceFreshness::Stale
            },
            chart_state: self.market.chart_state.clone(),
            footer: self.footer.clone(),
        }
    }

    fn refresh_renderer_candles(&mut self, summary: &MutationSummary) {
        if !summary.changed() {
            return;
        }
        self.market.renderer_candles = self.market.series.iter().cloned().collect();
        self.dirty = true;
        #[cfg(feature = "test-transport")]
        {
            self.renderer_candle_revision += 1;
        }
    }

    #[cfg(feature = "test-transport")]
    pub(super) fn observe_epoch(
        &self,
        source_counts: [usize; 7],
        active_generation: Option<GapGeneration>,
        stale_generation_events: usize,
        stop: Option<EpochStop>,
    ) {
        if let Some(observer) = &self.epoch_observer {
            observer(EpochObservation {
                source_counts,
                active_generation,
                invalidated_generation: self.market.invalidated_generation,
                stale_generation_events,
                stop,
                snapshot: self.snapshot(),
                renderer_candle_revision: self.renderer_candle_revision,
                layout_pending: matches!(self.layout, ChartLayoutResult::LayoutPending { .. }),
            });
        }
    }

    pub(super) fn refresh_display_status(&mut self) {
        self.market.display_status = match self.market.connection_status {
            ConnectionStatus::Stopped => DisplayStatus::Stopped,
            ConnectionStatus::GapSync => DisplayStatus::GapSync,
            ConnectionStatus::Backoff => DisplayStatus::Backoff,
            ConnectionStatus::Connecting | ConnectionStatus::Connected
                if self.market.tasks.history.in_flight() =>
            {
                DisplayStatus::Backfilling
            }
            ConnectionStatus::Connecting => DisplayStatus::Connecting,
            ConnectionStatus::Connected => DisplayStatus::Connected,
        };
    }

    pub(super) fn apply_completed_history(&mut self) -> HistoryProgress {
        let (ChartLayoutResult::Ready { layout }, InteractiveChartState::Ready(view)) =
            (&self.layout, &mut self.market.chart_state)
        else {
            return HistoryProgress::Idle;
        };
        let HistoryApplyResult { progress, mutation } = self.market.tasks.history.apply_completed(
            &mut self.market.series,
            view,
            usize::from(layout.main_plot.width),
        );
        if matches!(
            &progress,
            HistoryProgress::PageApplied | HistoryProgress::EndReached
        ) {
            self.market
                .interaction
                .sync_after_view_change(view, &self.market.series, layout);
            self.market.publish_watermark();
        }
        if let Some(summary) = mutation.as_ref() {
            self.refresh_renderer_candles(summary);
        }
        progress
    }

    pub(super) fn apply_resize(&mut self, size: Size) {
        let next = interactive_layout(size);
        match (&next, &mut self.market.chart_state) {
            (ChartLayoutResult::Ready { layout }, InteractiveChartState::LayoutPending) => {
                self.market.chart_state =
                    InteractiveChartState::Ready(ChartViewState::interactive(
                        &self.market.series,
                        usize::from(layout.main_plot.width),
                    ));
            }
            (ChartLayoutResult::Ready { layout }, InteractiveChartState::Ready(view)) => {
                view.resize(&self.market.series, usize::from(layout.main_plot.width));
                self.market
                    .interaction
                    .sync_after_view_change(view, &self.market.series, layout);
            }
            (ChartLayoutResult::LayoutPending { .. }, _) => {}
        }
        self.layout = next;
        if self.market.tasks.history.in_flight() {
            let _ = self.apply_completed_history();
            self.refresh_display_status();
        }
        self.dirty = true;
    }

    pub(super) fn apply_series_mutation(&mut self, candles: Vec<Candle>) {
        let summary = self.market.series.merge(candles);
        if let (ChartLayoutResult::Ready { layout }, InteractiveChartState::Ready(view)) =
            (&self.layout, &mut self.market.chart_state)
        {
            view.apply_mutation(
                &self.market.series,
                &summary,
                usize::from(layout.main_plot.width),
            );
            self.market
                .interaction
                .sync_after_view_change(view, &self.market.series, layout);
        }
        self.market.publish_watermark();
        self.refresh_renderer_candles(&summary);
    }

    pub(super) fn render(
        &self,
        policy: RenderPolicy,
        output: &mut dyn Write,
    ) -> Result<(), AppError> {
        let frame = match &self.layout {
            ChartLayoutResult::LayoutPending { actual, .. } => {
                Rect::new(0, 0, actual.width, actual.height)
            }
            ChartLayoutResult::Ready { layout } => layout.frame,
        };
        let mut buffer = Buffer::empty(frame);
        let snapshot = self.snapshot();
        ChartWidget::new(&snapshot, &self.layout, policy).render_to(frame, &mut buffer);
        output.write_all(b"\x1b[H").map_err(output_error)?;
        serialize_frame(&buffer, FrameTarget::Terminal, policy, output)
    }
}
