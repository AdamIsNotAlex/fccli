//! Library-only injected snapshot runner.

use std::io::Write;

use ratatui::{
    buffer::Buffer,
    layout::{Rect, Size},
};

use crate::{
    chart::{
        ChartLayoutResult, ChartViewState, ChartWidget, CurrentPriceFreshness, DisplayStatus,
        InteractiveChartState, LayoutMode, RenderMode, RenderPolicy, RendererSnapshot,
        calculate_chart_layout,
        frame::{FrameTarget, serialize_frame},
        widget::render_resize,
    },
    error::{AppError, RenderError},
    model::{CandleSeries, HistoryRequest, InstrumentSpec, Timeframe},
    provider::{CancellationToken, MarketDataProvider},
};

pub use crate::provider::capabilities::INITIAL_HISTORY_LIMIT as SNAPSHOT_HISTORY_LIMIT;
pub const NON_TTY_SNAPSHOT_SIZE: Size = Size::new(120, 36);

/// Output capability metadata supplied by the caller after its own capability detection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SnapshotOutputTarget {
    /// An inline terminal frame. One physical row is reserved for the shell prompt.
    Tty { physical_size: Size },
    /// A deterministic plain-text frame independent of the surrounding process environment.
    NonTty,
}

impl SnapshotOutputTarget {
    fn frame_target(self) -> FrameTarget {
        match self {
            Self::Tty { .. } => FrameTarget::Terminal,
            Self::NonTty => FrameTarget::Plain,
        }
    }

    #[must_use]
    pub fn effective_size(self) -> Size {
        match self {
            Self::Tty { physical_size } => {
                Size::new(physical_size.width, physical_size.height.saturating_sub(1))
            }
            Self::NonTty => NON_TTY_SNAPSHOT_SIZE,
        }
    }
}

/// Metadata for the single frame written by [`run_snapshot`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotRunResult {
    pub effective_size: Size,
    pub layout: ChartLayoutResult,
}

/// Fetches and serializes one snapshot frame using only injected dependencies.
///
/// The caller owns TTY and `NO_COLOR` detection and supplies the resulting target and policy.
pub async fn run_snapshot(
    provider: &dyn MarketDataProvider,
    instrument_spec: &InstrumentSpec,
    timeframe: Timeframe,
    output_target: SnapshotOutputTarget,
    render_policy: RenderPolicy,
    cancellation: CancellationToken,
    output: &mut dyn Write,
) -> Result<SnapshotRunResult, AppError> {
    if output_target == SnapshotOutputTarget::NonTty && render_policy != RenderPolicy::StyleFree {
        return Err(RenderError::Invariant("non-TTY snapshot output must be style-free").into());
    }
    let history_limit = provider
        .capabilities()
        .initial_history_limit(instrument_spec.market(), timeframe)?;

    let effective_size = output_target.effective_size();
    let frame = Rect::new(0, 0, effective_size.width, effective_size.height);
    let layout = calculate_chart_layout(frame, LayoutMode::Snapshot);
    let ready_layout = match &layout {
        ChartLayoutResult::Ready { layout } => layout,
        ChartLayoutResult::LayoutPending { required, actual } => {
            let mut buffer = Buffer::empty(frame);
            render_resize(frame, &mut buffer, *required, *actual);
            serialize_frame(&buffer, output_target.frame_target(), render_policy, output)?;
            return Err(RenderError::InsufficientSpace.into());
        }
    };
    let instrument = provider.canonicalize(instrument_spec)?;
    let request = HistoryRequest::latest(history_limit)?;
    let candles = provider
        .history(&instrument, timeframe, request, cancellation)
        .await?;

    let mut series = CandleSeries::new(timeframe);
    series
        .replace(candles)
        .map_err(|_| AppError::Invariant("snapshot series was initialized more than once"))?;

    let chart_state = InteractiveChartState::Ready(ChartViewState::snapshot(
        &series,
        usize::from(ready_layout.main_plot.width),
    ));
    let rate_gate = provider
        .rate_gate()
        .current()
        .map_err(|_| crate::error::ProviderError::Invariant("provider rate gate closed"))?;
    let snapshot = RendererSnapshot {
        mode: RenderMode::Snapshot,
        display_status: DisplayStatus::Snapshot,
        status_detail: None,
        rate_gate,
        instrument,
        timeframe,
        candles: series.into_arc(),
        current_price_freshness: CurrentPriceFreshness::Fresh,
        chart_state,
        footer: crate::chart::FooterPresentation::Help,
    };

    let mut buffer = Buffer::empty(frame);
    ChartWidget::new(&snapshot, &layout, render_policy).render_to(frame, &mut buffer);
    serialize_frame(&buffer, output_target.frame_target(), render_policy, output)?;

    Ok(SnapshotRunResult {
        effective_size,
        layout,
    })
}
