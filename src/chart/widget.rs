//! Pure Ratatui renderer shared by snapshots and interactive sessions.
//! All layers in one frame share the same visible slice and slot geometry.

mod axes;
mod candles;
mod cells;
mod header;

use super::{
    CandleSlotGeometry, ChartLayout, ChartLayoutResult, ChartViewState, InteractiveChartState,
    PriceRange,
};
use crate::{
    error::ProviderError,
    model::{Candle, Instrument, RateGateState, Timeframe},
};
use ratatui::{
    buffer::Buffer,
    layout::{Rect, Size},
    style::Style,
    widgets::Widget,
};
use std::{ffi::OsStr, sync::Arc};

use cells::{clear_rect, write_clipped};
use header::render_header;

pub const RESIZE_MESSAGE: &str = "Resize terminal to at least {required_width}x{required_height} (current {actual_width}x{actual_height})";
pub const EMPTY_MESSAGE: &str = "Waiting for market data";
pub const FOOTER_MESSAGE: &str =
    ": market/timeframe  A/D pan  W/S price  h/H time  v/V price  End live  r reset  q quit";

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FooterPresentation {
    Help,
    Editing { text: String, cursor: usize },
    Preparing { target: String },
    Error { message: String },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RenderMode {
    Snapshot,
    Interactive,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RenderPolicy {
    Color,
    StyleFree,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CurrentPriceFreshness {
    Fresh,
    Stale,
}

/// Reports whether `NO_COLOR` was present in a single captured environment lookup.
///
/// Presence alone is authoritative, including empty, Unicode, and non-Unicode values.
#[must_use]
pub const fn no_color_present(value: Option<&OsStr>) -> bool {
    value.is_some()
}

/// Selects the sole rendering policy from the captured output capability and `NO_COLOR`
/// presence. The environment value is intentionally irrelevant: an empty or non-Unicode value
/// still means that `NO_COLOR` is present.
#[must_use]
pub const fn detect_render_policy(stdout_is_tty: bool, no_color_present: bool) -> RenderPolicy {
    if stdout_is_tty && !no_color_present {
        RenderPolicy::Color
    } else {
        RenderPolicy::StyleFree
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DisplayStatus {
    Snapshot,
    Connected,
    Connecting,
    Backoff,
    GapSync,
    Stopped,
    Backfilling,
    TerminalError,
    Disconnected,
}

impl DisplayStatus {
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Snapshot => "SNAPSHOT",
            Self::Connected => "LIVE",
            Self::Connecting => "CONNECTING",
            Self::Backoff => "RECONNECTING",
            Self::GapSync => "SYNCING",
            Self::Stopped => "STOPPED",
            Self::Backfilling => "BACKFILLING",
            Self::TerminalError => "ERROR",
            Self::Disconnected => "DISCONNECTED",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct RendererSnapshot {
    pub mode: RenderMode,
    pub display_status: DisplayStatus,
    pub status_detail: Option<ProviderError>,
    pub rate_gate: RateGateState,
    pub instrument: Instrument,
    pub timeframe: Timeframe,
    pub candles: Arc<[Candle]>,
    pub current_price_freshness: CurrentPriceFreshness,

    pub chart_state: InteractiveChartState,
    pub footer: FooterPresentation,
}

pub struct ChartWidget<'a> {
    snapshot: &'a RendererSnapshot,
    layout: &'a ChartLayoutResult,
    policy: RenderPolicy,
}

impl<'a> ChartWidget<'a> {
    #[must_use]
    pub const fn new(
        snapshot: &'a RendererSnapshot,
        layout: &'a ChartLayoutResult,
        policy: RenderPolicy,
    ) -> Self {
        Self {
            snapshot,
            layout,
            policy,
        }
    }

    pub fn render_to(&self, area: Rect, buffer: &mut Buffer) {
        match self.layout {
            ChartLayoutResult::LayoutPending { required, actual } => {
                render_resize(area, buffer, *required, *actual)
            }
            ChartLayoutResult::Ready { layout } => {
                if area.intersection(layout.frame) == layout.frame
                    && buffer.area.intersection(layout.frame) == layout.frame
                {
                    render_ready(self.snapshot, *layout, self.policy, buffer);
                }
            }
        }
    }
}

impl Widget for ChartWidget<'_> {
    fn render(self, area: Rect, buffer: &mut Buffer) {
        self.render_to(area, buffer);
    }
}

pub(crate) fn render_resize(area: Rect, buffer: &mut Buffer, required: Size, actual: Size) {
    let message = RESIZE_MESSAGE
        .replace("{required_width}", &required.width.to_string())
        .replace("{required_height}", &required.height.to_string())
        .replace("{actual_width}", &actual.width.to_string())
        .replace("{actual_height}", &actual.height.to_string());
    clear_rect(area, buffer);
    write_clipped(buffer, area, area.x, area.y, &message, Style::default());
}

struct Plot<'a> {
    layout: ChartLayout,
    candles: &'a [Candle],
    geometry: CandleSlotGeometry,
    range: PriceRange,
    policy: RenderPolicy,
}

fn render_ready(
    snapshot: &RendererSnapshot,
    layout: ChartLayout,
    policy: RenderPolicy,
    buffer: &mut Buffer,
) {
    clear_rect(layout.frame, buffer);
    let view = chart_view(snapshot);
    let visible = snapshot
        .candles
        .get(view.visible_range())
        .unwrap_or_default();
    let hover = view
        .viewport()
        .filter(|_| snapshot.mode == RenderMode::Interactive)
        .and_then(|viewport| viewport.coordinate_hover())
        .and_then(|hover| {
            let index = visible
                .iter()
                .position(|candle| candle.open_time() == hover.open_time)?;
            Some((index, hover.price))
        });
    render_header(
        snapshot,
        layout.header,
        policy,
        visible,
        hover.map(|(index, _)| &visible[index]),
        buffer,
    );

    let ChartViewState::Data(viewport) = view else {
        write_clipped(
            buffer,
            layout.main_plot,
            layout.main_plot.x,
            layout.main_plot.y,
            EMPTY_MESSAGE,
            Style::default(),
        );
        render_footer(snapshot, layout.footer, buffer);
        return;
    };
    let Some(geometry) =
        CandleSlotGeometry::new(layout.main_plot.x, layout.main_plot.width, visible.len())
    else {
        render_footer(snapshot, layout.footer, buffer);
        return;
    };
    let plot = Plot {
        layout,
        candles: visible,
        geometry,
        range: viewport.y_range(),
        policy,
    };
    plot.render_grid_and_price_axis(buffer);
    plot.render_utc_axis(buffer);
    plot.render_candles(buffer);
    plot.render_volume(buffer);
    render_footer(snapshot, layout.footer, buffer);
    plot.render_current_price(snapshot, buffer);
    if viewport.active_drag().is_none()
        && let Some((index, price)) = hover
    {
        plot.render_crosshair(index, price, buffer);
    }
}

fn chart_view(snapshot: &RendererSnapshot) -> &ChartViewState {
    match &snapshot.chart_state {
        InteractiveChartState::Ready(view) => view,
        InteractiveChartState::LayoutPending => {
            static EMPTY: ChartViewState = ChartViewState::Empty;
            &EMPTY
        }
    }
}

fn render_footer(snapshot: &RendererSnapshot, footer: Option<Rect>, buffer: &mut Buffer) {
    if snapshot.mode != RenderMode::Interactive {
        return;
    }
    if let Some(footer) = footer {
        let text = match &snapshot.footer {
            FooterPresentation::Help => FOOTER_MESSAGE.to_owned(),
            FooterPresentation::Editing { text, cursor } => {
                let cursor = (*cursor).min(text.len());
                let (before, after) = text.split_at(cursor);
                format!(":{before}│{after}")
            }
            FooterPresentation::Preparing { target } => format!("Preparing {target}…"),
            FooterPresentation::Error { message } => format!("Error: {message}"),
        };
        write_clipped(buffer, footer, footer.x, footer.y, &text, Style::default());
    }
}
