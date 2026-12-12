//! Retained viewport and its anchors across resizes and series mutations.

mod price;
mod time;

pub use price::{PriceRange, auto_y_range};

use crate::model::{CandleSeries, MutationSummary};
use std::ops::Range;

#[derive(Clone, Debug, PartialEq)]
pub enum InteractiveChartState {
    LayoutPending,
    Ready(ChartViewState),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CoordinateHover {
    pub open_time: i64,
    pub price: f64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DragKind {
    Plot,
    PriceAxis,
    TimeAxis,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ActiveDrag {
    pub kind: DragKind,
    pub anchor_open_time: Option<i64>,
    pub anchor_price: Option<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ChartViewState {
    Empty,
    Data(ChartViewport),
}

#[derive(Clone, Debug, PartialEq)]
pub struct ChartViewport {
    visible_count: usize,
    right_index: usize,
    right_open_time: i64,
    follow_live: bool,
    auto_y: bool,
    y_range: PriceRange,
    coordinate_hover: Option<CoordinateHover>,
    active_drag: Option<ActiveDrag>,
}

impl ChartViewport {
    #[must_use]
    pub const fn visible_count(&self) -> usize {
        self.visible_count
    }

    #[must_use]
    pub const fn right_index(&self) -> usize {
        self.right_index
    }

    #[must_use]
    pub const fn right_open_time(&self) -> i64 {
        self.right_open_time
    }

    #[must_use]
    pub const fn follows_live(&self) -> bool {
        self.follow_live
    }

    #[must_use]
    pub const fn auto_y(&self) -> bool {
        self.auto_y
    }

    #[must_use]
    pub const fn y_range(&self) -> PriceRange {
        self.y_range
    }

    #[must_use]
    pub const fn coordinate_hover(&self) -> Option<CoordinateHover> {
        self.coordinate_hover
    }

    #[must_use]
    pub const fn active_drag(&self) -> Option<ActiveDrag> {
        self.active_drag
    }
}

impl ChartViewState {
    #[must_use]
    pub fn snapshot(candles: &CandleSeries, plot_width: usize) -> Self {
        Self::initialize(candles, plot_width, false)
    }

    #[must_use]
    pub fn interactive(candles: &CandleSeries, plot_width: usize) -> Self {
        Self::initialize(candles, plot_width, true)
    }

    fn initialize(candles: &CandleSeries, plot_width: usize, interactive: bool) -> Self {
        assert!(plot_width > 0, "plot_width must be positive");
        if candles.is_empty() {
            return Self::Empty;
        }
        let len = candles.len();
        let visible_count = if interactive {
            if len < 10 {
                len.min(plot_width)
            } else {
                let half_width = plot_width / 2;
                len.min(plot_width).min(10_usize.max(half_width))
            }
        } else {
            len.min(plot_width)
        };
        let right_index = len - 1;
        let y_range = auto_y_range(candles, right_index + 1 - visible_count..right_index + 1);
        Self::Data(ChartViewport {
            visible_count,
            right_index,
            right_open_time: candles
                .get(right_index)
                .expect("new viewport right edge is in the series")
                .open_time(),
            follow_live: true,
            auto_y: true,
            y_range,
            coordinate_hover: None,
            active_drag: None,
        })
    }

    #[must_use]
    pub fn viewport(&self) -> Option<&ChartViewport> {
        match self {
            Self::Empty => None,
            Self::Data(view) => Some(view),
        }
    }

    pub fn set_coordinate_hover(&mut self, candles: &CandleSeries, hover: Option<CoordinateHover>) {
        let visible = self.visible_range();
        let checked = hover.filter(|hover| {
            hover.price.is_finite()
                && candles
                    .index_of_open_time(hover.open_time)
                    .is_some_and(|index| visible.contains(&index))
        });
        let Some(view) = self.viewport_mut_internal() else {
            return;
        };
        view.coordinate_hover = checked;
    }

    pub fn set_active_drag(&mut self, candles: &CandleSeries, drag: Option<ActiveDrag>) {
        let visible = self.visible_range();
        let checked = drag.filter(|drag| {
            drag.anchor_price.is_none_or(f64::is_finite)
                && drag.anchor_open_time.is_none_or(|open_time| {
                    candles
                        .index_of_open_time(open_time)
                        .is_some_and(|index| visible.contains(&index))
                })
        });
        let Some(view) = self.viewport_mut_internal() else {
            return;
        };
        view.active_drag = checked;
    }

    fn viewport_mut_internal(&mut self) -> Option<&mut ChartViewport> {
        match self {
            Self::Empty => None,
            Self::Data(view) => Some(view),
        }
    }

    #[must_use]
    pub fn visible_range(&self) -> Range<usize> {
        let Some(view) = self.viewport() else {
            return 0..0;
        };
        let end = view.right_index.saturating_add(1);
        end.saturating_sub(view.visible_count)..end
    }

    pub fn end(&mut self, candles: &CandleSeries) {
        let Some(view) = self.viewport_mut_internal() else {
            return;
        };
        view.right_index = candles.len() - 1;
        view.follow_live = true;
        refresh_open_time_and_auto_y(view, candles);
    }

    pub fn reset(&mut self, candles: &CandleSeries, plot_width: usize) {
        *self = Self::interactive(candles, plot_width);
    }

    pub fn resize(&mut self, candles: &CandleSeries, plot_width: usize) {
        assert!(plot_width > 0, "plot_width must be positive");
        let Some(view) = self.viewport_mut_internal() else {
            return;
        };
        let was_following = view.follow_live;
        let center_open_time = candles
            .get(logical_center_index(view))
            .expect("viewport center is in the series")
            .open_time();
        view.visible_count = view.visible_count.min(candles.len()).min(plot_width).max(1);
        if was_following {
            view.right_index = candles.len() - 1;
            view.follow_live = true;
        } else {
            let center_index = candles
                .index_of_open_time(center_open_time)
                .unwrap_or_else(|| insertion_index(candles, center_open_time));
            view.right_index =
                right_index_for_center(center_index, view.visible_count, candles.len());
            view.follow_live = false;
        }
        refresh_open_time_and_auto_y(view, candles);
    }

    pub fn apply_mutation(
        &mut self,
        candles: &CandleSeries,
        summary: &MutationSummary,
        plot_width: usize,
    ) {
        assert!(plot_width > 0, "plot_width must be positive");
        if candles.is_empty() {
            *self = Self::Empty;
            return;
        }
        let Some(view) = self.viewport_mut_internal() else {
            *self = Self::interactive(candles, plot_width);
            return;
        };
        let was_following = view.follow_live;
        let old_anchor_index = logical_center_index(view);
        view.visible_count = view.visible_count.min(candles.len()).min(plot_width).max(1);
        if was_following {
            view.right_index = candles.len() - 1;
            view.follow_live = true;
        } else {
            let anchor_index = resolve_mutation_anchor(candles, summary, old_anchor_index);
            view.right_index =
                right_index_for_center(anchor_index, view.visible_count, candles.len());
            view.follow_live = false;
        }
        view.coordinate_hover = None;
        view.active_drag = None;
        refresh_open_time_and_auto_y(view, candles);
    }
}

fn refresh_open_time_and_auto_y(view: &mut ChartViewport, candles: &CandleSeries) {
    view.right_open_time = candles
        .get(view.right_index)
        .expect("viewport right edge is in the series")
        .open_time();
    if view.auto_y {
        let end = view.right_index + 1;
        view.y_range = auto_y_range(candles, end - view.visible_count..end);
    }
}

fn logical_center_index(view: &ChartViewport) -> usize {
    let left = view.right_index + 1 - view.visible_count;
    left + view.visible_count / 2
}

fn right_index_for_center(center_index: usize, visible_count: usize, series_len: usize) -> usize {
    let cells_right = visible_count - 1 - visible_count / 2;
    center_index
        .saturating_add(cells_right)
        .min(series_len - 1)
        .max(visible_count - 1)
}

fn insertion_index(candles: &CandleSeries, open_time: i64) -> usize {
    candles
        .iter()
        .position(|candle| candle.open_time() >= open_time)
        .unwrap_or_else(|| candles.len() - 1)
}

fn resolve_mutation_anchor(
    candles: &CandleSeries,
    summary: &MutationSummary,
    old_anchor_index: usize,
) -> usize {
    if let Some(mapped) = summary.old_to_new.map(old_anchor_index)
        && mapped < candles.len()
    {
        return mapped;
    }
    summary
        .resolved
        .iter()
        .find_map(|resolved| {
            (resolved.final_index < candles.len()
                && candles
                    .get(resolved.final_index)
                    .is_some_and(|candle| candle.open_time() == resolved.open_time))
            .then_some(resolved.final_index)
        })
        .unwrap_or_else(|| old_anchor_index.min(candles.len() - 1))
}

/// Computes a repeated zoom multiplier without ever overflowing.
#[must_use]
pub fn bounded_zoom_factor(base: f64, steps: usize, limit: f64) -> f64 {
    if !base.is_finite() || base <= 0.0 || !limit.is_finite() || limit < 1.0 || steps == 0 {
        return 1.0;
    }
    if base == 1.0 {
        return 1.0;
    }
    if base < 1.0 {
        let lower_bound = limit.recip();
        let maximum_steps = (lower_bound.ln() / base.ln()).floor().max(0.0) as usize;
        let mut applied_steps = steps.min(maximum_steps);
        let mut factor = base.powf(applied_steps as f64);

        // Correct logarithm/power rounding at the boundary without walking the
        // requested steps or evaluating the first crossing (possibly underflowing) power.
        while factor < lower_bound {
            factor /= base;
            applied_steps = applied_steps.saturating_sub(1);
        }
        while applied_steps < steps && factor >= lower_bound / base {
            factor *= base;
            applied_steps += 1;
        }
        return factor;
    }

    let power_within_limit = |mut exponent: usize| {
        let mut result = 1.0;
        let mut power = base;
        let mut power_exceeds_limit = false;

        while exponent != 0 {
            if exponent & 1 == 1 {
                if power_exceeds_limit || result > limit / power {
                    return None;
                }
                result *= power;
                if !result.is_finite() || result > limit {
                    return None;
                }
            }

            exponent >>= 1;
            if exponent != 0 {
                if power_exceeds_limit || power > limit / power {
                    power_exceeds_limit = true;
                } else {
                    power *= power;
                }
            }
        }

        Some(result)
    };

    let mut lower = 0;
    let mut upper = steps;
    while lower < upper {
        let middle = lower + (upper - lower).div_ceil(2);
        if power_within_limit(middle).is_some() {
            lower = middle;
        } else {
            upper = middle - 1;
        }
    }

    power_within_limit(lower).unwrap_or(1.0)
}
