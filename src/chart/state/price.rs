//! Price-axis behavior, including manual ranges and bounded auto scaling.

use std::ops::Range;

use super::ChartViewState;
use crate::model::{CHART_PRICE_MAX, CandleSeries};

const Y_ZOOM_IN: f64 = 0.8;
const Y_ZOOM_OUT: f64 = 1.25;
const Y_PAN_FRACTION: f64 = 0.10;
const AUTO_Y_PADDING: f64 = 0.05;
const EPSILON_SCALE: f64 = 1.0 / ((1_u64 << 40) as f64);
const MAX_MANUAL_SPAN: f64 = 1.10 * (2.0 * CHART_PRICE_MAX);

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PriceRange {
    pub low: f64,
    pub high: f64,
}

impl PriceRange {
    #[must_use]
    pub fn span(self) -> f64 {
        self.high - self.low
    }

    #[must_use]
    pub fn center(self) -> f64 {
        self.low + self.span() * 0.5
    }
}

impl ChartViewState {
    pub fn pan_y_up(&mut self) {
        self.pan_y_by_fraction(Y_PAN_FRACTION);
    }

    pub fn pan_y_down(&mut self) {
        self.pan_y_by_fraction(-Y_PAN_FRACTION);
    }

    /// Pans the manual price range by a fraction of its current span.
    pub(in crate::chart) fn pan_y_by_fraction(&mut self, fraction: f64) {
        if !fraction.is_finite() {
            return;
        }
        let Some(view) = self.viewport_mut_internal() else {
            return;
        };
        let delta = view.y_range.span() * fraction;
        if let Some(candidate) =
            normalized_manual_range(view.y_range.low + delta, view.y_range.high + delta)
        {
            view.y_range = candidate;
            view.auto_y = false;
        }
    }

    pub fn zoom_y_in(&mut self) {
        self.zoom_y_by_factor(Y_ZOOM_IN);
    }

    pub fn zoom_y_out(&mut self) {
        self.zoom_y_by_factor(Y_ZOOM_OUT);
    }

    pub fn zoom_y_by_factor(&mut self, factor: f64) {
        if !factor.is_finite() || factor <= 0.0 {
            return;
        }
        let Some(view) = self.viewport_mut_internal() else {
            return;
        };
        let previous = view.y_range;
        if let Some(candidate) = zoomed_manual_range(previous, factor) {
            view.y_range = candidate;
            view.auto_y = false;
        }
    }

    /// Zooms the manual price range around a fixed price.
    pub(in crate::chart) fn zoom_y_at(&mut self, factor: f64, anchor_price: f64) {
        if !factor.is_finite() || factor <= 0.0 || !anchor_price.is_finite() {
            return;
        }
        let Some(view) = self.viewport_mut_internal() else {
            return;
        };
        let span = view.y_range.span();
        if !span.is_finite() || span <= 0.0 {
            return;
        }
        let ratio = ((anchor_price - view.y_range.low) / span).clamp(0.0, 1.0);
        let Some(zoomed) = zoomed_manual_range(view.y_range, factor) else {
            return;
        };
        let next_span = zoomed.span();
        let low = anchor_price - next_span * ratio;
        if let Some(candidate) = normalized_manual_range(low, low + next_span) {
            view.y_range = candidate;
            view.auto_y = false;
        }
    }
}

#[must_use]
pub fn auto_y_range(candles: &CandleSeries, range: Range<usize>) -> PriceRange {
    const EMPTY: PriceRange = PriceRange {
        low: -EPSILON_SCALE * 0.5,
        high: EPSILON_SCALE * 0.5,
    };
    let Some(mut visible) = candles.range(range) else {
        return EMPTY;
    };
    let Some(first) = visible.next() else {
        return EMPTY;
    };
    let mut low = first.low();
    let mut high = first.high();
    for candle in visible {
        low = low.min(candle.low());
        high = high.max(candle.high());
    }
    padded_range(low, high)
}

fn padded_range(low: f64, high: f64) -> PriceRange {
    let epsilon = price_epsilon(low, high);
    let raw = high - low;
    if raw.is_finite() && raw > epsilon {
        normalized_auto_range(
            low - AUTO_Y_PADDING * raw,
            high + AUTO_Y_PADDING * raw,
            epsilon,
        )
    } else {
        let center = low * 0.5 + high * 0.5;
        normalized_auto_range(center - epsilon * 0.5, center + epsilon * 0.5, epsilon)
    }
}

fn price_epsilon(low: f64, high: f64) -> f64 {
    low.abs()
        .max(high.abs())
        .max(1.0)
        .mul_add(EPSILON_SCALE, 0.0)
        .max(f64::MIN_POSITIVE)
}

fn normalized_auto_range(low: f64, high: f64, epsilon: f64) -> PriceRange {
    if low.is_finite() && high.is_finite() && high > low {
        return PriceRange { low, high };
    }
    let center = (low.clamp(-CHART_PRICE_MAX, CHART_PRICE_MAX) * 0.5)
        + (high.clamp(-CHART_PRICE_MAX, CHART_PRICE_MAX) * 0.5);
    PriceRange {
        low: center - epsilon * 0.5,
        high: center + epsilon * 0.5,
    }
}

fn normalized_manual_range(low: f64, high: f64) -> Option<PriceRange> {
    if !low.is_finite() || !high.is_finite() {
        return None;
    }
    let center = low * 0.5 + high * 0.5;
    let epsilon = price_epsilon(low, high);
    let raw_span = high - low;
    let span = if raw_span.is_finite() {
        raw_span.clamp(epsilon, MAX_MANUAL_SPAN)
    } else {
        MAX_MANUAL_SPAN
    };
    let half = span * 0.5;
    let max_center = CHART_PRICE_MAX + half;
    let center = center.clamp(-max_center, max_center);
    let range = PriceRange {
        low: center - half,
        high: center + half,
    };
    (range.low.is_finite() && range.high.is_finite() && range.high > range.low).then_some(range)
}

fn zoomed_manual_range(range: PriceRange, factor: f64) -> Option<PriceRange> {
    let span = range.span();
    if !span.is_finite() || span <= 0.0 || !range.center().is_finite() {
        return None;
    }
    let epsilon = price_epsilon(range.low, range.high);
    let target_span = if factor >= MAX_MANUAL_SPAN / span {
        MAX_MANUAL_SPAN
    } else if factor <= epsilon / span {
        epsilon
    } else {
        span * factor
    };
    let half = target_span * 0.5;
    normalized_manual_range(range.center() - half, range.center() + half)
}
