//! Time-axis pan, anchor placement and zoom on equal-width candle slots.

use super::{
    ChartViewState, ChartViewport, logical_center_index, refresh_open_time_and_auto_y,
    right_index_for_center,
};
use crate::model::CandleSeries;

const X_PAN_FRACTION: f64 = 0.05;

impl ChartViewState {
    #[must_use]
    pub fn min_visible_count(series_len: usize, plot_width: usize) -> usize {
        series_len.min(plot_width).min(10)
    }

    pub fn pan_x_older(&mut self, candles: &CandleSeries) {
        self.pan_x(candles, false);
    }

    pub fn pan_x_newer(&mut self, candles: &CandleSeries) {
        self.pan_x(candles, true);
    }

    fn pan_x(&mut self, candles: &CandleSeries, newer: bool) {
        let Some(view) = self.viewport() else { return };
        let step = (view.visible_count as f64 * X_PAN_FRACTION).ceil().max(1.0) as isize;
        self.pan_x_by_candles(candles, if newer { step } else { -step });
    }

    /// Pans by an exact candle count; positive values move toward newer data.
    pub(in crate::chart) fn pan_x_by_candles(&mut self, candles: &CandleSeries, delta: isize) {
        let Some(view) = self.viewport_mut_internal() else {
            return;
        };
        let minimum_right = view.visible_count - 1;
        view.right_index = if delta >= 0 {
            view.right_index
                .saturating_add(delta.unsigned_abs())
                .min(candles.len() - 1)
        } else {
            view.right_index
                .saturating_sub(delta.unsigned_abs())
                .max(minimum_right)
        };
        view.follow_live = view.right_index + 1 == candles.len();
        refresh_open_time_and_auto_y(view, candles);
    }

    /// Moves to the next wider integer candle-slot cadence.
    pub fn zoom_x_in(&mut self, candles: &CandleSeries, plot_width: usize) {
        assert!(plot_width > 0, "plot_width must be positive");
        let Some(view) = self.viewport_mut_internal() else {
            return;
        };
        let minimum = Self::min_visible_count(candles.len(), plot_width);
        if view.visible_count <= minimum {
            return;
        }
        let maximum = candles.len().min(plot_width);
        let next_slot_width = plot_width / view.visible_count + 1;
        let next = (plot_width / next_slot_width).clamp(minimum, maximum);
        set_centered_visible_count(view, candles, next);
    }

    /// Moves to the next narrower integer candle-slot cadence.
    pub fn zoom_x_out(&mut self, candles: &CandleSeries, plot_width: usize) {
        assert!(plot_width > 0, "plot_width must be positive");
        let Some(view) = self.viewport_mut_internal() else {
            return;
        };
        let maximum = candles.len().min(plot_width);
        if view.visible_count >= maximum {
            return;
        }
        let minimum = Self::min_visible_count(candles.len(), plot_width);
        let next_slot_width = plot_width / (view.visible_count + 1);
        let next = (plot_width / next_slot_width).clamp(minimum, maximum);
        set_centered_visible_count(view, candles, next);
    }

    /// Snaps a requested zoom factor to the nearest equal-width slot cadence.
    pub fn zoom_x_by_factor(&mut self, candles: &CandleSeries, plot_width: usize, factor: f64) {
        assert!(plot_width > 0, "plot_width must be positive");
        if !factor.is_finite() || factor <= 0.0 {
            return;
        }
        let Some(view) = self.viewport_mut_internal() else {
            return;
        };
        let next = scaled_count(view.visible_count, candles.len(), plot_width, factor);
        set_centered_visible_count(view, candles, next);
    }

    /// Zooms X around a fixed candle rather than the viewport center.
    pub(in crate::chart) fn zoom_x_at(
        &mut self,
        candles: &CandleSeries,
        plot_width: usize,
        factor: f64,
        anchor_open_time: i64,
    ) {
        assert!(plot_width > 0, "plot_width must be positive");
        if !factor.is_finite() || factor <= 0.0 {
            return;
        }
        let Some(anchor_index) = candles.index_of_open_time(anchor_open_time) else {
            return;
        };
        let Some(view) = self.viewport_mut_internal() else {
            return;
        };
        let old_left = view.right_index + 1 - view.visible_count;
        let anchor_offset = anchor_index
            .saturating_sub(old_left)
            .min(view.visible_count - 1);
        let next = scaled_count(view.visible_count, candles.len(), plot_width, factor);
        if next == view.visible_count {
            return;
        }
        let scaled_offset =
            round_ties_away(anchor_offset as f64 * next as f64 / view.visible_count as f64)
                .min(next - 1);
        let left = anchor_index.saturating_sub(scaled_offset);
        view.visible_count = next;
        view.right_index = left
            .saturating_add(next - 1)
            .min(candles.len() - 1)
            .max(next - 1);
        view.follow_live = view.right_index + 1 == candles.len();
        refresh_open_time_and_auto_y(view, candles);
    }

    /// Places a fixed candle in the requested visible slot after interaction
    /// geometry has changed. The slot is clamped only when a series boundary
    /// makes the exact placement impossible.
    pub(in crate::chart) fn align_x_anchor(
        &mut self,
        candles: &CandleSeries,
        anchor_open_time: i64,
        visible_slot: usize,
    ) {
        let Some(anchor_index) = candles.index_of_open_time(anchor_open_time) else {
            return;
        };
        let Some(view) = self.viewport_mut_internal() else {
            return;
        };
        let visible_slot = visible_slot.min(view.visible_count - 1);
        let maximum_left = candles.len() - view.visible_count;
        let left = anchor_index.saturating_sub(visible_slot).min(maximum_left);
        view.right_index = left + view.visible_count - 1;
        view.follow_live = view.right_index + 1 == candles.len();
        refresh_open_time_and_auto_y(view, candles);
    }
}

fn scaled_count(current: usize, total: usize, plot_width: usize, factor: f64) -> usize {
    let minimum = ChartViewState::min_visible_count(total, plot_width);
    let maximum = total.min(plot_width);
    let target = round_ties_away(current as f64 * factor).clamp(minimum, maximum);
    closest_uniform_visible_count(plot_width, target, current, minimum, maximum)
}

/// Chooses the `floor(plot_width / slot_width)` level nearest a requested
/// candle count. Direction breaks exact ties so a drag never reverses itself.
fn closest_uniform_visible_count(
    plot_width: usize,
    target: usize,
    current: usize,
    minimum: usize,
    maximum: usize,
) -> usize {
    debug_assert!(0 < minimum && minimum <= target && target <= maximum);
    debug_assert!(maximum <= plot_width);
    if target == current {
        return current;
    }

    let floor_pitch = plot_width / target;
    let ceil_pitch = plot_width.div_ceil(target);
    let at_or_above = (plot_width / floor_pitch).clamp(minimum, maximum);
    let at_or_below = (plot_width / ceil_pitch).clamp(minimum, maximum);
    let above_distance = at_or_above.abs_diff(target);
    let below_distance = at_or_below.abs_diff(target);
    let nearest = if above_distance < below_distance {
        at_or_above
    } else if below_distance < above_distance {
        at_or_below
    } else if target < current {
        at_or_below.min(at_or_above)
    } else {
        at_or_below.max(at_or_above)
    };

    if target < current {
        nearest.min(current)
    } else {
        nearest.max(current)
    }
}

fn set_centered_visible_count(
    view: &mut ChartViewport,
    candles: &CandleSeries,
    visible_count: usize,
) {
    if visible_count == view.visible_count {
        return;
    }
    let was_following = view.follow_live;
    let anchor_index = logical_center_index(view);
    view.visible_count = visible_count;
    if was_following {
        view.right_index = candles.len() - 1;
        view.follow_live = true;
    } else {
        view.right_index = right_index_for_center(anchor_index, visible_count, candles.len());
        view.follow_live = view.right_index + 1 == candles.len();
    }
    refresh_open_time_and_auto_y(view, candles);
}

fn round_ties_away(value: f64) -> usize {
    value.round().max(0.0) as usize
}
