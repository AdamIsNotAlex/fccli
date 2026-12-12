//! Price and volume share direction, style and the same painted slot range.

use crate::{chart::PriceRange, model::Candle};
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Color, Style},
};

use super::{Plot, RenderPolicy, cells::set_cell};

impl Plot<'_> {
    pub(super) fn render_candles(&self, buffer: &mut Buffer) {
        let Self {
            layout,
            candles,
            geometry,
            range,
            policy,
        } = *self;
        let max_half = layout.main_plot.height.saturating_mul(2).saturating_sub(1);
        for (index, candle) in candles.iter().enumerate() {
            let Some(slot) = geometry.slot(index) else {
                continue;
            };
            if candle.low() > range.high || candle.high() < range.low {
                continue;
            }
            let high = price_half(candle.high(), range, layout.main_plot);
            let low = price_half(candle.low(), range, layout.main_plot);
            let direction = direction(candle);
            let body_intersects = candle.open().min(candle.close()) <= range.high
                && candle.open().max(candle.close()) >= range.low;
            let body = body_intersects.then(|| {
                let open = price_half(candle.open(), range, layout.main_plot);
                let close = price_half(candle.close(), range, layout.main_plot);
                (open.min(close), open.max(close))
            });
            let style = price_candle_style(direction, policy);

            for relative_row in high / 2..=low / 2 {
                let upper = relative_row.saturating_mul(2).min(max_half);
                let lower = upper.saturating_add(1).min(max_half);
                let upper_weight = half_weight(upper, high, low, body, direction);
                let lower_weight = half_weight(lower, high, low, body, direction);
                let y = layout.main_plot.y.saturating_add(relative_row);
                let body_overlaps =
                    upper_weight == StrokeWeight::Heavy || lower_weight == StrokeWeight::Heavy;
                if direction != Direction::Doji
                    && let Some(body_edge) = body_edge_glyph(upper_weight, lower_weight)
                {
                    for x in slot.painted_range() {
                        let x = x as u16;
                        if x != slot.center() {
                            set_cell(buffer, x, y, body_edge, style);
                        }
                    }
                }
                let symbol = if policy == RenderPolicy::StyleFree
                    && body_overlaps
                    && direction != Direction::Doji
                {
                    Some(body_symbol(direction))
                } else {
                    half_cell_glyph(upper_weight, lower_weight)
                };
                if let Some(symbol) = symbol {
                    set_cell(buffer, slot.center(), y, symbol, style);
                }
            }
            if direction == Direction::Doji && body_intersects {
                let row = layout
                    .main_plot
                    .y
                    .saturating_add(price_half(candle.open(), range, layout.main_plot) / 2);
                for x in slot.painted_range() {
                    set_cell(buffer, x as u16, row, "━", style);
                }
            }
        }
    }

    pub(super) fn render_volume(&self, buffer: &mut Buffer) {
        let Self {
            layout,
            candles,
            geometry,
            policy,
            ..
        } = *self;
        let maximum = candles
            .iter()
            .map(Candle::base_volume)
            .fold(0.0_f64, f64::max);
        if maximum <= 0.0 || layout.volume.height == 0 {
            return;
        }
        for (index, candle) in candles.iter().enumerate() {
            if candle.base_volume() <= 0.0 {
                continue;
            }
            let Some(slot) = geometry.slot(index) else {
                continue;
            };
            let scaled = candle.base_volume() / maximum * f64::from(layout.volume.height);
            let height = (scaled.ceil() as u16).clamp(1, layout.volume.height);
            let start = layout.volume.bottom().saturating_sub(height);
            let direction = direction(candle);
            let symbol = volume_symbol(direction, policy);
            let style = price_candle_style(direction, policy);
            for y in start..layout.volume.bottom() {
                for x in slot.painted_range() {
                    set_cell(buffer, x as u16, y, symbol, style);
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Direction {
    Bull,
    Bear,
    Doji,
}

fn direction(candle: &Candle) -> Direction {
    if candle.close() > candle.open() {
        Direction::Bull
    } else if candle.close() < candle.open() {
        Direction::Bear
    } else {
        Direction::Doji
    }
}

fn body_symbol(direction: Direction) -> &'static str {
    match direction {
        Direction::Bull => "█",
        Direction::Bear => "▓",
        Direction::Doji => "━",
    }
}

fn price_candle_style(direction: Direction, policy: RenderPolicy) -> Style {
    if policy == RenderPolicy::StyleFree {
        return Style::default();
    }
    match direction {
        Direction::Bull => Style::default().fg(Color::Rgb(52, 208, 88)),
        Direction::Bear => Style::default().fg(Color::Rgb(234, 74, 90)),
        Direction::Doji => Style::default(),
    }
}

fn volume_symbol(direction: Direction, policy: RenderPolicy) -> &'static str {
    if policy == RenderPolicy::Color {
        "█"
    } else {
        body_symbol(direction)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StrokeWeight {
    None,
    Light,
    Heavy,
}

fn half_weight(
    half: u16,
    high: u16,
    low: u16,
    body: Option<(u16, u16)>,
    direction: Direction,
) -> StrokeWeight {
    if half < high || half > low {
        StrokeWeight::None
    } else if direction != Direction::Doji
        && body.is_some_and(|(body_top, body_bottom)| half >= body_top && half <= body_bottom)
    {
        StrokeWeight::Heavy
    } else {
        StrokeWeight::Light
    }
}

fn half_cell_glyph(upper: StrokeWeight, lower: StrokeWeight) -> Option<&'static str> {
    match (upper, lower) {
        (StrokeWeight::None, StrokeWeight::None) => None,
        (StrokeWeight::Light, StrokeWeight::Light) => Some("│"),
        (StrokeWeight::Heavy, StrokeWeight::Heavy) => Some("┃"),
        (StrokeWeight::None, StrokeWeight::Light) => Some("╷"),
        (StrokeWeight::Light, StrokeWeight::None) => Some("╵"),
        (StrokeWeight::None, StrokeWeight::Heavy) => Some("╻"),
        (StrokeWeight::Heavy, StrokeWeight::None) => Some("╹"),
        (StrokeWeight::Light, StrokeWeight::Heavy) => Some("╽"),
        (StrokeWeight::Heavy, StrokeWeight::Light) => Some("╿"),
    }
}

fn body_edge_glyph(upper: StrokeWeight, lower: StrokeWeight) -> Option<&'static str> {
    match (upper == StrokeWeight::Heavy, lower == StrokeWeight::Heavy) {
        (false, false) => None,
        (true, false) => Some("▀"),
        (false, true) => Some("▄"),
        (true, true) => Some("█"),
    }
}

fn price_half(value: f64, range: PriceRange, rect: Rect) -> u16 {
    let half_rows = rect.height.saturating_mul(2);
    if half_rows <= 1 || !value.is_finite() || range.span() <= 0.0 {
        return 0;
    }
    let fraction = ((range.high - value) / range.span()).clamp(0.0, 1.0);
    (fraction * f64::from(half_rows - 1)).round() as u16
}
