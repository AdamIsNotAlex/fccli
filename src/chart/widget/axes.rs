//! Grid, time and price axes and overlays. Overlay strokes leave candle
//! glyphs visible in the plot.

use crate::{
    chart::{
        PriceRange, format::compact_price, format_utc_timestamp, price_ticks,
        select_utc_labels_indexed, utc_label_format,
    },
    model::Candle,
};
use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Color, Style},
};

use super::{
    CurrentPriceFreshness, Plot, RenderPolicy, RendererSnapshot,
    cells::{fill_overlay_row, fill_row, set_overlay_cell, write_clipped, write_padded_row},
};

impl Plot<'_> {
    pub(super) fn render_grid_and_price_axis(&self, buffer: &mut Buffer) {
        let Self {
            layout,
            range,
            policy,
            ..
        } = *self;
        let ticks = price_ticks(
            range.low,
            range.high,
            layout.main_plot.height,
            layout.price_axis.width,
        );
        let grid_style = if policy == RenderPolicy::Color {
            Style::default().fg(Color::DarkGray)
        } else {
            Style::default()
        };
        for tick in ticks {
            let y = price_row(tick.value, range, layout.main_plot);
            fill_row(buffer, layout.main_plot, y, "─", grid_style);
            write_padded_row(buffer, layout.price_axis, y, &tick.label, Style::default());
        }
    }

    pub(super) fn render_utc_axis(&self, buffer: &mut Buffer) {
        let Self {
            layout,
            candles,
            geometry,
            ..
        } = *self;
        for label in select_utc_labels_indexed(
            candles.len(),
            |index| candles.get(index).map(Candle::open_time),
            |index| geometry.center(index),
            layout.utc_axis.x,
            layout.utc_axis.width,
        ) {
            write_clipped(
                buffer,
                layout.utc_axis,
                label.x,
                layout.utc_axis.y,
                &label.text,
                Style::default(),
            );
        }
    }

    pub(super) fn render_current_price(&self, snapshot: &RendererSnapshot, buffer: &mut Buffer) {
        let Self {
            layout,
            range,
            policy,
            ..
        } = *self;
        let Some(price) = snapshot.candles.last().map(Candle::close) else {
            return;
        };
        if !price.is_finite() || price < range.low || price > range.high {
            return;
        }

        let (symbol, color) = match snapshot.current_price_freshness {
            CurrentPriceFreshness::Fresh => ("┄", Color::Cyan),
            CurrentPriceFreshness::Stale => ("╌", Color::DarkGray),
        };
        let style = if policy == RenderPolicy::Color {
            Style::default().fg(color)
        } else {
            Style::default()
        };

        let y = price_row(price, range, layout.main_plot);
        fill_overlay_row(buffer, layout.main_plot, y, symbol, style);
        fill_row(buffer, layout.gutter, y, symbol, style);
        let label = compact_price(price);
        write_padded_row(buffer, layout.price_axis, y, &label, style);
    }

    pub(super) fn render_crosshair(&self, index: usize, price: f64, buffer: &mut Buffer) {
        let Self {
            layout,
            geometry,
            range,
            policy,
            ..
        } = *self;
        let candle = &self.candles[index];
        let utc_format = utc_label_format(
            self.candles.first().map_or(0, Candle::open_time),
            self.candles.last().map_or(0, Candle::open_time),
        );
        let Some(x) = geometry.center(index) else {
            return;
        };
        let y = price_row(price, range, layout.main_plot);
        let style = if policy == RenderPolicy::Color {
            Style::default().fg(Color::Yellow)
        } else {
            Style::default()
        };
        for row in layout.main_plot.y..layout.main_plot.bottom() {
            set_overlay_cell(buffer, x, row, "┆", style);
        }
        fill_overlay_row(buffer, layout.main_plot, y, "┄", style);
        fill_row(buffer, layout.gutter, y, "┄", style);
        set_overlay_cell(buffer, x, y, "┼", style);

        let overlay_style = if policy == RenderPolicy::Color {
            Style::default().fg(Color::Black).bg(Color::Yellow)
        } else {
            Style::default()
        };
        if let Some(label) = format_utc_timestamp(candle.open_time(), utc_format)
            && let Ok(width) = u16::try_from(label.chars().count())
            && width <= layout.utc_axis.width
        {
            let desired = x.saturating_sub(width / 2);
            let max_start = layout.utc_axis.right().saturating_sub(width);
            let start = desired.clamp(layout.utc_axis.x, max_start);
            fill_row(
                buffer,
                layout.utc_axis,
                layout.utc_axis.y,
                " ",
                Style::default(),
            );
            write_clipped(
                buffer,
                layout.utc_axis,
                start,
                layout.utc_axis.y,
                &label,
                overlay_style,
            );
        }
        let label = compact_price(price);
        write_padded_row(buffer, layout.price_axis, y, &label, overlay_style);
    }
}

fn price_row(value: f64, range: PriceRange, rect: Rect) -> u16 {
    if rect.height <= 1 || !value.is_finite() || range.span() <= 0.0 {
        return rect.y;
    }
    let fraction = ((range.high - value) / range.span()).clamp(0.0, 1.0);
    rect.y
        .saturating_add((fraction * f64::from(rect.height - 1)).round() as u16)
}
