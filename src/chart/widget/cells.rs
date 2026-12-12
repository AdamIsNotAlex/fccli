//! Clipped Ratatui cell operations.

use ratatui::{
    buffer::Buffer,
    layout::{Position, Rect},
    style::Style,
};

pub(super) fn clear_rect(rect: Rect, buffer: &mut Buffer) {
    for y in rect.y..rect.bottom() {
        for x in rect.x..rect.right() {
            set_cell(buffer, x, y, " ", Style::default());
        }
    }
}

pub(super) fn fill_overlay_row(
    buffer: &mut Buffer,
    rect: Rect,
    y: u16,
    symbol: &str,
    style: Style,
) {
    if y < rect.y || y >= rect.bottom() {
        return;
    }
    for x in rect.x..rect.right() {
        set_overlay_cell(buffer, x, y, symbol, style);
    }
}

pub(super) fn set_overlay_cell(buffer: &mut Buffer, x: u16, y: u16, symbol: &str, style: Style) {
    if buffer
        .cell(Position::new(x, y))
        .is_some_and(|cell| is_price_candle_glyph(cell.symbol()))
    {
        return;
    }
    set_cell(buffer, x, y, symbol, style);
}

fn is_price_candle_glyph(symbol: &str) -> bool {
    matches!(
        symbol,
        "│" | "┃" | "╷" | "╵" | "╻" | "╹" | "╽" | "╿" | "█" | "▓" | "▀" | "▄" | "━"
    )
}

pub(super) fn fill_row(buffer: &mut Buffer, rect: Rect, y: u16, symbol: &str, style: Style) {
    if y < rect.y || y >= rect.bottom() {
        return;
    }
    for x in rect.x..rect.right() {
        set_cell(buffer, x, y, symbol, style);
    }
}

pub(super) fn write_padded_row(buffer: &mut Buffer, rect: Rect, y: u16, text: &str, style: Style) {
    if y < rect.y || y >= rect.bottom() {
        return;
    }
    let width = usize::from(rect.width);
    let clipped: String = text.chars().take(width).collect();
    let padded = format!("{clipped:<width$}");
    write_clipped(buffer, rect, rect.x, y, &padded, style);
}

pub(super) fn write_clipped(
    buffer: &mut Buffer,
    rect: Rect,
    x: u16,
    y: u16,
    text: &str,
    style: Style,
) {
    if y < rect.y || y >= rect.bottom() || x >= rect.right() {
        return;
    }
    let mut column = x.max(rect.x);
    for character in text.chars() {
        if column >= rect.right() {
            break;
        }
        let mut encoded = [0_u8; 4];
        set_cell(
            buffer,
            column,
            y,
            character.encode_utf8(&mut encoded),
            style,
        );
        column = column.saturating_add(1);
    }
}

pub(super) fn set_cell(buffer: &mut Buffer, x: u16, y: u16, symbol: &str, style: Style) {
    if let Some(cell) = buffer.cell_mut(Position::new(x, y)) {
        cell.reset();
        cell.set_symbol(symbol).set_style(style);
    }
}
