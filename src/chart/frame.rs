//! Terminal and plain text serialization shared by both chart modes.
//! The caller has already chosen the frame size and cursor position.

use std::io::Write;

use ratatui::{
    buffer::Buffer,
    style::{Color, Style},
};

use super::RenderPolicy;
use crate::error::{AppError, RenderError, SanitizedCause};

#[derive(Clone, Copy)]
pub(crate) enum FrameTarget {
    Terminal,
    Plain,
}

pub(crate) fn serialize_frame(
    buffer: &Buffer,
    target: FrameTarget,
    policy: RenderPolicy,
    output: &mut dyn Write,
) -> Result<(), AppError> {
    for y in buffer.area.y..buffer.area.bottom() {
        let mut active_style = Style::default();
        for x in buffer.area.x..buffer.area.right() {
            let cell = &buffer[(x, y)];
            if matches!(target, FrameTarget::Terminal) && policy == RenderPolicy::Color {
                let style = cell.style();
                if style != active_style {
                    write_ansi_style(output, style)?;
                    active_style = style;
                }
            }
            output
                .write_all(cell.symbol().as_bytes())
                .map_err(output_error)?;
        }
        if active_style != Style::default() {
            output.write_all(b"\x1b[0m").map_err(output_error)?;
        }
        match target {
            FrameTarget::Plain => output.write_all(b"\n").map_err(output_error)?,
            FrameTarget::Terminal if y + 1 < buffer.area.bottom() => {
                output.write_all(b"\r\n").map_err(output_error)?;
            }
            FrameTarget::Terminal => {}
        }
    }
    output.flush().map_err(output_error)?;
    Ok(())
}

fn write_ansi_style(output: &mut dyn Write, style: Style) -> Result<(), AppError> {
    output.write_all(b"\x1b[0m").map_err(output_error)?;
    if let Some(foreground) = style.fg {
        write_ansi_color(output, foreground, false)?;
    }
    if let Some(background) = style.bg {
        write_ansi_color(output, background, true)?;
    }
    Ok(())
}

fn write_ansi_color(
    output: &mut dyn Write,
    color: Color,
    background: bool,
) -> Result<(), AppError> {
    let base = if background { 40 } else { 30 };
    let bright_base = if background { 100 } else { 90 };
    match color {
        Color::Reset => write!(output, "\x1b[{}m", if background { 49 } else { 39 }),
        Color::Black => write!(output, "\x1b[{base}m"),
        Color::Red => write!(output, "\x1b[{}m", base + 1),
        Color::Green => write!(output, "\x1b[{}m", base + 2),
        Color::Yellow => write!(output, "\x1b[{}m", base + 3),
        Color::Blue => write!(output, "\x1b[{}m", base + 4),
        Color::Magenta => write!(output, "\x1b[{}m", base + 5),
        Color::Cyan => write!(output, "\x1b[{}m", base + 6),
        Color::Gray => write!(output, "\x1b[{}m", base + 7),
        Color::DarkGray => write!(output, "\x1b[{bright_base}m"),
        Color::LightRed => write!(output, "\x1b[{}m", bright_base + 1),
        Color::LightGreen => write!(output, "\x1b[{}m", bright_base + 2),
        Color::LightYellow => write!(output, "\x1b[{}m", bright_base + 3),
        Color::LightBlue => write!(output, "\x1b[{}m", bright_base + 4),
        Color::LightMagenta => write!(output, "\x1b[{}m", bright_base + 5),
        Color::LightCyan => write!(output, "\x1b[{}m", bright_base + 6),
        Color::White => write!(output, "\x1b[{}m", bright_base + 7),
        Color::Indexed(index) => write!(
            output,
            "\x1b[{};5;{index}m",
            if background { 48 } else { 38 }
        ),
        Color::Rgb(red, green, blue) => write!(
            output,
            "\x1b[{};2;{red};{green};{blue}m",
            if background { 48 } else { 38 }
        ),
    }
    .map_err(output_error)
}

pub(crate) fn output_error(_error: std::io::Error) -> AppError {
    RenderError::Output(SanitizedCause::Io).into()
}
