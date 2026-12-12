//! Header identity, status and hovered candle details.

use ratatui::{
    buffer::Buffer,
    layout::Rect,
    style::{Color, Style},
};
use std::{fmt, fmt::Write as _};

use super::{
    DisplayStatus, EMPTY_MESSAGE, RenderMode, RenderPolicy, RendererSnapshot, cells::write_clipped,
};
use crate::{
    chart::{format::compact_price, format_base_volume, format_utc_timestamp, utc_label_format},
    error::ProviderError,
    model::{Candle, ProcessBlocker, RateGateState},
};

pub(super) fn render_header(
    snapshot: &RendererSnapshot,
    header: Rect,
    policy: RenderPolicy,
    visible: &[Candle],
    hovered: Option<&Candle>,
    buffer: &mut Buffer,
) {
    if header.height == 0 {
        return;
    }
    let effective = effective_status(snapshot);
    let width = usize::from(header.width);
    let status_token_width = effective.token.len().min(width);
    let identity_gap = usize::from(status_token_width != 0 && status_token_width < width);
    let identity_budget = width
        .saturating_sub(status_token_width)
        .saturating_sub(identity_gap);
    let market = snapshot.instrument.market().display_label();
    let identity = header_identity(
        snapshot.instrument.provider().as_str(),
        market,
        snapshot.instrument.display_pair(),
        snapshot.timeframe.as_str(),
        identity_budget,
    );
    let gap = usize::from(!identity.is_empty() && status_token_width != 0);
    let status_width = width.saturating_sub(identity.len()).saturating_sub(gap);
    let status = effective.render(status_width);
    write_header_sides(
        buffer,
        header,
        header.y,
        &identity,
        &status,
        effective.style(policy),
    );

    if header.height < 2 {
        return;
    }
    let detail_candle = hovered
        .or_else(|| visible.last())
        .or_else(|| snapshot.candles.last());
    let time = hovered.and_then(|candle| {
        let first = visible.first()?;
        let last = visible.last()?;
        format_utc_timestamp(
            candle.open_time(),
            utc_label_format(first.open_time(), last.open_time()),
        )
    });
    let second = detail_candle.map_or_else(
        || EMPTY_MESSAGE.to_owned(),
        |candle| format_ohlcv(candle, time.as_deref(), usize::from(header.width)),
    );
    write_clipped(
        buffer,
        header,
        header.x,
        header.y.saturating_add(1),
        &second,
        Style::default(),
    );
}

#[derive(Clone, Copy, Debug)]
struct EffectiveStatus<'a> {
    token: &'static str,
    rate_deadline_ms: Option<u64>,
    detail: Option<&'a ProviderError>,
    color: Color,
}

impl EffectiveStatus<'_> {
    fn style(self, policy: RenderPolicy) -> Style {
        if policy == RenderPolicy::Color {
            Style::default().fg(self.color)
        } else {
            Style::default()
        }
    }

    fn render(self, width: usize) -> String {
        let mut output = AsciiCellSink::new(width);
        let _ = fmt::Write::write_str(&mut output, self.token);
        if let Some(deadline_ms) = self.rate_deadline_ms {
            let _ = write!(&mut output, " UNTIL {deadline_ms}ms");
        }
        if let Some(detail) = self.detail {
            let _ = write!(&mut output, ": {detail}");
        }
        output.finish()
    }
}

struct AsciiCellSink {
    text: String,
    remaining: usize,
}

impl AsciiCellSink {
    fn new(capacity: usize) -> Self {
        Self {
            text: String::with_capacity(capacity),
            remaining: capacity,
        }
    }

    fn finish(self) -> String {
        self.text
    }
}

impl fmt::Write for AsciiCellSink {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        for character in value.chars() {
            if self.remaining == 0 {
                return Err(fmt::Error);
            }
            self.text
                .push(if character.is_ascii_graphic() || character == ' ' {
                    character
                } else {
                    '?'
                });
            self.remaining -= 1;
        }
        Ok(())
    }
}

fn effective_status(snapshot: &RendererSnapshot) -> EffectiveStatus<'_> {
    if snapshot.mode == RenderMode::Snapshot {
        return EffectiveStatus {
            token: "SNAPSHOT",
            rate_deadline_ms: None,
            detail: None,
            color: Color::Green,
        };
    }
    let terminal = matches!(
        snapshot.display_status,
        DisplayStatus::Disconnected | DisplayStatus::TerminalError
    );
    let (token, rate_deadline_ms, color) = if terminal {
        (
            snapshot.display_status.label(),
            None,
            if snapshot.display_status == DisplayStatus::TerminalError {
                Color::Red
            } else {
                Color::Yellow
            },
        )
    } else {
        match snapshot.rate_gate {
            RateGateState::Open => (
                snapshot.display_status.label(),
                None,
                match snapshot.display_status {
                    DisplayStatus::Connected | DisplayStatus::Snapshot => Color::Green,
                    DisplayStatus::Connecting
                    | DisplayStatus::GapSync
                    | DisplayStatus::Backfilling => Color::Cyan,
                    DisplayStatus::Backoff | DisplayStatus::Disconnected => Color::Yellow,
                    DisplayStatus::Stopped => Color::DarkGray,
                    DisplayStatus::TerminalError => Color::Red,
                },
            ),
            RateGateState::TimedUntil(deadline) => {
                ("RATE LIMITED", Some(deadline.as_millis()), Color::Yellow)
            }
            RateGateState::ProcessBlocked(ProcessBlocker::InvalidBanExpiry) => {
                ("RATE BLOCKED", None, Color::Red)
            }
        }
    };
    EffectiveStatus {
        token,
        rate_deadline_ms,
        detail: snapshot.status_detail.as_ref(),
        color,
    }
}

fn header_identity(
    provider: &str,
    market: &str,
    pair: &str,
    timeframe: &str,
    width: usize,
) -> String {
    let mut identity = String::with_capacity(width);
    let mut used = 0;
    for component in [provider, market, pair, timeframe] {
        if used == width {
            break;
        }
        if used != 0 {
            if used + 1 == width {
                break;
            }
            identity.push(' ');
            used += 1;
        }
        for character in component.chars().take(width - used) {
            identity.push(character);
            used += 1;
        }
    }
    identity
}

fn write_header_sides(
    buffer: &mut Buffer,
    rect: Rect,
    y: u16,
    left: &str,
    right: &str,
    right_style: Style,
) {
    let width = usize::from(rect.width);
    if width == 0 {
        return;
    }

    let left_width = left.len().min(width);
    let gap = usize::from(left_width != 0 && !right.is_empty() && left_width < width);
    let right_width = right
        .len()
        .min(width.saturating_sub(left_width).saturating_sub(gap));
    let right_x = rect
        .right()
        .saturating_sub(u16::try_from(right_width).unwrap_or(rect.width));
    write_clipped(
        buffer,
        rect,
        rect.x,
        y,
        &left[..left_width],
        Style::default(),
    );
    write_clipped(buffer, rect, right_x, y, &right[..right_width], right_style);
}

fn format_ohlcv(candle: &Candle, time: Option<&str>, width: usize) -> String {
    let prefix = time.map_or_else(String::new, |time| format!("{time}Z "));
    let fixed = prefix.len().saturating_add(14);
    let value_width = width
        .saturating_sub(fixed)
        .checked_div(5)
        .unwrap_or(0)
        .max(1);
    let clip = |value: String| value.chars().take(value_width).collect::<String>();
    format!(
        "{prefix}O:{} H:{} L:{} C:{} V:{}",
        clip(compact_price(candle.open())),
        clip(compact_price(candle.high())),
        clip(compact_price(candle.low())),
        clip(compact_price(candle.close())),
        clip(format_base_volume(candle.base_volume(), value_width)),
    )
}
