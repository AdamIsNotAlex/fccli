//! Shared validation for exchanges that page forward from a candle open.
//! One bounded window drives both the outgoing query and response validation.

use crate::{
    error::{ErrorContext, PayloadError, ProviderError},
    model::{Candle, HistoryRequest, HistoryRequestKind, Timeframe, WeekStart},
    provider::payload,
};

pub(crate) const MAX_FUTURE_SKEW_MS: i64 = 5 * 60 * 1_000;

/// Keep the advertised timeframes and their native REST/stream spellings
/// in one ordered table. Capabilities need a static slice of the keys.
pub(crate) struct Intervals<T, const N: usize> {
    pub(crate) timeframes: [Timeframe; N],
    rows: [(Timeframe, T); N],
    unsupported: &'static str,
}

impl<T: Copy, const N: usize> Intervals<T, N> {
    pub(crate) const fn new(rows: [(Timeframe, T); N], unsupported: &'static str) -> Self {
        let mut timeframes = [rows[0].0; N];
        let mut i = 0;
        while i < N {
            timeframes[i] = rows[i].0;
            i += 1;
        }
        Self {
            timeframes,
            rows,
            unsupported,
        }
    }

    pub(crate) fn get(&self, timeframe: Timeframe) -> Result<T, ProviderError> {
        self.rows
            .iter()
            .find_map(|&(key, value)| (key == timeframe).then_some(value))
            .ok_or(ProviderError::Configuration(self.unsupported))
    }
}

#[derive(Clone, Copy)]
pub(crate) enum OlderEnd {
    Inclusive,
    Exclusive,
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum RowOrder {
    NewestFirst,
    Either,
}

pub(crate) struct GridHistory {
    pub(crate) week_start: WeekStart,
    pub(crate) older_end: OlderEnd,
    pub(crate) row_order: RowOrder,
    pub(crate) off_grid_error: &'static str,
}

#[derive(Clone, Copy)]
pub(crate) enum Window {
    Latest,
    Older { end: i64 },
    Gap { start: i64, end: i64 },
}

pub(crate) struct Page {
    pub(crate) window: Window,
    limit: usize,
    older_end: OlderEnd,
    row_order: RowOrder,
}

impl GridHistory {
    pub(crate) fn page(
        &self,
        timeframe: Timeframe,
        request: HistoryRequest,
    ) -> Result<Page, ProviderError> {
        let window = match request.kind() {
            HistoryRequestKind::Latest => Window::Latest,
            HistoryRequestKind::Older => Window::Older {
                end: request.end_time().ok_or(ProviderError::Invariant(
                    "older history request is missing endTime",
                ))?,
            },
            HistoryRequestKind::Gap => {
                let start = request.start_time().ok_or(ProviderError::Invariant(
                    "gap history request is missing startTime",
                ))?;
                let end = request.end_time().ok_or(ProviderError::Invariant(
                    "gap history request is missing endTime",
                ))?;
                let upper = timeframe
                    .page_last_open(start, request.limit(), self.week_start)
                    .ok_or(ProviderError::Configuration(self.off_grid_error))?;
                Window::Gap {
                    start,
                    end: end.min(upper),
                }
            }
        };
        Ok(Page {
            window,
            limit: usize::from(request.limit()),
            older_end: self.older_end,
            row_order: self.row_order,
        })
    }

    pub(crate) fn close_time(
        &self,
        timeframe: Timeframe,
        open: i64,
        now_ms: i64,
        context: &ErrorContext,
    ) -> Result<i64, ProviderError> {
        let close = timeframe
            .next_grid_open(open, self.week_start)
            .and_then(|next| next.checked_sub(1))
            .ok_or_else(|| payload(context, PayloadError::MalformedProtocol))?;
        let ceiling = now_ms
            .checked_add(MAX_FUTURE_SKEW_MS)
            .ok_or(ProviderError::Invariant("future candle bound overflow"))?;
        if open > ceiling {
            return Err(payload(context, PayloadError::MalformedProtocol));
        }
        Ok(close)
    }
}

impl Page {
    fn contains(&self, open: i64) -> bool {
        match self.window {
            Window::Latest => true,
            Window::Older { end } => match self.older_end {
                OlderEnd::Inclusive => open <= end,
                OlderEnd::Exclusive => open < end,
            },
            Window::Gap { start, end } => (start..=end).contains(&open),
        }
    }

    /// Enforce the wire order before returning ascending, unique candles.
    pub(crate) fn decode_rows<T>(
        &self,
        rows: &[T],
        context: &ErrorContext,
        decode: impl Fn(&T) -> Result<Candle, ProviderError>,
    ) -> Result<Vec<Candle>, ProviderError> {
        let malformed = || payload(context, PayloadError::MalformedProtocol);
        if rows.len() > self.limit {
            return Err(malformed());
        }
        let mut candles = Vec::with_capacity(rows.len());
        let mut previous = None;
        for row in rows {
            let candle = decode(row)?;
            let open = candle.open_time();
            if !self.contains(open)
                || (self.row_order == RowOrder::NewestFirst && previous.is_some_and(|p| open >= p))
            {
                return Err(malformed());
            }
            previous = Some(open);
            candles.push(candle);
        }

        // A feed accepting both orders must still be strictly monotone.
        // Validate after decoding so field errors retain their precedence.
        if self.row_order == RowOrder::Either && candles.len() > 1 {
            let descending = candles[1].open_time() < candles[0].open_time();
            if candles.windows(2).any(|pair| {
                let (a, b) = (pair[0].open_time(), pair[1].open_time());
                if descending { b >= a } else { b <= a }
            }) {
                return Err(malformed());
            }
            if !descending {
                return Ok(candles);
            }
        }
        candles.reverse();
        Ok(candles)
    }
}

/// Bitget and Hyperliquid derive finality from the arrival of a later
/// candle. A replacement at the same open is emitted without a close.
pub(crate) fn successor_updates(
    retained: &mut Option<Candle>,
    candidate: Candle,
) -> impl Iterator<Item = Candle> + use<> {
    let stale = retained
        .as_ref()
        .is_some_and(|last| candidate.open_time() < last.open_time() || candidate == *last);
    let updates = if stale {
        [None, None]
    } else {
        let closed = retained
            .replace(candidate.clone())
            .filter(|last| last.open_time() < candidate.open_time())
            .map(Candle::into_ws_closed);
        [closed, Some(candidate)]
    };
    updates.into_iter().flatten()
}
