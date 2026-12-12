//! History requests, response validation and provider errors.

use super::candle::{HlCandle, candle_market_matches, candle_ohlcv};
use super::{HYPERLIQUID_MAX_RESPONSE_ROWS, HyperliquidProvider, reject_unsupported_timeframe};
use crate::error::{ErrorContext, ErrorOperation, PayloadError, ProviderError, SanitizedMessage};
use crate::model::{Candle, HistoryRequest, HistoryRequestKind, Instrument, Timeframe, WeekStart};
use crate::provider::payload;
use crate::provider::runtime::http::map_http_error;
use crate::provider::runtime::transport::RetryHeader;
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
use reqwest::Url;
use serde::{de::IgnoredAny, de::SeqAccess, de::Visitor};
use serde_json::Value;
use std::collections::VecDeque;
use tokio_util::sync::CancellationToken;

const INFO_PATH: &str = "/info";
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
const PRODUCTION_REST_BASE: &str = "https://api.hyperliquid.xyz";

impl HyperliquidProvider {
    pub async fn history(
        &self,
        instrument: &Instrument,
        timeframe: Timeframe,
        request: HistoryRequest,
        cancellation: CancellationToken,
    ) -> Result<Vec<Candle>, ProviderError> {
        reject_unsupported_timeframe(timeframe)?;
        let context =
            ErrorContext::operation(ErrorOperation::History).with_market(instrument, timeframe);
        self.transport.await_gate(&cancellation, &context).await?;

        #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
        let mut url = Url::parse(PRODUCTION_REST_BASE)
            .map_err(|_| ProviderError::Configuration("invalid production REST base URL"))?;
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        let mut url = self.transport.rest_base();
        url.set_path(INFO_PATH);
        url.set_query(None);
        let (start_time, end_time) = self.candle_window(timeframe, request)?;
        let body = serde_json::json!({
            "type": "candleSnapshot",
            "req": {
                "coin": instrument.provider_symbol(),
                "interval": timeframe.as_str(),
                "startTime": start_time,
                "endTime": end_time,
            }
        });

        let response = self
            .transport
            .http
            .send(
                self.transport.http.client().post(url).json(&body),
                &cancellation,
                &context,
            )
            .await?;

        self.transport
            .check_rate_limit(&response, RetryHeader::RetryAfter, &context)?;
        let bytes = self
            .transport
            .http
            .read_response(response, &cancellation, context.clone(), map_http_error)
            .await?;
        let (window_start, window_end) = response_validation_window(
            timeframe,
            request.kind(),
            request.limit(),
            start_time,
            end_time,
        )?;
        decode_candles(
            &bytes,
            CandleDecodeContext {
                kind: request.kind(),
                requested_limit: request.limit(),
                instrument,
                timeframe,
                window_start,
                window_end,
                error: context,
            },
        )
    }

    fn candle_window(
        &self,
        timeframe: Timeframe,
        request: HistoryRequest,
    ) -> Result<(i64, i64), ProviderError> {
        let interval = interval_ms(timeframe)?;
        let span = i64::from(request.limit()).saturating_mul(interval);
        match request.kind() {
            HistoryRequestKind::Latest => {
                let end = self.transport.unix_now_ms()?;
                let start = end.saturating_sub(span).saturating_add(1);
                Ok((start, end))
            }
            HistoryRequestKind::Older => {
                let end = request.end_time().ok_or(ProviderError::Invariant(
                    "older history request is missing endTime",
                ))?;
                Ok((end.saturating_sub(span).saturating_add(1), end))
            }
            HistoryRequestKind::Gap => {
                let start = request.start_time().ok_or(ProviderError::Invariant(
                    "gap history request is missing startTime",
                ))?;
                let end = request.end_time().ok_or(ProviderError::Invariant(
                    "gap history request is missing endTime",
                ))?;
                let page_end = start.saturating_add(span).saturating_sub(1);
                Ok((start, end.min(page_end)))
            }
        }
    }
}

const OVERSIZED_CANDLE_ARRAY: &str = "Hyperliquid candle row limit exceeded";
struct CandleDecodeContext<'a> {
    kind: HistoryRequestKind,
    requested_limit: u16,
    instrument: &'a Instrument,
    timeframe: Timeframe,
    window_start: i64,
    window_end: i64,
    error: ErrorContext,
}

struct BoundedCandleVisitor<'decode, 'instrument> {
    decode: &'decode CandleDecodeContext<'instrument>,
    requested_limit: usize,
}

impl<'de> Visitor<'de> for BoundedCandleVisitor<'_, '_> {
    type Value = Vec<Candle>;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a bounded array of Hyperliquid candle rows")
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut candles = VecDeque::with_capacity(self.requested_limit);
        let mut row_count = 0_usize;
        let mut previous_open = None;
        while row_count < HYPERLIQUID_MAX_RESPONSE_ROWS {
            let Some(raw) = sequence.next_element::<HlCandle>()? else {
                return Ok(candles.into_iter().collect());
            };
            row_count += 1;
            candle_market_matches(
                &raw,
                self.decode.instrument,
                self.decode.timeframe,
                &self.decode.error,
                "REST",
            )
            .map_err(serde::de::Error::custom)?;
            validate_rest_candle_time_window(
                &raw,
                self.decode.timeframe,
                self.decode.window_start,
                self.decode.window_end,
                previous_open,
                &self.decode.error,
            )
            .map_err(serde::de::Error::custom)?;
            previous_open = Some(raw.open_time);
            let (open, high, low, close, volume) =
                candle_ohlcv(&raw, &self.decode.error).map_err(serde::de::Error::custom)?;
            let candle = Candle::from_rest(
                raw.open_time,
                raw.close_time,
                open,
                high,
                low,
                close,
                volume,
            )
            .map_err(serde::de::Error::custom)?;
            match self.decode.kind {
                HistoryRequestKind::Latest | HistoryRequestKind::Older => {
                    if candles.len() == self.requested_limit {
                        candles.pop_front();
                    }
                    candles.push_back(candle);
                }
                HistoryRequestKind::Gap => {
                    if candles.len() < self.requested_limit {
                        candles.push_back(candle);
                    }
                }
            }
        }
        if sequence.next_element::<IgnoredAny>()?.is_some() {
            return Err(serde::de::Error::custom(OVERSIZED_CANDLE_ARRAY));
        }
        Ok(candles.into_iter().collect())
    }
}

fn decode_candles(
    bytes: &[u8],
    decode: CandleDecodeContext<'_>,
) -> Result<Vec<Candle>, ProviderError> {
    if bytes
        .iter()
        .copied()
        .find(|byte| !byte.is_ascii_whitespace())
        != Some(b'[')
    {
        let value: Value = serde_json::from_slice(bytes)
            .map_err(|_| payload(&decode.error, PayloadError::MalformedJson))?;
        if let Some(error) = info_error_text(&value) {
            return Err(invalid_hyperliquid_symbol(decode.error, error));
        }
        return Err(payload(&decode.error, PayloadError::ExpectedArray));
    }
    let requested_limit = usize::from(decode.requested_limit);
    if !(1..=1000).contains(&requested_limit) {
        return Err(payload(&decode.error, PayloadError::MalformedProtocol));
    }
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    let candles = serde::de::Deserializer::deserialize_seq(
        &mut deserializer,
        BoundedCandleVisitor {
            decode: &decode,
            requested_limit,
        },
    )
    .map_err(|_| payload(&decode.error, PayloadError::MalformedProtocol))?;
    deserializer
        .end()
        .map_err(|_| payload(&decode.error, PayloadError::MalformedJson))?;
    Ok(candles)
}

fn response_validation_window(
    timeframe: Timeframe,
    kind: HistoryRequestKind,
    requested_limit: u16,
    request_start: i64,
    request_end: i64,
) -> Result<(i64, i64), ProviderError> {
    let overlap_rows = HYPERLIQUID_MAX_RESPONSE_ROWS.saturating_sub(usize::from(requested_limit));
    let overlap_rows = i64::try_from(overlap_rows)
        .map_err(|_| ProviderError::Invariant("Hyperliquid overlap row count is invalid"))?;
    let interval = interval_ms(timeframe)?;
    let overlap_span = interval.saturating_mul(overlap_rows);
    Ok(match kind {
        HistoryRequestKind::Latest | HistoryRequestKind::Older => (
            request_start.saturating_sub(overlap_span).saturating_sub(1),
            request_end,
        ),
        HistoryRequestKind::Gap => (request_start, request_end.saturating_add(overlap_span)),
    })
}

fn validate_rest_candle_time_window(
    candle: &HlCandle,
    timeframe: Timeframe,
    window_start: i64,
    window_end: i64,
    previous_open: Option<i64>,
    context: &ErrorContext,
) -> Result<(), ProviderError> {
    let expected_close = timeframe
        .next_grid_open(candle.open_time, WeekStart::UnixEpoch)
        .and_then(|successor| successor.checked_sub(1));
    if expected_close != Some(candle.close_time)
        || candle.open_time < window_start
        || candle.open_time > window_end
        || previous_open.is_some_and(|previous| candle.open_time <= previous)
    {
        return Err(payload(context, PayloadError::MalformedProtocol));
    }
    Ok(())
}

fn info_error_text(value: &Value) -> Option<&str> {
    value
        .get("error")
        .and_then(Value::as_str)
        .or_else(|| value.get("msg").and_then(Value::as_str))
}

fn invalid_hyperliquid_symbol(context: ErrorContext, message: &str) -> ProviderError {
    ProviderError::InvalidSymbol {
        context,
        code: 0,
        message: SanitizedMessage::new(message),
    }
}

fn interval_ms(timeframe: Timeframe) -> Result<i64, ProviderError> {
    reject_unsupported_timeframe(timeframe)?;
    // The request window needs a conservative estimate. Actual monthly
    // candle opens and closes are still validated against the UTC calendar.
    Ok(timeframe.fixed_millis().unwrap_or(31 * 86_400_000))
}
