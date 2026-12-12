//! Wire candle fields shared by REST and WebSocket frames.

use crate::error::{ErrorContext, PayloadError, ProviderError};
use crate::model::{Instrument, Timeframe};
use crate::provider::payload;
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
pub(super) struct HlCandle {
    #[serde(rename = "t")]
    pub(super) open_time: i64,
    #[serde(rename = "T")]
    pub(super) close_time: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "i")]
    interval: String,
    #[serde(rename = "o")]
    open: Value,
    #[serde(rename = "c")]
    close: Value,
    #[serde(rename = "h")]
    high: Value,
    #[serde(rename = "l")]
    low: Value,
    #[serde(rename = "v")]
    volume: Value,
    #[serde(rename = "n")]
    _trade_count: u64,
}

pub(super) fn candle_market_matches(
    candle: &HlCandle,
    instrument: &Instrument,
    timeframe: Timeframe,
    context: &ErrorContext,
    transport: &'static str,
) -> Result<(), ProviderError> {
    if candle.symbol != instrument.provider_symbol() || candle.interval != timeframe.as_str() {
        return Err(ProviderError::Protocol {
            context: context.clone(),
            detail: match transport {
                "REST" => "REST candle market does not match request",
                _ => "WebSocket candle market does not match subscription",
            },
        });
    }
    Ok(())
}

pub(super) fn candle_ohlcv(
    candle: &HlCandle,
    context: &ErrorContext,
) -> Result<(f64, f64, f64, f64, f64), ProviderError> {
    json_decimal(&candle.open)
        .zip(json_decimal(&candle.high))
        .zip(json_decimal(&candle.low))
        .zip(json_decimal(&candle.close))
        .zip(json_decimal(&candle.volume))
        .map(|((((open, high), low), close), volume)| (open, high, low, close, volume))
        .ok_or_else(|| {
            payload(
                context,
                PayloadError::InvalidField {
                    field: "candle numeric field",
                },
            )
        })
}

fn json_decimal(value: &Value) -> Option<f64> {
    match value {
        Value::Number(number) => number.as_f64().filter(|value| value.is_finite()),
        Value::String(text) => text.parse::<f64>().ok().filter(|value| value.is_finite()),
        _ => None,
    }
}
