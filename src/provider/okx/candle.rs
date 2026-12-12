//! Wire candle fields shared by REST and WebSocket frames.

use super::HISTORY;
use crate::error::{ErrorContext, PayloadError, ProviderError};
use crate::model::{Candle, Market, Timeframe};
use crate::provider::payload;
use serde_json::Value;

pub(super) fn decode_okx_row(
    fields: &[Value],
    market: Market,
    timeframe: Timeframe,
    context: &ErrorContext,
    from_websocket: bool,
    now_ms: i64,
) -> Result<Candle, ProviderError> {
    if fields.len() != 9 {
        return Err(payload(
            context,
            PayloadError::WrongArity {
                expected: 9,
                actual: fields.len(),
            },
        ));
    }
    let text = |index: usize, field: &'static str| {
        fields[index]
            .as_str()
            .ok_or_else(|| payload(context, PayloadError::InvalidField { field }))
    };
    let number = |index: usize, field: &'static str| {
        text(index, field)?
            .parse::<f64>()
            .ok()
            .filter(|value| value.is_finite())
            .ok_or_else(|| payload(context, PayloadError::InvalidField { field }))
    };
    let volume = |index: usize, field: &'static str| {
        number(index, field).and_then(|value| {
            (value >= 0.0)
                .then_some(value)
                .ok_or_else(|| payload(context, PayloadError::InvalidField { field }))
        })
    };
    let open_time = text(0, "timestamp")?
        .parse::<i64>()
        .map_err(|_| payload(context, PayloadError::InvalidField { field: "timestamp" }))?;
    let close_time = HISTORY.close_time(timeframe, open_time, now_ms, context)?;
    let closed = match text(8, "confirm")? {
        "0" => false,
        "1" => true,
        _ => {
            return Err(payload(
                context,
                PayloadError::InvalidField { field: "confirm" },
            ));
        }
    };
    let (open, high, low, close) = (
        number(1, "open")?,
        number(2, "high")?,
        number(3, "low")?,
        number(4, "close")?,
    );
    let spot_volume = volume(5, "volume")?;
    let swap_volume = volume(6, "volume_currency")?;
    volume(7, "quote_volume")?;
    let base_volume = match market {
        Market::Spot => spot_volume,
        Market::Perpetual => swap_volume,
    };
    if from_websocket {
        Candle::from_ws(
            open_time,
            close_time,
            open,
            high,
            low,
            close,
            base_volume,
            closed,
        )
    } else {
        Candle::from_rest(open_time, close_time, open, high, low, close, base_volume)
    }
    .map_err(|source| ProviderError::Domain {
        context: context.clone(),
        source,
    })
}
