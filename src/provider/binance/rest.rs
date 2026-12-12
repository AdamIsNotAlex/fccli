//! History requests, response validation and provider errors.

use super::BinanceProvider;
use crate::error::{ErrorContext, ErrorOperation, PayloadError, ProviderError, SanitizedMessage};
use crate::model::{
    Candle, HistoryRequest, Instrument, Market, ProcessBlocker, Timeframe, WeekStart,
};
use crate::provider::payload;
use crate::provider::runtime::http::RateLimitDecision;
use crate::provider::runtime::transport::RetryHeader;
use reqwest::StatusCode;
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
use reqwest::Url;
use serde::{de::IgnoredAny, de::SeqAccess, de::Visitor};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

const SPOT_KLINES_PATH: &str = "/api/v3/klines";
const PERPETUAL_KLINES_PATH: &str = "/fapi/v1/klines";
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
const PRODUCTION_SPOT_REST_BASE: &str = "https://data-api.binance.vision";
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
const PRODUCTION_PERPETUAL_REST_BASE: &str = "https://fapi.binance.com";

fn klines_path(market: Market) -> &'static str {
    match market {
        Market::Spot => SPOT_KLINES_PATH,
        Market::Perpetual => PERPETUAL_KLINES_PATH,
    }
}

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
fn production_rest_base(market: Market) -> &'static str {
    match market {
        Market::Spot => PRODUCTION_SPOT_REST_BASE,
        Market::Perpetual => PRODUCTION_PERPETUAL_REST_BASE,
    }
}

impl BinanceProvider {
    pub async fn history(
        &self,
        instrument: &Instrument,
        timeframe: Timeframe,
        request: HistoryRequest,
        cancellation: CancellationToken,
    ) -> Result<Vec<Candle>, ProviderError> {
        let context =
            ErrorContext::operation(ErrorOperation::History).with_market(instrument, timeframe);
        self.transport.await_gate(&cancellation, &context).await?;

        #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
        let mut url = Url::parse(production_rest_base(instrument.market()))
            .map_err(|_| ProviderError::Configuration("invalid production REST base URL"))?;
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        let mut url = self.transport.rest_base();
        url.set_path(klines_path(instrument.market()));
        url.set_query(None);
        let limit = request.limit().to_string();
        let mut query = vec![
            ("symbol", instrument.provider_symbol().to_owned()),
            ("interval", timeframe.as_str().to_owned()),
            ("limit", limit),
        ];
        if let Some(start_time) = request.start_time() {
            query.push(("startTime", start_time.to_string()));
        }
        if let Some(end_time) = request.end_time() {
            query.push(("endTime", end_time.to_string()));
        }

        let response = self
            .transport
            .http
            .send(
                self.transport.http.client().get(url).query(&query),
                &cancellation,
                &context,
            )
            .await?;

        let status = response.status();
        if status == StatusCode::TOO_MANY_REQUESTS || status == StatusCode::IM_A_TEAPOT {
            return self.handle_rate_limit(&response, context);
        }
        let bytes = self
            .transport
            .http
            .read_response(response, &cancellation, context.clone(), map_http_error)
            .await?;
        decode_klines(&bytes, request, timeframe, context)
    }

    fn handle_rate_limit(
        &self,
        response: &reqwest::Response,
        context: ErrorContext,
    ) -> Result<Vec<Candle>, ProviderError> {
        let status = response.status();
        let parsed = self
            .transport
            .retry_deadline(response, RetryHeader::RetryAfter);
        let deadline = if status == StatusCode::TOO_MANY_REQUESTS {
            parsed.or_else(|| self.transport.fallback_deadline())
        } else {
            parsed
        };
        let decision = deadline.map_or(
            RateLimitDecision::ProcessBlocked(ProcessBlocker::InvalidBanExpiry),
            RateLimitDecision::TimedUntil,
        );
        self.transport
            .http
            .apply_rate_limit(decision, context, status)?;
        unreachable!("rate-limit application always returns an error")
    }
}

struct RawKline(
    Value,
    Value,
    Value,
    Value,
    Value,
    Value,
    Value,
    Value,
    Value,
    Value,
    Value,
    Value,
);
struct BoundedRowsVisitor {
    limit: usize,
}

impl<'de> Visitor<'de> for BoundedRowsVisitor {
    type Value = Vec<Value>;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a bounded array of Binance kline rows")
    }

    fn visit_seq<A>(self, mut sequence: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut rows = Vec::with_capacity(sequence.size_hint().unwrap_or(0).min(self.limit));
        while rows.len() < self.limit {
            let Some(row) = sequence.next_element::<Value>()? else {
                return Ok(rows);
            };
            rows.push(row);
        }
        if sequence.next_element::<IgnoredAny>()?.is_some() {
            return Err(serde::de::Error::custom("kline row limit exceeded"));
        }
        Ok(rows)
    }
}

fn decode_klines(
    bytes: &[u8],
    request: HistoryRequest,
    timeframe: Timeframe,
    context: ErrorContext,
) -> Result<Vec<Candle>, ProviderError> {
    if bytes
        .iter()
        .copied()
        .find(|byte| !byte.is_ascii_whitespace())
        != Some(b'[')
    {
        return if serde_json::from_slice::<Value>(bytes).is_ok() {
            Err(payload(&context, PayloadError::ExpectedArray))
        } else {
            Err(payload(&context, PayloadError::MalformedJson))
        };
    }
    let limit = usize::from(request.limit()).min(1000);
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    let rows =
        serde::de::Deserializer::deserialize_seq(&mut deserializer, BoundedRowsVisitor { limit })
            .map_err(|_| payload(&context, PayloadError::MalformedJson))?;
    deserializer
        .end()
        .map_err(|_| payload(&context, PayloadError::MalformedJson))?;
    let mut candles = Vec::with_capacity(rows.len());
    let mut previous_open = None;
    for row in rows {
        let fields = match row {
            Value::Array(fields) => fields,
            _ => {
                return Err(payload(
                    &context,
                    PayloadError::WrongArity {
                        expected: 12,
                        actual: 0,
                    },
                ));
            }
        };
        let actual = fields.len();
        let [f0, f1, f2, f3, f4, f5, f6, f7, f8, f9, f10, f11]: [Value; 12] =
            fields.try_into().map_err(|_| {
                payload(
                    &context,
                    PayloadError::WrongArity {
                        expected: 12,
                        actual,
                    },
                )
            })?;
        let raw = RawKline(f0, f1, f2, f3, f4, f5, f6, f7, f8, f9, f10, f11);
        let open_time = integer_field(&raw.0, "open_time", &context)?;
        let open = decimal_field(&raw.1, "open", &context)?;
        let high = decimal_field(&raw.2, "high", &context)?;
        let low = decimal_field(&raw.3, "low", &context)?;
        let close = decimal_field(&raw.4, "close", &context)?;
        let volume = decimal_field(&raw.5, "base_volume", &context)?;
        let close_time = integer_field(&raw.6, "close_time", &context)?;
        validate_ignored_fields(&raw, &context)?;
        let candle = Candle::from_rest(open_time, close_time, open, high, low, close, volume)
            .map_err(|source| ProviderError::Domain {
                context: context.clone(),
                source,
            })?;
        validate_rest_candle_time_window(
            open_time,
            close_time,
            timeframe,
            request,
            previous_open,
            &context,
        )?;
        previous_open = Some(open_time);
        candles.push(candle);
    }
    Ok(candles)
}

fn validate_rest_candle_time_window(
    open_time: i64,
    close_time: i64,
    timeframe: Timeframe,
    request: HistoryRequest,
    previous_open: Option<i64>,
    context: &ErrorContext,
) -> Result<(), ProviderError> {
    let expected_close = timeframe
        .next_grid_open(open_time, WeekStart::UnixEpoch)
        .and_then(|successor| successor.checked_sub(1));
    let outside_start = request
        .start_time()
        .is_some_and(|start_time| open_time < start_time);
    let outside_end = request
        .end_time()
        .is_some_and(|end_time| open_time > end_time);
    if expected_close != Some(close_time)
        || outside_start
        || outside_end
        || previous_open.is_some_and(|previous| open_time <= previous)
    {
        return Err(payload(context, PayloadError::MalformedProtocol));
    }
    Ok(())
}

fn validate_ignored_fields(raw: &RawKline, context: &ErrorContext) -> Result<(), ProviderError> {
    nonnegative_decimal_field(&raw.7, "quote_volume", context)?;
    nonnegative_integer_field(&raw.8, "trade_count", context)?;
    nonnegative_decimal_field(&raw.9, "taker_buy_base_volume", context)?;
    nonnegative_decimal_field(&raw.10, "taker_buy_quote_volume", context)?;
    if !raw.11.is_string() {
        return Err(payload(
            context,
            PayloadError::InvalidField { field: "ignore" },
        ));
    }
    Ok(())
}

fn integer_field(
    value: &Value,
    field: &'static str,
    context: &ErrorContext,
) -> Result<i64, ProviderError> {
    value
        .as_i64()
        .ok_or_else(|| payload(context, PayloadError::InvalidField { field }))
}

fn decimal_field(
    value: &Value,
    field: &'static str,
    context: &ErrorContext,
) -> Result<f64, ProviderError> {
    value
        .as_str()
        .and_then(|text| text.parse::<f64>().ok())
        .filter(|number| number.is_finite())
        .ok_or_else(|| payload(context, PayloadError::InvalidField { field }))
}

fn nonnegative_decimal_field(
    value: &Value,
    field: &'static str,
    context: &ErrorContext,
) -> Result<f64, ProviderError> {
    decimal_field(value, field, context).and_then(|number| {
        (number >= 0.0)
            .then_some(number)
            .ok_or_else(|| payload(context, PayloadError::InvalidField { field }))
    })
}

fn nonnegative_integer_field(
    value: &Value,
    field: &'static str,
    context: &ErrorContext,
) -> Result<i64, ProviderError> {
    integer_field(value, field, context).and_then(|number| {
        (number >= 0)
            .then_some(number)
            .ok_or_else(|| payload(context, PayloadError::InvalidField { field }))
    })
}

fn map_http_error(status: StatusCode, bytes: &[u8], context: ErrorContext) -> ProviderError {
    let provider_error = serde_json::from_slice::<Value>(bytes).ok();
    let code = provider_error
        .as_ref()
        .and_then(|value| value.get("code"))
        .and_then(Value::as_i64);
    let message = provider_error
        .as_ref()
        .and_then(|value| value.get("msg"))
        .and_then(Value::as_str)
        .map(SanitizedMessage::new);
    if status == StatusCode::BAD_REQUEST && code == Some(-1121) {
        return ProviderError::InvalidSymbol {
            context,
            code: -1121,
            message: message.unwrap_or(SanitizedMessage::InvalidSymbol),
        };
    }
    if status.is_client_error() {
        ProviderError::ClientStatus {
            context,
            status: status.as_u16(),
            code,
            message,
        }
    } else {
        ProviderError::ServerStatus {
            context,
            status: status.as_u16(),
        }
    }
}
