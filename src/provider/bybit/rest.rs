//! History requests, response validation and provider errors.

use super::{
    BYBIT_MAX_RESPONSE_ROWS, BybitProvider, HISTORY, interval, reject_unsupported_timeframe,
    validate_instrument,
};
use crate::clock::checked_deadline;
use crate::error::{ErrorContext, ErrorOperation, PayloadError, ProviderError, SanitizedMessage};
use crate::model::{Candle, HistoryRequest, Instrument, Market, Timeframe};
use crate::provider::payload;
use crate::provider::runtime::candles::{Page, Window};
use crate::provider::runtime::http::{RateLimitDecision, map_http_error};
use crate::provider::runtime::transport::RetryHeader;
use reqwest::StatusCode;
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
use reqwest::Url;
use serde::Deserialize;
use serde_json::Value;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

const KLINES_PATH: &str = "/v5/market/kline";
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
const PRODUCTION_REST_BASE: &str = "https://api.bybit.com";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BybitEnvelope {
    #[serde(rename = "retCode")]
    ret_code: i64,
    #[serde(rename = "retMsg")]
    ret_msg: String,
    result: Value,
    #[serde(rename = "retExtInfo")]
    ret_ext_info: Value,
    time: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BybitResult {
    category: String,
    symbol: String,
    list: Vec<Vec<String>>,
}

impl BybitProvider {
    pub async fn history(
        &self,
        instrument: &Instrument,
        timeframe: Timeframe,
        request: HistoryRequest,
        cancellation: CancellationToken,
    ) -> Result<Vec<Candle>, ProviderError> {
        reject_unsupported_timeframe(timeframe)?;
        validate_instrument(instrument)?;
        if request.limit() > BYBIT_MAX_RESPONSE_ROWS as u16 {
            return Err(ProviderError::Configuration(
                "Bybit history request limit exceeds 1000",
            ));
        }
        let context =
            ErrorContext::operation(ErrorOperation::History).with_market(instrument, timeframe);
        self.transport.await_gate(&cancellation, &context).await?;
        #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
        let mut url = Url::parse(PRODUCTION_REST_BASE)
            .map_err(|_| ProviderError::Configuration("invalid production REST base URL"))?;
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        let mut url = self.transport.rest_base();
        url.set_path(KLINES_PATH);
        url.set_query(None);
        let mut query = vec![
            ("category", category(instrument.market()).to_owned()),
            ("symbol", instrument.provider_symbol().to_owned()),
            ("interval", interval(timeframe)?.to_owned()),
            ("limit", request.limit().to_string()),
        ];
        let page = HISTORY.page(timeframe, request)?;
        match page.window {
            Window::Latest => {}
            Window::Older { end } => query.push(("end", end.to_string())),
            Window::Gap { start, end } => {
                query.push(("start", start.to_string()));
                query.push(("end", end.to_string()));
            }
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
        self.transport.check_rate_limit(
            &response,
            RetryHeader::UnixMillis("x-bapi-limit-reset-timestamp"),
            &context,
        )?;
        if response.status() == StatusCode::FORBIDDEN {
            let bytes = self
                .transport
                .http
                .read_capped(response, &cancellation, &context)
                .await?;
            if bytes == b"Access too frequent" {
                let deadline =
                    checked_deadline(self.transport.clock().now(), Duration::from_secs(10 * 60))
                        .map_err(|_| {
                            ProviderError::Invariant("access-frequency deadline overflow")
                        })?;
                self.transport.http.apply_rate_limit(
                    RateLimitDecision::TimedUntil(deadline),
                    context,
                    StatusCode::FORBIDDEN,
                )?;
                unreachable!("rate-limit application always returns an error")
            }
            return Err(map_http_error(StatusCode::FORBIDDEN, &bytes, context));
        }
        let bytes = self
            .transport
            .http
            .read_response(response, &cancellation, context.clone(), map_http_error)
            .await?;
        let envelope: BybitEnvelope = serde_json::from_slice(&bytes)
            .map_err(|_| payload(&context, PayloadError::MalformedJson))?;
        if envelope.ret_code == 10006 {
            self.transport.apply_body_rate_limit(&context)?;
        }
        decode_candles(
            envelope,
            instrument,
            timeframe,
            page,
            context,
            self.transport.unix_now_ms()?,
        )
    }
}

fn decode_candles(
    envelope: BybitEnvelope,
    instrument: &Instrument,
    timeframe: Timeframe,
    page: Page,
    context: ErrorContext,
    now_ms: i64,
) -> Result<Vec<Candle>, ProviderError> {
    if envelope.ret_code != 0 {
        let message =
            (!envelope.ret_msg.is_empty()).then(|| SanitizedMessage::new(&envelope.ret_msg));
        if matches!(envelope.ret_code, 10001 | 10029) {
            return Err(ProviderError::InvalidSymbol {
                context,
                code: envelope.ret_code,
                message: message.unwrap_or(SanitizedMessage::InvalidSymbol),
            });
        }
        return Err(ProviderError::ClientStatus {
            context,
            status: 200,
            code: Some(envelope.ret_code),
            message,
        });
    }
    let _ = (&envelope.ret_ext_info, envelope.time);
    let result: BybitResult = serde_json::from_value(envelope.result)
        .map_err(|_| payload(&context, PayloadError::MalformedProtocol))?;
    if result.category != category(instrument.market())
        || result.symbol != instrument.provider_symbol()
    {
        return Err(payload(&context, PayloadError::MalformedProtocol));
    }
    page.decode_rows(&result.list, &context, |row| {
        decode_rest_row(row, timeframe, &context, now_ms)
    })
}

fn decode_rest_row(
    fields: &[String],
    timeframe: Timeframe,
    context: &ErrorContext,
    now_ms: i64,
) -> Result<Candle, ProviderError> {
    if fields.len() != 7 {
        return Err(payload(
            context,
            PayloadError::WrongArity {
                expected: 7,
                actual: fields.len(),
            },
        ));
    }
    let parse = |index: usize, field: &'static str| {
        fields[index]
            .parse::<f64>()
            .ok()
            .filter(|value| value.is_finite())
            .ok_or_else(|| payload(context, PayloadError::InvalidField { field }))
    };
    let open_time = fields[0]
        .parse::<i64>()
        .map_err(|_| payload(context, PayloadError::InvalidField { field: "startTime" }))?;
    let close_time = HISTORY.close_time(timeframe, open_time, now_ms, context)?;
    Candle::from_rest(
        open_time,
        close_time,
        parse(1, "open")?,
        parse(2, "high")?,
        parse(3, "low")?,
        parse(4, "close")?,
        parse(5, "volume")?,
    )
    .map_err(|source| ProviderError::Domain {
        context: context.clone(),
        source,
    })
}

fn category(market: Market) -> &'static str {
    match market {
        Market::Spot => "spot",
        Market::Perpetual => "linear",
    }
}
