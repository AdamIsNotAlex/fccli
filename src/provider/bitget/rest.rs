//! History requests, response validation and provider errors.

use super::{
    BITGET_MAX_RESPONSE_ROWS, BitgetProvider, HISTORY, product_type, reject_unsupported_timeframe,
    rest_granularity, validate_instrument,
};
use crate::error::{ErrorContext, ErrorOperation, PayloadError, ProviderError, SanitizedMessage};
use crate::model::{Candle, HistoryRequest, HistoryRequestKind, Instrument, Market, Timeframe};
use crate::provider::payload;
use crate::provider::runtime::candles::{Page, Window};
use crate::provider::runtime::http::map_http_error;
use crate::provider::runtime::transport::RetryHeader;
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
use reqwest::Url;
use serde::Deserialize;
use tokio_util::sync::CancellationToken;

const SPOT_CANDLES_PATH: &str = "/api/v2/spot/market/candles";
const SPOT_HISTORY_PATH: &str = "/api/v2/spot/market/history-candles";
const MIX_CANDLES_PATH: &str = "/api/v2/mix/market/candles";
const MIX_HISTORY_PATH: &str = "/api/v2/mix/market/history-candles";
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
const PRODUCTION_REST_BASE: &str = "https://api.bitget.com";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BitgetEnvelope {
    code: String,
    msg: String,
    #[serde(rename = "requestTime")]
    request_time: i64,
    data: Vec<Vec<String>>,
}

impl BitgetProvider {
    pub async fn history(
        &self,
        instrument: &Instrument,
        timeframe: Timeframe,
        request: HistoryRequest,
        cancellation: CancellationToken,
    ) -> Result<Vec<Candle>, ProviderError> {
        reject_unsupported_timeframe(timeframe)?;
        validate_instrument(instrument)?;
        if request.limit() > BITGET_MAX_RESPONSE_ROWS as u16 {
            return Err(ProviderError::Configuration(
                "Bitget history request limit exceeds 200",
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
        url.set_path(match (instrument.market(), request.kind()) {
            (Market::Spot, HistoryRequestKind::Latest | HistoryRequestKind::Gap) => {
                SPOT_CANDLES_PATH
            }
            (Market::Spot, HistoryRequestKind::Older) => SPOT_HISTORY_PATH,
            (Market::Perpetual, HistoryRequestKind::Latest) => MIX_CANDLES_PATH,
            (Market::Perpetual, HistoryRequestKind::Older | HistoryRequestKind::Gap) => {
                MIX_HISTORY_PATH
            }
        });
        url.set_query(None);
        let mut query = vec![
            ("symbol", instrument.provider_symbol().to_owned()),
            (
                "granularity",
                rest_granularity(instrument.market(), timeframe)?.to_owned(),
            ),
            ("limit", request.limit().to_string()),
        ];
        if instrument.market() == Market::Perpetual {
            query.push(("productType", product_type(instrument)?.to_owned()));
        }
        let page = HISTORY.page(timeframe, request)?;
        match page.window {
            Window::Latest => {}
            Window::Older { end } => query.push(("endTime", end.to_string())),
            Window::Gap { start, end } => {
                query.push(("startTime", start.to_string()));
                query.push(("endTime", end.to_string()));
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
            RetryHeader::UnixMillis("x-ratelimit-reset"),
            &context,
        )?;
        let bytes = self
            .transport
            .http
            .read_response(response, &cancellation, context.clone(), map_http_error)
            .await?;
        let envelope: BitgetEnvelope = serde_json::from_slice(&bytes)
            .map_err(|_| payload(&context, PayloadError::MalformedJson))?;
        if envelope.code == "42900" {
            self.transport.apply_body_rate_limit(&context)?;
        }
        decode_candles(
            envelope,
            timeframe,
            page,
            context,
            self.transport.unix_now_ms()?,
        )
    }
}

fn decode_candles(
    envelope: BitgetEnvelope,
    timeframe: Timeframe,
    page: Page,
    context: ErrorContext,
    now_ms: i64,
) -> Result<Vec<Candle>, ProviderError> {
    if envelope.code != "00000" {
        let code = envelope.code.parse::<i64>().ok();
        let message = (!envelope.msg.is_empty()).then(|| SanitizedMessage::new(&envelope.msg));
        if matches!(code, Some(40034 | 40035 | 40036 | 40762)) {
            return Err(ProviderError::InvalidSymbol {
                context,
                code: code.unwrap_or_default(),
                message: message.unwrap_or(SanitizedMessage::InvalidSymbol),
            });
        }
        return Err(ProviderError::ClientStatus {
            context,
            status: 200,
            code,
            message,
        });
    }
    let _ = envelope.request_time;
    page.decode_rows(&envelope.data, &context, |row| {
        decode_rest_row(row, timeframe, &context, now_ms)
    })
}

fn decode_rest_row(
    fields: &[String],
    timeframe: Timeframe,
    context: &ErrorContext,
    now_ms: i64,
) -> Result<Candle, ProviderError> {
    if !matches!(fields.len(), 7 | 8) {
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
        .map_err(|_| payload(context, PayloadError::InvalidField { field: "timestamp" }))?;
    let close_time = HISTORY.close_time(timeframe, open_time, now_ms, context)?;
    Candle::from_rest(
        open_time,
        close_time,
        parse(1, "open")?,
        parse(2, "high")?,
        parse(3, "low")?,
        parse(4, "close")?,
        parse(5, "baseVolume")?,
    )
    .map_err(|source| ProviderError::Domain {
        context: context.clone(),
        source,
    })
}
