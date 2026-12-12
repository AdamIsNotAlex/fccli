//! History requests, response validation and provider errors.

use super::candle::decode_okx_row;
use super::{HISTORY, OKX_MAX_RESPONSE_ROWS, OkxProvider, bar, reject_unsupported_timeframe};
use crate::error::{ErrorContext, ErrorOperation, PayloadError, ProviderError, SanitizedMessage};
use crate::model::{Candle, HistoryRequest, HistoryRequestKind, Instrument, Market, Timeframe};
use crate::provider::payload;
use crate::provider::runtime::candles::{Page, Window};
use crate::provider::runtime::http::map_http_error;
use crate::provider::runtime::transport::RetryHeader;
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
use reqwest::Url;
use serde::Deserialize;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

const CANDLES_PATH: &str = "/api/v5/market/candles";
const HISTORY_CANDLES_PATH: &str = "/api/v5/market/history-candles";
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
const PRODUCTION_REST_BASE: &str = "https://openapi.okx.com";

#[derive(Deserialize)]
struct OkxEnvelope {
    code: String,
    #[serde(default)]
    msg: String,
    #[serde(default)]
    data: Vec<Vec<Value>>,
}

impl OkxProvider {
    pub async fn history(
        &self,
        instrument: &Instrument,
        timeframe: Timeframe,
        request: HistoryRequest,
        cancellation: CancellationToken,
    ) -> Result<Vec<Candle>, ProviderError> {
        reject_unsupported_timeframe(timeframe)?;
        if request.limit() > OKX_MAX_RESPONSE_ROWS as u16 {
            return Err(ProviderError::Configuration(
                "OKX history request limit exceeds 300",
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
        url.set_path(match request.kind() {
            HistoryRequestKind::Latest => CANDLES_PATH,
            HistoryRequestKind::Older | HistoryRequestKind::Gap => HISTORY_CANDLES_PATH,
        });
        url.set_query(None);
        let mut query = vec![
            ("instId", instrument.provider_symbol().to_owned()),
            ("bar", bar(timeframe)?.to_owned()),
            ("limit", request.limit().to_string()),
        ];
        let page = HISTORY.page(timeframe, request)?;
        match page.window {
            Window::Latest => {}
            Window::Older { end } => query.push(("after", end.to_string())),
            Window::Gap { start, end } => {
                // Both OKX cursors are exclusive.
                query.push(("before", start.saturating_sub(1).to_string()));
                query.push(("after", end.saturating_add(1).to_string()));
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
        self.transport
            .check_rate_limit(&response, RetryHeader::RetryAfter, &context)?;
        let bytes = self
            .transport
            .http
            .read_response(response, &cancellation, context.clone(), map_http_error)
            .await?;
        let envelope: OkxEnvelope = serde_json::from_slice(&bytes)
            .map_err(|_| payload(&context, PayloadError::MalformedJson))?;
        if envelope.code == "50011" {
            self.transport.apply_body_rate_limit(&context)?;
        }
        decode_candles(
            envelope,
            instrument.market(),
            timeframe,
            page,
            context,
            self.transport.unix_now_ms()?,
        )
    }
}

fn decode_candles(
    envelope: OkxEnvelope,
    market: Market,
    timeframe: Timeframe,
    page: Page,
    context: ErrorContext,
    now_ms: i64,
) -> Result<Vec<Candle>, ProviderError> {
    if envelope.code != "0" {
        let code = envelope.code.parse::<i64>().ok();
        let message = (!envelope.msg.is_empty()).then(|| SanitizedMessage::new(&envelope.msg));
        if code == Some(51001) {
            return Err(ProviderError::InvalidSymbol {
                context,
                code: 51001,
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
    page.decode_rows(&envelope.data, &context, |row| {
        decode_okx_row(row, market, timeframe, &context, false, now_ms)
    })
}
