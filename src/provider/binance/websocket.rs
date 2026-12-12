//! Candle stream messages, endpoint selection and socket setup.

use super::BinanceProvider;
use crate::clock::unix_now_ms;
use crate::error::{ErrorContext, PayloadError, ProviderError, SanitizedMessage};
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
use crate::model::Market;
use crate::model::{Candle, Instrument, Timeframe, WeekStart};
use crate::provider::payload;
use crate::provider::runtime::candles::MAX_FUTURE_SKEW_MS;
use crate::provider::runtime::websocket::{
    DecodedFrame, WsCodec, WsConfig, connect_websocket_url, contextualize_websocket_configuration,
    validate_websocket_base,
};
use reqwest::Url;
use serde::Deserialize;
use std::collections::VecDeque;
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
use tokio_tungstenite::tungstenite::Message;

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
const PRODUCTION_SPOT_WS_BASE: &str = "wss://data-stream.binance.vision";
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
const PRODUCTION_PERPETUAL_WS_BASE: &str = "wss://fstream.binance.com";

#[derive(Deserialize)]
struct WsEnvelope {
    #[serde(rename = "e")]
    event: Option<String>,
    #[serde(rename = "s")]
    symbol: Option<String>,
    #[serde(default)]
    code: Option<i64>,
    #[serde(default)]
    msg: Option<String>,
    #[serde(default)]
    k: Option<WsKline>,
}

#[derive(Deserialize)]
struct WsKline {
    #[serde(rename = "t")]
    open_time: i64,
    #[serde(rename = "T")]
    close_time: i64,
    #[serde(rename = "s")]
    symbol: String,
    #[serde(rename = "i")]
    interval: String,
    #[serde(rename = "o")]
    open: String,
    #[serde(rename = "c")]
    close: String,
    #[serde(rename = "h")]
    high: String,
    #[serde(rename = "l")]
    low: String,
    #[serde(rename = "v")]
    volume: String,
    #[serde(rename = "x")]
    closed: bool,
}

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
pub fn websocket_url(instrument: &Instrument, timeframe: Timeframe) -> Result<Url, ProviderError> {
    websocket_url_from_base(
        production_ws_base(instrument.market()),
        instrument,
        timeframe,
        false,
    )
    .map_err(|error| contextualize_websocket_configuration(error, instrument, timeframe))
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub fn test_websocket_url(
    base_url: &str,
    instrument: &Instrument,
    timeframe: Timeframe,
) -> Result<Url, ProviderError> {
    websocket_url_from_base(base_url, instrument, timeframe, true)
        .map_err(|error| contextualize_websocket_configuration(error, instrument, timeframe))
}
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
fn production_ws_base(market: Market) -> &'static str {
    match market {
        Market::Spot => PRODUCTION_SPOT_WS_BASE,
        Market::Perpetual => PRODUCTION_PERPETUAL_WS_BASE,
    }
}

fn websocket_url_from_base(
    base_url: &str,
    instrument: &Instrument,
    timeframe: Timeframe,
    loopback_only: bool,
) -> Result<Url, ProviderError> {
    let mut url = validate_websocket_base(base_url, loopback_only)?;
    let stream = format!(
        "{}@kline_{}",
        instrument.provider_symbol().to_ascii_lowercase(),
        timeframe.as_str()
    );
    url.set_path(&format!("/ws/{stream}"));
    Ok(url)
}

#[derive(Clone, Debug, PartialEq)]
pub enum BinanceDecoded {
    Candle(Candle),
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub fn decode_ws_frame(
    message: Message,
    instrument: &Instrument,
    timeframe: Timeframe,
    config: &WsConfig,
) -> DecodedFrame<BinanceDecoded> {
    let mut output = VecDeque::new();
    BinanceWsCodec.decode(message, instrument, timeframe, config, &mut output);
    output
        .pop_front()
        .expect("Binance frames always produce one outcome")
}

#[derive(Clone, Copy, Debug, Default)]
pub struct BinanceWsCodec;

impl WsCodec for BinanceWsCodec {
    type Outcome = BinanceDecoded;

    fn decode_payload(
        &mut self,
        bytes: &[u8],
        instrument: &Instrument,
        timeframe: Timeframe,
        context: ErrorContext,
        outcomes: &mut VecDeque<DecodedFrame<Self::Outcome>>,
    ) -> Result<(), ProviderError> {
        let envelope: WsEnvelope = serde_json::from_slice(bytes)
            .map_err(|_| payload(&context, PayloadError::MalformedProtocol))?;
        if envelope.event.as_deref() == Some("serverShutdown") {
            outcomes.push_back(DecodedFrame::ReconnectRequested);
            return Ok(());
        }
        if envelope.code == Some(-1121) {
            return Err(ProviderError::InvalidSymbol {
                context,
                code: -1121,
                message: envelope
                    .msg
                    .as_deref()
                    .map(SanitizedMessage::new)
                    .unwrap_or(SanitizedMessage::InvalidSymbol),
            });
        }
        if envelope.code.is_some() || envelope.msg.is_some() {
            return Err(ProviderError::Protocol {
                context,
                detail: "provider reported a WebSocket error",
            });
        }
        if envelope.event.as_deref() != Some("kline") {
            outcomes.push_back(DecodedFrame::Ignored);
            return Ok(());
        }
        let Some(kline) = envelope.k else {
            return Err(payload(&context, PayloadError::MalformedProtocol));
        };
        if envelope.symbol.as_deref() != Some(instrument.provider_symbol())
            || kline.symbol != instrument.provider_symbol()
            || kline.interval != timeframe.as_str()
        {
            return Err(ProviderError::Protocol {
                context,
                detail: "WebSocket kline market does not match subscription",
            });
        }
        validate_live_candle_time_window(&kline, timeframe, &context)?;
        let parse = |value: &str| {
            value
                .parse::<f64>()
                .ok()
                .filter(|n| n.is_finite())
                .ok_or_else(|| {
                    payload(
                        &context,
                        PayloadError::InvalidField {
                            field: "kline numeric field",
                        },
                    )
                })
        };
        let candle = Candle::from_ws(
            kline.open_time,
            kline.close_time,
            parse(&kline.open)?,
            parse(&kline.high)?,
            parse(&kline.low)?,
            parse(&kline.close)?,
            parse(&kline.volume)?,
            kline.closed,
        )
        .map_err(|source| ProviderError::Domain { context, source })?;
        outcomes.push_back(DecodedFrame::Provider(BinanceDecoded::Candle(candle)));
        Ok(())
    }

    fn readiness_priority(outcome: &Self::Outcome) -> u8 {
        match outcome {
            BinanceDecoded::Candle(_) => 1,
        }
    }
}

fn validate_live_candle_time_window(
    candle: &WsKline,
    timeframe: Timeframe,
    context: &ErrorContext,
) -> Result<(), ProviderError> {
    let expected_close = timeframe
        .next_grid_open(candle.open_time, WeekStart::UnixEpoch)
        .and_then(|successor| successor.checked_sub(1));
    let future_ceiling = unix_now_ms()
        .ok()
        .and_then(|now| now.checked_add(MAX_FUTURE_SKEW_MS));
    if expected_close != Some(candle.close_time)
        || future_ceiling.is_none_or(|ceiling| candle.open_time > ceiling)
    {
        return Err(payload(context, PayloadError::MalformedProtocol));
    }
    Ok(())
}

pub type RawWebSocket = crate::provider::runtime::websocket::RawWebSocket<BinanceWsCodec>;

async fn connect(
    url: Url,
    instrument: &Instrument,
    timeframe: Timeframe,
    config: WsConfig,
) -> Result<RawWebSocket, ProviderError> {
    connect_websocket_url(&url, instrument, timeframe, config, BinanceWsCodec, None).await
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub async fn connect_test_websocket(
    base_url: &str,
    instrument: &Instrument,
    timeframe: Timeframe,
    config: WsConfig,
) -> Result<RawWebSocket, ProviderError> {
    let url = test_websocket_url(base_url, instrument, timeframe)?;
    connect(url, instrument, timeframe, config).await
}

impl BinanceProvider {
    pub(super) async fn connect_live_socket(
        &self,
        instrument: &Instrument,
        timeframe: Timeframe,
    ) -> Result<RawWebSocket, ProviderError> {
        #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
        let url = websocket_url(instrument, timeframe)?;
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        let url = test_websocket_url(self.transport.websocket_base()?, instrument, timeframe)?;
        connect(url, instrument, timeframe, self.live.ws_config).await
    }
}
