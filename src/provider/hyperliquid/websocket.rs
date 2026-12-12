//! Candle stream messages, endpoint selection and socket setup.

use super::candle::{HlCandle, candle_market_matches, candle_ohlcv};
use crate::clock::unix_now_ms;
use crate::error::{ErrorContext, PayloadError, ProviderError};
use crate::model::{Candle, Instrument, Timeframe, WeekStart};
use crate::provider::payload;
use crate::provider::runtime::candles::{MAX_FUTURE_SKEW_MS, successor_updates};
use crate::provider::runtime::subscription::{SubscriptionCodec, SubscriptionEvent};
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
use crate::provider::runtime::websocket::WsConfig;
use crate::provider::runtime::websocket::{
    DecodedFrame, WsCodec, contextualize_websocket_configuration, validate_websocket_base,
};
use reqwest::Url;
use serde_json::Value;
use std::collections::VecDeque;
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
use tokio_tungstenite::tungstenite::Message;

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
const PRODUCTION_WS_BASE: &str = "wss://api.hyperliquid.xyz/ws";

#[derive(Clone, Debug, Default)]
pub struct HyperliquidWsCodec {
    retained_candle: Option<Candle>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum HyperliquidDecoded {
    Candle(Candle),
    SubscribeAccepted,
    ApplicationPong,
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
impl HyperliquidWsCodec {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            retained_candle: None,
        }
    }
}

impl WsCodec for HyperliquidWsCodec {
    type Outcome = HyperliquidDecoded;

    fn decode_payload(
        &mut self,
        bytes: &[u8],
        instrument: &Instrument,
        timeframe: Timeframe,
        context: ErrorContext,
        outcomes: &mut VecDeque<DecodedFrame<Self::Outcome>>,
    ) -> Result<(), ProviderError> {
        let malformed = || payload(&context, PayloadError::MalformedProtocol);
        let value: Value = serde_json::from_slice(bytes).map_err(|_| malformed())?;
        match value.get("channel").and_then(Value::as_str) {
            Some("subscriptionResponse") => {
                let valid = value.get("data").is_some_and(|data| {
                    data.get("method").and_then(Value::as_str) == Some("subscribe")
                        && data.get("subscription").is_some_and(|subscription| {
                            subscription.get("type").and_then(Value::as_str) == Some("candle")
                                && subscription.get("coin").and_then(Value::as_str)
                                    == Some(instrument.provider_symbol())
                                && subscription.get("interval").and_then(Value::as_str)
                                    == Some(timeframe.as_str())
                        })
                });
                if !valid {
                    return Err(malformed());
                }
                outcomes.push_back(DecodedFrame::Provider(
                    HyperliquidDecoded::SubscribeAccepted,
                ));
            }
            Some("pong") => {
                outcomes.push_back(DecodedFrame::Provider(HyperliquidDecoded::ApplicationPong))
            }
            Some("candle") => {
                let candidate = decode_candle_payload(&value, instrument, timeframe, &context)?;
                for candle in successor_updates(&mut self.retained_candle, candidate) {
                    outcomes.push_back(DecodedFrame::Provider(HyperliquidDecoded::Candle(candle)));
                }
            }
            _ => outcomes.push_back(DecodedFrame::Ignored),
        }
        Ok(())
    }

    fn readiness_priority(outcome: &Self::Outcome) -> u8 {
        match outcome {
            HyperliquidDecoded::Candle(_) => 1,
            HyperliquidDecoded::SubscribeAccepted => 2,
            HyperliquidDecoded::ApplicationPong => u8::MAX,
        }
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    fn is_subscribe_accepted(outcome: &Self::Outcome) -> bool {
        matches!(outcome, HyperliquidDecoded::SubscribeAccepted)
    }
}

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
pub fn websocket_url(instrument: &Instrument, timeframe: Timeframe) -> Result<Url, ProviderError> {
    websocket_url_from_base(PRODUCTION_WS_BASE, instrument, timeframe, false)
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

fn websocket_url_from_base(
    base_url: &str,
    instrument: &Instrument,
    timeframe: Timeframe,
    loopback_only: bool,
) -> Result<Url, ProviderError> {
    let url = validate_websocket_base(base_url, loopback_only)?;
    let _ = (instrument, timeframe);
    if url.path() != "/" && !url.path().is_empty() && url.path() != "/ws" {
        return Err(ProviderError::Configuration("invalid WebSocket base URL"));
    }
    Ok(url)
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub fn decode_ws_frame(
    codec: &mut HyperliquidWsCodec,
    message: Message,
    instrument: &Instrument,
    timeframe: Timeframe,
    config: &WsConfig,
    outcomes: &mut VecDeque<DecodedFrame<HyperliquidDecoded>>,
) {
    codec.decode(message, instrument, timeframe, config, outcomes);
}

fn decode_candle_payload(
    value: &Value,
    instrument: &Instrument,
    timeframe: Timeframe,
    context: &ErrorContext,
) -> Result<Candle, ProviderError> {
    let malformed = || payload(context, PayloadError::MalformedProtocol);
    let data = value.get("data").ok_or_else(malformed)?;
    let kline: HlCandle = serde_json::from_value(data.clone()).map_err(|_| malformed())?;
    candle_market_matches(&kline, instrument, timeframe, context, "WebSocket")?;
    validate_candle_time_window(&kline, timeframe, context)?;
    let (open, high, low, close, volume) = candle_ohlcv(&kline, context)?;
    Candle::from_ws(
        kline.open_time,
        kline.close_time,
        open,
        high,
        low,
        close,
        volume,
        false,
    )
    .map_err(|source| ProviderError::Domain {
        context: context.clone(),
        source,
    })
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub type RawWebSocket = crate::provider::runtime::websocket::RawWebSocket<HyperliquidWsCodec>;

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub async fn connect_test_websocket(
    base_url: &str,
    instrument: &Instrument,
    timeframe: Timeframe,
    config: WsConfig,
) -> Result<RawWebSocket, ProviderError> {
    let url = test_websocket_url(base_url, instrument, timeframe)?;
    crate::provider::runtime::subscription::connect(&url, instrument, timeframe, config).await
}

impl SubscriptionCodec for HyperliquidWsCodec {
    const HEARTBEAT: &'static str = r#"{"method":"ping"}"#;
    const EARLY_CANDLE: &'static str =
        "Hyperliquid candle arrived before subscribe acknowledgement";
    const DUPLICATE_ACK: &'static str = "duplicate Hyperliquid subscribe acknowledgement";

    fn subscribe_message(instrument: &Instrument, timeframe: Timeframe) -> String {
        serde_json::json!({
            "method": "subscribe",
            "subscription": {
                "type": "candle",
                "coin": instrument.provider_symbol(),
                "interval": timeframe.as_str(),
            }
        })
        .to_string()
    }

    fn event(outcome: Self::Outcome) -> SubscriptionEvent {
        match outcome {
            HyperliquidDecoded::Candle(candle) => SubscriptionEvent::Candle(candle),
            HyperliquidDecoded::SubscribeAccepted => SubscriptionEvent::Accepted(Vec::new()),
            HyperliquidDecoded::ApplicationPong => SubscriptionEvent::Pong,
        }
    }
}

fn validate_candle_time_window(
    candle: &HlCandle,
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
