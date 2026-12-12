//! Candle stream messages, endpoint selection and socket setup.

use super::candle::decode_okx_row;
use super::{OKX_MAX_RESPONSE_ROWS, channel, reject_unsupported_timeframe};
use crate::clock::unix_now_ms;
use crate::error::{ErrorContext, PayloadError, ProviderError};
use crate::model::{Candle, Instrument, Timeframe};
use crate::provider::payload;
use crate::provider::runtime::subscription::{
    SubscriptionCodec, SubscriptionEvent, buffer_before_ack,
};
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
const PRODUCTION_WS_BASE: &str = "wss://ws.okx.com:8443/ws/v5/business";
const SUBSCRIPTION_ID: &str = "fccli1";

#[derive(Clone, Debug, Default)]
pub struct OkxWsCodec {
    subscribed: bool,
    pre_ack: VecDeque<Candle>,
    now_ms: Option<i64>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum OkxDecoded {
    Candle(Candle),
    SubscribeAccepted { buffered: Vec<Candle> },
    ApplicationPong,
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
impl OkxWsCodec {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            subscribed: false,
            pre_ack: VecDeque::new(),
            now_ms: None,
        }
    }

    #[must_use]
    pub const fn with_now_ms(now_ms: i64) -> Self {
        Self {
            subscribed: false,
            pre_ack: VecDeque::new(),
            now_ms: Some(now_ms),
        }
    }
}

impl WsCodec for OkxWsCodec {
    type Outcome = OkxDecoded;

    fn decode_payload(
        &mut self,
        bytes: &[u8],
        instrument: &Instrument,
        timeframe: Timeframe,
        context: ErrorContext,
        outcomes: &mut VecDeque<DecodedFrame<Self::Outcome>>,
    ) -> Result<(), ProviderError> {
        if bytes == b"pong" {
            outcomes.push_back(DecodedFrame::Provider(OkxDecoded::ApplicationPong));
            return Ok(());
        }
        let malformed = || payload(&context, PayloadError::MalformedProtocol);
        let value: Value = serde_json::from_slice(bytes).map_err(|_| malformed())?;
        let event = value.get("event").and_then(Value::as_str);
        if event == Some("notice") {
            if value.get("code").and_then(Value::as_str) == Some("64008") {
                outcomes.push_back(DecodedFrame::ReconnectRequested);
            } else {
                outcomes.push_back(DecodedFrame::Ignored);
            }
            return Ok(());
        }
        if event == Some("error") {
            return Err(ProviderError::Protocol {
                context,
                detail: "provider reported a WebSocket error",
            });
        }
        let expected_channel = channel(timeframe)?;
        let arg_matches = |arg: &Value| {
            arg.get("channel").and_then(Value::as_str) == Some(expected_channel)
                && arg.get("instId").and_then(Value::as_str) == Some(instrument.provider_symbol())
        };
        if event == Some("subscribe") {
            let exact_ack = value.get("id").and_then(Value::as_str) == Some(SUBSCRIPTION_ID)
                && value.get("arg").is_some_and(arg_matches);
            if self.subscribed || !exact_ack {
                return Err(malformed());
            }
            self.subscribed = true;
            let buffered = self.pre_ack.drain(..).collect();
            outcomes.push_back(DecodedFrame::Provider(OkxDecoded::SubscribeAccepted {
                buffered,
            }));
            return Ok(());
        }
        let Some(arg) = value.get("arg") else {
            outcomes.push_back(DecodedFrame::Ignored);
            return Ok(());
        };
        if !arg_matches(arg) {
            return Err(ProviderError::Protocol {
                context,
                detail: "WebSocket candle market does not match subscription",
            });
        }
        let rows = value
            .get("data")
            .and_then(Value::as_array)
            .ok_or_else(malformed)?;
        if rows.len() > OKX_MAX_RESPONSE_ROWS {
            return Err(malformed());
        }
        let now_ms = self.now_ms.map_or_else(unix_now_ms, Ok)?;
        for row in rows {
            let fields = row.as_array().ok_or_else(|| {
                payload(
                    &context,
                    PayloadError::WrongArity {
                        expected: 9,
                        actual: 0,
                    },
                )
            })?;
            let candle = decode_okx_row(
                fields,
                instrument.market(),
                timeframe,
                &context,
                true,
                now_ms,
            )?;
            if self.subscribed {
                outcomes.push_back(DecodedFrame::Provider(OkxDecoded::Candle(candle)));
            } else {
                buffer_before_ack(
                    &mut self.pre_ack,
                    candle,
                    &context,
                    "Okx pre-ack candle buffer exceeded 16 distinct candles",
                )?;
            }
        }
        Ok(())
    }

    fn readiness_priority(outcome: &Self::Outcome) -> u8 {
        match outcome {
            OkxDecoded::Candle(_) => 1,
            OkxDecoded::SubscribeAccepted { .. } => 2,
            OkxDecoded::ApplicationPong => u8::MAX,
        }
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    fn is_subscribe_accepted(outcome: &Self::Outcome) -> bool {
        matches!(outcome, OkxDecoded::SubscribeAccepted { .. })
    }
}

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
pub fn websocket_url(instrument: &Instrument, timeframe: Timeframe) -> Result<Url, ProviderError> {
    websocket_url_from_base(PRODUCTION_WS_BASE, timeframe, false)
        .map_err(|error| contextualize_websocket_configuration(error, instrument, timeframe))
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub fn test_websocket_url(
    base_url: &str,
    instrument: &Instrument,
    timeframe: Timeframe,
) -> Result<Url, ProviderError> {
    websocket_url_from_base(base_url, timeframe, true)
        .map_err(|error| contextualize_websocket_configuration(error, instrument, timeframe))
}

fn websocket_url_from_base(
    base_url: &str,
    timeframe: Timeframe,
    loopback_only: bool,
) -> Result<Url, ProviderError> {
    reject_unsupported_timeframe(timeframe)?;
    let url = validate_websocket_base(base_url, loopback_only)?;
    if !loopback_only && url.path() != "/ws/v5/business" {
        return Err(ProviderError::Configuration(
            "invalid OKX business WebSocket URL",
        ));
    }
    Ok(url)
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub fn decode_ws_frame(
    codec: &mut OkxWsCodec,
    message: Message,
    instrument: &Instrument,
    timeframe: Timeframe,
    config: &WsConfig,
    outcomes: &mut VecDeque<DecodedFrame<OkxDecoded>>,
) {
    codec.decode(message, instrument, timeframe, config, outcomes);
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub type RawWebSocket = crate::provider::runtime::websocket::RawWebSocket<OkxWsCodec>;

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

impl SubscriptionCodec for OkxWsCodec {
    const HEARTBEAT: &'static str = "ping";
    const EARLY_CANDLE: &'static str =
        "Okx codec emitted a candle before subscribe acknowledgement";
    const DUPLICATE_ACK: &'static str = "duplicate Okx subscribe acknowledgement";

    fn subscribe_message(instrument: &Instrument, timeframe: Timeframe) -> String {
        serde_json::json!({
            "id": SUBSCRIPTION_ID,
            "op": "subscribe",
            "args": [{ "channel": channel(timeframe).expect("validated timeframe"), "instId": instrument.provider_symbol() }]
        }).to_string()
    }

    fn event(outcome: Self::Outcome) -> SubscriptionEvent {
        match outcome {
            OkxDecoded::Candle(candle) => SubscriptionEvent::Candle(candle),
            OkxDecoded::SubscribeAccepted { buffered } => SubscriptionEvent::Accepted(buffered),
            OkxDecoded::ApplicationPong => SubscriptionEvent::Pong,
        }
    }
}
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub fn test_subscribe_message(instrument: &Instrument, timeframe: Timeframe) -> String {
    OkxWsCodec::subscribe_message(instrument, timeframe)
}
