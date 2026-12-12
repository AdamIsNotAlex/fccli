//! Candle stream messages, endpoint selection and socket setup.

use super::{
    BYBIT_MAX_RESPONSE_ROWS, HISTORY, interval, reject_unsupported_timeframe, validate_instrument,
};
use crate::clock::unix_now_ms;
use crate::error::{ErrorContext, PayloadError, ProviderError};
use crate::model::{Candle, Instrument, Market, Timeframe};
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
const PRODUCTION_WS_SPOT_BASE: &str = "wss://stream.bybit.com/v5/public/spot";
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
const PRODUCTION_WS_LINEAR_BASE: &str = "wss://stream.bybit.com/v5/public/linear";

#[derive(Clone, Debug, Default)]
pub struct BybitWsCodec {
    subscribed: bool,
    pre_ack: VecDeque<Candle>,
    now_ms: Option<i64>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum BybitDecoded {
    Candle(Candle),
    SubscribeAccepted { buffered: Vec<Candle> },
    ApplicationPong,
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
impl BybitWsCodec {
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

impl WsCodec for BybitWsCodec {
    type Outcome = BybitDecoded;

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
        let is_exact_control_response = |ret_msg| {
            value.get("success").and_then(Value::as_bool) == Some(true)
                && value.get("ret_msg").and_then(Value::as_str) == Some(ret_msg)
                && value.as_object().is_some_and(|object| {
                    object.keys().all(|key| {
                        matches!(
                            key.as_str(),
                            "success" | "ret_msg" | "conn_id" | "req_id" | "op"
                        )
                    })
                })
        };
        if value.get("op").and_then(Value::as_str) == Some("ping") {
            if !is_exact_control_response("pong") {
                return Err(malformed());
            }
            outcomes.push_back(DecodedFrame::Provider(BybitDecoded::ApplicationPong));
            return Ok(());
        }
        if value.get("op").and_then(Value::as_str) == Some("subscribe") {
            let exact_ack = is_exact_control_response("subscribe");
            if self.subscribed || !exact_ack {
                return Err(malformed());
            }
            self.subscribed = true;
            outcomes.push_back(DecodedFrame::Provider(BybitDecoded::SubscribeAccepted {
                buffered: self.pre_ack.drain(..).collect(),
            }));
            return Ok(());
        }
        let expected_topic = topic(instrument, timeframe)?;
        if value.get("topic").and_then(Value::as_str) != Some(expected_topic.as_str())
            || value.get("type").and_then(Value::as_str) != Some("snapshot")
            || value.get("ts").and_then(Value::as_i64).is_none()
            || value.as_object().is_none_or(|object| {
                object
                    .keys()
                    .any(|key| !matches!(key.as_str(), "topic" | "type" | "ts" | "data" | "cs"))
            })
        {
            return Err(malformed());
        }
        let rows = value
            .get("data")
            .and_then(Value::as_array)
            .ok_or_else(malformed)?;
        if rows.len() > BYBIT_MAX_RESPONSE_ROWS {
            return Err(malformed());
        }
        let now_ms = self.now_ms.map_or_else(unix_now_ms, Ok)?;
        for row in rows {
            let object = row.as_object().ok_or_else(malformed)?;
            if object.keys().any(|key| {
                !matches!(
                    key.as_str(),
                    "start"
                        | "end"
                        | "interval"
                        | "open"
                        | "close"
                        | "high"
                        | "low"
                        | "volume"
                        | "turnover"
                        | "confirm"
                        | "timestamp"
                )
            }) {
                return Err(malformed());
            }
            let candle = decode_ws_candle(object, timeframe, &context, now_ms)?;
            if self.subscribed {
                outcomes.push_back(DecodedFrame::Provider(BybitDecoded::Candle(candle)));
            } else {
                buffer_before_ack(
                    &mut self.pre_ack,
                    candle,
                    &context,
                    "Bybit pre-ack candle buffer exceeded 16 distinct candles",
                )?;
            }
        }
        Ok(())
    }

    fn readiness_priority(outcome: &Self::Outcome) -> u8 {
        match outcome {
            BybitDecoded::Candle(_) => 1,
            BybitDecoded::SubscribeAccepted { .. } => 2,
            BybitDecoded::ApplicationPong => u8::MAX,
        }
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    fn is_subscribe_accepted(outcome: &Self::Outcome) -> bool {
        matches!(outcome, BybitDecoded::SubscribeAccepted { .. })
    }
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
        Market::Spot => PRODUCTION_WS_SPOT_BASE,
        Market::Perpetual => PRODUCTION_WS_LINEAR_BASE,
    }
}

fn websocket_url_from_base(
    base_url: &str,
    instrument: &Instrument,
    timeframe: Timeframe,
    loopback_only: bool,
) -> Result<Url, ProviderError> {
    reject_unsupported_timeframe(timeframe)?;
    validate_instrument(instrument)?;
    let url = validate_websocket_base(base_url, loopback_only)?;
    if !loopback_only {
        let expected = match instrument.market() {
            Market::Spot => "/v5/public/spot",
            Market::Perpetual => "/v5/public/linear",
        };
        if url.path() != expected {
            return Err(ProviderError::Configuration(
                "invalid Bybit public WebSocket URL",
            ));
        }
    }
    Ok(url)
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub fn decode_ws_frame(
    codec: &mut BybitWsCodec,
    message: Message,
    instrument: &Instrument,
    timeframe: Timeframe,
    config: &WsConfig,
    outcomes: &mut VecDeque<DecodedFrame<BybitDecoded>>,
) {
    codec.decode(message, instrument, timeframe, config, outcomes);
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub type RawWebSocket = crate::provider::runtime::websocket::RawWebSocket<BybitWsCodec>;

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

impl SubscriptionCodec for BybitWsCodec {
    const HEARTBEAT: &'static str = r#"{"op":"ping"}"#;
    const EARLY_CANDLE: &'static str =
        "Bybit codec emitted a candle before subscribe acknowledgement";
    const DUPLICATE_ACK: &'static str = "duplicate Bybit subscribe acknowledgement";

    fn subscribe_message(instrument: &Instrument, timeframe: Timeframe) -> String {
        serde_json::json!({ "op": "subscribe", "args": [topic(instrument, timeframe).expect("validated timeframe")] }).to_string()
    }

    fn event(outcome: Self::Outcome) -> SubscriptionEvent {
        match outcome {
            BybitDecoded::Candle(candle) => SubscriptionEvent::Candle(candle),
            BybitDecoded::SubscribeAccepted { buffered } => SubscriptionEvent::Accepted(buffered),
            BybitDecoded::ApplicationPong => SubscriptionEvent::Pong,
        }
    }
}

fn decode_ws_candle(
    object: &serde_json::Map<String, Value>,
    timeframe: Timeframe,
    context: &ErrorContext,
    now_ms: i64,
) -> Result<Candle, ProviderError> {
    let integer = |field: &'static str| {
        object
            .get(field)
            .and_then(Value::as_i64)
            .ok_or_else(|| payload(context, PayloadError::InvalidField { field }))
    };
    let text = |field: &'static str| {
        object
            .get(field)
            .and_then(Value::as_str)
            .ok_or_else(|| payload(context, PayloadError::InvalidField { field }))
    };
    let number = |field: &'static str| {
        text(field)?
            .parse::<f64>()
            .ok()
            .filter(|value| value.is_finite())
            .ok_or_else(|| payload(context, PayloadError::InvalidField { field }))
    };
    let open_time = integer("start")?;
    let close_time = HISTORY.close_time(timeframe, open_time, now_ms, context)?;
    if integer("end")? != close_time
        || text("interval")? != interval(timeframe)?
        || integer("timestamp")? < open_time
    {
        return Err(payload(context, PayloadError::MalformedProtocol));
    }
    let closed = object
        .get("confirm")
        .and_then(Value::as_bool)
        .ok_or_else(|| payload(context, PayloadError::InvalidField { field: "confirm" }))?;
    let volume = number("volume")?;
    let turnover = number("turnover")?;
    if volume < 0.0 || turnover < 0.0 {
        return Err(payload(
            context,
            PayloadError::InvalidField { field: "volume" },
        ));
    }
    Candle::from_ws(
        open_time,
        close_time,
        number("open")?,
        number("high")?,
        number("low")?,
        number("close")?,
        volume,
        closed,
    )
    .map_err(|source| ProviderError::Domain {
        context: context.clone(),
        source,
    })
}

fn topic(instrument: &Instrument, timeframe: Timeframe) -> Result<String, ProviderError> {
    Ok(format!(
        "kline.{}.{}",
        interval(timeframe)?,
        instrument.provider_symbol()
    ))
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub fn test_subscribe_message(instrument: &Instrument, timeframe: Timeframe) -> String {
    BybitWsCodec::subscribe_message(instrument, timeframe)
}
