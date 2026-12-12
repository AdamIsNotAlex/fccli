//! Candle stream messages, endpoint selection and socket setup.

use super::{
    BITGET_MAX_RESPONSE_ROWS, HISTORY, product_type, reject_unsupported_timeframe,
    validate_instrument, ws_channel,
};
use crate::clock::unix_now_ms;
use crate::error::{ErrorContext, PayloadError, ProviderError};
use crate::model::{Candle, Instrument, Market, Timeframe};
use crate::provider::payload;
use crate::provider::runtime::candles::successor_updates;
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
const PRODUCTION_WS_BASE: &str = "wss://ws.bitget.com/v2/ws/public";

#[derive(Clone, Debug, Default)]
pub struct BitgetWsCodec {
    subscribed: bool,
    pre_ack_candles: VecDeque<Candle>,
    now_ms: Option<i64>,
    retained_candle: Option<Candle>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum BitgetDecoded {
    Candle(Candle),
    SubscribeAccepted { buffered: Vec<Candle> },
    ApplicationPong,
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
impl BitgetWsCodec {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            subscribed: false,
            pre_ack_candles: VecDeque::new(),
            now_ms: None,
            retained_candle: None,
        }
    }

    #[must_use]
    pub const fn with_now_ms(now_ms: i64) -> Self {
        Self {
            subscribed: false,
            pre_ack_candles: VecDeque::new(),
            now_ms: Some(now_ms),
            retained_candle: None,
        }
    }
}

impl WsCodec for BitgetWsCodec {
    type Outcome = BitgetDecoded;

    fn decode_payload(
        &mut self,
        bytes: &[u8],
        instrument: &Instrument,
        timeframe: Timeframe,
        context: ErrorContext,
        outcomes: &mut VecDeque<DecodedFrame<Self::Outcome>>,
    ) -> Result<(), ProviderError> {
        if bytes == b"pong" {
            outcomes.push_back(DecodedFrame::Provider(BitgetDecoded::ApplicationPong));
            return Ok(());
        }
        let malformed = || payload(&context, PayloadError::MalformedProtocol);
        let value: Value = serde_json::from_slice(bytes).map_err(|_| malformed())?;
        let expected_arg = subscription_arg(instrument, timeframe);
        if value.get("event").and_then(Value::as_str) == Some("subscribe") {
            let valid = !self.subscribed
                && value.get("arg") == Some(&expected_arg)
                && value.get("connId").is_none_or(Value::is_string)
                && value.as_object().is_some_and(|object| {
                    object
                        .keys()
                        .all(|key| matches!(key.as_str(), "event" | "arg" | "connId"))
                });
            if !valid {
                return Err(malformed());
            }
            self.subscribed = true;
            outcomes.push_back(DecodedFrame::Provider(BitgetDecoded::SubscribeAccepted {
                buffered: self.pre_ack_candles.drain(..).collect(),
            }));
            return Ok(());
        }
        if value.get("event").and_then(Value::as_str) == Some("error") {
            return Err(ProviderError::Protocol {
                context,
                detail: "Bitget rejected the public subscription",
            });
        }
        let valid_envelope = value.get("arg") == Some(&expected_arg)
            && matches!(
                value.get("action").and_then(Value::as_str),
                Some("snapshot" | "update")
            )
            && value.get("ts").and_then(Value::as_i64).is_some()
            && value.as_object().is_some_and(|object| {
                object
                    .keys()
                    .all(|key| matches!(key.as_str(), "action" | "arg" | "data" | "ts"))
            });
        if !valid_envelope {
            return Err(malformed());
        }
        let rows = value
            .get("data")
            .and_then(Value::as_array)
            .ok_or_else(malformed)?;
        if rows.len() > BITGET_MAX_RESPONSE_ROWS {
            return Err(malformed());
        }
        let now_ms = self.now_ms.map_or_else(unix_now_ms, Ok)?;
        for row in rows {
            let fields = row.as_array().ok_or_else(malformed)?;
            let candidate = decode_ws_row(fields, timeframe, &context, now_ms)?;
            for candle in successor_updates(&mut self.retained_candle, candidate) {
                if self.subscribed {
                    outcomes.push_back(DecodedFrame::Provider(BitgetDecoded::Candle(candle)));
                } else {
                    buffer_before_ack(
                        &mut self.pre_ack_candles,
                        candle,
                        &context,
                        "Bitget pre-ack candle buffer exceeded 16 distinct candles",
                    )?;
                }
            }
        }
        Ok(())
    }

    fn readiness_priority(outcome: &Self::Outcome) -> u8 {
        match outcome {
            BitgetDecoded::Candle(_) => 1,
            BitgetDecoded::SubscribeAccepted { .. } => 2,
            BitgetDecoded::ApplicationPong => u8::MAX,
        }
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    fn is_subscribe_accepted(outcome: &Self::Outcome) -> bool {
        matches!(outcome, BitgetDecoded::SubscribeAccepted { .. })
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
    reject_unsupported_timeframe(timeframe)?;
    validate_instrument(instrument)?;
    let url = validate_websocket_base(base_url, loopback_only)?;
    if !loopback_only && url.path() != "/v2/ws/public" {
        return Err(ProviderError::Configuration(
            "invalid Bitget public WebSocket URL",
        ));
    }
    Ok(url)
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub fn decode_ws_frame(
    codec: &mut BitgetWsCodec,
    message: Message,
    instrument: &Instrument,
    timeframe: Timeframe,
    config: &WsConfig,
    outcomes: &mut VecDeque<DecodedFrame<BitgetDecoded>>,
) {
    codec.decode(message, instrument, timeframe, config, outcomes);
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub type RawWebSocket = crate::provider::runtime::websocket::RawWebSocket<BitgetWsCodec>;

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

impl SubscriptionCodec for BitgetWsCodec {
    const HEARTBEAT: &'static str = "ping";
    const EARLY_CANDLE: &'static str =
        "Bitget codec emitted a candle before subscribe acknowledgement";
    const DUPLICATE_ACK: &'static str = "duplicate Bitget subscribe acknowledgement";

    fn subscribe_message(instrument: &Instrument, timeframe: Timeframe) -> String {
        serde_json::json!({ "op": "subscribe", "args": [subscription_arg(instrument, timeframe)] })
            .to_string()
    }

    fn event(outcome: Self::Outcome) -> SubscriptionEvent {
        match outcome {
            BitgetDecoded::Candle(candle) => SubscriptionEvent::Candle(candle),
            BitgetDecoded::SubscribeAccepted { buffered } => SubscriptionEvent::Accepted(buffered),
            BitgetDecoded::ApplicationPong => SubscriptionEvent::Pong,
        }
    }
}

fn decode_ws_row(
    fields: &[Value],
    timeframe: Timeframe,
    context: &ErrorContext,
    now_ms: i64,
) -> Result<Candle, ProviderError> {
    if fields.len() != 8 {
        return Err(payload(
            context,
            PayloadError::WrongArity {
                expected: 8,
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
    let open_time = text(0, "timestamp")?
        .parse::<i64>()
        .map_err(|_| payload(context, PayloadError::InvalidField { field: "timestamp" }))?;
    let close_time = HISTORY.close_time(timeframe, open_time, now_ms, context)?;
    Candle::from_ws(
        open_time,
        close_time,
        number(1, "open")?,
        number(2, "high")?,
        number(3, "low")?,
        number(4, "close")?,
        number(5, "baseVolume")?,
        false,
    )
    .map_err(|source| ProviderError::Domain {
        context: context.clone(),
        source,
    })
}

fn subscription_arg(instrument: &Instrument, timeframe: Timeframe) -> Value {
    serde_json::json!({
        "instType": if instrument.market() == Market::Spot { "SPOT" } else { product_type(instrument).expect("validated instrument") },
        "channel": ws_channel(timeframe).expect("validated timeframe"),
        "instId": instrument.provider_symbol(),
    })
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub fn test_subscribe_message(instrument: &Instrument, timeframe: Timeframe) -> String {
    BitgetWsCodec::subscribe_message(instrument, timeframe)
}
