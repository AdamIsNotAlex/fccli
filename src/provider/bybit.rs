//! Bybit Spot and Perpetual REST history and raw WebSocket transport.

use std::{collections::VecDeque, sync::Arc, time::Duration};

use reqwest::{StatusCode, Url};
use serde::Deserialize;
use serde_json::Value;
use time::{Date, Month, OffsetDateTime};
#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

use crate::{
    cli::canonicalize_instrument,
    clock::{Clock, checked_deadline},
    error::{ErrorContext, ErrorOperation, PayloadError, ProviderError, SanitizedMessage},
    model::{
        Candle, HistoryRequest, HistoryRequestKind, Instrument, InstrumentSpec, Market, ProviderId,
        Timeframe,
    },
    provider::{
        LiveFeed, LiveRequest, MarketDataProvider, ProviderCapabilities, ProviderFuture,
        RateGateSnapshot,
        runtime::{
            http::{HttpRuntime, RateLimitDecision},
            live::LiveSupervisorConfig as SharedLiveSupervisorConfig,
        },
    },
};

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
use crate::{
    error::TimeoutKind,
    provider::runtime::{
        live::{
            ConnectionRotation, LiveAdapter, LiveConfig, LiveRateGate, LiveSocket, LiveSocketEvent,
            ProcessBlockPolicy, ReconciliationLimits,
        },
        websocket::{
            DecodedFrame, ReadinessInput, WsCodec, WsConfig, connect_websocket_url,
            contextualize_websocket_configuration, validate_websocket_base,
        },
    },
};

const KLINES_PATH: &str = "/v5/market/kline";
pub const REST_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
pub const REST_BODY_LIMIT: usize = 2 * 1024 * 1024;
pub const RATE_LIMIT_FALLBACK: Duration = Duration::from_secs(30);
pub const BYBIT_MAX_RESPONSE_ROWS: usize = 1000;
const UNSUPPORTED_TIMEFRAME: &str =
    "Bybit supports only 1m, 3m, 5m, 15m, 30m, 1h, 2h, 4h, 6h, 12h, 1d, 1w, and 1M";

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
const PRODUCTION_REST_BASE: &str = "https://api.bybit.com";
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
const PRODUCTION_WS_SPOT_BASE: &str = "wss://stream.bybit.com/v5/public/spot";
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
const PRODUCTION_WS_LINEAR_BASE: &str = "wss://stream.bybit.com/v5/public/linear";

pub const SUBSCRIBE_ACK_TIMEOUT: Duration = Duration::from_secs(10);
pub const APPLICATION_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);
pub const MESSAGE_INACTIVITY_TIMEOUT: Duration = Duration::from_secs(75);
const MAX_FUTURE_CANDLE_SKEW: Duration = Duration::from_secs(5 * 60);
const MAX_GAP_RECONCILIATION_CANDLES: usize = 64_000;
const MAX_GAP_RECONCILIATION_PAGES: usize = 64;
const MAX_PRE_ACK_CANDLES: usize = 16;
const FIRST_KLINE_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone, Debug)]
pub struct BybitLiveConfig {
    pub supervisor: SharedLiveSupervisorConfig,
    pub subscribe_ack_timeout: Duration,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub application_heartbeat_interval_for_test: Duration,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub heartbeat_test_hook: Option<HeartbeatTestHook>,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub subscribe_flush_test_hook: Option<SubscribeFlushTestHook>,
}
impl Default for BybitLiveConfig {
    fn default() -> Self {
        let mut supervisor = SharedLiveSupervisorConfig {
            first_kline_timeout: FIRST_KLINE_TIMEOUT,
            ..SharedLiveSupervisorConfig::default()
        };
        supervisor.ws_config.message_inactivity_timeout = MESSAGE_INACTIVITY_TIMEOUT;
        Self {
            supervisor,
            subscribe_ack_timeout: SUBSCRIBE_ACK_TIMEOUT,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            application_heartbeat_interval_for_test: APPLICATION_HEARTBEAT_INTERVAL,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            heartbeat_test_hook: None,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            subscribe_flush_test_hook: None,
        }
    }
}
impl BybitLiveConfig {
    pub fn validate(&self) -> Result<(), ProviderError> {
        self.supervisor.validate()?;
        if !(Duration::from_millis(1)..=Duration::from_secs(60))
            .contains(&self.subscribe_ack_timeout)
        {
            return Err(ProviderError::Configuration(
                "subscribe acknowledgement timeout is outside 1ms..=60s",
            ));
        }
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        if !(Duration::from_millis(1)..=Duration::from_secs(60))
            .contains(&self.application_heartbeat_interval_for_test)
        {
            return Err(ProviderError::Configuration(
                "application heartbeat interval is outside 1ms..=60s",
            ));
        }
        Ok(())
    }
}
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
use crate::provider::runtime::websocket::{HeartbeatTestHook, SubscribeFlushTestHook};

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

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
#[derive(Clone, Debug, Default)]
pub struct BybitWsCodec {
    subscribed: bool,
    pre_ack: VecDeque<Candle>,
    now_ms: Option<i64>,
}

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
#[derive(Clone, Debug, Default)]
pub(crate) struct BybitWsCodec {
    subscribed: bool,
    pre_ack: VecDeque<Candle>,
    now_ms: Option<i64>,
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
#[derive(Clone, Debug, PartialEq)]
pub enum BybitDecoded {
    Candle(Candle),
    SubscribeAccepted { buffered: Vec<Candle> },
    ApplicationPong,
}

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum BybitDecoded {
    Candle(Candle),
    SubscribeAccepted { buffered: Vec<Candle> },
    ApplicationPong,
}

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
impl BybitWsCodec {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            subscribed: false,
            pre_ack: VecDeque::new(),
            now_ms: None,
        }
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    #[must_use]
    pub const fn with_now_ms(now_ms: i64) -> Self {
        Self {
            subscribed: false,
            pre_ack: VecDeque::new(),
            now_ms: Some(now_ms),
        }
    }
}

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
impl WsCodec for BybitWsCodec {
    type Outcome = BybitDecoded;

    fn decode(
        &mut self,
        message: Message,
        instrument: &Instrument,
        timeframe: Timeframe,
        config: &WsConfig,
        output: &mut VecDeque<DecodedFrame<Self::Outcome>>,
    ) {
        decode_ws_frame(self, message, instrument, timeframe, config, output);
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
fn production_rest_base() -> &'static str {
    PRODUCTION_REST_BASE
}

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
fn production_ws_base(market: Market) -> &'static str {
    match market {
        Market::Spot => PRODUCTION_WS_SPOT_BASE,
        Market::Perpetual => PRODUCTION_WS_LINEAR_BASE,
    }
}

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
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
    decode_ws_frame_impl(codec, message, instrument, timeframe, config, outcomes);
}

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
fn decode_ws_frame(
    codec: &mut BybitWsCodec,
    message: Message,
    instrument: &Instrument,
    timeframe: Timeframe,
    config: &WsConfig,
    outcomes: &mut VecDeque<DecodedFrame<BybitDecoded>>,
) {
    decode_ws_frame_impl(codec, message, instrument, timeframe, config, outcomes);
}

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
fn decode_ws_frame_impl(
    codec: &mut BybitWsCodec,
    message: Message,
    instrument: &Instrument,
    timeframe: Timeframe,
    config: &WsConfig,
    outcomes: &mut VecDeque<DecodedFrame<BybitDecoded>>,
) {
    if let Err(error) = config.validate() {
        outcomes.push_back(DecodedFrame::ProviderError(error));
        return;
    }
    match message {
        Message::Text(text) => {
            decode_ws_payload(
                codec,
                text.as_bytes(),
                instrument,
                timeframe,
                config,
                outcomes,
            );
        }
        Message::Binary(bytes) => {
            decode_ws_payload(codec, &bytes, instrument, timeframe, config, outcomes);
        }
        Message::Close(frame) => {
            outcomes.push_back(DecodedFrame::Close(frame.map(|frame| frame.code)));
        }
        Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {
            outcomes.push_back(DecodedFrame::Ignored);
        }
    }
}

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
fn decode_ws_payload(
    codec: &mut BybitWsCodec,
    bytes: &[u8],
    instrument: &Instrument,
    timeframe: Timeframe,
    config: &WsConfig,
    outcomes: &mut VecDeque<DecodedFrame<BybitDecoded>>,
) {
    let context =
        ErrorContext::operation(ErrorOperation::WebSocket).with_market(instrument, timeframe);
    if bytes.len() > config.max_message_size {
        outcomes.push_back(DecodedFrame::ProviderError(payload(
            &context,
            PayloadError::OverBudget {
                limit_bytes: config.max_message_size,
            },
        )));
        return;
    }
    let value: Value = match serde_json::from_slice(bytes) {
        Ok(value) => value,
        Err(_) => {
            outcomes.push_back(DecodedFrame::ProviderError(payload(
                &context,
                PayloadError::MalformedProtocol,
            )));
            return;
        }
    };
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
        let exact_pong = is_exact_control_response("pong");
        if exact_pong {
            outcomes.push_back(DecodedFrame::Provider(BybitDecoded::ApplicationPong));
        } else {
            outcomes.push_back(DecodedFrame::ProviderError(payload(
                &context,
                PayloadError::MalformedProtocol,
            )));
        }
        return;
    }
    if value.get("op").and_then(Value::as_str) == Some("subscribe") {
        let exact_ack = is_exact_control_response("subscribe");
        if codec.subscribed || !exact_ack {
            outcomes.push_back(DecodedFrame::ProviderError(payload(
                &context,
                PayloadError::MalformedProtocol,
            )));
            return;
        }
        codec.subscribed = true;
        outcomes.push_back(DecodedFrame::Provider(BybitDecoded::SubscribeAccepted {
            buffered: codec.pre_ack.drain(..).collect(),
        }));
        return;
    }
    let expected_topic = match topic(instrument, timeframe) {
        Ok(topic) => topic,
        Err(error) => {
            outcomes.push_back(DecodedFrame::ProviderError(error));
            return;
        }
    };
    if value.get("topic").and_then(Value::as_str) != Some(expected_topic.as_str())
        || value.get("type").and_then(Value::as_str) != Some("snapshot")
        || value.get("ts").and_then(Value::as_i64).is_none()
        || value.as_object().is_none_or(|object| {
            object
                .keys()
                .any(|key| !matches!(key.as_str(), "topic" | "type" | "ts" | "data" | "cs"))
        })
    {
        outcomes.push_back(DecodedFrame::ProviderError(payload(
            &context,
            PayloadError::MalformedProtocol,
        )));
        return;
    }
    let Some(rows) = value.get("data").and_then(Value::as_array) else {
        outcomes.push_back(DecodedFrame::ProviderError(payload(
            &context,
            PayloadError::MalformedProtocol,
        )));
        return;
    };
    if rows.len() > BYBIT_MAX_RESPONSE_ROWS {
        outcomes.push_back(DecodedFrame::ProviderError(payload(
            &context,
            PayloadError::MalformedProtocol,
        )));
        return;
    }
    let now_ms = match codec.now_ms.map_or_else(unix_now_ms, Ok) {
        Ok(value) => value,
        Err(error) => {
            outcomes.push_back(DecodedFrame::ProviderError(error));
            return;
        }
    };
    for row in rows {
        let Some(object) = row.as_object() else {
            outcomes.push_back(DecodedFrame::ProviderError(payload(
                &context,
                PayloadError::MalformedProtocol,
            )));
            return;
        };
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
            outcomes.push_back(DecodedFrame::ProviderError(payload(
                &context,
                PayloadError::MalformedProtocol,
            )));
            return;
        }
        let candle = match decode_ws_candle(object, timeframe, &context, now_ms) {
            Ok(candle) => candle,
            Err(error) => {
                outcomes.push_back(DecodedFrame::ProviderError(error));
                return;
            }
        };
        if codec.subscribed {
            outcomes.push_back(DecodedFrame::Provider(BybitDecoded::Candle(candle)));
        } else if let Some(existing) = codec
            .pre_ack
            .iter_mut()
            .find(|item| item.open_time() == candle.open_time())
        {
            *existing = candle;
        } else if codec.pre_ack.len() == MAX_PRE_ACK_CANDLES {
            outcomes.push_back(DecodedFrame::ProviderError(ProviderError::Protocol {
                context: context.clone(),
                detail: "Bybit pre-ack candle buffer exceeded 16 distinct candles",
            }));
            return;
        } else {
            codec.pre_ack.push_back(candle);
        }
    }
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub type RawWebSocket = crate::provider::runtime::websocket::RawWebSocket<BybitWsCodec>;

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
pub(crate) type RawWebSocket = crate::provider::runtime::websocket::RawWebSocket<BybitWsCodec>;

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
pub(crate) async fn connect_websocket(
    instrument: &Instrument,
    timeframe: Timeframe,
    config: WsConfig,
) -> Result<RawWebSocket, ProviderError> {
    let url = websocket_url(instrument, timeframe)?;
    connect_websocket_url(
        &url,
        instrument,
        timeframe,
        config,
        BybitWsCodec::new(),
        Some(Message::Text(r#"{"op":"ping"}"#.into())),
    )
    .await
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub async fn connect_test_websocket(
    base_url: &str,
    instrument: &Instrument,
    timeframe: Timeframe,
    config: WsConfig,
) -> Result<RawWebSocket, ProviderError> {
    let url = test_websocket_url(base_url, instrument, timeframe)?;
    connect_websocket_url(
        &url,
        instrument,
        timeframe,
        config,
        BybitWsCodec::new(),
        Some(Message::Text(r#"{"op":"ping"}"#.into())),
    )
    .await
}

#[derive(Clone)]
pub struct BybitProvider {
    http: HttpRuntime,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    base_url: Url,
    clock: Arc<dyn Clock>,
    rate_limit_fallback: Duration,
    live: BybitLiveConfig,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    ws_base_url: Option<String>,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    now_ms: Option<i64>,
}
struct BybitBuildConfig {
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    base_url: Url,
    request_timeout: Duration,
    body_limit: usize,
    rate_limit_fallback: Duration,
    live: BybitLiveConfig,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    ws_base_url: Option<String>,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    now_ms: Option<i64>,
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
#[derive(Clone, Debug)]
pub struct BybitTestConfig {
    pub base_url: String,
    pub request_timeout: Duration,
    pub body_limit: usize,
    pub rate_limit_fallback: Duration,
    pub now_ms: Option<i64>,
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
impl BybitTestConfig {
    #[must_use]
    pub fn loopback(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
            request_timeout: REST_REQUEST_TIMEOUT,
            body_limit: REST_BODY_LIMIT,
            rate_limit_fallback: RATE_LIMIT_FALLBACK,
            now_ms: None,
        }
    }

    #[must_use]
    pub fn with_websocket_base(self, base_url: impl Into<String>) -> BybitLiveTestConfig {
        BybitLiveTestConfig {
            rest: self,
            ws_base_url: base_url.into(),
            live: BybitLiveConfig::default(),
        }
    }
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
#[derive(Clone, Debug)]
pub struct BybitLiveTestConfig {
    pub rest: BybitTestConfig,
    pub ws_base_url: String,
    pub live: BybitLiveConfig,
}

impl BybitProvider {
    #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
    pub fn new(clock: Arc<dyn Clock>) -> Result<Self, ProviderError> {
        Self::build(
            clock,
            BybitBuildConfig {
                request_timeout: REST_REQUEST_TIMEOUT,
                body_limit: REST_BODY_LIMIT,
                rate_limit_fallback: RATE_LIMIT_FALLBACK,
                live: BybitLiveConfig::default(),
            },
        )
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub fn new_test(
        base_url: impl AsRef<str>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ProviderError> {
        Self::new_test_with_config_and_clock(BybitTestConfig::loopback(base_url.as_ref()), clock)
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub fn new_test_with_config_and_clock(
        config: BybitTestConfig,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ProviderError> {
        let base_url = validate_loopback_base(&config.base_url)?;
        Self::build(
            clock,
            BybitBuildConfig {
                base_url,
                request_timeout: config.request_timeout,
                body_limit: config.body_limit,
                rate_limit_fallback: config.rate_limit_fallback,
                live: BybitLiveConfig::default(),
                ws_base_url: None,
                now_ms: config.now_ms,
            },
        )
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub fn new_test_live(
        config: BybitLiveTestConfig,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ProviderError> {
        let base_url = validate_loopback_base(&config.rest.base_url)?;
        validate_loopback_ws_base(&config.ws_base_url)?;
        Self::build(
            clock,
            BybitBuildConfig {
                base_url,
                request_timeout: config.rest.request_timeout,
                body_limit: config.rest.body_limit,
                rate_limit_fallback: config.rest.rate_limit_fallback,
                live: config.live,
                ws_base_url: Some(config.ws_base_url),
                now_ms: config.rest.now_ms,
            },
        )
    }

    fn build(clock: Arc<dyn Clock>, config: BybitBuildConfig) -> Result<Self, ProviderError> {
        if config.request_timeout.is_zero()
            || config.body_limit == 0
            || config.rate_limit_fallback.is_zero()
        {
            return Err(ProviderError::Configuration(
                "REST timeout, body limit, and fallback must be positive",
            ));
        }
        config.live.validate()?;
        let http = HttpRuntime::new(
            Arc::clone(&clock),
            config.request_timeout,
            config.body_limit,
        )?;
        Ok(Self {
            http,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            base_url: config.base_url,
            clock,
            rate_limit_fallback: config.rate_limit_fallback,
            live: config.live,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            ws_base_url: config.ws_base_url,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            now_ms: config.now_ms,
        })
    }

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
        self.await_gate(&cancellation, &context).await?;
        #[cfg(any(
            all(feature = "production-transport", not(feature = "test-transport")),
            all(feature = "test-transport", not(feature = "production-transport"))
        ))]
        {
            #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
            let mut url = Url::parse(production_rest_base())
                .map_err(|_| ProviderError::Configuration("invalid production REST base URL"))?;
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            let mut url = self.base_url.clone();
            url.set_path(KLINES_PATH);
            url.set_query(None);
            let mut query = vec![
                ("category", category(instrument.market()).to_owned()),
                ("symbol", instrument.provider_symbol().to_owned()),
                ("interval", interval(timeframe)?.to_owned()),
                ("limit", request.limit().to_string()),
            ];
            match request.kind() {
                HistoryRequestKind::Latest => {}
                HistoryRequestKind::Older => query.push((
                    "end",
                    request
                        .end_time()
                        .ok_or(ProviderError::Invariant(
                            "older history request is missing endTime",
                        ))?
                        .to_string(),
                )),
                HistoryRequestKind::Gap => {
                    let start = request.start_time().ok_or(ProviderError::Invariant(
                        "gap history request is missing startTime",
                    ))?;
                    let end = request.end_time().ok_or(ProviderError::Invariant(
                        "gap history request is missing endTime",
                    ))?;
                    query.push(("start", start.to_string()));
                    query.push((
                        "end",
                        page_upper_bound(timeframe, start, request.limit())?
                            .min(end)
                            .to_string(),
                    ));
                }
            }
            let response = self
                .http
                .send(
                    self.http.client().get(url).query(&query),
                    &cancellation,
                    &context,
                )
                .await?;
            if response.status() == StatusCode::TOO_MANY_REQUESTS {
                return self.handle_rate_limit(&response, context);
            }
            if response.status() == StatusCode::FORBIDDEN {
                let bytes = self
                    .http
                    .read_capped(response, &cancellation, &context)
                    .await?;
                if bytes == b"Access too frequent" {
                    let deadline = checked_deadline(self.clock.now(), Duration::from_secs(10 * 60))
                        .map_err(|_| {
                            ProviderError::Invariant("access-frequency deadline overflow")
                        })?;
                    self.http.apply_rate_limit(
                        RateLimitDecision::TimedUntil(deadline),
                        context,
                        StatusCode::FORBIDDEN,
                    )?;
                    unreachable!("rate-limit application always returns an error")
                }
                return Err(map_http_error(StatusCode::FORBIDDEN, &bytes, context));
            }
            let bytes = self
                .http
                .read_response(response, &cancellation, context.clone(), map_http_error)
                .await?;
            let envelope: BybitEnvelope = serde_json::from_slice(&bytes)
                .map_err(|_| payload(&context, PayloadError::MalformedJson))?;
            if envelope.ret_code == 10006 {
                let deadline = checked_deadline(self.clock.now(), self.rate_limit_fallback)
                    .map_err(|_| ProviderError::Invariant("rate-limit deadline overflow"))?;
                self.http.apply_rate_limit(
                    RateLimitDecision::TimedUntil(deadline),
                    context.clone(),
                    StatusCode::OK,
                )?;
            }
            decode_candles(
                envelope,
                instrument,
                timeframe,
                request,
                context,
                self.unix_now_ms()?,
            )
        }
        #[cfg(all(feature = "production-transport", feature = "test-transport"))]
        {
            let _ = request;
            unreachable!("mutually exclusive transport features are rejected by src/lib.rs")
        }
    }

    async fn await_gate(
        &self,
        cancellation: &CancellationToken,
        context: &ErrorContext,
    ) -> Result<(), ProviderError> {
        self.http
            .await_gate(cancellation, context, |_| {
                ProviderError::Invariant("Bybit rate gate cannot be process-blocked")
            })
            .await
    }

    fn handle_rate_limit(
        &self,
        response: &reqwest::Response,
        context: ErrorContext,
    ) -> Result<Vec<Candle>, ProviderError> {
        let deadline = response
            .headers()
            .get("x-bapi-limit-reset-timestamp")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<i64>().ok())
            .and_then(|reset_ms| {
                reset_ms
                    .checked_sub(self.unix_now_ms().ok()?)
                    .filter(|delta| *delta > 0)
            })
            .and_then(|delta| u64::try_from(delta).ok())
            .and_then(|delta| checked_deadline(self.clock.now(), Duration::from_millis(delta)).ok())
            .or_else(|| checked_deadline(self.clock.now(), self.rate_limit_fallback).ok())
            .ok_or(ProviderError::Invariant("rate-limit deadline overflow"))?;
        self.http.apply_rate_limit(
            RateLimitDecision::TimedUntil(deadline),
            context,
            response.status(),
        )?;
        unreachable!("rate-limit application always returns an error")
    }
    pub fn canonicalize(&self, spec: &InstrumentSpec) -> Result<Instrument, ProviderError> {
        if spec.provider().as_str() != "bybit" || spec.venue().is_some() {
            return Err(ProviderError::Configuration(
                "instrument is not valid for Bybit",
            ));
        }
        let local = canonicalize_instrument(spec)
            .map_err(|_| ProviderError::Configuration("instrument is not valid for Bybit"))?;
        let symbol = match (spec.market(), local.quote()) {
            (Market::Spot, _) => format!("{}{}", local.base(), local.quote()),
            (Market::Perpetual, "USDT") => format!("{}USDT", local.base()),
            (Market::Perpetual, "USDC") => format!("{}PERP", local.base()),
            (Market::Perpetual, _) => {
                return Err(ProviderError::Configuration(
                    "Bybit linear perpetual quote must be USDT or USDC",
                ));
            }
        };
        Instrument::new(
            spec.provider().clone(),
            spec.market(),
            local.base(),
            local.quote(),
            symbol,
        )
        .map_err(|_| ProviderError::Configuration("instrument is not valid for Bybit"))
    }

    fn unix_now_ms(&self) -> Result<i64, ProviderError> {
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        if let Some(now_ms) = self.now_ms {
            return Ok(now_ms);
        }
        unix_now_ms()
    }

    #[must_use]
    pub fn rate_gate(&self) -> RateGateSnapshot {
        self.http.gate_snapshot()
    }

    fn history_page_limit(&self) -> u16 {
        1000
    }

    #[cfg(any(
        all(feature = "production-transport", not(feature = "test-transport")),
        all(feature = "test-transport", not(feature = "production-transport"))
    ))]
    async fn connect_live_socket(
        &self,
        instrument: &Instrument,
        timeframe: Timeframe,
    ) -> Result<RawWebSocket, ProviderError> {
        #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
        {
            connect_websocket(instrument, timeframe, self.live.supervisor.ws_config).await
        }
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        {
            let base = self
                .ws_base_url
                .as_deref()
                .ok_or(ProviderError::Configuration(
                    "test WebSocket base URL is required for live feeds",
                ))?;
            connect_test_websocket(base, instrument, timeframe, self.live.supervisor.ws_config)
                .await
        }
        #[cfg(all(feature = "production-transport", feature = "test-transport"))]
        {
            let _ = (instrument, timeframe);
            unreachable!("mutually exclusive transport features are rejected by src/lib.rs")
        }
    }
}

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
pub(crate) struct BybitLiveAdapter {
    provider: BybitProvider,
}

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
impl BybitLiveAdapter {
    fn new(provider: BybitProvider) -> Self {
        Self { provider }
    }

    fn subscribe_ack_timeout(
        &self,
        instrument: &Instrument,
        timeframe: Timeframe,
    ) -> ProviderError {
        ProviderError::Timeout {
            context: ErrorContext::operation(ErrorOperation::WebSocket)
                .with_market(instrument, timeframe),
            kind: TimeoutKind::SubscribeAck,
        }
    }
}

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
pub(crate) struct BybitLiveSocket {
    raw: RawWebSocket,
    buffered: VecDeque<Candle>,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    stalled_write_probe_frames: usize,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    stalled_write_probe_payload_size: usize,
}

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
impl LiveSocket for BybitLiveSocket {
    async fn read(&mut self) -> Result<LiveSocketEvent, ProviderError> {
        if let Some(candle) = self.buffered.pop_front() {
            return Ok(LiveSocketEvent::Candle(candle));
        }
        match self.raw.read().await? {
            DecodedFrame::Provider(BybitDecoded::Candle(candle)) => {
                Ok(LiveSocketEvent::Candle(candle))
            }
            DecodedFrame::Ignored | DecodedFrame::Provider(BybitDecoded::ApplicationPong) => {
                Ok(LiveSocketEvent::Ignored)
            }
            DecodedFrame::ProviderError(error) => Ok(LiveSocketEvent::DecodedError(error)),
            DecodedFrame::Close(_) | DecodedFrame::ReconnectRequested => {
                self.raw.finalize_peer_close().await?;
                Ok(LiveSocketEvent::ReconnectRequested)
            }
            DecodedFrame::Provider(BybitDecoded::SubscribeAccepted { .. }) => Ok(
                LiveSocketEvent::ProtocolViolation("duplicate Bybit subscribe acknowledgement"),
            ),
        }
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    async fn after_gap_sync_test_probe(&mut self) -> Result<(), ProviderError> {
        if self.stalled_write_probe_frames == 0 {
            return Ok(());
        }
        let payload = Message::Binary(vec![0; self.stalled_write_probe_payload_size].into());
        for _ in 0..self.stalled_write_probe_frames {
            self.raw.send(payload.clone()).await?;
        }
        Ok(())
    }
}

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
impl LiveAdapter for BybitLiveAdapter {
    type Socket = BybitLiveSocket;

    fn validate_request(
        &self,
        _instrument: &Instrument,
        timeframe: Timeframe,
    ) -> Result<(), ProviderError> {
        reject_unsupported_timeframe(timeframe)
    }

    async fn connect_ready_socket(
        &self,
        instrument: Instrument,
        timeframe: Timeframe,
    ) -> Result<Self::Socket, ProviderError> {
        let mut raw = self
            .provider
            .connect_live_socket(&instrument, timeframe)
            .await?;
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        if self.provider.live.supervisor.stalled_write_probe_frames != 0 {
            let payload_size = self
                .provider
                .live
                .supervisor
                .ws_config
                .write_buffer_size
                .min(self.provider.live.supervisor.ws_config.max_frame_size)
                .min(self.provider.live.supervisor.ws_config.max_message_size)
                .max(1);
            let payload = Message::Binary(vec![0; payload_size].into());
            for _ in 0..self.provider.live.supervisor.stalled_write_probe_frames {
                raw.send(payload.clone()).await?;
            }
        }
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        {
            raw.subscribe_flush_test_hook = self.provider.live.subscribe_flush_test_hook.clone();
        }
        raw.send(Message::Text(
            subscribe_message(&instrument, timeframe).into(),
        ))
        .await?;
        let ack_deadline = checked_deadline(
            self.provider.clock.now(),
            self.provider.live.subscribe_ack_timeout,
        )
        .map_err(|_| ProviderError::Invariant("subscribe-ack deadline overflow"))?;
        let buffered = loop {
            let inactivity_deadline = raw.inactivity_deadline();
            tokio::select! {
                biased;
                input = raw.read_readiness() => match input {
                    ReadinessInput::Error(error) => return Err(error),
                    ReadinessInput::Frame(DecodedFrame::Provider(BybitDecoded::SubscribeAccepted { buffered })) => break buffered,
                    ReadinessInput::Frame(DecodedFrame::Ignored | DecodedFrame::Provider(BybitDecoded::ApplicationPong)) => {
                        if self.provider.clock.now() >= ack_deadline {
                            return Err(self.subscribe_ack_timeout(&instrument, timeframe));
                        }
                    }
                    ReadinessInput::Frame(DecodedFrame::Close(_) | DecodedFrame::ReconnectRequested) => {
                        raw.finalize_peer_close().await?;
                        return Err(ProviderError::Protocol { context: ErrorContext::operation(ErrorOperation::WebSocket).with_market(&instrument, timeframe), detail: "WebSocket peer requested reconnect" });
                    }
                    ReadinessInput::Frame(DecodedFrame::ProviderError(error)) => return Err(error),
                    ReadinessInput::Frame(DecodedFrame::Provider(BybitDecoded::Candle(_))) => return Err(ProviderError::Protocol { context: ErrorContext::operation(ErrorOperation::WebSocket).with_market(&instrument, timeframe), detail: "Bybit codec emitted a candle before subscribe acknowledgement" }),
                },
                () = self.provider.clock.sleep_until(ack_deadline) => return Err(self.subscribe_ack_timeout(&instrument, timeframe)),
                () = tokio::time::sleep_until(inactivity_deadline) => return Err(ProviderError::Timeout { context: ErrorContext::operation(ErrorOperation::WebSocket).with_market(&instrument, timeframe), kind: TimeoutKind::WebSocketInactivity }),
            }
        };
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        {
            raw.heartbeat_test_hook = self.provider.live.heartbeat_test_hook.clone();
        }
        #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
        raw.start_application_heartbeat(APPLICATION_HEARTBEAT_INTERVAL);
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        raw.start_application_heartbeat(self.provider.live.application_heartbeat_interval_for_test);
        Ok(BybitLiveSocket {
            raw,
            buffered: buffered.into(),
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            stalled_write_probe_frames: self.provider.live.supervisor.stalled_write_probe_frames,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            stalled_write_probe_payload_size: self
                .provider
                .live
                .supervisor
                .ws_config
                .write_buffer_size
                .min(self.provider.live.supervisor.ws_config.max_frame_size)
                .min(self.provider.live.supervisor.ws_config.max_message_size)
                .max(1),
        })
    }

    async fn history(
        &self,
        instrument: Instrument,
        timeframe: Timeframe,
        request: HistoryRequest,
        cancellation: CancellationToken,
    ) -> Result<Vec<Candle>, ProviderError> {
        self.provider
            .history(&instrument, timeframe, request, cancellation)
            .await
    }

    fn rate_gate(&self) -> LiveRateGate {
        LiveRateGate {
            snapshot: self.provider.rate_gate(),
            process_block: ProcessBlockPolicy::Forbidden(
                "Bybit rate gate cannot be process-blocked",
            ),
        }
    }

    fn live_config(&self) -> LiveConfig<'_> {
        LiveConfig {
            supervisor: &self.provider.live.supervisor,
            reconciliation: ReconciliationLimits {
                max_successors: MAX_GAP_RECONCILIATION_CANDLES,
                max_pages: MAX_GAP_RECONCILIATION_PAGES,
                span_exceeded: "Bybit gap reconciliation target exceeds the per-generation span limit",
                page_exceeded: "Bybit gap reconciliation exceeded the per-generation page limit",
                distinct_exceeded: "Bybit gap reconciliation exceeded the distinct buffered-candle limit",
            },
        }
    }

    fn connection_rotation(&self) -> ConnectionRotation {
        ConnectionRotation::Never
    }
}

impl MarketDataProvider for BybitProvider {
    fn id(&self) -> ProviderId {
        ProviderId::new("bybit").expect("static provider id")
    }
    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            markets: &[Market::Spot, Market::Perpetual],
            timeframes: &[
                Timeframe::Minute1,
                Timeframe::Minute3,
                Timeframe::Minute5,
                Timeframe::Minute15,
                Timeframe::Minute30,
                Timeframe::Hour1,
                Timeframe::Hour2,
                Timeframe::Hour4,
                Timeframe::Hour6,
                Timeframe::Hour12,
                Timeframe::Day1,
                Timeframe::Week1,
                Timeframe::Month1,
            ],
            history_page_limit: self.history_page_limit(),
        }
    }
    fn canonicalize(&self, spec: &InstrumentSpec) -> Result<Instrument, ProviderError> {
        BybitProvider::canonicalize(self, spec)
    }
    fn history<'a>(
        &'a self,
        instrument: &'a Instrument,
        timeframe: Timeframe,
        request: HistoryRequest,
        cancellation: CancellationToken,
    ) -> ProviderFuture<'a, Vec<Candle>> {
        Box::pin(BybitProvider::history(
            self,
            instrument,
            timeframe,
            request,
            cancellation,
        ))
    }
    fn open_live<'a>(&'a self, request: LiveRequest) -> ProviderFuture<'a, LiveFeed> {
        #[cfg(any(
            all(feature = "production-transport", not(feature = "test-transport")),
            all(feature = "test-transport", not(feature = "production-transport"))
        ))]
        {
            let adapter = BybitLiveAdapter::new(self.clone());
            let clock = Arc::clone(&self.clock);
            let capabilities = MarketDataProvider::capabilities(self);
            Box::pin(crate::provider::runtime::live::open_live(
                adapter,
                clock,
                capabilities,
                request,
            ))
        }
        #[cfg(all(feature = "production-transport", feature = "test-transport"))]
        {
            let _ = request;
            Box::pin(async {
                unreachable!("mutually exclusive transport features are rejected by src/lib.rs")
            })
        }
    }

    fn rate_gate(&self) -> RateGateSnapshot {
        BybitProvider::rate_gate(self)
    }
}
fn unix_now_ms() -> Result<i64, ProviderError> {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_millis()).ok())
        .ok_or(ProviderError::Invariant("unix epoch clock is unavailable"))
}

fn decode_candles(
    envelope: BybitEnvelope,
    instrument: &Instrument,
    timeframe: Timeframe,
    request: HistoryRequest,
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
        || result.list.len() > usize::from(request.limit())
    {
        return Err(payload(&context, PayloadError::MalformedProtocol));
    }
    let (window_start, window_end) = match request.kind() {
        HistoryRequestKind::Latest => (None, None),
        HistoryRequestKind::Older => (None, request.end_time()),
        HistoryRequestKind::Gap => {
            let start = request.start_time().ok_or(ProviderError::Invariant(
                "gap history request is missing startTime",
            ))?;
            let end = request.end_time().ok_or(ProviderError::Invariant(
                "gap history request is missing endTime",
            ))?;
            (
                Some(start),
                Some(page_upper_bound(timeframe, start, request.limit())?.min(end)),
            )
        }
    };
    let mut candles = Vec::with_capacity(result.list.len());
    let mut previous = None;
    for row in &result.list {
        let candle = decode_rest_row(row, timeframe, &context, now_ms)?;
        let outside = window_start.is_some_and(|start| candle.open_time() < start)
            || window_end.is_some_and(|end| candle.open_time() > end);
        if previous.is_some_and(|open| candle.open_time() >= open) || outside {
            return Err(payload(&context, PayloadError::MalformedProtocol));
        }
        previous = Some(candle.open_time());
        candles.push(candle);
    }
    candles.reverse();
    Ok(candles)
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
    let close_time = validated_close_time(timeframe, open_time, now_ms, context)?;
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
    let close_time = validated_close_time(timeframe, open_time, now_ms, context)?;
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

fn validated_close_time(
    timeframe: Timeframe,
    open_time: i64,
    now_ms: i64,
    context: &ErrorContext,
) -> Result<i64, ProviderError> {
    let close_time = timeframe_successor_open(timeframe, open_time)
        .and_then(|next| next.checked_sub(1))
        .ok_or_else(|| payload(context, PayloadError::MalformedProtocol))?;
    let future_limit = i64::try_from(MAX_FUTURE_CANDLE_SKEW.as_millis())
        .ok()
        .and_then(|skew| now_ms.checked_add(skew))
        .ok_or(ProviderError::Invariant("future candle bound overflow"))?;
    if open_time > future_limit {
        return Err(payload(context, PayloadError::MalformedProtocol));
    }
    Ok(close_time)
}

fn page_upper_bound(timeframe: Timeframe, start: i64, limit: u16) -> Result<i64, ProviderError> {
    let mut upper = start;
    for _ in 1..limit {
        upper = timeframe_successor_open(timeframe, upper).ok_or(ProviderError::Configuration(
            "Bybit history gap start is off grid",
        ))?;
    }
    timeframe_successor_open(timeframe, upper).ok_or(ProviderError::Configuration(
        "Bybit history gap start is off grid",
    ))?;
    Ok(upper)
}

fn timeframe_successor_open(timeframe: Timeframe, open_time: i64) -> Option<i64> {
    let fixed_grid = match timeframe {
        Timeframe::Second1 | Timeframe::Hour8 | Timeframe::Day3 => return None,
        Timeframe::Minute1 => Some((60_000, 0)),
        Timeframe::Minute3 => Some((180_000, 0)),
        Timeframe::Minute5 => Some((300_000, 0)),
        Timeframe::Minute15 => Some((900_000, 0)),
        Timeframe::Minute30 => Some((1_800_000, 0)),
        Timeframe::Hour1 => Some((3_600_000, 0)),
        Timeframe::Hour2 => Some((7_200_000, 0)),
        Timeframe::Hour4 => Some((14_400_000, 0)),
        Timeframe::Hour6 => Some((21_600_000, 0)),
        Timeframe::Hour12 => Some((43_200_000, 0)),
        Timeframe::Day1 => Some((86_400_000, 0)),
        Timeframe::Week1 => Some((604_800_000, 4 * 86_400_000)),
        Timeframe::Month1 => None,
    };
    if let Some((period_ms, grid_offset_ms)) = fixed_grid {
        if open_time.checked_sub(grid_offset_ms)?.rem_euclid(period_ms) != 0 {
            return None;
        }
        return open_time.checked_add(period_ms);
    }
    let timestamp =
        OffsetDateTime::from_unix_timestamp_nanos(i128::from(open_time) * 1_000_000).ok()?;
    if timestamp.time() != time::Time::MIDNIGHT || timestamp.day() != 1 {
        return None;
    }
    let (year, month) = if timestamp.month() == Month::December {
        (timestamp.year().checked_add(1)?, Month::January)
    } else {
        (timestamp.year(), timestamp.month().next())
    };
    i64::try_from(
        Date::from_calendar_date(year, month, 1)
            .ok()?
            .midnight()
            .assume_utc()
            .unix_timestamp_nanos()
            / 1_000_000,
    )
    .ok()
}
fn map_http_error(status: StatusCode, _bytes: &[u8], context: ErrorContext) -> ProviderError {
    if status.is_client_error() {
        ProviderError::ClientStatus {
            context,
            status: status.as_u16(),
            code: None,
            message: None,
        }
    } else {
        ProviderError::ServerStatus {
            context,
            status: status.as_u16(),
        }
    }
}

fn payload(context: &ErrorContext, source: PayloadError) -> ProviderError {
    ProviderError::Payload {
        context: context.clone(),
        source,
    }
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
fn validate_loopback_base(value: &str) -> Result<Url, ProviderError> {
    let url = Url::parse(value)
        .map_err(|_| ProviderError::Configuration("test REST base URL is invalid"))?;
    let host = url.host_str().ok_or(ProviderError::Configuration(
        "test REST base URL requires a host",
    ))?;
    let address: std::net::IpAddr = host.parse().map_err(|_| {
        ProviderError::Configuration("test REST base URL must use a literal loopback address")
    })?;
    if !address.is_loopback()
        || url.scheme() != "http"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(ProviderError::Configuration(
            "test REST base URL must be plain HTTP on a literal loopback address",
        ));
    }
    Ok(url)
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
fn validate_loopback_ws_base(value: &str) -> Result<Url, ProviderError> {
    let url = Url::parse(value)
        .map_err(|_| ProviderError::Configuration("test WebSocket base URL is invalid"))?;
    let host = url.host_str().ok_or(ProviderError::Configuration(
        "test WebSocket base URL requires a host",
    ))?;
    let address: std::net::IpAddr = host.parse().map_err(|_| {
        ProviderError::Configuration("test WebSocket base URL must use a literal loopback address")
    })?;
    if !address.is_loopback()
        || !matches!(url.scheme(), "ws" | "wss")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(ProviderError::Configuration(
            "test WebSocket base URL must use WS on a literal loopback address",
        ));
    }
    Ok(url)
}

fn reject_unsupported_timeframe(timeframe: Timeframe) -> Result<(), ProviderError> {
    interval(timeframe).map(|_| ())
}

fn interval(timeframe: Timeframe) -> Result<&'static str, ProviderError> {
    Ok(match timeframe {
        Timeframe::Minute1 => "1",
        Timeframe::Minute3 => "3",
        Timeframe::Minute5 => "5",
        Timeframe::Minute15 => "15",
        Timeframe::Minute30 => "30",
        Timeframe::Hour1 => "60",
        Timeframe::Hour2 => "120",
        Timeframe::Hour4 => "240",
        Timeframe::Hour6 => "360",
        Timeframe::Hour12 => "720",
        Timeframe::Day1 => "D",
        Timeframe::Week1 => "W",
        Timeframe::Month1 => "M",
        Timeframe::Second1 | Timeframe::Hour8 | Timeframe::Day3 => {
            return Err(ProviderError::Configuration(UNSUPPORTED_TIMEFRAME));
        }
    })
}

fn category(market: Market) -> &'static str {
    match market {
        Market::Spot => "spot",
        Market::Perpetual => "linear",
    }
}

fn validate_instrument(instrument: &Instrument) -> Result<(), ProviderError> {
    if instrument.provider().as_str() != "bybit"
        || (instrument.market() == Market::Perpetual
            && !matches!(instrument.quote(), "USDT" | "USDC"))
    {
        return Err(ProviderError::Configuration(
            "instrument is not valid for Bybit",
        ));
    }
    Ok(())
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
    subscribe_message(instrument, timeframe)
}

fn subscribe_message(instrument: &Instrument, timeframe: Timeframe) -> String {
    serde_json::json!({ "op": "subscribe", "args": [topic(instrument, timeframe).expect("validated timeframe")] }).to_string()
}
