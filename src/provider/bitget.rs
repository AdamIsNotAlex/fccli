//! Bitget Spot and Perpetual REST history and raw WebSocket transport.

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

const SPOT_CANDLES_PATH: &str = "/api/v2/spot/market/candles";
const SPOT_HISTORY_PATH: &str = "/api/v2/spot/market/history-candles";
const MIX_CANDLES_PATH: &str = "/api/v2/mix/market/candles";
const MIX_HISTORY_PATH: &str = "/api/v2/mix/market/history-candles";
pub const REST_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
pub const REST_BODY_LIMIT: usize = 2 * 1024 * 1024;
pub const RATE_LIMIT_FALLBACK: Duration = Duration::from_secs(30);
pub const BITGET_MAX_RESPONSE_ROWS: usize = 200;
const UNSUPPORTED_TIMEFRAME: &str =
    "Bitget supports only 1m, 5m, 15m, 30m, 1h, 4h, 6h, 12h, 1d, 3d, 1w, and 1M";

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
const PRODUCTION_REST_BASE: &str = "https://api.bitget.com";
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
const PRODUCTION_WS_BASE: &str = "wss://ws.bitget.com/v2/ws/public";

pub const SUBSCRIBE_ACK_TIMEOUT: Duration = Duration::from_secs(10);
pub const APPLICATION_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);
pub const MESSAGE_INACTIVITY_TIMEOUT: Duration = Duration::from_secs(90);
const MAX_FUTURE_CANDLE_SKEW: Duration = Duration::from_secs(5 * 60);
const MAX_GAP_RECONCILIATION_CANDLES: usize = 64_000;
const MAX_GAP_RECONCILIATION_PAGES: usize = 64;
const MAX_PRE_ACK_CANDLES: usize = 16;
const FIRST_KLINE_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone, Debug)]
pub struct BitgetLiveConfig {
    pub supervisor: SharedLiveSupervisorConfig,
    pub subscribe_ack_timeout: Duration,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub application_heartbeat_interval_for_test: Duration,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub heartbeat_test_hook: Option<HeartbeatTestHook>,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub subscribe_flush_test_hook: Option<SubscribeFlushTestHook>,
}
impl Default for BitgetLiveConfig {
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
impl BitgetLiveConfig {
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
struct BitgetEnvelope {
    code: String,
    msg: String,
    #[serde(rename = "requestTime")]
    request_time: i64,
    data: Vec<Vec<String>>,
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
#[derive(Clone, Debug, Default)]
pub struct BitgetWsCodec {
    subscribed: bool,
    pre_ack_candles: VecDeque<Candle>,
    now_ms: Option<i64>,
    retained_candle: Option<Candle>,
}

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
#[derive(Clone, Debug, Default)]
pub(crate) struct BitgetWsCodec {
    subscribed: bool,
    pre_ack_candles: VecDeque<Candle>,
    now_ms: Option<i64>,
    retained_candle: Option<Candle>,
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
#[derive(Clone, Debug, PartialEq)]
pub enum BitgetDecoded {
    Candle(Candle),
    SubscribeAccepted { buffered: Vec<Candle> },
    ApplicationPong,
}

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum BitgetDecoded {
    Candle(Candle),
    SubscribeAccepted { buffered: Vec<Candle> },
    ApplicationPong,
}

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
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

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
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

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
impl WsCodec for BitgetWsCodec {
    type Outcome = BitgetDecoded;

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
    websocket_url_from_base(production_ws_base(), instrument, timeframe, false)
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
fn production_ws_base() -> &'static str {
    PRODUCTION_WS_BASE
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
    decode_ws_frame_impl(codec, message, instrument, timeframe, config, outcomes);
}

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
fn decode_ws_frame(
    codec: &mut BitgetWsCodec,
    message: Message,
    instrument: &Instrument,
    timeframe: Timeframe,
    config: &WsConfig,
    outcomes: &mut VecDeque<DecodedFrame<BitgetDecoded>>,
) {
    decode_ws_frame_impl(codec, message, instrument, timeframe, config, outcomes);
}

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
fn decode_ws_frame_impl(
    codec: &mut BitgetWsCodec,
    message: Message,
    instrument: &Instrument,
    timeframe: Timeframe,
    config: &WsConfig,
    outcomes: &mut VecDeque<DecodedFrame<BitgetDecoded>>,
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
    codec: &mut BitgetWsCodec,
    bytes: &[u8],
    instrument: &Instrument,
    timeframe: Timeframe,
    config: &WsConfig,
    outcomes: &mut VecDeque<DecodedFrame<BitgetDecoded>>,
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
    if bytes == b"pong" {
        outcomes.push_back(DecodedFrame::Provider(BitgetDecoded::ApplicationPong));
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
    let expected_arg = subscription_arg(instrument, timeframe);
    if value.get("event").and_then(Value::as_str) == Some("subscribe") {
        let valid = !codec.subscribed
            && value.get("arg") == Some(&expected_arg)
            && value.get("connId").is_none_or(Value::is_string)
            && value.as_object().is_some_and(|object| {
                object
                    .keys()
                    .all(|key| matches!(key.as_str(), "event" | "arg" | "connId"))
            });
        if !valid {
            outcomes.push_back(DecodedFrame::ProviderError(payload(
                &context,
                PayloadError::MalformedProtocol,
            )));
            return;
        }
        codec.subscribed = true;
        outcomes.push_back(DecodedFrame::Provider(BitgetDecoded::SubscribeAccepted {
            buffered: codec.pre_ack_candles.drain(..).collect(),
        }));
        return;
    }
    if value.get("event").and_then(Value::as_str) == Some("error") {
        outcomes.push_back(DecodedFrame::ProviderError(ProviderError::Protocol {
            context,
            detail: "Bitget rejected the public subscription",
        }));
        return;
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
    if rows.len() > BITGET_MAX_RESPONSE_ROWS {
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
        let Some(fields) = row.as_array() else {
            outcomes.push_back(DecodedFrame::ProviderError(payload(
                &context,
                PayloadError::MalformedProtocol,
            )));
            return;
        };
        let candidate = match decode_ws_row(fields, timeframe, &context, now_ms) {
            Ok(candle) => candle,
            Err(error) => {
                outcomes.push_back(DecodedFrame::ProviderError(error));
                return;
            }
        };
        let emission = retain_with_successor_finality(codec, candidate);
        let result = match emission {
            CandleEmission::Suppressed => Ok(()),
            CandleEmission::Candidate(candidate) => {
                emit_decoded_candle(codec, candidate, &context, outcomes)
            }
            CandleEmission::ClosedPredecessorAndCandidate(closed_predecessor, candidate) => {
                emit_decoded_candle(codec, closed_predecessor, &context, outcomes)
                    .and_then(|()| emit_decoded_candle(codec, candidate, &context, outcomes))
            }
        };
        if let Err(error) = result {
            outcomes.push_back(DecodedFrame::ProviderError(error));
            return;
        }
    }
}

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
enum CandleEmission {
    Suppressed,
    Candidate(Candle),
    ClosedPredecessorAndCandidate(Candle, Candle),
}

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
fn emit_decoded_candle(
    codec: &mut BitgetWsCodec,
    candle: Candle,
    context: &ErrorContext,
    outcomes: &mut VecDeque<DecodedFrame<BitgetDecoded>>,
) -> Result<(), ProviderError> {
    if codec.subscribed {
        outcomes.push_back(DecodedFrame::Provider(BitgetDecoded::Candle(candle)));
    } else if let Some(existing) = codec
        .pre_ack_candles
        .iter_mut()
        .find(|item| item.open_time() == candle.open_time())
    {
        *existing = candle;
    } else if codec.pre_ack_candles.len() == MAX_PRE_ACK_CANDLES {
        return Err(ProviderError::Protocol {
            context: context.clone(),
            detail: "Bitget pre-ack candle buffer exceeded 16 distinct candles",
        });
    } else {
        codec.pre_ack_candles.push_back(candle);
    }
    Ok(())
}

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
fn retain_with_successor_finality(codec: &mut BitgetWsCodec, candidate: Candle) -> CandleEmission {
    let Some(retained) = codec.retained_candle.as_ref() else {
        codec.retained_candle = Some(candidate.clone());
        return CandleEmission::Candidate(candidate);
    };
    if candidate.open_time() < retained.open_time() || candidate == *retained {
        return CandleEmission::Suppressed;
    }
    if candidate.open_time() == retained.open_time() {
        codec.retained_candle = Some(candidate.clone());
        return CandleEmission::Candidate(candidate);
    }
    let closed = Candle::from_ws(
        retained.open_time(),
        retained.close_time(),
        retained.open(),
        retained.high(),
        retained.low(),
        retained.close(),
        retained.base_volume(),
        true,
    )
    .expect("retained validated candle remains valid when closed");
    codec.retained_candle = Some(candidate.clone());
    CandleEmission::ClosedPredecessorAndCandidate(closed, candidate)
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub type RawWebSocket = crate::provider::runtime::websocket::RawWebSocket<BitgetWsCodec>;

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
pub(crate) type RawWebSocket = crate::provider::runtime::websocket::RawWebSocket<BitgetWsCodec>;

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
        BitgetWsCodec::new(),
        Some(Message::Text("ping".into())),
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
        BitgetWsCodec::new(),
        Some(Message::Text("ping".into())),
    )
    .await
}

#[derive(Clone)]
pub struct BitgetProvider {
    http: HttpRuntime,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    base_url: Url,
    clock: Arc<dyn Clock>,
    rate_limit_fallback: Duration,
    live: BitgetLiveConfig,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    ws_base_url: Option<String>,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    now_ms: Option<i64>,
}
struct BitgetBuildConfig {
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    base_url: Url,
    request_timeout: Duration,
    body_limit: usize,
    rate_limit_fallback: Duration,
    live: BitgetLiveConfig,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    ws_base_url: Option<String>,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    now_ms: Option<i64>,
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
#[derive(Clone, Debug)]
pub struct BitgetTestConfig {
    pub base_url: String,
    pub request_timeout: Duration,
    pub body_limit: usize,
    pub rate_limit_fallback: Duration,
    pub now_ms: Option<i64>,
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
impl BitgetTestConfig {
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
    pub fn with_websocket_base(self, base_url: impl Into<String>) -> BitgetLiveTestConfig {
        BitgetLiveTestConfig {
            rest: self,
            ws_base_url: base_url.into(),
            live: BitgetLiveConfig::default(),
        }
    }
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
#[derive(Clone, Debug)]
pub struct BitgetLiveTestConfig {
    pub rest: BitgetTestConfig,
    pub ws_base_url: String,
    pub live: BitgetLiveConfig,
}

impl BitgetProvider {
    #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
    pub fn new(clock: Arc<dyn Clock>) -> Result<Self, ProviderError> {
        Self::build(
            clock,
            BitgetBuildConfig {
                request_timeout: REST_REQUEST_TIMEOUT,
                body_limit: REST_BODY_LIMIT,
                rate_limit_fallback: RATE_LIMIT_FALLBACK,
                live: BitgetLiveConfig::default(),
            },
        )
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub fn new_test(
        base_url: impl AsRef<str>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ProviderError> {
        Self::new_test_with_config_and_clock(BitgetTestConfig::loopback(base_url.as_ref()), clock)
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub fn new_test_with_config_and_clock(
        config: BitgetTestConfig,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ProviderError> {
        let base_url = validate_loopback_base(&config.base_url)?;
        Self::build(
            clock,
            BitgetBuildConfig {
                base_url,
                request_timeout: config.request_timeout,
                body_limit: config.body_limit,
                rate_limit_fallback: config.rate_limit_fallback,
                live: BitgetLiveConfig::default(),
                ws_base_url: None,
                now_ms: config.now_ms,
            },
        )
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub fn new_test_live(
        config: BitgetLiveTestConfig,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ProviderError> {
        let base_url = validate_loopback_base(&config.rest.base_url)?;
        validate_loopback_ws_base(&config.ws_base_url)?;
        Self::build(
            clock,
            BitgetBuildConfig {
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

    fn build(clock: Arc<dyn Clock>, config: BitgetBuildConfig) -> Result<Self, ProviderError> {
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
        if request.limit() > BITGET_MAX_RESPONSE_ROWS as u16 {
            return Err(ProviderError::Configuration(
                "Bitget history request limit exceeds 200",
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
            match request.kind() {
                HistoryRequestKind::Latest => {}
                HistoryRequestKind::Older => query.push((
                    "endTime",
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
                    query.push(("startTime", start.to_string()));
                    query.push((
                        "endTime",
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
            let bytes = self
                .http
                .read_response(response, &cancellation, context.clone(), map_http_error)
                .await?;
            let envelope: BitgetEnvelope = serde_json::from_slice(&bytes)
                .map_err(|_| payload(&context, PayloadError::MalformedJson))?;
            if envelope.code == "42900" {
                let deadline = checked_deadline(self.clock.now(), self.rate_limit_fallback)
                    .map_err(|_| ProviderError::Invariant("rate-limit deadline overflow"))?;
                self.http.apply_rate_limit(
                    RateLimitDecision::TimedUntil(deadline),
                    context.clone(),
                    StatusCode::OK,
                )?;
            }
            decode_candles(envelope, timeframe, request, context, self.unix_now_ms()?)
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
                ProviderError::Invariant("Bitget rate gate cannot be process-blocked")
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
            .get("x-ratelimit-reset")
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
        if spec.provider().as_str() != "bitget" || spec.venue().is_some() {
            return Err(ProviderError::Configuration(
                "instrument is not valid for Bitget",
            ));
        }
        let local = canonicalize_instrument(spec)
            .map_err(|_| ProviderError::Configuration("instrument is not valid for Bitget"))?;
        let symbol = match (spec.market(), local.quote()) {
            (Market::Spot, _) => format!("{}{}", local.base(), local.quote()),
            (Market::Perpetual, "USDT") => format!("{}USDT", local.base()),
            (Market::Perpetual, "USDC") => format!("{}USDC", local.base()),
            (Market::Perpetual, _) => {
                return Err(ProviderError::Configuration(
                    "Bitget linear perpetual quote must be USDT or USDC",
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
        .map_err(|_| ProviderError::Configuration("instrument is not valid for Bitget"))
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
        200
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
pub(crate) struct BitgetLiveAdapter {
    provider: BitgetProvider,
}

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
impl BitgetLiveAdapter {
    fn new(provider: BitgetProvider) -> Self {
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
pub(crate) struct BitgetLiveSocket {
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
impl LiveSocket for BitgetLiveSocket {
    async fn read(&mut self) -> Result<LiveSocketEvent, ProviderError> {
        if let Some(candle) = self.buffered.pop_front() {
            return Ok(LiveSocketEvent::Candle(candle));
        }
        match self.raw.read().await? {
            DecodedFrame::Provider(BitgetDecoded::Candle(candle)) => {
                Ok(LiveSocketEvent::Candle(candle))
            }
            DecodedFrame::Ignored | DecodedFrame::Provider(BitgetDecoded::ApplicationPong) => {
                Ok(LiveSocketEvent::Ignored)
            }
            DecodedFrame::ProviderError(error) => Ok(LiveSocketEvent::DecodedError(error)),
            DecodedFrame::Close(_) | DecodedFrame::ReconnectRequested => {
                self.raw.finalize_peer_close().await?;
                Ok(LiveSocketEvent::ReconnectRequested)
            }
            DecodedFrame::Provider(BitgetDecoded::SubscribeAccepted { .. }) => Ok(
                LiveSocketEvent::ProtocolViolation("duplicate Bitget subscribe acknowledgement"),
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
impl LiveAdapter for BitgetLiveAdapter {
    type Socket = BitgetLiveSocket;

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
                    ReadinessInput::Frame(DecodedFrame::Provider(BitgetDecoded::SubscribeAccepted { buffered })) => break buffered,
                    ReadinessInput::Frame(DecodedFrame::Ignored | DecodedFrame::Provider(BitgetDecoded::ApplicationPong)) => {
                        if self.provider.clock.now() >= ack_deadline {
                            return Err(self.subscribe_ack_timeout(&instrument, timeframe));
                        }
                    }
                    ReadinessInput::Frame(DecodedFrame::Close(_) | DecodedFrame::ReconnectRequested) => {
                        raw.finalize_peer_close().await?;
                        return Err(ProviderError::Protocol { context: ErrorContext::operation(ErrorOperation::WebSocket).with_market(&instrument, timeframe), detail: "WebSocket peer requested reconnect" });
                    }
                    ReadinessInput::Frame(DecodedFrame::ProviderError(error)) => return Err(error),
                    ReadinessInput::Frame(DecodedFrame::Provider(BitgetDecoded::Candle(_))) => return Err(ProviderError::Protocol { context: ErrorContext::operation(ErrorOperation::WebSocket).with_market(&instrument, timeframe), detail: "Bitget codec emitted a candle before subscribe acknowledgement" }),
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
        Ok(BitgetLiveSocket {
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
                "Bitget rate gate cannot be process-blocked",
            ),
        }
    }

    fn live_config(&self) -> LiveConfig<'_> {
        LiveConfig {
            supervisor: &self.provider.live.supervisor,
            reconciliation: ReconciliationLimits {
                max_successors: MAX_GAP_RECONCILIATION_CANDLES,
                max_pages: MAX_GAP_RECONCILIATION_PAGES,
                span_exceeded: "Bitget gap reconciliation target exceeds the per-generation span limit",
                page_exceeded: "Bitget gap reconciliation exceeded the per-generation page limit",
                distinct_exceeded: "Bitget gap reconciliation exceeded the distinct buffered-candle limit",
            },
        }
    }

    fn connection_rotation(&self) -> ConnectionRotation {
        ConnectionRotation::Never
    }
}

impl MarketDataProvider for BitgetProvider {
    fn id(&self) -> ProviderId {
        ProviderId::new("bitget").expect("static provider id")
    }
    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            markets: &[Market::Spot, Market::Perpetual],
            timeframes: &[
                Timeframe::Minute1,
                Timeframe::Minute5,
                Timeframe::Minute15,
                Timeframe::Minute30,
                Timeframe::Hour1,
                Timeframe::Hour4,
                Timeframe::Hour6,
                Timeframe::Hour12,
                Timeframe::Day1,
                Timeframe::Day3,
                Timeframe::Week1,
                Timeframe::Month1,
            ],
            history_page_limit: self.history_page_limit(),
        }
    }
    fn canonicalize(&self, spec: &InstrumentSpec) -> Result<Instrument, ProviderError> {
        BitgetProvider::canonicalize(self, spec)
    }
    fn history<'a>(
        &'a self,
        instrument: &'a Instrument,
        timeframe: Timeframe,
        request: HistoryRequest,
        cancellation: CancellationToken,
    ) -> ProviderFuture<'a, Vec<Candle>> {
        Box::pin(BitgetProvider::history(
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
            let adapter = BitgetLiveAdapter::new(self.clone());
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
        BitgetProvider::rate_gate(self)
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
    envelope: BitgetEnvelope,
    timeframe: Timeframe,
    request: HistoryRequest,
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
    if envelope.data.len() > usize::from(request.limit()) {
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
    let mut candles = Vec::with_capacity(envelope.data.len());
    for row in &envelope.data {
        let candle = decode_rest_row(row, timeframe, &context, now_ms)?;
        let outside = window_start.is_some_and(|start| candle.open_time() < start)
            || window_end.is_some_and(|end| candle.open_time() > end);
        if outside {
            return Err(payload(&context, PayloadError::MalformedProtocol));
        }
        candles.push(candle);
    }
    if candles.len() > 1 {
        let descending = candles[1].open_time() < candles[0].open_time();
        if candles.windows(2).any(|pair| {
            if descending {
                pair[1].open_time() >= pair[0].open_time()
            } else {
                pair[1].open_time() <= pair[0].open_time()
            }
        }) {
            return Err(payload(&context, PayloadError::MalformedProtocol));
        }
        if descending {
            candles.reverse();
        }
    }
    Ok(candles)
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
    let close_time = validated_close_time(timeframe, open_time, now_ms, context)?;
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
    let close_time = validated_close_time(timeframe, open_time, now_ms, context)?;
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
            "Bitget history gap start is off grid",
        ))?;
    }
    timeframe_successor_open(timeframe, upper).ok_or(ProviderError::Configuration(
        "Bitget history gap start is off grid",
    ))?;
    Ok(upper)
}

fn timeframe_successor_open(timeframe: Timeframe, open_time: i64) -> Option<i64> {
    let fixed_grid = match timeframe {
        Timeframe::Second1 | Timeframe::Hour8 => return None,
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
        Timeframe::Day3 => Some((259_200_000, 0)),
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
    ws_channel(timeframe).map(|_| ())
}

fn rest_granularity(market: Market, timeframe: Timeframe) -> Result<&'static str, ProviderError> {
    Ok(match (market, timeframe) {
        (Market::Spot, Timeframe::Minute1) => "1min",
        (Market::Spot, Timeframe::Minute5) => "5min",
        (Market::Spot, Timeframe::Minute15) => "15min",
        (Market::Spot, Timeframe::Minute30) => "30min",
        (Market::Spot, Timeframe::Hour1) => "1h",
        (Market::Spot, Timeframe::Hour4) => "4h",
        (Market::Spot, Timeframe::Hour6) => "6Hutc",
        (Market::Spot, Timeframe::Hour12) => "12Hutc",
        (Market::Spot, Timeframe::Day1) => "1Dutc",
        (Market::Spot, Timeframe::Day3) => "3Dutc",
        (Market::Spot, Timeframe::Week1) => "1Wutc",
        (Market::Spot, Timeframe::Month1) => "1Mutc",
        (Market::Perpetual, Timeframe::Minute1) => "1m",
        (Market::Perpetual, Timeframe::Minute5) => "5m",
        (Market::Perpetual, Timeframe::Minute15) => "15m",
        (Market::Perpetual, Timeframe::Minute30) => "30m",
        (Market::Perpetual, Timeframe::Hour1) => "1H",
        (Market::Perpetual, Timeframe::Hour4) => "4H",
        (Market::Perpetual, Timeframe::Hour6) => "6Hutc",
        (Market::Perpetual, Timeframe::Hour12) => "12Hutc",
        (Market::Perpetual, Timeframe::Day1) => "1Dutc",
        (Market::Perpetual, Timeframe::Day3) => "3Dutc",
        (Market::Perpetual, Timeframe::Week1) => "1Wutc",
        (Market::Perpetual, Timeframe::Month1) => "1Mutc",
        _ => return Err(ProviderError::Configuration(UNSUPPORTED_TIMEFRAME)),
    })
}

fn ws_channel(timeframe: Timeframe) -> Result<&'static str, ProviderError> {
    Ok(match timeframe {
        Timeframe::Minute1 => "candle1m",
        Timeframe::Minute5 => "candle5m",
        Timeframe::Minute15 => "candle15m",
        Timeframe::Minute30 => "candle30m",
        Timeframe::Hour1 => "candle1H",
        Timeframe::Hour4 => "candle4H",
        Timeframe::Hour6 => "candle6Hutc",
        Timeframe::Hour12 => "candle12Hutc",
        Timeframe::Day1 => "candle1Dutc",
        Timeframe::Day3 => "candle3Dutc",
        Timeframe::Week1 => "candle1Wutc",
        Timeframe::Month1 => "candle1Mutc",
        _ => return Err(ProviderError::Configuration(UNSUPPORTED_TIMEFRAME)),
    })
}

fn product_type(instrument: &Instrument) -> Result<&'static str, ProviderError> {
    match (instrument.market(), instrument.quote()) {
        (Market::Perpetual, "USDT") => Ok("USDT-FUTURES"),
        (Market::Perpetual, "USDC") => Ok("USDC-FUTURES"),
        (Market::Perpetual, _) => Err(ProviderError::Configuration(
            "Bitget perpetual quote must be USDT or USDC",
        )),
        (Market::Spot, _) => Ok("SPOT"),
    }
}

fn validate_instrument(instrument: &Instrument) -> Result<(), ProviderError> {
    if instrument.provider().as_str() != "bitget"
        || (instrument.market() == Market::Perpetual
            && !matches!(instrument.quote(), "USDT" | "USDC"))
    {
        return Err(ProviderError::Configuration(
            "instrument is not valid for Bitget",
        ));
    }
    Ok(())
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
    subscribe_message(instrument, timeframe)
}

fn subscribe_message(instrument: &Instrument, timeframe: Timeframe) -> String {
    serde_json::json!({ "op": "subscribe", "args": [subscription_arg(instrument, timeframe)] })
        .to_string()
}
