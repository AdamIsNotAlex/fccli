//! OKX market identities, capabilities and client construction.

mod candle;
mod live;
mod rest;
mod websocket;

pub use super::runtime::transport::{RATE_LIMIT_FALLBACK, REST_BODY_LIMIT, REST_REQUEST_TIMEOUT};
pub use live::{
    APPLICATION_HEARTBEAT_INTERVAL, MESSAGE_INACTIVITY_TIMEOUT, OkxLiveConfig,
    SUBSCRIBE_ACK_TIMEOUT,
};
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
pub use websocket::websocket_url;
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub use websocket::{
    OkxDecoded, OkxWsCodec, RawWebSocket, connect_test_websocket, decode_ws_frame,
    test_subscribe_message, test_websocket_url,
};

use crate::clock::Clock;
use crate::error::ProviderError;
use crate::model::{
    Candle, HistoryRequest, Instrument, InstrumentSpec, Market, ProviderId, Timeframe, WeekStart,
    canonicalize_instrument,
};
use crate::provider::runtime::candles::{GridHistory, Intervals, OlderEnd, RowOrder};
use crate::provider::runtime::live::ProcessBlockPolicy;
use crate::provider::runtime::transport::{Transport, TransportConfig};
use crate::provider::{
    LiveFeed, LiveRequest, MarketDataProvider, ProviderCapabilities, ProviderFuture,
    RateGateSnapshot,
};
use std::sync::Arc;
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
use std::time::Duration;
use tokio_util::sync::CancellationToken;

pub const OKX_MAX_RESPONSE_ROWS: usize = 300;
const UNSUPPORTED_TIMEFRAME: &str = "OKX does not support the 8h timeframe";
const HISTORY: GridHistory = GridHistory {
    week_start: WeekStart::Monday,
    older_end: OlderEnd::Exclusive,
    row_order: RowOrder::NewestFirst,
    off_grid_error: "OKX history gap start is off grid",
};

// REST bar and WebSocket channel in capability order.
static INTERVALS: Intervals<(&str, &str), 15> = Intervals::new(
    [
        (Timeframe::Second1, ("1s", "candle1s")),
        (Timeframe::Minute1, ("1m", "candle1m")),
        (Timeframe::Minute3, ("3m", "candle3m")),
        (Timeframe::Minute5, ("5m", "candle5m")),
        (Timeframe::Minute15, ("15m", "candle15m")),
        (Timeframe::Minute30, ("30m", "candle30m")),
        (Timeframe::Hour1, ("1H", "candle1H")),
        (Timeframe::Hour2, ("2H", "candle2H")),
        (Timeframe::Hour4, ("4H", "candle4H")),
        (Timeframe::Hour6, ("6Hutc", "candle6Hutc")),
        (Timeframe::Hour12, ("12Hutc", "candle12Hutc")),
        (Timeframe::Day1, ("1Dutc", "candle1Dutc")),
        (Timeframe::Day3, ("3Dutc", "candle3Dutc")),
        (Timeframe::Week1, ("1Wutc", "candle1Wutc")),
        (Timeframe::Month1, ("1Mutc", "candle1Mutc")),
    ],
    UNSUPPORTED_TIMEFRAME,
);

#[derive(Clone)]
pub struct OkxProvider {
    transport: Transport,
    live: OkxLiveConfig,
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
#[derive(Clone, Debug)]
pub struct OkxTestConfig {
    pub base_url: String,
    pub request_timeout: Duration,
    pub body_limit: usize,
    pub rate_limit_fallback: Duration,
    pub now_ms: Option<i64>,
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
impl OkxTestConfig {
    fn transport(self, websocket: Option<String>) -> Result<TransportConfig, ProviderError> {
        TransportConfig::loopback(
            &self.base_url,
            websocket,
            self.now_ms,
            self.request_timeout,
            self.body_limit,
            self.rate_limit_fallback,
        )
    }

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
    pub fn with_websocket_base(self, base_url: impl Into<String>) -> OkxLiveTestConfig {
        OkxLiveTestConfig {
            rest: self,
            ws_base_url: base_url.into(),
            live: OkxLiveConfig::default(),
        }
    }
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
#[derive(Clone, Debug)]
pub struct OkxLiveTestConfig {
    pub rest: OkxTestConfig,
    pub ws_base_url: String,
    pub live: OkxLiveConfig,
}

impl OkxProvider {
    #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
    pub fn new(clock: Arc<dyn Clock>) -> Result<Self, ProviderError> {
        Self::build(
            clock,
            TransportConfig::production(),
            OkxLiveConfig::default(),
        )
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub fn new_test(
        base_url: impl AsRef<str>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ProviderError> {
        Self::new_test_with_config_and_clock(OkxTestConfig::loopback(base_url.as_ref()), clock)
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub fn new_test_with_config_and_clock(
        config: OkxTestConfig,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ProviderError> {
        Self::build(clock, config.transport(None)?, OkxLiveConfig::default())
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub fn new_test_live(
        config: OkxLiveTestConfig,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ProviderError> {
        Self::build(
            clock,
            config.rest.transport(Some(config.ws_base_url))?,
            config.live,
        )
    }

    fn build(
        clock: Arc<dyn Clock>,
        config: TransportConfig,
        live: OkxLiveConfig,
    ) -> Result<Self, ProviderError> {
        live.validate()?;
        Ok(Self {
            transport: config.build(
                clock,
                ProcessBlockPolicy::Forbidden("Okx rate gate cannot be process-blocked"),
            )?,
            live,
        })
    }

    pub fn canonicalize(&self, spec: &InstrumentSpec) -> Result<Instrument, ProviderError> {
        if spec.provider().as_str() != "okx" || spec.venue().is_some() {
            return Err(ProviderError::Configuration(
                "instrument is not valid for OKX",
            ));
        }
        let local = canonicalize_instrument(spec)
            .map_err(|_| ProviderError::Configuration("instrument is not valid for OKX"))?;
        let suffix = if spec.market() == Market::Perpetual {
            "-SWAP"
        } else {
            ""
        };
        Instrument::new(
            spec.provider().clone(),
            spec.market(),
            local.base(),
            local.quote(),
            format!("{}-{}{}", local.base(), local.quote(), suffix),
        )
        .map_err(|_| ProviderError::Configuration("instrument is not valid for OKX"))
    }

    #[must_use]
    pub fn rate_gate(&self) -> RateGateSnapshot {
        self.transport.http.gate_snapshot()
    }
}

impl MarketDataProvider for OkxProvider {
    fn id(&self) -> ProviderId {
        ProviderId::new("okx").expect("static provider id")
    }

    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            markets: &[Market::Spot, Market::Perpetual],
            timeframes: &INTERVALS.timeframes,
            history_page_limit: OKX_MAX_RESPONSE_ROWS as u16,
        }
    }

    fn canonicalize(&self, spec: &InstrumentSpec) -> Result<Instrument, ProviderError> {
        OkxProvider::canonicalize(self, spec)
    }

    fn history<'a>(
        &'a self,
        instrument: &'a Instrument,
        timeframe: Timeframe,
        request: HistoryRequest,
        cancellation: CancellationToken,
    ) -> ProviderFuture<'a, Vec<Candle>> {
        Box::pin(OkxProvider::history(
            self,
            instrument,
            timeframe,
            request,
            cancellation,
        ))
    }

    fn open_live<'a>(&'a self, request: LiveRequest) -> ProviderFuture<'a, LiveFeed> {
        super::runtime::subscription::open(self, request)
    }

    fn rate_gate(&self) -> RateGateSnapshot {
        OkxProvider::rate_gate(self)
    }
}

fn reject_unsupported_timeframe(timeframe: Timeframe) -> Result<(), ProviderError> {
    INTERVALS.get(timeframe).map(|_| ())
}

fn bar(timeframe: Timeframe) -> Result<&'static str, ProviderError> {
    let (bar, _) = INTERVALS.get(timeframe)?;
    Ok(bar)
}

fn channel(timeframe: Timeframe) -> Result<&'static str, ProviderError> {
    let (_, channel) = INTERVALS.get(timeframe)?;
    Ok(channel)
}
