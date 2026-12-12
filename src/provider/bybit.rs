//! Bybit market identities, capabilities and client construction.

mod live;
mod rest;
mod websocket;

pub use super::runtime::transport::{RATE_LIMIT_FALLBACK, REST_BODY_LIMIT, REST_REQUEST_TIMEOUT};
pub use live::{
    APPLICATION_HEARTBEAT_INTERVAL, BybitLiveConfig, MESSAGE_INACTIVITY_TIMEOUT,
    SUBSCRIBE_ACK_TIMEOUT,
};
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
pub use websocket::websocket_url;
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub use websocket::{
    BybitDecoded, BybitWsCodec, RawWebSocket, connect_test_websocket, decode_ws_frame,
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

pub const BYBIT_MAX_RESPONSE_ROWS: usize = 1000;
const UNSUPPORTED_TIMEFRAME: &str =
    "Bybit supports only 1m, 3m, 5m, 15m, 30m, 1h, 2h, 4h, 6h, 12h, 1d, 1w, and 1M";
const HISTORY: GridHistory = GridHistory {
    week_start: WeekStart::Monday,
    older_end: OlderEnd::Inclusive,
    row_order: RowOrder::NewestFirst,
    off_grid_error: "Bybit history gap start is off grid",
};

// REST and WebSocket interval in capability order.
static INTERVALS: Intervals<&str, 13> = Intervals::new(
    [
        (Timeframe::Minute1, "1"),
        (Timeframe::Minute3, "3"),
        (Timeframe::Minute5, "5"),
        (Timeframe::Minute15, "15"),
        (Timeframe::Minute30, "30"),
        (Timeframe::Hour1, "60"),
        (Timeframe::Hour2, "120"),
        (Timeframe::Hour4, "240"),
        (Timeframe::Hour6, "360"),
        (Timeframe::Hour12, "720"),
        (Timeframe::Day1, "D"),
        (Timeframe::Week1, "W"),
        (Timeframe::Month1, "M"),
    ],
    UNSUPPORTED_TIMEFRAME,
);

#[derive(Clone)]
pub struct BybitProvider {
    transport: Transport,
    live: BybitLiveConfig,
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
            TransportConfig::production(),
            BybitLiveConfig::default(),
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
        Self::build(clock, config.transport(None)?, BybitLiveConfig::default())
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub fn new_test_live(
        config: BybitLiveTestConfig,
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
        live: BybitLiveConfig,
    ) -> Result<Self, ProviderError> {
        live.validate()?;
        Ok(Self {
            transport: config.build(
                clock,
                ProcessBlockPolicy::Forbidden("Bybit rate gate cannot be process-blocked"),
            )?,
            live,
        })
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

    #[must_use]
    pub fn rate_gate(&self) -> RateGateSnapshot {
        self.transport.http.gate_snapshot()
    }
}

impl MarketDataProvider for BybitProvider {
    fn id(&self) -> ProviderId {
        ProviderId::new("bybit").expect("static provider id")
    }

    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            markets: &[Market::Spot, Market::Perpetual],
            timeframes: &INTERVALS.timeframes,
            history_page_limit: BYBIT_MAX_RESPONSE_ROWS as u16,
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
        super::runtime::subscription::open(self, request)
    }

    fn rate_gate(&self) -> RateGateSnapshot {
        BybitProvider::rate_gate(self)
    }
}

fn reject_unsupported_timeframe(timeframe: Timeframe) -> Result<(), ProviderError> {
    INTERVALS.get(timeframe).map(|_| ())
}

fn interval(timeframe: Timeframe) -> Result<&'static str, ProviderError> {
    INTERVALS.get(timeframe)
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
