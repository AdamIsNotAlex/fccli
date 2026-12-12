//! Binance market identities, capabilities and client construction.

mod live;
mod rest;
mod websocket;

pub use super::runtime::transport::{RATE_LIMIT_FALLBACK, REST_BODY_LIMIT, REST_REQUEST_TIMEOUT};
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
pub use websocket::websocket_url;
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub use websocket::{
    BinanceDecoded, BinanceWsCodec, RawWebSocket, connect_test_websocket, decode_ws_frame,
    test_websocket_url,
};

use crate::clock::Clock;
use crate::error::ProviderError;
use crate::model::{
    Candle, HistoryRequest, Instrument, InstrumentSpec, Market, ProviderId, Timeframe,
    canonicalize_instrument,
};
use crate::provider::runtime::live::{LiveSupervisorConfig, ProcessBlockPolicy};
use crate::provider::runtime::transport::{Transport, TransportConfig};
use crate::provider::{
    LiveFeed, LiveRequest, MarketDataProvider, ProviderCapabilities, ProviderFuture,
    RateGateSnapshot,
};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

pub const MAX_CONNECTION_AGE: Duration = Duration::from_secs(24 * 60 * 60);
const MAX_GAP_RECONCILIATION_CANDLES: usize = 64_000;
const MAX_GAP_RECONCILIATION_PAGES: usize = 64;

#[derive(Clone)]
pub struct BinanceProvider {
    transport: Transport,
    live: LiveSupervisorConfig,
    limits: BinanceLimits,
}

#[derive(Clone)]
struct BinanceLimits {
    max_connection_age: Duration,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    advertised_history_page_limit: u16,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    max_gap_reconciliation_candles: usize,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    max_gap_reconciliation_pages: usize,
}

#[derive(Clone, Debug)]
pub struct BinanceTestConfig {
    pub base_url: String,
    pub request_timeout: Duration,
    pub body_limit: usize,
    pub rate_limit_fallback: Duration,
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
impl BinanceTestConfig {
    fn transport(self, websocket: Option<String>) -> Result<TransportConfig, ProviderError> {
        TransportConfig::loopback(
            &self.base_url,
            websocket,
            None,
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
        }
    }

    #[must_use]
    pub fn with_websocket_base(self, base_url: impl Into<String>) -> BinanceLiveTestConfig {
        BinanceLiveTestConfig {
            rest: self,
            ws_base_url: base_url.into(),
            live: LiveSupervisorConfig::default(),
            max_connection_age: MAX_CONNECTION_AGE,
            advertised_history_page_limit: 1000,
            max_gap_reconciliation_candles: MAX_GAP_RECONCILIATION_CANDLES,
            max_gap_reconciliation_pages: MAX_GAP_RECONCILIATION_PAGES,
        }
    }
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
#[derive(Clone, Debug)]
pub struct BinanceLiveTestConfig {
    pub rest: BinanceTestConfig,
    pub ws_base_url: String,
    pub live: LiveSupervisorConfig,
    pub max_connection_age: Duration,
    pub advertised_history_page_limit: u16,
    pub max_gap_reconciliation_candles: usize,
    pub max_gap_reconciliation_pages: usize,
}

impl BinanceProvider {
    #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
    pub fn new(clock: Arc<dyn Clock>) -> Result<Self, ProviderError> {
        Self::build(
            clock,
            TransportConfig::production(),
            LiveSupervisorConfig::default(),
            BinanceLimits {
                max_connection_age: MAX_CONNECTION_AGE,
            },
        )
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub fn new_test(
        base_url: impl AsRef<str>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ProviderError> {
        Self::new_test_with_config_and_clock(BinanceTestConfig::loopback(base_url.as_ref()), clock)
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub fn new_test_with_config_and_clock(
        config: BinanceTestConfig,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ProviderError> {
        Self::build(
            clock,
            config.transport(None)?,
            LiveSupervisorConfig::default(),
            BinanceLimits {
                max_connection_age: MAX_CONNECTION_AGE,
                advertised_history_page_limit: 1000,
                max_gap_reconciliation_candles: MAX_GAP_RECONCILIATION_CANDLES,
                max_gap_reconciliation_pages: MAX_GAP_RECONCILIATION_PAGES,
            },
        )
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub fn new_test_live(
        config: BinanceLiveTestConfig,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ProviderError> {
        Self::build(
            clock,
            config.rest.transport(Some(config.ws_base_url))?,
            config.live,
            BinanceLimits {
                max_connection_age: config.max_connection_age,
                advertised_history_page_limit: config.advertised_history_page_limit,
                max_gap_reconciliation_candles: config.max_gap_reconciliation_candles,
                max_gap_reconciliation_pages: config.max_gap_reconciliation_pages,
            },
        )
    }

    fn build(
        clock: Arc<dyn Clock>,
        config: TransportConfig,
        live: LiveSupervisorConfig,
        limits: BinanceLimits,
    ) -> Result<Self, ProviderError> {
        live.validate()?;
        if limits.max_connection_age.is_zero() {
            return Err(ProviderError::Configuration(
                "live connection max age must be positive",
            ));
        }
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        if limits.max_gap_reconciliation_candles == 0 || limits.max_gap_reconciliation_pages == 0 {
            return Err(ProviderError::Configuration(
                "live reconciliation limits must be positive",
            ));
        }
        Ok(Self {
            transport: config.build(clock, ProcessBlockPolicy::InvalidBanExpiry)?,
            live,
            limits,
        })
    }

    pub fn canonicalize(&self, spec: &InstrumentSpec) -> Result<Instrument, ProviderError> {
        if spec.provider().as_str() != "binance" || spec.venue().is_some() {
            return Err(ProviderError::Configuration(
                "instrument is not valid for Binance",
            ));
        }
        canonicalize_instrument(spec)
            .map_err(|_| ProviderError::Configuration("instrument is not valid for Binance"))
    }

    #[must_use]
    pub fn rate_gate(&self) -> RateGateSnapshot {
        self.transport.http.gate_snapshot()
    }

    fn history_page_limit(&self) -> u16 {
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        {
            self.limits.advertised_history_page_limit
        }
        #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
        {
            1000
        }
    }
}

impl MarketDataProvider for BinanceProvider {
    fn id(&self) -> ProviderId {
        ProviderId::new("binance").expect("static provider id")
    }

    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            markets: &[Market::Spot, Market::Perpetual],
            timeframes: &Timeframe::ALL,
            history_page_limit: self.history_page_limit(),
        }
    }

    fn canonicalize(&self, spec: &InstrumentSpec) -> Result<Instrument, ProviderError> {
        BinanceProvider::canonicalize(self, spec)
    }

    fn history<'a>(
        &'a self,
        instrument: &'a Instrument,
        timeframe: Timeframe,
        request: HistoryRequest,
        cancellation: CancellationToken,
    ) -> ProviderFuture<'a, Vec<Candle>> {
        Box::pin(BinanceProvider::history(
            self,
            instrument,
            timeframe,
            request,
            cancellation,
        ))
    }

    fn open_live<'a>(&'a self, request: LiveRequest) -> ProviderFuture<'a, LiveFeed> {
        live::open(self, request)
    }

    fn rate_gate(&self) -> RateGateSnapshot {
        BinanceProvider::rate_gate(self)
    }
}
