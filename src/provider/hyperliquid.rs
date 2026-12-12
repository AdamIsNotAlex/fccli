//! Hyperliquid market identities, capabilities and client construction.

mod candle;
mod live;
mod rest;
mod websocket;

pub use super::runtime::transport::{RATE_LIMIT_FALLBACK, REST_BODY_LIMIT, REST_REQUEST_TIMEOUT};
pub use live::{APPLICATION_HEARTBEAT_INTERVAL, HyperliquidLiveConfig, SUBSCRIBE_ACK_TIMEOUT};
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
pub use websocket::websocket_url;
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub use websocket::{
    HyperliquidDecoded, HyperliquidWsCodec, RawWebSocket, connect_test_websocket, decode_ws_frame,
    test_websocket_url,
};

use crate::clock::Clock;
use crate::error::ProviderError;
use crate::model::{
    Candle, HistoryRequest, Instrument, InstrumentSpec, Market, ProviderId, Timeframe,
    canonicalize_instrument, is_spot_index_token,
};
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

pub const HYPERLIQUID_MAX_RESPONSE_ROWS: usize = 1001;
const UNSUPPORTED_TIMEFRAME: &str = "Hyperliquid does not support the 1s or 6h timeframes; use 1m, 3m, 5m, 15m, 30m, 1h, 2h, 4h, 8h, 12h, 1d, 3d, 1w, or 1M";
/// Locked mainnet `spotMeta` universe index for UBTC/USDC (UI-mapped BTC spot).
const SPOT_UBTC_INDEX: &str = "@142";
/// Locked mainnet `spotMeta` universe index for HYPE/USDC.
const SPOT_HYPE_INDEX: &str = "@107";

const TIMEFRAMES: &[Timeframe] = &[
    Timeframe::Minute1,
    Timeframe::Minute3,
    Timeframe::Minute5,
    Timeframe::Minute15,
    Timeframe::Minute30,
    Timeframe::Hour1,
    Timeframe::Hour2,
    Timeframe::Hour4,
    Timeframe::Hour8,
    Timeframe::Hour12,
    Timeframe::Day1,
    Timeframe::Day3,
    Timeframe::Week1,
    Timeframe::Month1,
];

#[derive(Clone)]
pub struct HyperliquidProvider {
    transport: Transport,
    live: HyperliquidLiveConfig,
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
#[derive(Clone, Debug)]
pub struct HyperliquidTestConfig {
    pub base_url: String,
    pub request_timeout: Duration,
    pub body_limit: usize,
    pub rate_limit_fallback: Duration,
    pub now_ms: Option<i64>,
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
impl HyperliquidTestConfig {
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
    pub fn with_websocket_base(self, base_url: impl Into<String>) -> HyperliquidLiveTestConfig {
        HyperliquidLiveTestConfig {
            rest: self,
            ws_base_url: base_url.into(),
            live: HyperliquidLiveConfig::default(),
        }
    }
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
#[derive(Clone, Debug)]
pub struct HyperliquidLiveTestConfig {
    pub rest: HyperliquidTestConfig,
    pub ws_base_url: String,
    pub live: HyperliquidLiveConfig,
}

impl HyperliquidProvider {
    #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
    pub fn new(clock: Arc<dyn Clock>) -> Result<Self, ProviderError> {
        Self::build(
            clock,
            TransportConfig::production(),
            HyperliquidLiveConfig::default(),
        )
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub fn new_test(
        base_url: impl AsRef<str>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ProviderError> {
        Self::new_test_with_config_and_clock(
            HyperliquidTestConfig::loopback(base_url.as_ref()),
            clock,
        )
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub fn new_test_with_config_and_clock(
        config: HyperliquidTestConfig,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ProviderError> {
        Self::build(
            clock,
            config.transport(None)?,
            HyperliquidLiveConfig::default(),
        )
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub fn new_test_live(
        config: HyperliquidLiveTestConfig,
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
        live: HyperliquidLiveConfig,
    ) -> Result<Self, ProviderError> {
        live.validate()?;
        Ok(Self {
            transport: config.build(
                clock,
                ProcessBlockPolicy::Forbidden("Hyperliquid rate gate cannot be process-blocked"),
            )?,
            live,
        })
    }

    pub fn canonicalize(&self, spec: &InstrumentSpec) -> Result<Instrument, ProviderError> {
        if spec.provider().as_str() != "hyperliquid" {
            return Err(ProviderError::Configuration(
                "instrument is not valid for Hyperliquid",
            ));
        }
        if spec.venue().is_some() && spec.market() != Market::Perpetual {
            return Err(ProviderError::Configuration(
                "HIP-3 builder DEX markets are perpetual-only; use `hyperliquid:<dex>:<coin>.p`",
            ));
        }
        remap_instrument(spec)
    }
    #[must_use]
    pub fn rate_gate(&self) -> RateGateSnapshot {
        self.transport.http.gate_snapshot()
    }

    fn history_page_limit(&self) -> u16 {
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        {
            self.live.advertised_history_page_limit
        }
        #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
        {
            1000
        }
    }
}

impl MarketDataProvider for HyperliquidProvider {
    fn id(&self) -> ProviderId {
        ProviderId::new("hyperliquid").expect("static provider id")
    }

    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            markets: &[Market::Spot, Market::Perpetual],
            timeframes: TIMEFRAMES,
            history_page_limit: self.history_page_limit(),
        }
    }

    fn canonicalize(&self, spec: &InstrumentSpec) -> Result<Instrument, ProviderError> {
        HyperliquidProvider::canonicalize(self, spec)
    }

    fn history<'a>(
        &'a self,
        instrument: &'a Instrument,
        timeframe: Timeframe,
        request: HistoryRequest,
        cancellation: CancellationToken,
    ) -> ProviderFuture<'a, Vec<Candle>> {
        Box::pin(HyperliquidProvider::history(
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
        HyperliquidProvider::rate_gate(self)
    }
}

fn reject_unsupported_timeframe(timeframe: Timeframe) -> Result<(), ProviderError> {
    if !TIMEFRAMES.contains(&timeframe) {
        return Err(ProviderError::Configuration(UNSUPPORTED_TIMEFRAME));
    }
    Ok(())
}

fn remap_instrument(spec: &InstrumentSpec) -> Result<Instrument, ProviderError> {
    let local = canonicalize_instrument(spec)
        .map_err(|_| ProviderError::Configuration("instrument is not valid for Hyperliquid"))?;
    if let Some(dex) = spec.venue() {
        return Instrument::new(
            spec.provider().clone(),
            Market::Perpetual,
            local.base(),
            local.quote(),
            format!("{dex}:{}", local.base()),
        )
        .map_err(|_| ProviderError::Configuration("instrument is not valid for Hyperliquid"));
    }
    if spec.market() == Market::Perpetual {
        return Instrument::new(
            spec.provider().clone(),
            Market::Perpetual,
            local.base(),
            local.quote(),
            local.base(),
        )
        .map_err(|_| ProviderError::Configuration("instrument is not valid for Hyperliquid"));
    }
    if is_spot_index_token(local.base()) {
        return Instrument::new(
            spec.provider().clone(),
            Market::Spot,
            local.base(),
            local.quote(),
            local.base(),
        )
        .map_err(|_| ProviderError::Configuration("instrument is not valid for Hyperliquid"));
    }
    let (display_base, wire) = match (local.base(), local.quote()) {
        ("BTC" | "UBTC", "USDC") => ("UBTC", SPOT_UBTC_INDEX.to_owned()),
        ("HYPE", "USDC") => ("HYPE", SPOT_HYPE_INDEX.to_owned()),
        ("PURR", "USDC") => ("PURR", "PURR/USDC".to_owned()),
        (base, quote) => (base, format!("{base}/{quote}")),
    };
    Instrument::new(
        spec.provider().clone(),
        Market::Spot,
        display_base,
        local.quote(),
        wire,
    )
    .map_err(|_| ProviderError::Configuration("instrument is not valid for Hyperliquid"))
}
