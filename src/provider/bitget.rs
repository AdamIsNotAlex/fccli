//! Bitget market identities, capabilities and client construction.

mod live;
mod rest;
mod websocket;

pub use super::runtime::transport::{RATE_LIMIT_FALLBACK, REST_BODY_LIMIT, REST_REQUEST_TIMEOUT};
pub use live::{
    APPLICATION_HEARTBEAT_INTERVAL, BitgetLiveConfig, MESSAGE_INACTIVITY_TIMEOUT,
    SUBSCRIBE_ACK_TIMEOUT,
};
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
pub use websocket::websocket_url;
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub use websocket::{
    BitgetDecoded, BitgetWsCodec, RawWebSocket, connect_test_websocket, decode_ws_frame,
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

pub const BITGET_MAX_RESPONSE_ROWS: usize = 200;
const UNSUPPORTED_TIMEFRAME: &str =
    "Bitget supports only 1m, 5m, 15m, 30m, 1h, 4h, 6h, 12h, 1d, 3d, 1w, and 1M";
const HISTORY: GridHistory = GridHistory {
    week_start: WeekStart::Monday,
    older_end: OlderEnd::Inclusive,
    row_order: RowOrder::Either,
    off_grid_error: "Bitget history gap start is off grid",
};

// Spot granularity, perpetual granularity and WebSocket channel in capability order.
static INTERVALS: Intervals<(&str, &str, &str), 12> = Intervals::new(
    [
        (Timeframe::Minute1, ("1min", "1m", "candle1m")),
        (Timeframe::Minute5, ("5min", "5m", "candle5m")),
        (Timeframe::Minute15, ("15min", "15m", "candle15m")),
        (Timeframe::Minute30, ("30min", "30m", "candle30m")),
        (Timeframe::Hour1, ("1h", "1H", "candle1H")),
        (Timeframe::Hour4, ("4h", "4H", "candle4H")),
        (Timeframe::Hour6, ("6Hutc", "6Hutc", "candle6Hutc")),
        (Timeframe::Hour12, ("12Hutc", "12Hutc", "candle12Hutc")),
        (Timeframe::Day1, ("1Dutc", "1Dutc", "candle1Dutc")),
        (Timeframe::Day3, ("3Dutc", "3Dutc", "candle3Dutc")),
        (Timeframe::Week1, ("1Wutc", "1Wutc", "candle1Wutc")),
        (Timeframe::Month1, ("1Mutc", "1Mutc", "candle1Mutc")),
    ],
    UNSUPPORTED_TIMEFRAME,
);

#[derive(Clone)]
pub struct BitgetProvider {
    transport: Transport,
    live: BitgetLiveConfig,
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
            TransportConfig::production(),
            BitgetLiveConfig::default(),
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
        Self::build(clock, config.transport(None)?, BitgetLiveConfig::default())
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub fn new_test_live(
        config: BitgetLiveTestConfig,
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
        live: BitgetLiveConfig,
    ) -> Result<Self, ProviderError> {
        live.validate()?;
        Ok(Self {
            transport: config.build(
                clock,
                ProcessBlockPolicy::Forbidden("Bitget rate gate cannot be process-blocked"),
            )?,
            live,
        })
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

    #[must_use]
    pub fn rate_gate(&self) -> RateGateSnapshot {
        self.transport.http.gate_snapshot()
    }
}

impl MarketDataProvider for BitgetProvider {
    fn id(&self) -> ProviderId {
        ProviderId::new("bitget").expect("static provider id")
    }

    fn capabilities(&self) -> ProviderCapabilities {
        ProviderCapabilities {
            markets: &[Market::Spot, Market::Perpetual],
            timeframes: &INTERVALS.timeframes,
            history_page_limit: BITGET_MAX_RESPONSE_ROWS as u16,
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
        super::runtime::subscription::open(self, request)
    }

    fn rate_gate(&self) -> RateGateSnapshot {
        BitgetProvider::rate_gate(self)
    }
}

fn reject_unsupported_timeframe(timeframe: Timeframe) -> Result<(), ProviderError> {
    INTERVALS.get(timeframe).map(|_| ())
}

fn rest_granularity(market: Market, timeframe: Timeframe) -> Result<&'static str, ProviderError> {
    let (spot, perpetual, _) = INTERVALS.get(timeframe)?;
    Ok(match market {
        Market::Spot => spot,
        Market::Perpetual => perpetual,
    })
}

fn ws_channel(timeframe: Timeframe) -> Result<&'static str, ProviderError> {
    let (_, _, channel) = INTERVALS.get(timeframe)?;
    Ok(channel)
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
