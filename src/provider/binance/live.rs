//! Live feed settings and integration with the shared supervisor.

use super::BinanceProvider;
use super::websocket::{BinanceDecoded, RawWebSocket};
#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
use super::{MAX_GAP_RECONCILIATION_CANDLES, MAX_GAP_RECONCILIATION_PAGES};
use crate::error::ProviderError;
use crate::model::{Candle, HistoryRequest, Instrument, Timeframe};
use crate::provider::runtime::live::{
    self, ConnectionRotation, LiveAdapter, LiveConfig, LiveRateGate, LiveSocket, LiveSocketEvent,
    ReconciliationLimits,
};
use crate::provider::runtime::websocket::DecodedFrame;
use crate::provider::{LiveFeed, LiveRequest, MarketDataProvider, ProviderFuture};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

struct BinanceLiveSocket {
    raw: RawWebSocket,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    stalled_write_probe_frames: usize,
}

impl LiveSocket for BinanceLiveSocket {
    async fn read(&mut self) -> Result<LiveSocketEvent, ProviderError> {
        match self.raw.read().await? {
            DecodedFrame::Provider(BinanceDecoded::Candle(candle)) => {
                Ok(LiveSocketEvent::Candle(candle))
            }
            DecodedFrame::Ignored => Ok(LiveSocketEvent::Ignored),
            DecodedFrame::ProviderError(error) => Ok(LiveSocketEvent::DecodedError(error)),
            DecodedFrame::Close(_) | DecodedFrame::ReconnectRequested => {
                Ok(LiveSocketEvent::ReconnectRequested)
            }
        }
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    async fn after_gap_sync_test_probe(&mut self) -> Result<(), ProviderError> {
        crate::provider::runtime::subscription::write_probe(
            &mut self.raw,
            self.stalled_write_probe_frames,
        )
        .await
    }
}

pub(super) fn open(
    provider: &BinanceProvider,
    request: LiveRequest,
) -> ProviderFuture<'_, LiveFeed> {
    let adapter = Adapter {
        provider: provider.clone(),
    };
    let clock = Arc::clone(provider.transport.clock());
    let capabilities = MarketDataProvider::capabilities(provider);
    Box::pin(live::open_live(adapter, clock, capabilities, request))
}

struct Adapter {
    provider: BinanceProvider,
}

impl LiveAdapter for Adapter {
    type Socket = BinanceLiveSocket;

    fn validate_request(
        &self,
        _instrument: &Instrument,
        _timeframe: Timeframe,
    ) -> Result<(), ProviderError> {
        Ok(())
    }

    async fn connect_ready_socket(
        &self,
        instrument: Instrument,
        timeframe: Timeframe,
    ) -> Result<Self::Socket, ProviderError> {
        let raw = self
            .provider
            .connect_live_socket(&instrument, timeframe)
            .await?;
        Ok(BinanceLiveSocket {
            raw,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            stalled_write_probe_frames: self.provider.live.stalled_write_probe_frames,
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
        self.provider.transport.live_rate_gate()
    }

    fn live_config(&self) -> LiveConfig<'_> {
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        let (max_successors, max_pages) = (
            self.provider.limits.max_gap_reconciliation_candles,
            self.provider.limits.max_gap_reconciliation_pages,
        );
        #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
        let (max_successors, max_pages) =
            (MAX_GAP_RECONCILIATION_CANDLES, MAX_GAP_RECONCILIATION_PAGES);
        LiveConfig {
            supervisor: &self.provider.live,
            reconciliation: ReconciliationLimits {
                max_successors,
                max_pages,
                span_exceeded: "Binance gap reconciliation target exceeds the per-generation span limit",
                page_exceeded: "Binance gap reconciliation exceeded the per-generation page limit",
                distinct_exceeded: "Binance gap reconciliation exceeded the distinct buffered-candle limit",
            },
        }
    }

    fn connection_rotation(&self) -> ConnectionRotation {
        ConnectionRotation::After {
            max_age: self.provider.limits.max_connection_age,
            detail: "24-hour WebSocket connection age reached",
        }
    }
}
