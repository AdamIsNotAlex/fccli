//! Provider-neutral market-data interfaces and ownership primitives.

// Only compile built-in clients when a single transport is selected. This
// keeps invalid feature combinations out of every protocol implementation
// and leaves the dedicated lib.rs diagnostic as the only error.
#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
pub mod binance;
#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
pub mod bitget;
#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
pub mod bybit;
#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
pub mod hyperliquid;
#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
pub mod okx;
pub(crate) mod runtime;
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
#[doc(hidden)]
pub mod test_transport;

pub(crate) mod capabilities;
mod control;
mod feed;
mod rate_gate;

pub use crate::model::{ProcessBlocker, RateGateState};
pub use capabilities::ProviderCapabilities;
pub use control::{
    AcceptedWatermark, AcceptedWatermarkClosed, AcceptedWatermarkReceiver, AcceptedWatermarkSender,
    AcceptedWatermarkUpdateError, ExpectationUpdate, ReconcileAck, ReconcileAckClosed,
    ReconcileAckPublishError, ReconcileAckReceiver, ReconcileAckSender, ReconcileAckUpdate,
    ReconcileExpectation, ReconcileExpectationError, WatermarkUpdate, accepted_watermark_channel,
    reconcile_ack_channel,
};
pub use feed::{
    LiveFeed, LiveFeedJoinError, ProducerCompletion, ProducerCompletionClosed,
    ProducerCompletionReceiver,
};
pub use rate_gate::{RateGateClosed, RateGateSender, RateGateSnapshot, rate_gate_channel};

use futures_util::Stream;
use std::{
    collections::{BTreeMap, btree_map::Entry},
    future::Future,
    pin::Pin,
    sync::Arc,
};

use crate::{
    error::{ErrorContext, PayloadError, ProviderError},
    model::{
        Candle, HistoryRequest, Instrument, InstrumentSpec, MarketEvent, ProviderId, Timeframe,
    },
};

pub type CancellationToken = tokio_util::sync::CancellationToken;

pub type ProviderFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, ProviderError>> + Send + 'a>>;
pub type MarketEventStream =
    Pin<Box<dyn Stream<Item = Result<MarketEvent, ProviderError>> + Send + 'static>>;

pub trait MarketDataProvider: Send + Sync {
    fn id(&self) -> ProviderId;
    fn capabilities(&self) -> ProviderCapabilities;
    fn canonicalize(&self, spec: &InstrumentSpec) -> Result<Instrument, ProviderError>;
    fn history<'a>(
        &'a self,
        instrument: &'a Instrument,
        timeframe: Timeframe,
        request: HistoryRequest,
        cancellation: CancellationToken,
    ) -> ProviderFuture<'a, Vec<Candle>>;
    fn open_live<'a>(&'a self, request: LiveRequest) -> ProviderFuture<'a, LiveFeed>;
    fn rate_gate(&self) -> RateGateSnapshot;
}

#[derive(Clone)]
pub struct ProviderRegistry {
    providers: BTreeMap<ProviderId, Arc<dyn MarketDataProvider>>,
}

impl ProviderRegistry {
    pub fn new(
        providers: impl IntoIterator<Item = Arc<dyn MarketDataProvider>>,
    ) -> Result<Self, ProviderError> {
        let mut registry = Self {
            providers: BTreeMap::new(),
        };
        for provider in providers {
            registry.register(provider)?;
        }
        Ok(registry)
    }

    pub fn register(&mut self, provider: Arc<dyn MarketDataProvider>) -> Result<(), ProviderError> {
        match self.providers.entry(provider.id()) {
            Entry::Vacant(entry) => {
                entry.insert(provider);
                Ok(())
            }
            Entry::Occupied(_) => Err(ProviderError::Configuration(
                "duplicate market-data provider",
            )),
        }
    }

    pub fn get(&self, id: &ProviderId) -> Result<Arc<dyn MarketDataProvider>, ProviderError> {
        self.providers
            .get(id)
            .cloned()
            .ok_or(ProviderError::Configuration(
                "unsupported market-data provider",
            ))
    }
}

pub struct LiveRequest {
    pub instrument: Instrument,
    pub timeframe: Timeframe,
    pub startup_watermark: Option<i64>,
    pub accepted_watermark_rx: AcceptedWatermarkReceiver,
    pub reconcile_ack_rx: ReconcileAckReceiver,
    pub cancellation: CancellationToken,
}

fn payload(context: &ErrorContext, source: PayloadError) -> ProviderError {
    ProviderError::Payload {
        context: context.clone(),
        source,
    }
}
