//! Bridge the four subscribe/ack protocols to the live supervisor.
//! The URL is resolved per connection. Only test builds take a loopback base.

use reqwest::Url;
use tokio_tungstenite::tungstenite::Message;

use super::{SubscribedSocket, Subscription, SubscriptionCodec};
use crate::{
    error::ProviderError,
    model::{Candle, HistoryRequest, Instrument, Timeframe},
    provider::{
        CancellationToken, LiveFeed, LiveRequest, MarketDataProvider, ProviderFuture,
        runtime::{
            live::{self, ConnectionRotation, GapCursor, LiveAdapter, LiveConfig, LiveRateGate},
            transport::Transport,
            websocket::{RawWebSocket, WsConfig, connect_websocket_url},
        },
    },
};

#[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
pub(crate) type SocketUrl = fn(&Instrument, Timeframe) -> Result<Url, ProviderError>;
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub(crate) type SocketUrl = fn(&str, &Instrument, Timeframe) -> Result<Url, ProviderError>;

/// Only exchange-specific decisions belong here. The ordinary provider's
/// history, capability, clock and rate-gate contracts apply to live feeds too.
pub(crate) trait SubscribedProvider: MarketDataProvider + Clone + 'static {
    type Codec: SubscriptionCodec;
    const SOCKET_URL: SocketUrl;
    const GAP_CURSOR: GapCursor;

    fn validate_timeframe(timeframe: Timeframe) -> Result<(), ProviderError>;
    fn transport(&self) -> &Transport;
    fn subscription(&self) -> Subscription;
    fn live_config(&self) -> LiveConfig<'_>;
}

pub(crate) fn open<P: SubscribedProvider>(
    provider: &P,
    request: LiveRequest,
) -> ProviderFuture<'_, LiveFeed> {
    Box::pin(live::open_live_with_cursor(
        Adapter(provider.clone()),
        provider.transport().clock().clone(),
        provider.capabilities(),
        request,
        P::GAP_CURSOR,
    ))
}

pub(crate) async fn connect<C: SubscriptionCodec>(
    url: &Url,
    instrument: &Instrument,
    timeframe: Timeframe,
    config: WsConfig,
) -> Result<RawWebSocket<C>, ProviderError> {
    connect_websocket_url(
        url,
        instrument,
        timeframe,
        config,
        C::default(),
        Some(Message::Text(C::HEARTBEAT.into())),
    )
    .await
}

struct Adapter<P>(P);

impl<P: SubscribedProvider> LiveAdapter for Adapter<P> {
    type Socket = SubscribedSocket<P::Codec>;

    fn validate_request(
        &self,
        _instrument: &Instrument,
        timeframe: Timeframe,
    ) -> Result<(), ProviderError> {
        P::validate_timeframe(timeframe)
    }

    async fn connect_ready_socket(
        &self,
        instrument: Instrument,
        timeframe: Timeframe,
    ) -> Result<Self::Socket, ProviderError> {
        let provider = &self.0;
        #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
        let url = (P::SOCKET_URL)(&instrument, timeframe)?;
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        let url = (P::SOCKET_URL)(
            provider.transport().websocket_base()?,
            &instrument,
            timeframe,
        )?;
        let config = provider.live_config().supervisor.ws_config;
        let raw = connect(&url, &instrument, timeframe, config).await?;
        let message = P::Codec::subscribe_message(&instrument, timeframe);
        provider
            .subscription()
            .subscribe(raw, message, provider.transport().clock().as_ref())
            .await
    }

    async fn history(
        &self,
        instrument: Instrument,
        timeframe: Timeframe,
        request: HistoryRequest,
        cancellation: CancellationToken,
    ) -> Result<Vec<Candle>, ProviderError> {
        self.0
            .history(&instrument, timeframe, request, cancellation)
            .await
    }

    fn rate_gate(&self) -> LiveRateGate {
        self.0.transport().live_rate_gate()
    }

    fn live_config(&self) -> LiveConfig<'_> {
        self.0.live_config()
    }

    fn connection_rotation(&self) -> ConnectionRotation {
        ConnectionRotation::Never
    }
}
