//! Runtime capacities, timeout policies and the exchange adapter contract.

use crate::{
    error::ProviderError,
    model::{Candle, HistoryRequest, Instrument, Timeframe},
    provider::{
        CancellationToken, ProviderCapabilities, RateGateSnapshot, runtime::websocket::WsConfig,
    },
};
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
use std::sync::Arc;
use std::{future::Future, num::NonZeroU16, time::Duration};
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
use tokio::sync::Notify;

pub const KEYED_CANDLE_CAPACITY: usize = 1024;
pub const CONTROL_CAPACITY: usize = 64;
pub const MARKET_EVENT_CHANNEL_CAPACITY: usize = 256;
pub const FIRST_KLINE_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
pub const RECONCILE_ACK_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_SUPERVISOR_CAPACITY: usize = 65_536;

#[derive(Clone, Debug)]
pub struct LiveSupervisorConfig {
    pub keyed_candle_capacity: usize,
    pub control_capacity: usize,
    pub market_event_capacity: usize,
    pub first_kline_timeout: Duration,
    pub reconcile_ack_timeout: Duration,
    pub ws_config: WsConfig,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub stalled_write_probe_frames: usize,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub saturation_test_hook: Option<Arc<Notify>>,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub generation_invalidated_test_hook: Option<Arc<Notify>>,
}

impl Default for LiveSupervisorConfig {
    fn default() -> Self {
        Self {
            keyed_candle_capacity: KEYED_CANDLE_CAPACITY,
            control_capacity: CONTROL_CAPACITY,
            market_event_capacity: MARKET_EVENT_CHANNEL_CAPACITY,
            first_kline_timeout: FIRST_KLINE_HANDSHAKE_TIMEOUT,
            reconcile_ack_timeout: RECONCILE_ACK_TIMEOUT,
            ws_config: WsConfig::default(),
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            stalled_write_probe_frames: 0,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            saturation_test_hook: None,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            generation_invalidated_test_hook: None,
        }
    }
}

impl LiveSupervisorConfig {
    pub fn validate(&self) -> Result<(), ProviderError> {
        for capacity in [
            self.keyed_candle_capacity,
            self.control_capacity,
            self.market_event_capacity,
        ] {
            if !(1..=MAX_SUPERVISOR_CAPACITY).contains(&capacity) {
                return Err(ProviderError::Configuration(
                    "live supervisor capacity is outside 1..=65536",
                ));
            }
        }
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        if self.stalled_write_probe_frames > MAX_SUPERVISOR_CAPACITY {
            return Err(ProviderError::Configuration(
                "live supervisor stalled-write probe is outside 0..=65536",
            ));
        }
        for timeout in [self.first_kline_timeout, self.reconcile_ack_timeout] {
            if !(Duration::from_millis(1)..=Duration::from_secs(60)).contains(&timeout) {
                return Err(ProviderError::Configuration(
                    "live supervisor timeout is outside 1ms..=60s",
                ));
            }
        }
        self.ws_config.validate()?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum LiveSocketEvent {
    Candle(Candle),
    Ignored,
    DecodedError(ProviderError),
    ReconnectRequested,
    ProtocolViolation(&'static str),
}

pub trait LiveSocket: Send {
    fn read(&mut self) -> impl Future<Output = Result<LiveSocketEvent, ProviderError>> + Send + '_;

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    fn after_gap_sync_test_probe(
        &mut self,
    ) -> impl Future<Output = Result<(), ProviderError>> + Send + '_;
}

pub trait LiveAdapter: Send + Sync + 'static {
    type Socket: LiveSocket + 'static;

    fn validate_request(
        &self,
        instrument: &Instrument,
        timeframe: Timeframe,
    ) -> Result<(), ProviderError>;

    fn connect_ready_socket(
        &self,
        instrument: Instrument,
        timeframe: Timeframe,
    ) -> impl Future<Output = Result<Self::Socket, ProviderError>> + Send + '_;

    fn history(
        &self,
        instrument: Instrument,
        timeframe: Timeframe,
        request: HistoryRequest,
        cancellation: CancellationToken,
    ) -> impl Future<Output = Result<Vec<Candle>, ProviderError>> + Send + '_;

    fn rate_gate(&self) -> LiveRateGate;
    fn live_config(&self) -> LiveConfig<'_>;
    fn connection_rotation(&self) -> ConnectionRotation;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectionRotation {
    Never,
    After {
        max_age: Duration,
        detail: &'static str,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProcessBlockPolicy {
    InvalidBanExpiry,
    Forbidden(&'static str),
}

#[derive(Clone)]
pub struct LiveRateGate {
    pub snapshot: RateGateSnapshot,
    pub process_block: ProcessBlockPolicy,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReconciliationLimits {
    pub max_successors: usize,
    pub max_pages: usize,
    pub span_exceeded: &'static str,
    pub page_exceeded: &'static str,
    pub distinct_exceeded: &'static str,
}

pub struct LiveConfig<'a> {
    pub supervisor: &'a LiveSupervisorConfig,
    pub reconciliation: ReconciliationLimits,
}

pub(super) fn validate_runtime_contract(
    capabilities: ProviderCapabilities,
    config: LiveConfig<'_>,
    rotation: ConnectionRotation,
) -> Result<NonZeroU16, ProviderError> {
    config.supervisor.validate()?;
    let limits = config.reconciliation;
    if limits.max_successors == 0
        || limits.max_pages == 0
        || limits.max_successors.checked_add(1).is_none()
    {
        return Err(ProviderError::Configuration(
            "live reconciliation limits must be positive and representable",
        ));
    }
    if matches!(rotation, ConnectionRotation::After { max_age, .. } if max_age.is_zero()) {
        return Err(ProviderError::Configuration(
            "live connection max age must be positive",
        ));
    }
    capabilities.page_limit()
}
