//! Live feed settings and integration with the shared supervisor.

use super::websocket;
use super::websocket::HyperliquidWsCodec;
use super::{HyperliquidProvider, reject_unsupported_timeframe};
use crate::error::ProviderError;
use crate::model::Timeframe;
use crate::provider::runtime::live::{
    GapCursor, LiveConfig, LiveSupervisorConfig, ReconciliationLimits,
};
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
use crate::provider::runtime::subscription::SubscriptionHooks;
use crate::provider::runtime::subscription::{SocketUrl, SubscribedProvider, Subscription};
use crate::provider::runtime::transport::Transport;
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
use crate::provider::runtime::websocket::{
    CloseFlushTestHook, HeartbeatTestHook, ReadinessDecodedAckTestHook,
    ReadinessDrainBudgetTestHook, SubscribeFlushTestHook,
};
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
use std::sync::Arc;
use std::time::Duration;
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
use tokio::sync::Notify;

pub const SUBSCRIBE_ACK_TIMEOUT: Duration = Duration::from_secs(10);
pub const APPLICATION_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(50);
const MAX_GAP_RECONCILIATION_CANDLES: usize = 64_000;
const MAX_GAP_RECONCILIATION_PAGES: usize = 64;

#[derive(Clone, Debug)]
pub struct HyperliquidLiveConfig {
    pub supervisor: LiveSupervisorConfig,
    pub subscribe_ack_timeout: Duration,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub application_heartbeat_interval_for_test: Duration,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub heartbeat_test_hook: Option<HeartbeatTestHook>,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub readiness_inactivity_test_hook: Option<Arc<Notify>>,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub readiness_decoded_ack_test_hook: Option<ReadinessDecodedAckTestHook>,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub readiness_drain_budget_test_hook: Option<ReadinessDrainBudgetTestHook>,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub subscribe_flush_test_hook: Option<SubscribeFlushTestHook>,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub close_flush_test_hook: Option<CloseFlushTestHook>,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub force_stalled_write_after_readiness_frame: bool,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub max_gap_reconciliation_candles_for_test: usize,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub advertised_history_page_limit: u16,
}

impl Default for HyperliquidLiveConfig {
    fn default() -> Self {
        Self {
            supervisor: LiveSupervisorConfig::default(),
            subscribe_ack_timeout: SUBSCRIBE_ACK_TIMEOUT,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            application_heartbeat_interval_for_test: APPLICATION_HEARTBEAT_INTERVAL,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            heartbeat_test_hook: None,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            readiness_inactivity_test_hook: None,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            readiness_decoded_ack_test_hook: None,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            readiness_drain_budget_test_hook: None,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            subscribe_flush_test_hook: None,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            close_flush_test_hook: None,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            force_stalled_write_after_readiness_frame: false,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            max_gap_reconciliation_candles_for_test: MAX_GAP_RECONCILIATION_CANDLES,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            advertised_history_page_limit: 1000,
        }
    }
}

impl HyperliquidLiveConfig {
    pub fn validate(&self) -> Result<(), ProviderError> {
        self.supervisor.validate()?;
        self.subscription().validate()?;
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        if !(1..=MAX_GAP_RECONCILIATION_CANDLES)
            .contains(&self.max_gap_reconciliation_candles_for_test)
        {
            return Err(ProviderError::Configuration(
                "live reconciliation candle bound is outside 1..=64000",
            ));
        }
        Ok(())
    }

    fn subscription(&self) -> Subscription {
        Subscription {
            ack_timeout: self.subscribe_ack_timeout,
            #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
            heartbeat_interval: APPLICATION_HEARTBEAT_INTERVAL,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            heartbeat_interval: self.application_heartbeat_interval_for_test,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            hooks: SubscriptionHooks {
                stalled_write_frames: self.supervisor.stalled_write_probe_frames,
                heartbeat: self.heartbeat_test_hook.clone(),
                subscribe_flush: self.subscribe_flush_test_hook.clone(),
                inactivity: self.readiness_inactivity_test_hook.clone(),
                decoded_ack: self.readiness_decoded_ack_test_hook.clone(),
                drain_budget: self.readiness_drain_budget_test_hook.clone(),
                close_flush: self.close_flush_test_hook.clone(),
                stall_after_readiness_frame: self.force_stalled_write_after_readiness_frame,
            },
        }
    }
}

impl SubscribedProvider for HyperliquidProvider {
    type Codec = HyperliquidWsCodec;
    const GAP_CURSOR: GapCursor = GapCursor::AfterMillisecond;
    #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
    const SOCKET_URL: SocketUrl = websocket::websocket_url;
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    const SOCKET_URL: SocketUrl = websocket::test_websocket_url;

    fn validate_timeframe(timeframe: Timeframe) -> Result<(), ProviderError> {
        reject_unsupported_timeframe(timeframe)
    }

    fn transport(&self) -> &Transport {
        &self.transport
    }

    fn subscription(&self) -> Subscription {
        self.live.subscription()
    }

    fn live_config(&self) -> LiveConfig<'_> {
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        let max_successors = self.live.max_gap_reconciliation_candles_for_test;
        #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
        let max_successors = MAX_GAP_RECONCILIATION_CANDLES;
        LiveConfig {
            supervisor: &self.live.supervisor,
            reconciliation: ReconciliationLimits {
                max_successors,
                max_pages: MAX_GAP_RECONCILIATION_PAGES,
                span_exceeded: "Hyperliquid gap reconciliation target exceeds the per-generation span limit",
                page_exceeded: "Hyperliquid gap reconciliation exceeded the per-generation page limit",
                distinct_exceeded: "Hyperliquid gap reconciliation exceeded the distinct buffered-candle limit",
            },
        }
    }
}
