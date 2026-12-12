//! Live feed settings and integration with the shared supervisor.

use super::websocket;
use super::websocket::BitgetWsCodec;
use super::{BitgetProvider, HISTORY, reject_unsupported_timeframe};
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
use crate::provider::runtime::websocket::{HeartbeatTestHook, SubscribeFlushTestHook};
use std::time::Duration;

pub const SUBSCRIBE_ACK_TIMEOUT: Duration = Duration::from_secs(10);
pub const APPLICATION_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(30);
pub const MESSAGE_INACTIVITY_TIMEOUT: Duration = Duration::from_secs(90);
const MAX_GAP_RECONCILIATION_CANDLES: usize = 64_000;
const MAX_GAP_RECONCILIATION_PAGES: usize = 64;
const FIRST_KLINE_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone, Debug)]
pub struct BitgetLiveConfig {
    pub supervisor: LiveSupervisorConfig,
    pub subscribe_ack_timeout: Duration,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub application_heartbeat_interval_for_test: Duration,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub heartbeat_test_hook: Option<HeartbeatTestHook>,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub subscribe_flush_test_hook: Option<SubscribeFlushTestHook>,
}

impl Default for BitgetLiveConfig {
    fn default() -> Self {
        let mut supervisor = LiveSupervisorConfig {
            first_kline_timeout: FIRST_KLINE_TIMEOUT,
            ..LiveSupervisorConfig::default()
        };
        supervisor.ws_config.message_inactivity_timeout = MESSAGE_INACTIVITY_TIMEOUT;
        Self {
            supervisor,
            subscribe_ack_timeout: SUBSCRIBE_ACK_TIMEOUT,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            application_heartbeat_interval_for_test: APPLICATION_HEARTBEAT_INTERVAL,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            heartbeat_test_hook: None,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            subscribe_flush_test_hook: None,
        }
    }
}

impl BitgetLiveConfig {
    pub fn validate(&self) -> Result<(), ProviderError> {
        self.supervisor.validate()?;
        self.subscription().validate()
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
                ..SubscriptionHooks::default()
            },
        }
    }
}

impl SubscribedProvider for BitgetProvider {
    type Codec = BitgetWsCodec;
    const GAP_CURSOR: GapCursor = GapCursor::NextOpen(HISTORY.week_start);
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
        LiveConfig {
            supervisor: &self.live.supervisor,
            reconciliation: ReconciliationLimits {
                max_successors: MAX_GAP_RECONCILIATION_CANDLES,
                max_pages: MAX_GAP_RECONCILIATION_PAGES,
                span_exceeded: "Bitget gap reconciliation target exceeds the per-generation span limit",
                page_exceeded: "Bitget gap reconciliation exceeded the per-generation page limit",
                distinct_exceeded: "Bitget gap reconciliation exceeded the distinct buffered-candle limit",
            },
        }
    }
}
