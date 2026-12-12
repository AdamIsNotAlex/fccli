//! Loopback-only injection points. A hook is armed only for its lifecycle phase.

use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use tokio::sync::Notify;
use tokio_tungstenite::tungstenite::Message;

use crate::error::{ProviderError, TimeoutKind};

use super::{DecodedFrame, RawWebSocket, WsCodec, WsConfig};

pub(super) type CloseWaiter = Pin<Box<dyn Future<Output = ()> + Send>>;

#[derive(Clone, Debug)]
pub struct HeartbeatTestHook {
    pub started: Arc<Notify>,
    pub due: Arc<Notify>,
}
#[derive(Clone, Debug)]
pub struct ReadinessDecodedAckTestHook {
    pub observed: Arc<Notify>,
    pub release: Arc<Notify>,
}
#[derive(Clone, Debug)]
pub struct ReadinessDrainBudgetTestHook {
    pub observed: Arc<Notify>,
    pub release: Arc<Notify>,
}
#[derive(Clone, Debug)]
pub struct SubscribeFlushTestHook {
    pub blocked: Arc<Notify>,
    pub release: Arc<Notify>,
}
#[derive(Clone, Debug)]
pub struct CloseFlushTestHook {
    pub blocked: Arc<Notify>,
    pub release: Arc<Notify>,
}

#[derive(Default)]
pub(crate) struct SubscriptionHooks {
    pub(crate) stalled_write_frames: usize,
    pub(crate) heartbeat: Option<HeartbeatTestHook>,
    pub(crate) subscribe_flush: Option<SubscribeFlushTestHook>,
    pub(crate) inactivity: Option<Arc<Notify>>,
    pub(crate) decoded_ack: Option<ReadinessDecodedAckTestHook>,
    pub(crate) drain_budget: Option<ReadinessDrainBudgetTestHook>,
    pub(crate) close_flush: Option<CloseFlushTestHook>,
    pub(crate) stall_after_readiness_frame: bool,
}

impl<C: WsCodec> RawWebSocket<C> {
    #[must_use]
    pub const fn config(&self) -> &WsConfig {
        &self.config
    }

    #[must_use]
    pub const fn application_heartbeat_started(&self) -> bool {
        self.next_application_ping.is_some()
    }

    pub fn force_application_heartbeat_due_for_test(&mut self) {
        assert!(
            self.application_heartbeat_started(),
            "heartbeat must be enabled first"
        );
        self.next_application_ping = Some(tokio::time::Instant::now());
    }

    pub(super) fn poll_close_hook(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.close_flush_test_waiter.is_none()
            && let Some(hook) = self.hooks.close_flush.take()
        {
            hook.blocked.notify_one();
            self.close_flush_test_waiter = Some(Box::pin(async move {
                hook.release.notified().await;
            }));
        }
        if let Some(waiter) = self.close_flush_test_waiter.as_mut()
            && waiter.as_mut().poll(cx).is_pending()
        {
            return Poll::Pending;
        }
        self.close_flush_test_waiter = None;
        Poll::Ready(())
    }

    pub(super) fn pause_readiness(&mut self) -> Option<Arc<Notify>> {
        if self.readiness_drain_yielded
            && let Some(hook) = self.hooks.drain_budget.take()
        {
            hook.observed.notify_one();
            return Some(hook.release);
        }
        if self.decoded.iter().any(|frame| {
            matches!(frame, DecodedFrame::Provider(outcome) if C::is_subscribe_accepted(outcome))
        }) && let Some(hook) = self.hooks.decoded_ack.take()
        {
            hook.observed.notify_one();
            return Some(hook.release);
        }
        if self.hooks.stall_after_readiness_frame && !self.decoded.is_empty() {
            self.hooks.stall_after_readiness_frame = false;
            self.stalled_write_error = Some(self.timeout(TimeoutKind::StalledWrite));
        }
        None
    }
}

pub async fn read_raw_websocket<C: WsCodec>(
    socket: &mut RawWebSocket<C>,
) -> Result<DecodedFrame<C::Outcome>, ProviderError> {
    socket.read().await
}

pub async fn send_raw_websocket<C: WsCodec>(
    socket: &mut RawWebSocket<C>,
    message: Message,
) -> Result<(), ProviderError> {
    socket.send(message).await
}

pub async fn flush_raw_websocket<C: WsCodec>(
    socket: &mut RawWebSocket<C>,
) -> Result<(), ProviderError> {
    socket.flush().await
}
