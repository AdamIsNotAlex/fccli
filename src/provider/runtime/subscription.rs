//! Application-level subscription for feeds that require an acknowledgement.
//! The codec verifies wire identity and finality. This module owns the
//! flush/ack/heartbeat order and transfers early candles to the live engine.

use std::{collections::VecDeque, time::Duration};

use tokio_tungstenite::tungstenite::Message;

use crate::{
    clock::{Clock, checked_deadline},
    error::{ErrorContext, ProviderError, TimeoutKind},
    model::{Candle, Instrument, MonoInstant, Timeframe},
};

use super::{
    live::{LiveSocket, LiveSocketEvent},
    websocket::{DecodedFrame, RawWebSocket, ReadinessInput, WsCodec},
};

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub(crate) use super::websocket::SubscriptionHooks;

mod adapter;
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub(crate) use adapter::connect;
pub(crate) use adapter::{SocketUrl, SubscribedProvider, open};

const MAX_PRE_ACK_CANDLES: usize = 16;

pub(crate) fn buffer_before_ack(
    buffered: &mut VecDeque<Candle>,
    candle: Candle,
    context: &ErrorContext,
    overflow: &'static str,
) -> Result<(), ProviderError> {
    if let Some(existing) = buffered
        .iter_mut()
        .find(|c| c.open_time() == candle.open_time())
    {
        // Preserve the order of the first observation of each open.
        *existing = candle;
    } else if buffered.len() == MAX_PRE_ACK_CANDLES {
        return Err(ProviderError::Protocol {
            context: context.clone(),
            detail: overflow,
        });
    } else {
        buffered.push_back(candle);
    }
    Ok(())
}

pub(crate) enum SubscriptionEvent {
    Candle(Candle),
    Accepted(Vec<Candle>),
    Pong,
}

pub(crate) trait SubscriptionCodec: WsCodec + Default + 'static {
    const HEARTBEAT: &'static str;
    const EARLY_CANDLE: &'static str;
    const DUPLICATE_ACK: &'static str;

    fn subscribe_message(instrument: &Instrument, timeframe: Timeframe) -> String;
    fn event(outcome: Self::Outcome) -> SubscriptionEvent;
}

pub(crate) struct Subscription {
    pub(crate) ack_timeout: Duration,
    pub(crate) heartbeat_interval: Duration,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub(crate) hooks: SubscriptionHooks,
}

impl Subscription {
    pub(crate) fn validate(&self) -> Result<(), ProviderError> {
        let valid = Duration::from_millis(1)..=Duration::from_secs(60);
        if !valid.contains(&self.ack_timeout) {
            return Err(ProviderError::Configuration(
                "subscribe acknowledgement timeout is outside 1ms..=60s",
            ));
        }
        if !valid.contains(&self.heartbeat_interval) {
            return Err(ProviderError::Configuration(
                "application heartbeat interval is outside 1ms..=60s",
            ));
        }
        Ok(())
    }

    pub(crate) async fn subscribe<C: SubscriptionCodec>(
        self,
        mut raw: RawWebSocket<C>,
        message: String,
        clock: &dyn Clock,
    ) -> Result<SubscribedSocket<C>, ProviderError> {
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        let mut hooks = self.hooks;
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        {
            write_probe(&mut raw, hooks.stalled_write_frames).await?;
            raw.hooks.subscribe_flush = hooks.subscribe_flush.take();
        }

        // RawWebSocket::send returns only after a successful flush. Network
        // write time does not consume any of the acknowledgement budget.
        raw.send(Message::Text(message.into())).await?;
        let deadline = checked_deadline(clock.now(), self.ack_timeout)
            .map_err(|_| ProviderError::Invariant("subscribe-ack deadline overflow"))?;
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        let heartbeat = {
            let heartbeat = hooks.heartbeat.take();
            raw.hooks = hooks;
            heartbeat
        };
        let buffered = wait_for_ack(&mut raw, clock, deadline).await?;
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        {
            raw.hooks.heartbeat = heartbeat;
        }
        raw.start_application_heartbeat(self.heartbeat_interval);
        Ok(SubscribedSocket {
            raw,
            buffered: buffered.into(),
        })
    }
}

async fn wait_for_ack<C: SubscriptionCodec>(
    raw: &mut RawWebSocket<C>,
    clock: &dyn Clock,
    deadline: MonoInstant,
) -> Result<Vec<Candle>, ProviderError> {
    let context = raw.context.clone();
    let timeout = |kind| ProviderError::Timeout {
        context: context.clone(),
        kind,
    };
    loop {
        let inactivity = raw.inactivity_deadline();
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        let inactivity_hook = raw.hooks.inactivity.clone();
        // A decoded frame wins a tie with its deadline. Ignored traffic
        // must still observe the deadline even on a continuously busy socket.
        let input = tokio::select! {
            biased;
            input = raw.read_readiness() => input,
            () = clock.sleep_until(deadline) => return Err(timeout(TimeoutKind::SubscribeAck)),
            () = async move {
                #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
                if let Some(hook) = inactivity_hook {
                    hook.notified().await;
                    return;
                }
                tokio::time::sleep_until(inactivity).await;
            } => return Err(timeout(TimeoutKind::WebSocketInactivity)),
        };
        match input {
            ReadinessInput::Error(error)
            | ReadinessInput::Frame(DecodedFrame::ProviderError(error)) => return Err(error),
            ReadinessInput::Frame(DecodedFrame::Provider(outcome)) => match C::event(outcome) {
                SubscriptionEvent::Accepted(candles) => return Ok(candles),
                SubscriptionEvent::Candle(_) => {
                    return Err(ProviderError::Protocol {
                        context,
                        detail: C::EARLY_CANDLE,
                    });
                }
                SubscriptionEvent::Pong => {}
            },
            ReadinessInput::Frame(DecodedFrame::Ignored) => {}
            ReadinessInput::Frame(DecodedFrame::Close(_) | DecodedFrame::ReconnectRequested) => {
                raw.finalize_peer_close().await?;
                return Err(ProviderError::Protocol {
                    context,
                    detail: "WebSocket peer requested reconnect",
                });
            }
        }
        if clock.now() >= deadline {
            return Err(timeout(TimeoutKind::SubscribeAck));
        }
    }
}

pub(crate) struct SubscribedSocket<C: SubscriptionCodec> {
    raw: RawWebSocket<C>,
    buffered: VecDeque<Candle>,
}

impl<C: SubscriptionCodec> LiveSocket for SubscribedSocket<C> {
    async fn read(&mut self) -> Result<LiveSocketEvent, ProviderError> {
        if let Some(candle) = self.buffered.pop_front() {
            return Ok(LiveSocketEvent::Candle(candle));
        }
        Ok(match self.raw.read().await? {
            DecodedFrame::Provider(outcome) => match C::event(outcome) {
                SubscriptionEvent::Candle(candle) => LiveSocketEvent::Candle(candle),
                SubscriptionEvent::Accepted(_) => {
                    LiveSocketEvent::ProtocolViolation(C::DUPLICATE_ACK)
                }
                SubscriptionEvent::Pong => LiveSocketEvent::Ignored,
            },
            DecodedFrame::Ignored => LiveSocketEvent::Ignored,
            DecodedFrame::ProviderError(error) => LiveSocketEvent::DecodedError(error),
            DecodedFrame::Close(_) | DecodedFrame::ReconnectRequested => {
                self.raw.finalize_peer_close().await?;
                LiveSocketEvent::ReconnectRequested
            }
        })
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    async fn after_gap_sync_test_probe(&mut self) -> Result<(), ProviderError> {
        let frames = self.raw.hooks.stalled_write_frames;
        write_probe(&mut self.raw, frames).await
    }
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub(crate) async fn write_probe<C: WsCodec>(
    raw: &mut RawWebSocket<C>,
    frames: usize,
) -> Result<(), ProviderError> {
    if frames == 0 {
        return Ok(());
    }
    let config = raw.config();
    let size = config
        .write_buffer_size
        .min(config.max_frame_size)
        .min(config.max_message_size)
        .max(1);
    let payload = Message::Binary(vec![0; size].into());
    for _ in 0..frames {
        raw.send(payload.clone()).await?;
    }
    Ok(())
}
