//! Cancellation-safe WebSocket I/O. Decoded and outbound messages, timeouts
//! and pending failures stay with the socket when a caller drops a read.

use std::{collections::VecDeque, time::Duration};

use tokio::net::TcpStream;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, tungstenite::Message};

use crate::{
    error::{ErrorContext, ProviderError, SanitizedCause, TimeoutKind},
    model::{Instrument, Timeframe},
};

mod codec;
mod config;
mod connection;
mod io;
mod readiness;
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
mod testing;

pub use codec::{DecodedFrame, WsCodec};
pub use config::*;
use connection::map_websocket_error;
pub(crate) use connection::{
    connect_websocket_url, contextualize_websocket_configuration, validate_websocket_base,
};
use io::IoMode;
pub(crate) use readiness::ReadinessInput;
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub(crate) use testing::SubscriptionHooks;
#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub use testing::{
    CloseFlushTestHook, HeartbeatTestHook, ReadinessDecodedAckTestHook,
    ReadinessDrainBudgetTestHook, SubscribeFlushTestHook, flush_raw_websocket, read_raw_websocket,
    send_raw_websocket,
};

pub struct RawWebSocket<C: WsCodec> {
    stream: WebSocketStream<MaybeTlsStream<TcpStream>>,
    config: WsConfig,
    pub(super) context: ErrorContext,
    instrument: Instrument,
    timeframe: Timeframe,
    codec: C,
    decoded: VecDeque<DecodedFrame<C::Outcome>>,
    outbound: VecDeque<Message>,
    flush_pending: bool,
    write_stall_deadline: Option<tokio::time::Instant>,
    last_data_message: tokio::time::Instant,
    terminal_io: bool,
    application_heartbeat_interval: Duration,
    application_heartbeat_message: Option<Message>,
    pending_terminal_error: Option<ProviderError>,
    stalled_write_error: Option<ProviderError>,
    next_application_ping: Option<tokio::time::Instant>,
    peer_close_received: bool,
    readiness_drain_yielded: bool,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub(crate) hooks: SubscriptionHooks,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    close_flush_test_waiter: Option<testing::CloseWaiter>,
}

impl<C: WsCodec> RawWebSocket<C> {
    pub fn start_application_heartbeat(&mut self, interval: Duration) {
        self.application_heartbeat_interval = interval;
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        if let Some(hook) = &self.hooks.heartbeat {
            hook.started.notify_one();
            return;
        }
        self.next_application_ping = tokio::time::Instant::now().checked_add(interval);
    }

    fn application_heartbeat_enabled(&self) -> bool {
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        if self.hooks.heartbeat.is_some() {
            return true;
        }
        self.next_application_ping.is_some()
    }

    pub(crate) fn inactivity_deadline(&self) -> tokio::time::Instant {
        self.last_data_message + self.config.message_inactivity_timeout
    }

    pub async fn read(&mut self) -> Result<DecodedFrame<C::Outcome>, ProviderError> {
        loop {
            if self.stalled_write_error.is_some()
                && let Some(outcome) = self.decoded.front()
                && self.can_deliver_after_stall(outcome)
            {
                return Ok(self.decoded.pop_front().expect("front outcome exists"));
            } else if !self.flush_pending
                && self.outbound.is_empty()
                && let Some(outcome) = self.decoded.pop_front()
            {
                return Ok(outcome);
            }
            if let Some(error) = self.pending_terminal_error.take() {
                return Err(error);
            }
            self.pump(IoMode::Read).await?;
        }
    }

    pub async fn send(&mut self, message: Message) -> Result<(), ProviderError> {
        self.reject_terminal_write()?;
        self.outbound.push_back(message);
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        if let Some(hook) = self.hooks.subscribe_flush.take() {
            hook.blocked.notify_one();
            hook.release.notified().await;
        }

        self.flush_pending_writes().await
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub async fn flush(&mut self) -> Result<(), ProviderError> {
        self.reject_terminal_write()?;
        self.flush_pending_writes().await
    }

    async fn flush_pending_writes(&mut self) -> Result<(), ProviderError> {
        if self.flush_pending || !self.outbound.is_empty() {
            self.ensure_write_stall_deadline();
        }
        while !self.outbound.is_empty() || self.flush_pending {
            self.pump(IoMode::Write).await?;
        }
        Ok(())
    }

    fn can_deliver_after_stall(&self, outcome: &DecodedFrame<C::Outcome>) -> bool {
        // Withhold close until the automatic reply has been flushed.
        !matches!(outcome, DecodedFrame::Close(_))
            || (!self.peer_close_received && !self.flush_pending)
    }

    fn closed(&self) -> ProviderError {
        ProviderError::Transport {
            context: self.context.clone(),
            cause: SanitizedCause::Closed,
        }
    }

    fn timeout(&self, kind: TimeoutKind) -> ProviderError {
        ProviderError::Timeout {
            context: self.context.clone(),
            kind,
        }
    }

    fn write_stalled(&self) -> bool {
        self.write_stall_deadline
            .is_some_and(|deadline| tokio::time::Instant::now() >= deadline)
    }

    fn reject_terminal_write(&self) -> Result<(), ProviderError> {
        if let Some(error) = &self.stalled_write_error {
            return Err(error.clone());
        }
        if !self.terminal_io {
            return Ok(());
        }
        Err(self
            .pending_terminal_error
            .clone()
            .unwrap_or_else(|| self.closed()))
    }

    pub(crate) async fn finalize_peer_close(&mut self) -> Result<(), ProviderError> {
        if !self.peer_close_received {
            return Ok(());
        }
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        if let Some(waiter) = self.close_flush_test_waiter.as_mut() {
            let deadline = tokio::time::Instant::now()
                .checked_add(self.config.stalled_write_timeout)
                .unwrap_or_else(tokio::time::Instant::now);
            if tokio::time::timeout_at(deadline, waiter).await.is_err() {
                return Err(self.timeout(TimeoutKind::StalledWrite));
            }
            self.close_flush_test_waiter = None;
        }
        let deadline = tokio::time::Instant::now()
            .checked_add(self.config.stalled_write_timeout)
            .unwrap_or_else(tokio::time::Instant::now);
        let result =
            tokio::time::timeout_at(deadline, futures_util::SinkExt::flush(&mut self.stream)).await;
        match result {
            Ok(Ok(())) => {
                self.peer_close_received = false;
                self.flush_pending = false;
                self.write_stall_deadline = None;
                Ok(())
            }
            Ok(Err(error)) => Err(map_websocket_error(error, &self.context)),
            Err(_) => Err(self.timeout(TimeoutKind::StalledWrite)),
        }
    }

    fn enter_stalled_write_drain(&mut self, error: ProviderError) {
        self.outbound.clear();
        self.flush_pending = false;
        self.write_stall_deadline = None;
        if self.stalled_write_error.is_none() {
            self.stalled_write_error = Some(error);
        }
    }

    fn ensure_write_stall_deadline(&mut self) {
        if self.write_stall_deadline.is_none() {
            self.write_stall_deadline = Some(
                tokio::time::Instant::now()
                    .checked_add(self.config.stalled_write_timeout)
                    .unwrap_or(tokio::time::Instant::now()),
            );
        }
    }

    fn finish_terminal_io(&mut self) {
        self.terminal_io = true;
        self.outbound.clear();
        self.flush_pending = false;
        self.write_stall_deadline = None;
    }

    fn finish_or_defer_terminal_error(
        &mut self,
        error: ProviderError,
        report_to_writer: bool,
    ) -> Result<(), ProviderError> {
        let error = self.stalled_write_error.clone().unwrap_or(error);
        self.peer_close_received = false;
        self.finish_terminal_io();
        if !self.decoded.is_empty() {
            if self.pending_terminal_error.is_none() {
                self.pending_terminal_error = Some(error.clone());
            }
            if report_to_writer {
                return Err(error);
            }
            Ok(())
        } else {
            Err(error)
        }
    }

    fn fail_write_and_drain(&mut self, error: ProviderError) -> Result<(), ProviderError> {
        self.enter_stalled_write_drain(error.clone());
        Err(error)
    }

    async fn pump(&mut self, mode: IoMode) -> Result<(), ProviderError> {
        let writing = mode == IoMode::Write;
        if self.terminal_io {
            if writing {
                return self.reject_terminal_write();
            }
            if !self.decoded.is_empty() {
                return Ok(());
            }
            if let Some(error) = self.pending_terminal_error.take() {
                return Err(error);
            }
            return Err(self.closed());
        }
        if self.stalled_write_error.is_none()
            && (writing || self.flush_pending || !self.outbound.is_empty())
        {
            self.ensure_write_stall_deadline();
        }
        let inactivity_deadline = self.inactivity_deadline();
        let heartbeat_deadline = self.next_application_ping;
        let heartbeat_enabled = self.application_heartbeat_enabled();
        let write_stall_deadline = self.write_stall_deadline;
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        let heartbeat_test_due = self.hooks.heartbeat.as_ref().map(|hook| hook.due.clone());
        if self.write_stalled() {
            let error = self.timeout(TimeoutKind::StalledWrite);
            return self.fail_write_and_drain(error);
        }
        let stall_sleep_deadline = write_stall_deadline.unwrap_or(inactivity_deadline);
        tokio::select! {
            biased;
            result = futures_util::future::poll_fn(|cx| self.poll_io(cx, inactivity_deadline, mode)) => result,
            () = tokio::time::sleep_until(inactivity_deadline) => {
                let error = self.timeout(TimeoutKind::WebSocketInactivity);
                self.finish_or_defer_terminal_error(error, writing)
            },
            () = tokio::time::sleep_until(stall_sleep_deadline), if write_stall_deadline.is_some() => {
                let error = self.timeout(TimeoutKind::StalledWrite);
                self.fail_write_and_drain(error)
            },
            () = async move {
                #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
                if let Some(due) = heartbeat_test_due {
                    due.notified().await;
                    return;
                }
                tokio::time::sleep_until(heartbeat_deadline.unwrap_or(inactivity_deadline)).await;
            }, if heartbeat_enabled => {
                self.outbound.push_back(
                    self.application_heartbeat_message
                        .clone()
                        .expect("enabled application heartbeat has a provider message"),
                );
                self.next_application_ping = tokio::time::Instant::now().checked_add(self.application_heartbeat_interval);
                self.ensure_write_stall_deadline();
                Ok(())
            },
        }
    }
}
