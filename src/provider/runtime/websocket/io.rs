//! One poll drains inbound frames first, then tries one outbound message and
//! flushes automatic replies. Never let a busy reader extend a write deadline.

use std::{
    pin::Pin,
    task::{Context, Poll},
};

use crate::error::{ProviderError, TimeoutKind};
use futures_util::{Sink, Stream};
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;

use super::{
    DecodedFrame, RawWebSocket, WsCodec, connection::map_websocket_error,
    readiness::coalesce_readiness_outcomes,
};

// Above this watermark the consumer must first drain decoded outcomes.
const DECODED_HIGH_WATERMARK: usize = 62;

// Stop draining after this many continuously-ready frames; actionable retained outcomes still
// arbitrate before cancellation and deadline branches receive their fairness poll.
const READINESS_DRAIN_POLL_BUDGET: usize = 256;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum IoMode {
    Read,
    Write,
    Subscribe,
}

impl<C: WsCodec> RawWebSocket<C> {
    pub(super) fn poll_io(
        &mut self,
        cx: &mut Context<'_>,
        inactivity_deadline: Instant,
        mode: IoMode,
    ) -> Poll<Result<(), ProviderError>> {
        if self.write_stalled() {
            return Poll::Ready(self.fail_write_and_drain(self.timeout(TimeoutKind::StalledWrite)));
        }

        let writing = mode == IoMode::Write;
        let mut made_progress = match self.poll_incoming(cx, inactivity_deadline, mode) {
            Poll::Ready(Ok(received)) => received,
            Poll::Ready(Err(error)) => {
                return Poll::Ready(self.finish_or_defer_terminal_error(error, writing));
            }
            Poll::Pending => return Poll::Pending,
        };
        if self.decoded.is_empty() && Instant::now() >= inactivity_deadline {
            let error = self.timeout(TimeoutKind::WebSocketInactivity);
            return Poll::Ready(self.finish_or_defer_terminal_error(error, writing));
        }
        match self.try_start_send(cx) {
            Ok(sent) => made_progress |= sent,
            Err(error) => return Poll::Ready(self.finish_or_defer_terminal_error(error, writing)),
        }

        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        if self.peer_close_received && self.poll_close_hook(cx).is_pending() {
            return if made_progress {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            };
        }
        match Sink::<Message>::poll_flush(Pin::new(&mut self.stream), cx) {
            Poll::Ready(Ok(())) => {
                self.flush_pending = false;
                if self.peer_close_received {
                    self.peer_close_received = false;
                    let error = self.closed();
                    return Poll::Ready(self.finish_or_defer_terminal_error(error, writing));
                }
                if self.outbound.is_empty() {
                    self.write_stall_deadline = None;
                }
                if made_progress || !self.decoded.is_empty() {
                    Poll::Ready(Ok(()))
                } else {
                    Poll::Pending
                }
            }
            Poll::Ready(Err(error)) => {
                let error = map_websocket_error(error, &self.context);
                Poll::Ready(self.finish_or_defer_terminal_error(error, writing))
            }
            Poll::Pending if made_progress => Poll::Ready(Ok(())),
            Poll::Pending => Poll::Pending,
        }
    }

    // Pending here means the drain budget was exhausted. A pending socket
    // returns Ready so the writer still gets polled.
    fn poll_incoming(
        &mut self,
        cx: &mut Context<'_>,
        inactivity_deadline: Instant,
        mode: IoMode,
    ) -> Poll<Result<bool, ProviderError>> {
        let mut received = false;
        let mut readiness_frames = 0;
        loop {
            if mode == IoMode::Subscribe {
                // Include frames already decoded while flushing the subscribe.
                let accepted = coalesce_readiness_outcomes::<C>(&mut self.decoded);
                if readiness_frames == READINESS_DRAIN_POLL_BUDGET {
                    self.readiness_drain_yielded = true;
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                if accepted {
                    break;
                }
            } else if self.decoded.len() > DECODED_HIGH_WATERMARK {
                break;
            }
            let message = match Stream::poll_next(Pin::new(&mut self.stream), cx) {
                Poll::Ready(Some(Ok(message))) => message,
                Poll::Ready(Some(Err(error))) => {
                    return Poll::Ready(Err(map_websocket_error(error, &self.context)));
                }
                Poll::Ready(None) => return Poll::Ready(Err(self.closed())),
                Poll::Pending => break,
            };
            if matches!(message, Message::Text(_) | Message::Binary(_)) {
                self.last_data_message = Instant::now();
            } else if Instant::now() >= inactivity_deadline {
                return Poll::Ready(Err(self.timeout(TimeoutKind::WebSocketInactivity)));
            }
            self.receive(message);
            received = true;
            if mode == IoMode::Subscribe {
                readiness_frames += 1;
            }
        }
        Poll::Ready(Ok(received))
    }

    fn receive(&mut self, message: Message) {
        self.flush_pending = true;
        if self.stalled_write_error.is_none() {
            self.ensure_write_stall_deadline();
        }
        self.codec.decode(
            message,
            &self.instrument,
            self.timeframe,
            &self.config,
            &mut self.decoded,
        );
        if self
            .decoded
            .iter()
            .any(|decoded| matches!(decoded, DecodedFrame::Close(_)))
        {
            self.outbound.clear();
            self.peer_close_received = true;
        }
    }

    fn try_start_send(&mut self, cx: &mut Context<'_>) -> Result<bool, ProviderError> {
        if self.stalled_write_error.is_some()
            || self.peer_close_received
            || self.outbound.is_empty()
        {
            return Ok(false);
        }
        let mut stream = Pin::new(&mut self.stream);
        match Sink::<Message>::poll_ready(stream.as_mut(), cx) {
            Poll::Ready(Ok(())) => {
                let message = self.outbound.pop_front().expect("checked non-empty queue");
                Sink::<Message>::start_send(stream, message)
                    .map_err(|error| map_websocket_error(error, &self.context))?;
                self.flush_pending = true;
                self.ensure_write_stall_deadline();
                Ok(true)
            }
            Poll::Ready(Err(error)) => Err(map_websocket_error(error, &self.context)),
            Poll::Pending => Ok(false),
        }
    }
}
