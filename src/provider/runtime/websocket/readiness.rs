//! Bounded pre-subscription drain. A peer close wins over write or
//! transport failures, which in turn win over decoded subscription outcomes.

use super::{DecodedFrame, IoMode, RawWebSocket, WsCodec};
use crate::error::ProviderError;
use std::{collections::VecDeque, task::Poll};

pub(crate) enum ReadinessInput<O> {
    Frame(DecodedFrame<O>),
    Error(ProviderError),
}

impl<C: WsCodec> RawWebSocket<C> {
    pub(crate) async fn read_readiness(&mut self) -> ReadinessInput<C::Outcome> {
        loop {
            let deadline = self.inactivity_deadline();
            let result: Result<_, std::sync::Arc<tokio::sync::Notify>> =
                futures_util::future::poll_fn(|cx| {
                    self.readiness_drain_yielded = false;
                    let io = self.poll_io(cx, deadline, IoMode::Subscribe);
                    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
                    if let Some(release) = self.pause_readiness() {
                        return Poll::Ready(Err(release));
                    }

                    if self.readiness_drain_yielded
                        && !has_actionable_readiness::<C>(
                            &self.decoded,
                            self.pending_terminal_error.as_ref(),
                            self.stalled_write_error.as_ref(),
                        )
                    {
                        return Poll::Pending;
                    }
                    if let Some(input) = take_prioritized_readiness::<C>(
                        &mut self.decoded,
                        self.pending_terminal_error.take(),
                        self.stalled_write_error.clone(),
                    ) {
                        return Poll::Ready(Ok(input));
                    }
                    match io {
                        Poll::Ready(Err(error)) => Poll::Ready(Ok(ReadinessInput::Error(error))),
                        Poll::Ready(Ok(())) | Poll::Pending => Poll::Pending,
                    }
                })
                .await;
            match result {
                Ok(input) => return input,
                Err(release) => release.notified().await,
            }
        }
    }
}

// A matching ack ends setup. Leave subsequent frames in wire order for
// the live reader, even if they arrived in the same socket read.
pub(super) fn coalesce_readiness_outcomes<C: WsCodec>(
    decoded: &mut VecDeque<DecodedFrame<C::Outcome>>,
) -> bool {
    let mut best: Option<DecodedFrame<C::Outcome>> = None;
    while let Some(frame) = decoded.pop_front() {
        if best.as_ref().is_none_or(|retained| {
            readiness_priority::<C>(&frame) < readiness_priority::<C>(retained)
        }) {
            if matches!(&frame, DecodedFrame::Provider(outcome) if C::is_subscribe_accepted(outcome))
            {
                decoded.push_front(frame);
                return true;
            }
            best = Some(frame);
        }
    }
    if let Some(frame) = best {
        decoded.push_back(frame);
    }
    false
}

fn has_actionable_readiness<C: WsCodec>(
    decoded: &VecDeque<DecodedFrame<C::Outcome>>,
    terminal_error: Option<&ProviderError>,
    stalled_write_error: Option<&ProviderError>,
) -> bool {
    terminal_error.is_some()
        || stalled_write_error.is_some()
        || decoded.iter().any(|frame| {
            readiness_priority::<C>(frame) < readiness_priority::<C>(&DecodedFrame::Ignored)
        })
}

fn readiness_priority<C: WsCodec>(frame: &DecodedFrame<C::Outcome>) -> u8 {
    match frame {
        DecodedFrame::Close(_) | DecodedFrame::ReconnectRequested => 0,
        DecodedFrame::ProviderError(_) => 1,
        DecodedFrame::Provider(outcome) => C::readiness_priority(outcome),
        DecodedFrame::Ignored => u8::MAX,
    }
}

fn take_prioritized_readiness<C: WsCodec>(
    decoded: &mut VecDeque<DecodedFrame<C::Outcome>>,
    terminal_error: Option<ProviderError>,
    stalled_write_error: Option<ProviderError>,
) -> Option<ReadinessInput<C::Outcome>> {
    if let Some(index) = decoded.iter().position(|frame| {
        matches!(
            frame,
            DecodedFrame::Close(_) | DecodedFrame::ReconnectRequested
        )
    }) {
        return Some(ReadinessInput::Frame(
            decoded
                .remove(index)
                .expect("readiness terminal frame index"),
        ));
    }
    if let Some(error) = stalled_write_error.or(terminal_error) {
        return Some(ReadinessInput::Error(error));
    }
    decoded.pop_front().map(ReadinessInput::Frame)
}
