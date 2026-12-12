//! Keep consuming live frames while an individual history request is pending.
//! The normal wait is fair. When a page wins, two bounded readiness checks
//! preserve control and socket precedence without draining an unbounded stream.

use std::ops::ControlFlow::{Break, Continue};

use futures_util::FutureExt;

use super::{Generation, GenerationOutcome, LiveAdapter, LiveSocket, LiveSocketEvent, Step};
use crate::{
    error::ProviderError,
    model::{Candle, HistoryRequest, RateGateState},
    provider::{
        AcceptedWatermarkClosed, RateGateClosed, ReconcileAck, ReconcileAckClosed,
        runtime::live::reconciliation::{PageProgress, Reconciliation},
    },
};

enum PageInput {
    Cancelled,
    Watermark(Result<Option<i64>, AcceptedWatermarkClosed>),
    Ack(Result<ReconcileAck, ReconcileAckClosed>),
    Rotation(&'static str),
    Gate(Result<RateGateState, RateGateClosed>),
    Socket(Result<LiveSocketEvent, ProviderError>),
}

impl<A: LiveAdapter> Generation<'_, A> {
    pub(super) async fn fill_gap(&mut self, state: &mut Reconciliation) -> Step<()> {
        while let Some(request) = state.next_page(
            &self.request.instrument,
            self.engine.gap_cursor,
            self.engine.gap_page_limit,
        )? {
            let page = match self.load_page(state, request).await? {
                Continue(page) => page,
                Break(outcome) => return Ok(Break(outcome)),
            };
            if let PageProgress::Ready = state.apply_page(request, page)? {
                break;
            }
        }
        Ok(Continue(()))
    }

    async fn load_page(
        &mut self,
        state: &mut Reconciliation,
        request: HistoryRequest,
    ) -> Step<Vec<Candle>> {
        let engine = self.engine;
        let history = engine.adapter.history(
            self.request.instrument.clone(),
            self.request.timeframe,
            request,
            self.request.cancellation.child_token(),
        );
        tokio::pin!(history);
        loop {
            if self.request.cancellation.is_cancelled() {
                return Ok(Break(GenerationOutcome::Cancelled));
            }
            let input = tokio::select! {
                () = self.request.cancellation.cancelled() => PageInput::Cancelled,
                result = self.request.accepted_watermark_rx.changed() => PageInput::Watermark(result),
                result = self.request.reconcile_ack_rx.changed() => PageInput::Ack(result),
                detail = self.rotation.wait(engine.clock.as_ref()) => PageInput::Rotation(detail),
                result = self.gate.changed() => PageInput::Gate(result),
                result = self.socket.read() => PageInput::Socket(result),
                page = &mut history => {
                    if self.request.cancellation.is_cancelled() {
                        return Ok(Break(GenerationOutcome::Cancelled));
                    }
                    if let Break(outcome) = self.check_ready_inputs(state)? {
                        return Ok(Break(outcome));
                    }
                    return Ok(Continue(page?));
                }
            };
            if self.request.cancellation.is_cancelled() {
                return Ok(Break(GenerationOutcome::Cancelled));
            }
            if let Break(outcome) = self.handle_page_input(state, input)? {
                return Ok(Break(outcome));
            }
        }
    }

    fn check_ready_inputs(&mut self, state: &mut Reconciliation) -> Step<()> {
        let ready = self.priority_input().now_or_never();
        let watermark = matches!(ready, Some(PageInput::Watermark(_)));
        if let Some(input) = ready
            && let Break(outcome) = self.handle_page_input(state, input)?
        {
            return Ok(Break(outcome));
        }
        if self.request.cancellation.is_cancelled() {
            return Ok(Break(GenerationOutcome::Cancelled));
        }
        // An accepted watermark may tie with both a page and a terminal
        // socket frame. Give the socket one chance before accepting that page.
        if watermark {
            if let Some(input) = self.after_watermark().now_or_never()
                && let Break(outcome) = self.handle_page_input(state, input)?
            {
                return Ok(Break(outcome));
            }
            if self.request.cancellation.is_cancelled() {
                return Ok(Break(GenerationOutcome::Cancelled));
            }
        }
        Ok(Continue(()))
    }

    async fn priority_input(&mut self) -> PageInput {
        tokio::select! {
            biased;
            () = self.request.cancellation.cancelled() => PageInput::Cancelled,
            result = self.request.accepted_watermark_rx.changed() => PageInput::Watermark(result),
            result = self.request.reconcile_ack_rx.changed() => PageInput::Ack(result),
            detail = self.rotation.wait(self.engine.clock.as_ref()) => PageInput::Rotation(detail),
            result = self.gate.changed() => PageInput::Gate(result),
            result = self.socket.read() => PageInput::Socket(result),
        }
    }

    async fn after_watermark(&mut self) -> PageInput {
        tokio::select! {
            biased;
            () = self.request.cancellation.cancelled() => PageInput::Cancelled,
            result = self.socket.read() => PageInput::Socket(result),
            detail = self.rotation.wait(self.engine.clock.as_ref()) => PageInput::Rotation(detail),
            result = self.gate.changed() => PageInput::Gate(result),
            result = self.request.reconcile_ack_rx.changed() => PageInput::Ack(result),
        }
    }

    fn handle_page_input(&self, state: &mut Reconciliation, input: PageInput) -> Step<()> {
        match input {
            PageInput::Cancelled => return Ok(Break(GenerationOutcome::Cancelled)),
            PageInput::Watermark(result) => {
                if let Some(watermark) = result.map_err(|_| self.control_closed())? {
                    state.advance_target(watermark)?;
                }
            }
            PageInput::Ack(result) => {
                result.map_err(|_| self.control_closed())?;
            }
            PageInput::Rotation(detail) => {
                return Ok(Break(GenerationOutcome::Reconnect(
                    self.protocol_error(detail),
                )));
            }
            PageInput::Gate(result) => self.check_gate(result)?,
            PageInput::Socket(frame) => match self.decode(frame)? {
                Continue(Some(candle)) => state.buffer(candle)?,
                Continue(None) => {}
                Break(outcome) => return Ok(Break(outcome)),
            },
        }
        Ok(Continue(()))
    }
}
