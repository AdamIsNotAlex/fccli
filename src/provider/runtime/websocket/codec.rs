//! WebSocket frame checks shared by raw test entry points and live sockets.

use std::collections::VecDeque;

use tokio_tungstenite::tungstenite::{Message, protocol::frame::coding::CloseCode};

use crate::{
    error::{ErrorContext, ErrorOperation, PayloadError, ProviderError},
    model::{Instrument, Timeframe},
    provider::payload,
};

use super::WsConfig;

#[derive(Clone, Debug, PartialEq)]
pub enum DecodedFrame<O> {
    Provider(O),
    Ignored,
    ProviderError(ProviderError),
    ReconnectRequested,
    Close(Option<CloseCode>),
}

pub trait WsCodec: Send {
    type Outcome: Clone + std::fmt::Debug + PartialEq + Send;

    fn decode(
        &mut self,
        message: Message,
        instrument: &Instrument,
        timeframe: Timeframe,
        config: &WsConfig,
        output: &mut VecDeque<DecodedFrame<Self::Outcome>>,
    ) {
        if let Err(error) = config.validate() {
            output.push_back(DecodedFrame::ProviderError(error));
            return;
        }
        let bytes = match &message {
            Message::Text(text) => text.as_bytes(),
            Message::Binary(bytes) => bytes.as_ref(),
            Message::Close(frame) => {
                output.push_back(DecodedFrame::Close(frame.as_ref().map(|frame| frame.code)));
                return;
            }
            Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {
                output.push_back(DecodedFrame::Ignored);
                return;
            }
        };
        let context =
            ErrorContext::operation(ErrorOperation::WebSocket).with_market(instrument, timeframe);
        if bytes.len() > config.max_message_size {
            output.push_back(DecodedFrame::ProviderError(payload(
                &context,
                PayloadError::OverBudget {
                    limit_bytes: config.max_message_size,
                },
            )));
            return;
        }
        // Some providers emit multiple candles per frame. Keep valid outcomes
        // in FIFO order even if a subsequent row fails validation.
        if let Err(error) = self.decode_payload(bytes, instrument, timeframe, context, output) {
            output.push_back(DecodedFrame::ProviderError(error));
        }
    }

    fn decode_payload(
        &mut self,
        bytes: &[u8],
        instrument: &Instrument,
        timeframe: Timeframe,
        context: ErrorContext,
        output: &mut VecDeque<DecodedFrame<Self::Outcome>>,
    ) -> Result<(), ProviderError>;

    fn readiness_priority(outcome: &Self::Outcome) -> u8;

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    fn is_subscribe_accepted(_outcome: &Self::Outcome) -> bool {
        false
    }
}
