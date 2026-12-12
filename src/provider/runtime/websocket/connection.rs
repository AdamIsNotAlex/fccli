//! URL policy, connection setup and sanitized transport errors.

use std::{collections::VecDeque, time::Duration};

use reqwest::Url;
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{Error as WebSocketError, Message, error::CapacityError},
};

use crate::{
    error::{ErrorContext, ErrorOperation, PayloadError, ProviderError, SanitizedCause},
    model::{Instrument, Timeframe},
};

use super::{RawWebSocket, WsCodec, WsConfig};

pub(crate) fn validate_websocket_base(
    base_url: &str,
    loopback_only: bool,
) -> Result<Url, ProviderError> {
    let url = Url::parse(base_url)
        .map_err(|_| ProviderError::Configuration("invalid WebSocket base URL"))?;
    let valid_scheme = if loopback_only {
        url.scheme() == "ws"
    } else {
        url.scheme() == "wss"
    };
    if !valid_scheme || url.query().is_some() || url.fragment().is_some() {
        return Err(ProviderError::Configuration("invalid WebSocket base URL"));
    }
    if loopback_only {
        let host = url.host_str().ok_or(ProviderError::Configuration(
            "WebSocket test URL requires a host",
        ))?;
        let ip_literal = host
            .strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'))
            .unwrap_or(host);
        let ip = ip_literal.parse::<std::net::IpAddr>().map_err(|_| {
            ProviderError::Configuration("WebSocket test URL must use a literal loopback host")
        })?;
        if !ip.is_loopback()
            || url.port().is_none_or(|port| port == 0)
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(ProviderError::Configuration(
                "WebSocket test URL must be plain WS on a literal loopback host with an explicit nonzero port",
            ));
        }
    }
    Ok(url)
}

pub(crate) fn map_websocket_error(error: WebSocketError, context: &ErrorContext) -> ProviderError {
    match error {
        WebSocketError::Capacity(CapacityError::MessageTooLong { max_size, .. }) => {
            ProviderError::Payload {
                context: context.clone(),
                source: PayloadError::OverBudget {
                    limit_bytes: max_size,
                },
            }
        }
        WebSocketError::Protocol(_) => ProviderError::Protocol {
            context: context.clone(),
            detail: "invalid WebSocket framing",
        },
        WebSocketError::Utf8(_) => ProviderError::Protocol {
            context: context.clone(),
            detail: "invalid WebSocket UTF-8",
        },
        WebSocketError::AttackAttempt => ProviderError::Protocol {
            context: context.clone(),
            detail: "WebSocket attack attempt rejected",
        },
        WebSocketError::ConnectionClosed | WebSocketError::AlreadyClosed => {
            ProviderError::Transport {
                context: context.clone(),
                cause: SanitizedCause::Closed,
            }
        }
        WebSocketError::Tls(_) => ProviderError::Transport {
            context: context.clone(),
            cause: SanitizedCause::Tls,
        },
        WebSocketError::Io(_) => ProviderError::Transport {
            context: context.clone(),
            cause: SanitizedCause::Io,
        },
        WebSocketError::Url(_) | WebSocketError::Http(_) | WebSocketError::HttpFormat(_) => {
            ProviderError::Transport {
                context: context.clone(),
                cause: SanitizedCause::Connection,
            }
        }
        WebSocketError::Capacity(_) | WebSocketError::WriteBufferFull(_) => {
            ProviderError::Protocol {
                context: context.clone(),
                detail: "WebSocket capacity invariant failed",
            }
        }
    }
}

pub(crate) async fn connect_websocket_url<C: WsCodec>(
    url: &Url,
    instrument: &Instrument,
    timeframe: Timeframe,
    config: WsConfig,
    codec: C,
    application_heartbeat_message: Option<Message>,
) -> Result<RawWebSocket<C>, ProviderError> {
    let context =
        ErrorContext::operation(ErrorOperation::WebSocket).with_market(instrument, timeframe);
    let tungstenite = config
        .tungstenite()
        .map_err(|error| contextualize_websocket_configuration(error, instrument, timeframe))?;
    let stream = connect_async_with_config(url.as_str(), Some(tungstenite), false)
        .await
        .map(|(socket, _)| socket)
        .map_err(|error| map_websocket_error(error, &context))?;
    Ok(RawWebSocket {
        stream,
        config,
        context,
        instrument: instrument.clone(),
        timeframe,
        codec,
        decoded: VecDeque::new(),
        outbound: VecDeque::new(),
        flush_pending: false,
        write_stall_deadline: None,
        last_data_message: tokio::time::Instant::now(),
        terminal_io: false,
        application_heartbeat_interval: Duration::ZERO,
        application_heartbeat_message,
        readiness_drain_yielded: false,
        pending_terminal_error: None,
        stalled_write_error: None,
        next_application_ping: None,
        peer_close_received: false,
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        hooks: Default::default(),
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        close_flush_test_waiter: None,
    })
}

pub(crate) fn contextualize_websocket_configuration(
    error: ProviderError,
    instrument: &Instrument,
    timeframe: Timeframe,
) -> ProviderError {
    match error {
        ProviderError::Configuration(detail) => ProviderError::WebSocketConfiguration {
            context: ErrorContext::operation(ErrorOperation::WebSocket)
                .with_market(instrument, timeframe),
            detail,
        },
        other => other,
    }
}
