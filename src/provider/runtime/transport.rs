//! Shared construction and rate-limit handling for exchange clients.
//!
//! The REST client and live adapter of a provider must observe the same
//! monotonic clock and rate gate. Hosts and response semantics stay with
//! the exchange, including the choice of header for 429 responses.

use std::{sync::Arc, time::Duration};

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
use reqwest::Url;
use reqwest::{Response, StatusCode, header::RETRY_AFTER};

use crate::{
    clock::{Clock, checked_deadline, unix_now_ms},
    error::{ErrorContext, ProviderError},
    model::MonoInstant,
    provider::CancellationToken,
};

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
use super::loopback::{validate_loopback_base, validate_loopback_ws_base};
use super::{
    http::{HttpRuntime, RateLimitDecision},
    live::{LiveRateGate, ProcessBlockPolicy, process_block_error},
};

pub const REST_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
pub const REST_BODY_LIMIT: usize = 2 * 1024 * 1024;
pub const RATE_LIMIT_FALLBACK: Duration = Duration::from_secs(30);

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
#[derive(Clone)]
struct Loopback {
    rest: Url,
    websocket: Option<String>,
    now_ms: Option<i64>,
}

pub(crate) struct TransportConfig {
    request_timeout: Duration,
    body_limit: usize,
    rate_limit_fallback: Duration,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    endpoints: Loopback,
}

impl TransportConfig {
    #[cfg(all(feature = "production-transport", not(feature = "test-transport")))]
    pub(crate) fn production() -> Self {
        Self {
            request_timeout: REST_REQUEST_TIMEOUT,
            body_limit: REST_BODY_LIMIT,
            rate_limit_fallback: RATE_LIMIT_FALLBACK,
        }
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub(crate) fn loopback(
        base_url: &str,
        websocket: Option<String>,
        now_ms: Option<i64>,
        request_timeout: Duration,
        body_limit: usize,
        rate_limit_fallback: Duration,
    ) -> Result<Self, ProviderError> {
        let rest = validate_loopback_base(base_url)?;
        if let Some(url) = &websocket {
            validate_loopback_ws_base(url)?;
        }
        if request_timeout.is_zero() || body_limit == 0 || rate_limit_fallback.is_zero() {
            return Err(ProviderError::Configuration(
                "REST timeout, body limit, and fallback must be positive",
            ));
        }
        Ok(Self {
            request_timeout,
            body_limit,
            rate_limit_fallback,
            endpoints: Loopback {
                rest,
                websocket,
                now_ms,
            },
        })
    }

    pub(crate) fn build(
        self,
        clock: Arc<dyn Clock>,
        process_block: ProcessBlockPolicy,
    ) -> Result<Transport, ProviderError> {
        let http = HttpRuntime::new(clock, self.request_timeout, self.body_limit)?;
        Ok(Transport {
            http,
            process_block,
            rate_limit_fallback: self.rate_limit_fallback,
            #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
            endpoints: self.endpoints,
        })
    }
}

#[derive(Clone)]
pub(crate) struct Transport {
    pub(crate) http: HttpRuntime,
    process_block: ProcessBlockPolicy,
    rate_limit_fallback: Duration,
    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    endpoints: Loopback,
}

pub(crate) enum RetryHeader {
    RetryAfter,
    UnixMillis(&'static str),
}

impl Transport {
    pub(crate) fn clock(&self) -> &Arc<dyn Clock> {
        &self.http.clock
    }

    pub(crate) fn unix_now_ms(&self) -> Result<i64, ProviderError> {
        #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
        if let Some(now) = self.endpoints.now_ms {
            return Ok(now);
        }
        unix_now_ms()
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub(crate) fn rest_base(&self) -> Url {
        self.endpoints.rest.clone()
    }

    #[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
    pub(crate) fn websocket_base(&self) -> Result<&str, ProviderError> {
        self.endpoints
            .websocket
            .as_deref()
            .ok_or(ProviderError::Configuration(
                "test WebSocket base URL is required for live feeds",
            ))
    }

    pub(crate) fn live_rate_gate(&self) -> LiveRateGate {
        LiveRateGate {
            snapshot: self.http.gate_snapshot(),
            process_block: self.process_block,
        }
    }

    pub(crate) async fn await_gate(
        &self,
        cancellation: &CancellationToken,
        context: &ErrorContext,
    ) -> Result<(), ProviderError> {
        self.http
            .await_gate(cancellation, context, |_| {
                process_block_error(self.process_block)
            })
            .await
    }

    /// Parse only the exchange's own header. A ban without an expiry may
    /// require a process block, so the caller chooses whether to fall back.
    pub(crate) fn retry_deadline(
        &self,
        response: &Response,
        header: RetryHeader,
    ) -> Option<MonoInstant> {
        let delay = match header {
            RetryHeader::RetryAfter => {
                let value = response.headers().get(RETRY_AFTER)?.to_str().ok()?;
                if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
                    return None;
                }
                Duration::from_secs(value.parse().ok()?)
            }
            RetryHeader::UnixMillis(name) => {
                let reset = response
                    .headers()
                    .get(name)?
                    .to_str()
                    .ok()?
                    .parse::<i64>()
                    .ok()?;
                let delta = reset.checked_sub(self.unix_now_ms().ok()?)?;
                if delta <= 0 {
                    return None;
                }
                Duration::from_millis(delta as u64)
            }
        };
        checked_deadline(self.clock().now(), delay).ok()
    }

    pub(crate) fn fallback_deadline(&self) -> Option<MonoInstant> {
        checked_deadline(self.clock().now(), self.rate_limit_fallback).ok()
    }

    pub(crate) fn check_rate_limit(
        &self,
        response: &Response,
        header: RetryHeader,
        context: &ErrorContext,
    ) -> Result<(), ProviderError> {
        if response.status() == StatusCode::TOO_MANY_REQUESTS {
            let deadline = self
                .retry_deadline(response, header)
                .or_else(|| self.fallback_deadline())
                .ok_or(ProviderError::Invariant("rate-limit deadline overflow"))?;
            self.http.apply_rate_limit(
                RateLimitDecision::TimedUntil(deadline),
                context.clone(),
                response.status(),
            )?;
        }
        Ok(())
    }

    /// Some exchanges encode a rate-limit error in a successful HTTP response.
    pub(crate) fn apply_body_rate_limit(
        &self,
        context: &ErrorContext,
    ) -> Result<(), ProviderError> {
        let deadline = self
            .fallback_deadline()
            .ok_or(ProviderError::Invariant("rate-limit deadline overflow"))?;
        self.http.apply_rate_limit(
            RateLimitDecision::TimedUntil(deadline),
            context.clone(),
            StatusCode::OK,
        )
    }
}
