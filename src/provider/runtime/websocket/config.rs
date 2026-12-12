//! Bounds for network frames and the WebSocket read/write buffers.

use std::time::Duration;

use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;

use crate::error::ProviderError;

const WS_BYTE_LIMIT_MAX: usize = 16 * 1024 * 1024;
pub const WS_READ_BUFFER_SIZE: usize = 128 * 1024;
pub const WS_MESSAGE_SIZE: usize = 1024 * 1024;
pub const WS_FRAME_SIZE: usize = 256 * 1024;
pub const WS_WRITE_BUFFER_SIZE: usize = 64 * 1024;
pub const WS_MAX_WRITE_BUFFER_SIZE: usize = 1024 * 1024;
pub const WS_STALLED_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
pub const WS_MESSAGE_INACTIVITY_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WsConfig {
    pub read_buffer_size: usize,
    pub max_message_size: usize,
    pub max_frame_size: usize,
    pub write_buffer_size: usize,
    pub max_write_buffer_size: usize,
    pub stalled_write_timeout: Duration,
    pub message_inactivity_timeout: Duration,
}

impl WsConfig {
    #[must_use]
    pub const fn production() -> Self {
        Self {
            read_buffer_size: WS_READ_BUFFER_SIZE,
            max_message_size: WS_MESSAGE_SIZE,
            max_frame_size: WS_FRAME_SIZE,
            write_buffer_size: WS_WRITE_BUFFER_SIZE,
            max_write_buffer_size: WS_MAX_WRITE_BUFFER_SIZE,
            stalled_write_timeout: WS_STALLED_WRITE_TIMEOUT,
            message_inactivity_timeout: WS_MESSAGE_INACTIVITY_TIMEOUT,
        }
    }

    pub fn validate(self) -> Result<Self, ProviderError> {
        let byte_sizes = [
            self.read_buffer_size,
            self.max_message_size,
            self.max_frame_size,
            self.write_buffer_size,
            self.max_write_buffer_size,
        ];
        if byte_sizes
            .into_iter()
            .any(|size| !(1..=WS_BYTE_LIMIT_MAX).contains(&size))
        {
            return Err(ProviderError::Configuration(
                "WebSocket byte limits must be within 1..=16 MiB",
            ));
        }
        if self.max_frame_size > self.max_message_size {
            return Err(ProviderError::Configuration(
                "WebSocket frame limit must not exceed message limit",
            ));
        }
        if self.write_buffer_size >= self.max_write_buffer_size {
            return Err(ProviderError::Configuration(
                "WebSocket write buffer must be smaller than max write buffer",
            ));
        }
        let required_control_headroom = self
            .write_buffer_size
            .checked_add(self.max_frame_size.min(125) + 6)
            .ok_or(ProviderError::Configuration(
                "WebSocket control-frame headroom overflowed",
            ))?;
        if self.max_write_buffer_size < required_control_headroom {
            return Err(ProviderError::Configuration(
                "WebSocket max write buffer lacks automatic control-frame headroom",
            ));
        }
        if !(Duration::from_millis(1)..=Duration::from_secs(60))
            .contains(&self.stalled_write_timeout)
        {
            return Err(ProviderError::Configuration(
                "WebSocket stalled-write timeout must be within 1 ms..=60 s",
            ));
        }
        if !(Duration::from_millis(1)..=Duration::from_secs(120))
            .contains(&self.message_inactivity_timeout)
        {
            return Err(ProviderError::Configuration(
                "WebSocket message-inactivity timeout must be within 1 ms..=120 s",
            ));
        }
        Ok(self)
    }

    pub(crate) fn tungstenite(self) -> Result<WebSocketConfig, ProviderError> {
        let validated = self.validate()?;
        Ok(WebSocketConfig::default()
            .read_buffer_size(validated.read_buffer_size)
            .write_buffer_size(validated.write_buffer_size)
            .max_write_buffer_size(validated.max_write_buffer_size)
            .max_message_size(Some(validated.max_message_size))
            .max_frame_size(Some(validated.max_frame_size)))
    }
}

impl Default for WsConfig {
    fn default() -> Self {
        Self::production()
    }
}
