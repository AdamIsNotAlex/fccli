pub mod emitter;
pub mod http;
pub mod live;
pub mod websocket;

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub(crate) mod loopback;

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
pub(crate) mod transport;

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
pub(crate) mod candles;

#[cfg(any(
    all(feature = "production-transport", not(feature = "test-transport")),
    all(feature = "test-transport", not(feature = "production-transport"))
))]
pub(crate) mod subscription;
