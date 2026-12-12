//! Market data shared by the provider, application and chart layers.
//!
//! The submodules keep invariants close to the data they protect. Public
//! names are exported here so callers do not depend on the file layout.

mod history;
pub(crate) mod instrument;
mod series;
mod timeframe;

pub use history::{HistoryRequest, HistoryRequestKind, MAX_HISTORY_LIMIT};
pub use instrument::{Instrument, InstrumentSpec, MAX_PROVIDER_SYMBOL_LEN, Market, ProviderId};
pub(crate) use instrument::{
    canonicalize_instrument, default_quote_for, is_spot_index_token, validate_symbol_lengths,
};
pub use series::{
    CandleSeries, CandleSeriesInitializationError, IndexMapping, MutationKind, MutationSummary,
    ResolvedMutation,
};
pub use timeframe::{
    MAX_TIMESTAMP_MS, MIN_TIMESTAMP_MS, MonoInstant, Timeframe, UnixMillis, checked_timestamp_add,
    checked_timestamp_sub, validate_timestamp,
};
pub(crate) use timeframe::{WeekStart, calendar_month_index};

use crate::error::{ModelError, ProviderError};

pub const CHART_PRICE_MAX: f64 = f64::MAX / 4.0;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum FinalityAuthority {
    RestProvisionalOpen,
    RestProvisionalClosed,
    WsAuthoritativeOpen,
    WsAuthoritativeClosed,
}

/// Only the series can recompute provisional REST closure from adjacent
/// candles. Pending buffers must preserve a closed REST observation.
pub(crate) enum RestFinality {
    Recompute,
    PreserveClosed,
}

impl FinalityAuthority {
    pub(crate) fn accepts(self, next: Self, rest: RestFinality) -> bool {
        use FinalityAuthority::*;
        match (self, next) {
            (_, WsAuthoritativeClosed) => true,
            (WsAuthoritativeClosed, _) => false,
            (_, WsAuthoritativeOpen) => true,
            (WsAuthoritativeOpen, _) => false,
            (RestProvisionalClosed, RestProvisionalOpen) => matches!(rest, RestFinality::Recompute),
            (RestProvisionalOpen | RestProvisionalClosed, _) => true,
        }
    }

    pub const fn is_closed(self) -> bool {
        matches!(
            self,
            Self::RestProvisionalClosed | Self::WsAuthoritativeClosed
        )
    }

    pub const fn is_authoritative(self) -> bool {
        matches!(
            self,
            Self::WsAuthoritativeOpen | Self::WsAuthoritativeClosed
        )
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Candle {
    open_time: UnixMillis,
    close_time: UnixMillis,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    base_volume: f64,
    authority: FinalityAuthority,
}

impl Candle {
    #[allow(clippy::too_many_arguments)]
    pub fn from_rest(
        open_time: i64,
        close_time: i64,
        open: f64,
        high: f64,
        low: f64,
        close: f64,
        base_volume: f64,
    ) -> Result<Self, ModelError> {
        Self::validated(
            open_time,
            close_time,
            open,
            high,
            low,
            close,
            base_volume,
            FinalityAuthority::RestProvisionalOpen,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn from_ws(
        open_time: i64,
        close_time: i64,
        open: f64,
        high: f64,
        low: f64,
        close: f64,
        base_volume: f64,
        is_closed: bool,
    ) -> Result<Self, ModelError> {
        let authority = if is_closed {
            FinalityAuthority::WsAuthoritativeClosed
        } else {
            FinalityAuthority::WsAuthoritativeOpen
        };
        Self::validated(
            open_time,
            close_time,
            open,
            high,
            low,
            close,
            base_volume,
            authority,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn validated(
        open_time: i64,
        close_time: i64,
        open: f64,
        high: f64,
        low: f64,
        close: f64,
        base_volume: f64,
        authority: FinalityAuthority,
    ) -> Result<Self, ModelError> {
        let open_time = UnixMillis::new(open_time)?;
        let close_time = UnixMillis::new(close_time)?;
        if open_time > close_time {
            return Err(ModelError::InvalidTimestampOrder);
        }
        for (field, value) in [
            ("open", open),
            ("high", high),
            ("low", low),
            ("close", close),
        ] {
            if !value.is_finite() {
                return Err(ModelError::NonFinite { field });
            }
            if value.abs() > CHART_PRICE_MAX {
                return Err(ModelError::PriceOutOfRange { field });
            }
        }
        if !base_volume.is_finite() {
            return Err(ModelError::NonFinite {
                field: "base_volume",
            });
        }
        if base_volume < 0.0 {
            return Err(ModelError::NegativeVolume);
        }
        if low > high {
            return Err(ModelError::InvalidOhlc);
        }
        if open < low || open > high || close < low || close > high {
            return Err(ModelError::InvalidBodyBounds);
        }
        Ok(Self {
            open_time,
            close_time,
            open,
            high,
            low,
            close,
            base_volume,
            authority,
        })
    }

    /// Feeds without an explicit confirmation flag close the retained
    /// candle when the next open arrives. Its validated prices do not change.
    pub(crate) fn into_ws_closed(mut self) -> Self {
        self.authority = FinalityAuthority::WsAuthoritativeClosed;
        self
    }

    pub const fn open_time(&self) -> i64 {
        self.open_time.get()
    }
    pub const fn close_time(&self) -> i64 {
        self.close_time.get()
    }
    pub const fn open(&self) -> f64 {
        self.open
    }
    pub const fn high(&self) -> f64 {
        self.high
    }
    pub const fn low(&self) -> f64 {
        self.low
    }
    pub const fn close(&self) -> f64 {
        self.close
    }
    pub const fn base_volume(&self) -> f64 {
        self.base_volume
    }
    pub const fn authority(&self) -> FinalityAuthority {
        self.authority
    }

    pub const fn is_closed(&self) -> bool {
        self.authority.is_closed()
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct GapGeneration(pub u64);

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ReplayRevision(pub u64);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConnectionStatus {
    Connecting,
    GapSync,
    Connected,
    Backoff,
    Stopped,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProcessBlocker {
    InvalidBanExpiry,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RateGateState {
    Open,
    TimedUntil(MonoInstant),
    ProcessBlocked(ProcessBlocker),
}

impl RateGateState {
    /// Combining observations is monotone. Expiry only affects how a
    /// deadline is interpreted by a consumer with access to a clock.
    pub(crate) fn merge(self, observed: Self) -> Self {
        match (self, observed) {
            (Self::ProcessBlocked(_), _) | (_, Self::Open) => self,
            (_, Self::ProcessBlocked(_)) | (Self::Open, _) => observed,
            (Self::TimedUntil(current), Self::TimedUntil(next)) => {
                Self::TimedUntil(current.max(next))
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum MarketEvent {
    Status {
        generation: Option<GapGeneration>,
        status: ConnectionStatus,
    },
    ReconcileBatch {
        generation: GapGeneration,
        revision: ReplayRevision,
        target_open_time: i64,
        candles: Vec<Candle>,
    },
    Candle {
        generation: GapGeneration,
        candle: Candle,
    },
    RecoverableError {
        generation: Option<GapGeneration>,
        error: ProviderError,
        rate_gate_deadline: Option<MonoInstant>,
    },
    TerminalError(ProviderError),
}

impl MarketEvent {
    pub(crate) fn generation(&self) -> Option<GapGeneration> {
        match self {
            MarketEvent::Status { generation, .. }
            | MarketEvent::RecoverableError { generation, .. } => *generation,
            MarketEvent::ReconcileBatch { generation, .. }
            | MarketEvent::Candle { generation, .. } => Some(*generation),
            MarketEvent::TerminalError(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{FinalityAuthority::*, RestFinality};

    #[test]
    fn only_the_series_may_recompute_closed_rest_candles() {
        let observations = [
            RestProvisionalOpen,
            RestProvisionalClosed,
            WsAuthoritativeOpen,
            WsAuthoritativeClosed,
        ];
        for (i, current) in observations.into_iter().enumerate() {
            for (j, next) in observations.into_iter().enumerate() {
                let can_reopen = current == RestProvisionalClosed && next == RestProvisionalOpen;
                assert_eq!(
                    current.accepts(next, RestFinality::Recompute),
                    j >= i || can_reopen,
                    "series {current:?} -> {next:?}"
                );
                assert_eq!(
                    current.accepts(next, RestFinality::PreserveClosed),
                    j >= i,
                    "pending buffer {current:?} -> {next:?}"
                );
            }
        }
    }
}
