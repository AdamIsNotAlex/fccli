//! Provider capabilities and the common initial/backfill request sizing policy.

use crate::{
    error::ProviderError,
    model::{Market, Timeframe},
};
use std::num::NonZeroU16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProviderCapabilities {
    pub markets: &'static [Market],
    pub timeframes: &'static [Timeframe],
    /// Maximum rows accepted by one provider history request. Implementations must return non-zero.
    pub history_page_limit: u16,
}

// Snapshots, interactive startup and switches all start with the same window.
// Backfill and live reconciliation can use the full advertised page.
pub const INITIAL_HISTORY_LIMIT: u16 = 500;

impl ProviderCapabilities {
    pub(crate) fn page_limit(self) -> Result<NonZeroU16, ProviderError> {
        NonZeroU16::new(self.history_page_limit).ok_or(ProviderError::Configuration(
            "provider history page limit must be non-zero",
        ))
    }

    pub(crate) fn history_limit_for(
        self,
        market: Market,
        timeframe: Timeframe,
    ) -> Result<u16, ProviderError> {
        if !self.markets.contains(&market) {
            return Err(ProviderError::Configuration(
                "provider does not support market",
            ));
        }
        if !self.timeframes.contains(&timeframe) {
            return Err(ProviderError::Configuration(
                "provider does not support timeframe",
            ));
        }
        Ok(self.page_limit()?.get())
    }

    pub(crate) fn initial_history_limit(
        self,
        market: Market,
        timeframe: Timeframe,
    ) -> Result<u16, ProviderError> {
        Ok(self
            .history_limit_for(market, timeframe)?
            .min(INITIAL_HISTORY_LIMIT))
    }
}
