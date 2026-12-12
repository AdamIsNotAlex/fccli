//! Instrument identity, local defaults and provider-independent normalization.

use std::{fmt, str::FromStr};

use crate::error::ModelError;

/// Maximum byte length of a provider-native instrument symbol.
pub const MAX_PROVIDER_SYMBOL_LEN: usize = 256;

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ProviderId(String);

impl ProviderId {
    pub fn new(value: impl Into<String>) -> Result<Self, ModelError> {
        let value = value.into();
        if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_alphanumeric()) {
            return Err(ModelError::InvalidProvider);
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ProviderId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for ProviderId {
    type Err = ModelError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::new(value)
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Market {
    Spot,
    Perpetual,
}

impl Market {
    pub const fn display_label(self) -> &'static str {
        match self {
            Self::Spot => "Spot",
            Self::Perpetual => "Perp",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstrumentSpec {
    provider: ProviderId,
    market: Market,
    base: String,
    quote: Option<String>,
    venue: Option<String>,
}

impl InstrumentSpec {
    pub fn new(
        provider: ProviderId,
        base: impl Into<String>,
        quote: Option<impl Into<String>>,
    ) -> Result<Self, ModelError> {
        Self::new_with_market(provider, Market::Spot, base, quote)
    }

    pub fn new_with_market(
        provider: ProviderId,
        market: Market,
        base: impl Into<String>,
        quote: Option<impl Into<String>>,
    ) -> Result<Self, ModelError> {
        Self::new_with_market_and_venue(provider, market, base, quote, None::<String>)
    }

    pub fn new_with_market_and_venue(
        provider: ProviderId,
        market: Market,
        base: impl Into<String>,
        quote: Option<impl Into<String>>,
        venue: Option<impl Into<String>>,
    ) -> Result<Self, ModelError> {
        let base = validate_component(base.into(), "base")?;
        let quote = quote
            .map(|value| validate_component(value.into(), "quote"))
            .transpose()?;
        let venue = venue
            .map(|value| validate_component(value.into(), "venue"))
            .transpose()?;
        Ok(Self {
            provider,
            market,
            base,
            quote,
            venue,
        })
    }

    pub const fn provider(&self) -> &ProviderId {
        &self.provider
    }

    pub const fn market(&self) -> Market {
        self.market
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    pub fn quote(&self) -> Option<&str> {
        self.quote.as_deref()
    }

    pub fn venue(&self) -> Option<&str> {
        self.venue.as_deref()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Instrument {
    provider: ProviderId,
    market: Market,
    base: String,
    quote: String,
    display_pair: String,
    provider_symbol: String,
}

impl Instrument {
    pub fn new(
        provider: ProviderId,
        market: Market,
        base: impl Into<String>,
        quote: impl Into<String>,
        provider_symbol: impl Into<String>,
    ) -> Result<Self, ModelError> {
        let base = validate_component(base.into(), "base")?;
        let quote = validate_component(quote.into(), "quote")?;
        let provider_symbol = provider_symbol.into();
        if provider_symbol.is_empty()
            || provider_symbol.len() > MAX_PROVIDER_SYMBOL_LEN
            || provider_symbol.chars().any(char::is_control)
        {
            return Err(ModelError::InvalidInstrument);
        }
        let display_pair = format!("{base}/{quote}");
        Ok(Self {
            provider,
            market,
            base,
            quote,
            display_pair,
            provider_symbol,
        })
    }

    pub const fn provider(&self) -> &ProviderId {
        &self.provider
    }

    pub const fn market(&self) -> Market {
        self.market
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    pub fn quote(&self) -> &str {
        &self.quote
    }

    pub fn display_pair(&self) -> &str {
        &self.display_pair
    }

    pub fn provider_symbol(&self) -> &str {
        &self.provider_symbol
    }
}

pub(crate) fn is_spot_index_token(value: &str) -> bool {
    let mut chars = value.chars();
    chars.next() == Some('@')
        && chars.next().is_some_and(|byte| byte.is_ascii_digit())
        && chars.all(|byte| byte.is_ascii_digit())
}

fn validate_component(value: String, component: &'static str) -> Result<String, ModelError> {
    let valid = match component {
        "base" if is_spot_index_token(&value) => true,
        _ => !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_alphanumeric()),
    };
    if !valid {
        return Err(ModelError::InvalidComponent { component });
    }
    Ok(value)
}

/// A stable, actionable failure from local instrument canonicalization.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum CanonicalizationError {
    #[error(
        "provider `{provider}` has no default-quote rule; use one of `binance`, `okx`, `bybit`, `bitget`, `coinbase`, `kraken`, or `hyperliquid` (lowercase)"
    )]
    UnsupportedProvider { provider: ProviderId },

    #[error(
        "instrument must include a base asset; the selected provider's default quote alone is only a quote (try `btc` or an explicit pair such as `btc/usdt`)"
    )]
    QuoteOnly,

    #[error(
        "instrument could not be canonicalized; try an asset such as `btc` or an explicit pair such as `btc/usdt`"
    )]
    InvalidInstrument,
}

/// Canonicalization metadata only. Presence here is not a registered transport.
pub(crate) fn default_quote_for(provider: &ProviderId) -> Option<&'static str> {
    match provider.as_str() {
        "binance" | "okx" | "bybit" | "bitget" => Some("USDT"),
        "coinbase" | "kraken" => Some("USD"),
        "hyperliquid" => Some("USDC"),
        _ => None,
    }
}

/// Resolve a provider-neutral specification to locked identifiers without I/O.
pub fn canonicalize_instrument(
    specification: &InstrumentSpec,
) -> Result<Instrument, CanonicalizationError> {
    let Some(default_quote) = default_quote_for(specification.provider()) else {
        return Err(CanonicalizationError::UnsupportedProvider {
            provider: specification.provider().clone(),
        });
    };

    let base = specification.base();
    let quote = specification.quote();
    validate_symbol_lengths(base, quote, Some(default_quote))
        .map_err(|()| CanonicalizationError::InvalidInstrument)?;

    let normalized_base = base.to_ascii_uppercase();
    let normalized_quote = quote.map(str::to_ascii_uppercase);
    let (base, quote) = match normalized_quote.as_deref() {
        Some(quote) => (normalized_base.as_str(), quote),
        None => {
            if let Some(base) = normalized_base.strip_suffix(default_quote) {
                if base.is_empty() {
                    return Err(CanonicalizationError::QuoteOnly);
                }
                (base, default_quote)
            } else {
                (normalized_base.as_str(), default_quote)
            }
        }
    };

    let provider_symbol = format!("{base}{quote}");
    Instrument::new(
        specification.provider().clone(),
        specification.market(),
        base,
        quote,
        provider_symbol,
    )
    .map_err(|_| CanonicalizationError::InvalidInstrument)
}

pub(crate) fn validate_symbol_lengths(
    base: &str,
    quote: Option<&str>,
    default_quote: Option<&str>,
) -> Result<(), ()> {
    let projected_quote_len = match quote {
        Some(quote) => quote.len(),
        None => match default_quote {
            Some(default_quote)
                if base
                    .get(base.len().saturating_sub(default_quote.len())..)
                    .is_some_and(|suffix| suffix.eq_ignore_ascii_case(default_quote)) =>
            {
                0
            }
            Some(default_quote) => default_quote.len(),
            None => 0,
        },
    };

    if base.len() > MAX_PROVIDER_SYMBOL_LEN
        || quote.is_some_and(|quote| quote.len() > MAX_PROVIDER_SYMBOL_LEN)
        || base
            .len()
            .checked_add(projected_quote_len)
            .is_none_or(|length| length > MAX_PROVIDER_SYMBOL_LEN)
    {
        return Err(());
    }
    Ok(())
}
