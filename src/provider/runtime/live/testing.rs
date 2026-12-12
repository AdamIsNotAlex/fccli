//! Test-only observations of the same error policy used by the supervisor.

use super::{LiveSocketEvent, is_terminal_live_error, socket_input};
use crate::{
    error::ProviderError,
    model::{Instrument, Timeframe},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LiveErrorDisposition {
    Recoverable,
    Terminal,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LiveInBandEventDisposition {
    RecoverableInBand,
    TerminalInBand,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LiveCompletionDisposition {
    Running,
    FinishedErr,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LiveErrorClassification {
    pub disposition: LiveErrorDisposition,
    pub event: LiveInBandEventDisposition,
    pub completion: LiveCompletionDisposition,
    pub retries: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub enum LiveInputClassification {
    Continue,
    Error {
        error: ProviderError,
        policy: LiveErrorClassification,
    },
}

#[must_use]
pub fn classify_live_error_for_test(error: &ProviderError) -> LiveErrorClassification {
    if is_terminal_live_error(error) {
        LiveErrorClassification {
            disposition: LiveErrorDisposition::Terminal,
            event: LiveInBandEventDisposition::TerminalInBand,
            completion: LiveCompletionDisposition::FinishedErr,
            retries: false,
        }
    } else {
        LiveErrorClassification {
            disposition: LiveErrorDisposition::Recoverable,
            event: LiveInBandEventDisposition::RecoverableInBand,
            completion: LiveCompletionDisposition::Running,
            retries: true,
        }
    }
}

#[must_use]
pub fn classify_live_input_for_test(
    input: Result<LiveSocketEvent, ProviderError>,
    instrument: &Instrument,
    timeframe: Timeframe,
) -> LiveInputClassification {
    let Err(error) = socket_input(input, instrument, timeframe) else {
        return LiveInputClassification::Continue;
    };
    LiveInputClassification::Error {
        policy: classify_live_error_for_test(&error),
        error,
    }
}
