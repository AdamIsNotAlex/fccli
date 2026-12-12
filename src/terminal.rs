//! Transactional interactive-terminal setup and restoration.

mod driver;
pub use driver::CrosstermTerminalDriver;

use std::{
    fmt, io,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
};

use crate::error::{AppError, SanitizedCause, TerminalError};

/// State of one independently reversible terminal mutation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StepState {
    NotAttempted,
    AttemptedOrActive,
    Restored,
}

/// Public snapshot of all transactional setup steps.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TerminalStepStates {
    pub raw: StepState,
    pub alternate: StepState,
    pub mouse: StepState,
    pub cursor: StepState,
}

impl Default for TerminalStepStates {
    fn default() -> Self {
        Self {
            raw: StepState::NotAttempted,
            alternate: StepState::NotAttempted,
            mouse: StepState::NotAttempted,
            cursor: StepState::NotAttempted,
        }
    }
}

/// Object-safe injectable boundary around terminal mutations.
///
/// Drivers are shared through [`Arc`] by the frozen runtime dependency boundary. Implementations
/// therefore expose shared-reference operations and synchronize any mutable terminal or fake state.
/// Every inverse must be safe to retry when the corresponding forward call may have changed the
/// terminal before returning an error.
pub trait TerminalDriver: Send + Sync {
    fn enable_raw(&self) -> io::Result<()>;
    fn enter_alternate(&self) -> io::Result<()>;
    fn enable_mouse(&self) -> io::Result<()>;
    fn hide_cursor(&self) -> io::Result<()>;
    fn show_cursor(&self) -> io::Result<()>;
    fn disable_mouse(&self) -> io::Result<()>;
    fn leave_alternate(&self) -> io::Result<()>;
    fn disable_raw(&self) -> io::Result<()>;
    /// Samples the current render target size. Test drivers may return scripted changes.
    fn size(&self) -> io::Result<(u16, u16)> {
        crossterm::terminal::size()
    }
}

/// Applies terminal setup only when both injected endpoint capabilities are TTYs.
///
/// The setup closure is deliberately lazy so rejected capability combinations cannot construct a
/// driver, mutate terminal state, or emit control sequences. Production calls this seam with the
/// actual [`std::io::IsTerminal`] results for stdin and stdout.
pub fn enter_with_tty_preflight<F>(
    stdin_is_terminal: bool,
    stdout_is_terminal: bool,
    setup: F,
) -> Result<TerminalSession, TerminalLifecycleError>
where
    F: FnOnce() -> Arc<dyn TerminalDriver>,
{
    if !stdin_is_terminal || !stdout_is_terminal {
        return Err(TerminalLifecycleError::Primary(
            TerminalError::TtyRequired.into(),
        ));
    }
    TerminalSession::enter(setup())
}

/// One failed best-effort inverse operation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CleanupFailure {
    pub operation: &'static str,
    pub cause: SanitizedCause,
}

/// Ordered failures from a complete reverse restoration pass.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct CleanupFailures(Vec<CleanupFailure>);

impl CleanupFailures {
    #[must_use]
    pub fn failures(&self) -> &[CleanupFailure] {
        &self.0
    }
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Display for CleanupFailures {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "terminal cleanup failed in {} step(s)", self.0.len())?;
        for failure in &self.0 {
            write!(f, "; {}: {}", failure.operation, failure.cause)?;
        }
        Ok(())
    }
}

impl std::error::Error for CleanupFailures {}

/// Returned-error precedence with cleanup retained as secondary evidence.
#[derive(Debug, thiserror::Error, PartialEq)]
pub enum TerminalLifecycleError {
    #[error("{primary}; secondary cleanup failure: {cleanup}")]
    PrimaryWithCleanup {
        primary: AppError,
        cleanup: CleanupFailures,
    },
    #[error(transparent)]
    Primary(#[from] AppError),
    #[error(transparent)]
    Cleanup(#[from] CleanupFailures),
}

/// An entered or partially entered terminal transaction.
///
/// The session owns the same shared driver shape used by future runtime dependencies.
pub struct TerminalSession {
    driver: Arc<dyn TerminalDriver>,
    states: TerminalStepStates,
}

impl TerminalSession {
    /// Applies raw → alternate → mouse → cursor, marking uncertainty before every call.
    pub fn enter(driver: Arc<dyn TerminalDriver>) -> Result<Self, TerminalLifecycleError> {
        let mut session = Self {
            driver,
            states: TerminalStepStates::default(),
        };
        if let Err(primary) = session.setup() {
            let cleanup = session.restore().err();
            return Err(match cleanup {
                Some(cleanup) => TerminalLifecycleError::PrimaryWithCleanup { primary, cleanup },
                None => TerminalLifecycleError::Primary(primary),
            });
        }
        Ok(session)
    }

    fn setup(&mut self) -> Result<(), AppError> {
        self.states.raw = StepState::AttemptedOrActive;
        self.driver
            .enable_raw()
            .map_err(|_| setup_error("enable raw mode"))?;
        self.states.alternate = StepState::AttemptedOrActive;
        self.driver
            .enter_alternate()
            .map_err(|_| setup_error("enter alternate screen"))?;
        self.states.mouse = StepState::AttemptedOrActive;
        self.driver
            .enable_mouse()
            .map_err(|_| setup_error("enable mouse capture"))?;
        self.states.cursor = StepState::AttemptedOrActive;
        self.driver
            .hide_cursor()
            .map_err(|_| setup_error("hide cursor"))?;
        Ok(())
    }

    #[must_use]
    pub const fn states(&self) -> TerminalStepStates {
        self.states
    }

    pub fn driver(&self) -> &Arc<dyn TerminalDriver> {
        &self.driver
    }

    /// Attempts cursor → mouse → alternate → raw without short-circuiting.
    pub fn restore(&mut self) -> Result<(), CleanupFailures> {
        let mut failures = CleanupFailures::default();
        restore_step(
            &mut self.states.cursor,
            "show cursor",
            &mut failures,
            || self.driver.show_cursor(),
        );
        restore_step(
            &mut self.states.mouse,
            "disable mouse capture",
            &mut failures,
            || self.driver.disable_mouse(),
        );
        restore_step(
            &mut self.states.alternate,
            "leave alternate screen",
            &mut failures,
            || self.driver.leave_alternate(),
        );
        restore_step(
            &mut self.states.raw,
            "disable raw mode",
            &mut failures,
            || self.driver.disable_raw(),
        );
        if failures.is_empty() {
            Ok(())
        } else {
            Err(failures)
        }
    }

    /// Restores the terminal and applies the locked primary/secondary error precedence.
    pub fn finish(mut self, primary: Option<AppError>) -> Result<(), TerminalLifecycleError> {
        let cleanup = self.restore().err();
        match (primary, cleanup) {
            (None, None) => Ok(()),
            (Some(primary), None) => Err(TerminalLifecycleError::Primary(primary)),
            (None, Some(cleanup)) => Err(TerminalLifecycleError::Cleanup(cleanup)),
            (Some(primary), Some(cleanup)) => {
                Err(TerminalLifecycleError::PrimaryWithCleanup { primary, cleanup })
            }
        }
    }
}

impl Drop for TerminalSession {
    fn drop(&mut self) {
        // `restore` isolates every driver inverse so later undos still run. Keep an outer unwind
        // boundary as the final Drop guarantee: cleanup must never replace an in-flight panic or
        // start a double-panic abort if bookkeeping itself unexpectedly panics.
        let _ = catch_unwind(AssertUnwindSafe(|| {
            let _ = self.restore();
        }));
    }
}

/// Shutdown-order seam: input closes and cancellation fires, then every terminal step must be
/// restored before a possibly non-cooperating producer join is entered. If cleanup fails, the
/// join closure is not called; dropping the session can retry any unresolved inverse operation.
pub fn restore_before_join<C, X, J, T>(
    session: &mut TerminalSession,
    close_input: C,
    cancel_producer: X,
    join_producer: J,
) -> Result<T, CleanupFailures>
where
    C: FnOnce(),
    X: FnOnce(),
    J: FnOnce() -> T,
{
    close_input();
    cancel_producer();
    session.restore()?;
    if session.states
        != (TerminalStepStates {
            raw: StepState::Restored,
            alternate: StepState::Restored,
            mouse: StepState::Restored,
            cursor: StepState::Restored,
        })
    {
        return Err(CleanupFailures(vec![CleanupFailure {
            operation: "verify terminal restoration",
            cause: SanitizedCause::Other,
        }]));
    }
    Ok(join_producer())
}

fn setup_error(operation: &'static str) -> AppError {
    TerminalError::Setup {
        operation,
        cause: SanitizedCause::Io,
    }
    .into()
}

fn restore_step<F>(
    state: &mut StepState,
    operation: &'static str,
    failures: &mut CleanupFailures,
    action: F,
) where
    F: FnOnce() -> io::Result<()>,
{
    if *state != StepState::AttemptedOrActive {
        return;
    }
    match catch_unwind(AssertUnwindSafe(action)) {
        Ok(Ok(())) => *state = StepState::Restored,
        Ok(Err(_)) => failures.0.push(CleanupFailure {
            operation,
            cause: SanitizedCause::Io,
        }),
        Err(_) => failures.0.push(CleanupFailure {
            operation,
            cause: SanitizedCause::Other,
        }),
    }
}

#[cfg(test)]
mod tests;
