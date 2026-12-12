//! Process stream handles and Crossterm operations for the production driver.

use std::{
    io::{self, IsTerminal, Stdin, Stdout},
    sync::{Arc, Mutex, MutexGuard},
};

use crossterm::{
    cursor::{Hide, Show},
    event::{DisableMouseCapture, EnableMouseCapture},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};

use super::{TerminalDriver, TerminalLifecycleError, TerminalSession, enter_with_tty_preflight};

/// Crossterm-backed production driver bound to the process standard streams.
///
/// Construction only acquires process stream handles. Crossterm raw mode operates
/// on TTY stdin. Alternate-screen, mouse and cursor commands go to stdout.
/// Endpoint validation belongs to [`Self::enter_checked`].
pub struct CrosstermTerminalDriver {
    _input: Stdin,
    output: Mutex<Stdout>,
}

impl TerminalDriver for CrosstermTerminalDriver {
    fn enable_raw(&self) -> io::Result<()> {
        let _output = self.lock_output();
        enable_raw_mode()
    }
    fn enter_alternate(&self) -> io::Result<()> {
        self.send(EnterAlternateScreen)
    }
    fn enable_mouse(&self) -> io::Result<()> {
        self.send(EnableMouseCapture)
    }
    fn hide_cursor(&self) -> io::Result<()> {
        self.send(Hide)
    }
    fn show_cursor(&self) -> io::Result<()> {
        self.send(Show)
    }
    fn disable_mouse(&self) -> io::Result<()> {
        self.send(DisableMouseCapture)
    }
    fn leave_alternate(&self) -> io::Result<()> {
        self.send(LeaveAlternateScreen)
    }
    fn disable_raw(&self) -> io::Result<()> {
        let _output = self.lock_output();
        disable_raw_mode()
    }
}

impl CrosstermTerminalDriver {
    // Cleanup must remain possible after a panic in an earlier driver call.
    fn lock_output(&self) -> MutexGuard<'_, Stdout> {
        self.output
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn send(&self, command: impl crossterm::Command) -> io::Result<()> {
        let mut output = self.lock_output();
        execute!(*output, command)
    }

    /// Constructs the production terminal dependency without checking TTY capabilities or
    /// mutating either endpoint.
    pub fn production_driver() -> Arc<dyn TerminalDriver> {
        Arc::new(Self {
            _input: io::stdin(),
            output: Mutex::new(io::stdout()),
        })
    }

    /// Validates both actual process endpoints, then enters the supplied production handle.
    pub fn enter_checked(
        driver: Arc<dyn TerminalDriver>,
    ) -> Result<TerminalSession, TerminalLifecycleError> {
        let stdin_is_terminal = io::stdin().is_terminal();
        let stdout_is_terminal = io::stdout().is_terminal();
        enter_with_tty_preflight(stdin_is_terminal, stdout_is_terminal, || driver)
    }
}
