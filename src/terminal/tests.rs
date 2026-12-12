use std::{
    io,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex},
};

use super::{CleanupFailures, StepState, TerminalDriver, TerminalSession};
use crate::error::SanitizedCause;

#[derive(Default)]
struct PanicTrace {
    calls: Vec<&'static str>,
    panic_once: Vec<&'static str>,
}

struct PanickingDriver(Arc<Mutex<PanicTrace>>);

impl PanickingDriver {
    fn call(&self, operation: &'static str) -> io::Result<()> {
        let should_panic = {
            let mut trace = self
                .0
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            trace.calls.push(operation);
            trace
                .panic_once
                .iter()
                .position(|candidate| *candidate == operation)
                .map(|index| trace.panic_once.remove(index))
                .is_some()
        };
        if should_panic {
            panic!("injected terminal inverse panic")
        }
        Ok(())
    }
}

impl TerminalDriver for PanickingDriver {
    fn enable_raw(&self) -> io::Result<()> {
        self.call("raw+")
    }
    fn enter_alternate(&self) -> io::Result<()> {
        self.call("alternate+")
    }
    fn enable_mouse(&self) -> io::Result<()> {
        self.call("mouse+")
    }
    fn hide_cursor(&self) -> io::Result<()> {
        self.call("cursor-")
    }
    fn show_cursor(&self) -> io::Result<()> {
        self.call("cursor+")
    }
    fn disable_mouse(&self) -> io::Result<()> {
        self.call("mouse-")
    }
    fn leave_alternate(&self) -> io::Result<()> {
        self.call("alternate-")
    }
    fn disable_raw(&self) -> io::Result<()> {
        self.call("raw-")
    }
}

fn driver(panic_once: Vec<&'static str>) -> (Arc<dyn TerminalDriver>, Arc<Mutex<PanicTrace>>) {
    let trace = Arc::new(Mutex::new(PanicTrace {
        panic_once,
        ..PanicTrace::default()
    }));
    (Arc::new(PanickingDriver(Arc::clone(&trace))), trace)
}

fn operations(failures: &CleanupFailures) -> Vec<(&'static str, SanitizedCause)> {
    failures
        .failures()
        .iter()
        .map(|failure| (failure.operation, failure.cause))
        .collect()
}

#[test]
fn explicit_restore_aggregates_every_inverse_panic_and_retries_unresolved_steps() {
    let (driver, trace) = driver(vec!["cursor+", "mouse-", "alternate-", "raw-"]);
    let mut session = TerminalSession::enter(driver).unwrap();
    let failures = session.restore().unwrap_err();
    assert_eq!(
        operations(&failures),
        [
            ("show cursor", SanitizedCause::Other),
            ("disable mouse capture", SanitizedCause::Other),
            ("leave alternate screen", SanitizedCause::Other),
            ("disable raw mode", SanitizedCause::Other),
        ]
    );
    assert_eq!(session.states().cursor, StepState::AttemptedOrActive);
    assert_eq!(session.states().mouse, StepState::AttemptedOrActive);
    assert_eq!(session.states().alternate, StepState::AttemptedOrActive);
    assert_eq!(session.states().raw, StepState::AttemptedOrActive);
    session.restore().unwrap();
    assert_eq!(
        &trace
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .calls[4..],
        [
            "cursor+",
            "mouse-",
            "alternate-",
            "raw-",
            "cursor+",
            "mouse-",
            "alternate-",
            "raw-"
        ]
    );
}

#[test]
fn drop_continues_after_each_inverse_panic_without_propagating() {
    for panicking_inverse in ["cursor+", "mouse-", "alternate-", "raw-"] {
        let (driver, trace) = driver(vec![panicking_inverse]);
        let result = catch_unwind(AssertUnwindSafe(|| {
            drop(TerminalSession::enter(driver).unwrap())
        }));
        assert!(result.is_ok(), "Drop propagated {panicking_inverse}");
        assert_eq!(
            &trace
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .calls[4..],
            ["cursor+", "mouse-", "alternate-", "raw-"]
        );
    }
}

#[test]
fn drop_never_double_panics_during_an_existing_unwind() {
    let (driver, trace) = driver(vec!["cursor+", "mouse-", "alternate-", "raw-"]);
    let result = catch_unwind(AssertUnwindSafe(|| {
        let _session = TerminalSession::enter(driver).unwrap();
        panic!("outer application panic");
    }));
    assert!(result.is_err());
    assert_eq!(
        &trace
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .calls[4..],
        ["cursor+", "mouse-", "alternate-", "raw-"]
    );
}
