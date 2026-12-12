//! Preserve the first failure and attach cleanup errors in observation order.
//! Live and historical work have independent deadlines on the injected clock.

use std::{sync::Arc, time::Duration};

use super::{HISTORY_JOIN_TIMEOUT, MarketTasks, PRODUCER_JOIN_TIMEOUT};
use crate::{
    clock::{Clock, checked_deadline},
    error::{AppError, SanitizedCause, TerminalError},
    history::HistoryJoinError,
    model::MonoInstant,
    provider::LiveFeedJoinError,
    terminal::{TerminalLifecycleError, TerminalSession},
};

#[derive(Default)]
pub(super) struct Failures(Option<AppError>);

impl Failures {
    pub(super) fn push(&mut self, error: AppError) {
        self.0 = Some(attach_secondary(self.0.take(), error));
    }

    pub(super) fn finish(self) -> Result<(), AppError> {
        self.0.map_or(Ok(()), Err)
    }

    pub(super) fn restore(&mut self, mut session: TerminalSession) {
        if let Err(failures) = session.restore() {
            self.push(
                TerminalError::Restore {
                    operation: "interactive terminal cleanup",
                    cause: if failures.is_empty() {
                        SanitizedCause::Other
                    } else {
                        SanitizedCause::Io
                    },
                }
                .into(),
            );
        }
        // Drop retries any failed inverse before the first asynchronous join.
    }

    fn deadline(
        &mut self,
        now: MonoInstant,
        timeout: Duration,
        overflow: &'static str,
    ) -> MonoInstant {
        checked_deadline(now, timeout).unwrap_or_else(|_| {
            self.push(AppError::Invariant(overflow));
            now
        })
    }
}

impl MarketTasks {
    pub(super) fn request_shutdown(&self) {
        self.live.request_shutdown();
        self.history.request_shutdown();
    }

    pub(super) async fn join(mut self, clock: &dyn Clock, errors: &mut Failures) {
        let deadline = errors.deadline(
            clock.now(),
            PRODUCER_JOIN_TIMEOUT,
            "live producer join deadline overflow",
        );
        if let Err(error) = self.live.join(deadline).await {
            errors.push(map_live_join(error));
        }
        if self.history.in_flight() {
            let now = clock.now();
            // The coordinator can retain a page without owning a running task.
            let deadline = if self.history.has_owned_task() {
                errors.deadline(now, HISTORY_JOIN_TIMEOUT, "history join deadline overflow")
            } else {
                now
            };
            if let Err(error) = self.history.join(deadline).await {
                errors.push(map_history_join(error));
            }
        }
    }

    pub(super) async fn retire(self, clock: Arc<dyn Clock>) -> Result<(), AppError> {
        let mut errors = Failures::default();
        self.join(clock.as_ref(), &mut errors).await;
        errors.finish()
    }
}

pub(super) fn map_terminal_lifecycle(error: TerminalLifecycleError) -> AppError {
    match error {
        TerminalLifecycleError::Primary(primary) => primary,
        TerminalLifecycleError::PrimaryWithCleanup { primary, .. } => attach_secondary(
            Some(primary),
            TerminalError::Restore {
                operation: "interactive terminal setup rollback",
                cause: SanitizedCause::Io,
            }
            .into(),
        ),
        TerminalLifecycleError::Cleanup(_) => TerminalError::Restore {
            operation: "interactive terminal setup rollback",
            cause: SanitizedCause::Io,
        }
        .into(),
    }
}

fn map_live_join(error: LiveFeedJoinError) -> AppError {
    match error {
        LiveFeedJoinError::Producer(error) => error.into(),
        LiveFeedJoinError::DeadlineElapsed => {
            AppError::Invariant("live producer join deadline elapsed")
        }
        LiveFeedJoinError::Aborted => AppError::Invariant("live producer was aborted"),
        LiveFeedJoinError::JoinFailure => AppError::Invariant("live producer join failed"),
    }
}

fn map_history_join(error: HistoryJoinError) -> AppError {
    match error {
        HistoryJoinError::DeadlineElapsed => AppError::Invariant("history join deadline elapsed"),
        HistoryJoinError::Aborted => AppError::Invariant("history task was aborted"),
        HistoryJoinError::JoinFailure => AppError::Invariant("history task join failed"),
    }
}

fn attach_secondary(primary: Option<AppError>, secondary: AppError) -> AppError {
    match primary {
        Some(primary) => AppError::PrimaryWithSecondary {
            primary: Box::new(primary),
            secondary: Box::new(secondary),
        },
        None => secondary,
    }
}

pub(super) fn combine_errors(errors: impl IntoIterator<Item = AppError>) -> Option<AppError> {
    errors
        .into_iter()
        .fold(None, |primary, next| Some(attach_secondary(primary, next)))
}
