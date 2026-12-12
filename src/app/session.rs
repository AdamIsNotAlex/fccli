//! Own terminal setup and restoration once for the lifetime of the app.
//! No market preparation or switch is allowed to replace the input owner.

use std::{io::Write, sync::Arc};

use tokio::sync::mpsc;

use super::{
    App, MarketTasks, RunDependencies, SwitchTasks,
    cleanup::{Failures, map_terminal_lifecycle},
    input::{InputEvent, InputReaderTask, TerminalInput},
    market::{MarketPlan, PreparedMarket},
    terminal_size,
};
use crate::{
    chart::{FooterPresentation, RenderPolicy},
    cli::Cli,
    clock::Clock,
    error::{AppError, SanitizedCause, TerminalError},
    provider::{CancellationToken, MarketDataProvider},
    terminal::{TerminalDriver, TerminalSession, enter_with_tty_preflight},
};

pub(super) async fn run_interactive(
    cli: Cli,
    provider: Arc<dyn MarketDataProvider>,
    mut dependencies: RunDependencies,
) -> Result<(), AppError> {
    let cancellation = CancellationToken::new();
    let _cancel_on_drop = cancellation.clone().drop_guard();
    let plan = MarketPlan::resolve(provider, cli.instrument(), cli.timeframe())?;
    let opened = plan.open(&cancellation).await?;
    let history = opened.history(Arc::clone(&dependencies.clock), &cancellation);

    let session = match enter_with_tty_preflight(
        dependencies.stdin_is_tty,
        dependencies.stdout_is_tty,
        || Arc::clone(&dependencies.terminal),
    ) {
        Ok(session) => session,
        Err(error) => {
            opened.discard().await;
            return Err(map_terminal_lifecycle(error));
        }
    };

    let initial = terminal_size(dependencies.terminal.as_ref()).and_then(|size| {
        let layout = super::view::interactive_layout(size);
        Ok((layout, opened.observe_gate()?))
    });
    let mut errors = Failures::default();
    let (layout, gate) = match initial {
        Ok(ready) => ready,
        Err(error) => {
            errors.push(error);
            cancellation.cancel();
            return shutdown(
                session,
                MarketTasks {
                    live: opened.live,
                    history,
                },
                SwitchTasks::default(),
                dependencies.clock.as_ref(),
                errors,
            )
            .await;
        }
    };
    let market = PreparedMarket {
        opened,
        history,
        gate,
    }
    .activate(&layout);
    let mut app = App {
        market,
        layout,
        dirty: true,
        footer: FooterPresentation::Help,
        editor: None,
        providers: dependencies.providers,
        clock: Arc::clone(&dependencies.clock),
        switches: SwitchTasks::default(),
        root_cancellation: cancellation,
        quit_requested: false,
        #[cfg(feature = "test-transport")]
        renderer_candle_revision: 0,
        #[cfg(feature = "test-transport")]
        epoch_observer: dependencies.epoch_observer,
    };
    // Nest the input guard inside the session so cancellation of this future
    // also joins the input thread before TerminalSession::drop runs.
    app.run_with_input(
        dependencies.input,
        dependencies.terminal.as_ref(),
        dependencies.render_policy,
        &mut dependencies.stdout,
        &mut errors,
    )
    .await;
    shutdown(
        session,
        app.market.tasks,
        app.switches,
        dependencies.clock.as_ref(),
        errors,
    )
    .await
}

async fn shutdown(
    session: TerminalSession,
    tasks: MarketTasks,
    mut switches: SwitchTasks,
    clock: &dyn Clock,
    mut errors: Failures,
) -> Result<(), AppError> {
    tasks.request_shutdown();
    switches.cancel_pending();
    errors.restore(session);
    tasks.join(clock, &mut errors).await;
    switches.join().await;
    errors.finish()
}

impl App {
    async fn run_with_input(
        &mut self,
        input: Box<dyn TerminalInput>,
        terminal: &dyn TerminalDriver,
        policy: RenderPolicy,
        output: &mut dyn Write,
        errors: &mut Failures,
    ) {
        let (input_tx, mut input_rx) = mpsc::unbounded_channel();
        let mut input_task = InputReaderTask::spawn(input, input_tx);
        if let Err(error) = self.run_loop(&mut input_rx, terminal, policy, output).await {
            errors.push(error);
        }
        input_rx.close();
        self.root_cancellation.cancel();
        self.market.tasks.request_shutdown();
        if !input_task.cancel_and_join() {
            errors.push(TerminalError::Input(SanitizedCause::Other).into());
        }
    }

    async fn run_loop(
        &mut self,
        input: &mut mpsc::UnboundedReceiver<InputEvent>,
        terminal: &dyn TerminalDriver,
        policy: RenderPolicy,
        output: &mut dyn Write,
    ) -> Result<(), AppError> {
        let mut input_open = true;
        loop {
            self.check_size(terminal)?;
            if self.dirty {
                self.render(policy, output)?;
                self.dirty = false;
            }

            let epoch = self.next_epoch(input, &mut input_open, terminal).await;
            if epoch.is_cancelled() {
                return Ok(());
            }
            self.reduce(epoch)?;
            if self.quit_requested || (self.market.producer_finished && !self.market.live_open) {
                return Ok(());
            }

            self.update_history_boundary()?;
        }
    }
}
