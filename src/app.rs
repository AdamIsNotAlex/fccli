//! Public dispatcher and ownership boundary of an interactive session.
//!
//! The terminal, input and editor span the whole session. Everything tied
//! to an exchange or symbol is replaced together in one active market.

mod cleanup;
mod command;
mod epoch;
mod input;
mod market;
mod session;
mod switch;
mod view;

use std::{ffi::OsString, io::Write, process::ExitCode, sync::Arc, time::Duration};

use ratatui::layout::Size;

use crate::{
    chart::{
        ChartLayoutResult, DisplayStatus, FooterPresentation, InteractionController,
        InteractiveChartState, RenderPolicy, frame::output_error,
    },
    cli::{Cli, Mode},
    clock::Clock,
    error::{AppError, ProviderError, SanitizedCause, TerminalError},
    history::HistoryCoordinator,
    model::{
        Candle, CandleSeries, ConnectionStatus, GapGeneration, Instrument, RateGateState,
        Timeframe, canonicalize_instrument,
    },
    provider::{
        AcceptedWatermarkSender, CancellationToken, LiveFeed, ProviderRegistry, RateGateSnapshot,
        ReconcileAckSender,
    },
    snapshot::{SnapshotOutputTarget, run_snapshot},
    terminal::TerminalDriver,
};

use command::CommandEditor;
use session::run_interactive;
use switch::SwitchTasks;

pub use input::{
    ChannelTerminalInput, ChannelTerminalInputSender, CrosstermTerminalInput,
    ScriptedTerminalInput, TerminalInput, TerminalInputPoll,
};

#[cfg(feature = "test-transport")]
use crate::chart::RendererSnapshot;

pub const MAX_EVENTS_PER_SOURCE_PER_EPOCH: usize = 32;
pub const PRODUCER_JOIN_TIMEOUT: Duration = Duration::from_secs(5);
pub const HISTORY_JOIN_TIMEOUT: Duration = Duration::from_secs(5);

#[cfg(feature = "test-transport")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EpochStop {
    Quit,
    TerminalFailure,
    LiveTerminalError,
}

#[cfg(feature = "test-transport")]
#[derive(Clone, Debug)]
pub struct EpochObservation {
    pub source_counts: [usize; 7],
    pub active_generation: Option<GapGeneration>,
    pub invalidated_generation: Option<GapGeneration>,
    pub stale_generation_events: usize,
    pub stop: Option<EpochStop>,
    pub snapshot: RendererSnapshot,
    pub renderer_candle_revision: u64,
    pub layout_pending: bool,
}

#[cfg(feature = "test-transport")]
pub type EpochObserver = Arc<dyn Fn(EpochObservation) + Send + Sync>;

/// Complete injected boundary for the sole dispatcher.
pub struct RunDependencies {
    pub providers: ProviderRegistry,
    pub clock: Arc<dyn Clock>,
    pub terminal: Arc<dyn crate::terminal::TerminalDriver>,
    pub input: Box<dyn TerminalInput>,
    pub stdout: Box<dyn Write + Send>,
    pub stderr: Box<dyn Write + Send>,
    pub stdin_is_tty: bool,
    pub stdout_is_tty: bool,
    pub render_policy: RenderPolicy,
    #[cfg(feature = "test-transport")]
    pub epoch_observer: Option<EpochObserver>,
}

/// Parses before touching runtime dependencies, then dispatches the only real snapshot or
/// interactive implementation.
pub async fn run_with_dependencies<I, T>(
    args: I,
    mut dependencies: RunDependencies,
) -> Result<ExitCode, AppError>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let cli = match Cli::try_parse_from(args) {
        Ok(cli) => cli,
        Err(error) => {
            let exit_code = if error.use_stderr() { 2 } else { 0 };
            let target: &mut dyn Write = if error.use_stderr() {
                &mut dependencies.stderr
            } else {
                &mut dependencies.stdout
            };
            target
                .write_all(error.to_string().as_bytes())
                .map_err(output_error)?;
            return Ok(ExitCode::from(exit_code));
        }
    };
    canonicalize_instrument(cli.instrument()).map_err(|_| {
        ProviderError::Configuration(
            "instrument is not valid for the selected market-data provider",
        )
    })?;

    let provider = dependencies.providers.get(cli.instrument().provider())?;
    match cli.mode() {
        Mode::Snapshot => {
            let render_policy = if dependencies.stdout_is_tty {
                dependencies.render_policy
            } else {
                RenderPolicy::StyleFree
            };
            let target = if dependencies.stdout_is_tty {
                SnapshotOutputTarget::Tty {
                    physical_size: terminal_size(dependencies.terminal.as_ref())?,
                }
            } else {
                SnapshotOutputTarget::NonTty
            };
            run_snapshot(
                provider.as_ref(),
                cli.instrument(),
                cli.timeframe(),
                target,
                render_policy,
                CancellationToken::new(),
                &mut dependencies.stdout,
            )
            .await?;
            Ok(ExitCode::SUCCESS)
        }
        Mode::Interactive => {
            if !dependencies.stdin_is_tty || !dependencies.stdout_is_tty {
                return Err(TerminalError::TtyRequired.into());
            }
            run_interactive(cli, provider, dependencies).await?;
            Ok(ExitCode::SUCCESS)
        }
    }
}

struct App {
    market: ActiveMarket,
    layout: ChartLayoutResult,
    footer: FooterPresentation,
    editor: Option<CommandEditor>,
    dirty: bool,
    quit_requested: bool,

    providers: ProviderRegistry,
    clock: Arc<dyn Clock>,
    root_cancellation: CancellationToken,
    switches: SwitchTasks,

    #[cfg(feature = "test-transport")]
    epoch_observer: Option<EpochObserver>,
    #[cfg(feature = "test-transport")]
    renderer_candle_revision: u64,
}

/// All state that must change atomically when a switch commits.
struct ActiveMarket {
    instrument: Instrument,
    timeframe: Timeframe,
    series: CandleSeries,
    renderer_candles: Arc<[Candle]>,
    chart_state: InteractiveChartState,
    interaction: InteractionController,

    tasks: MarketTasks,
    gate: ObservedGate,
    live_open: bool,
    producer_finished: bool,
    accepted_watermark: AcceptedWatermarkSender,
    reconcile_ack: ReconcileAckSender,
    active_generation: Option<GapGeneration>,
    invalidated_generation: Option<GapGeneration>,
    continuity_start: Option<i64>,

    connection_status: ConnectionStatus,
    display_status: DisplayStatus,
    status_detail: Option<ProviderError>,
}

struct MarketTasks {
    live: LiveFeed,
    history: HistoryCoordinator,
}

struct ObservedGate {
    observer: RateGateSnapshot,
    state: RateGateState,
    initial_pending: bool,
}

fn terminal_size(terminal: &dyn TerminalDriver) -> Result<Size, AppError> {
    let (width, height) = terminal.size().map_err(|_| TerminalError::Setup {
        operation: "query terminal size",
        cause: SanitizedCause::Io,
    })?;
    Ok(Size::new(width, height))
}
