//! Resolve metadata before any network work, then build a market off screen.
//! Only activation depends on the latest terminal layout.

use std::sync::Arc;

use super::{ActiveMarket, MarketTasks, ObservedGate};
use crate::{
    chart::{
        ChartLayoutResult, ChartViewState, DisplayStatus, InteractionController,
        InteractiveChartState,
    },
    clock::Clock,
    error::{AppError, ProviderError},
    history::HistoryCoordinator,
    model::{
        CandleSeries, ConnectionStatus, GapGeneration, HistoryRequest, Instrument, InstrumentSpec,
        ReplayRevision, Timeframe,
    },
    provider::{
        AcceptedWatermarkSender, CancellationToken, LiveFeed, LiveRequest, MarketDataProvider,
        ReconcileAck, ReconcileAckSender, accepted_watermark_channel, reconcile_ack_channel,
    },
};

pub(super) struct MarketPlan {
    provider: Arc<dyn MarketDataProvider>,
    instrument: Instrument,
    timeframe: Timeframe,
    history_limit: u16,
}

impl MarketPlan {
    pub(super) fn resolve(
        provider: Arc<dyn MarketDataProvider>,
        spec: &InstrumentSpec,
        timeframe: Timeframe,
    ) -> Result<Self, ProviderError> {
        let history_limit = provider
            .capabilities()
            .initial_history_limit(spec.market(), timeframe)?;
        let instrument = provider.canonicalize(spec)?;
        Ok(Self {
            provider,
            instrument,
            timeframe,
            history_limit,
        })
    }

    pub(super) fn matches(&self, market: &ActiveMarket) -> bool {
        self.instrument == market.instrument && self.timeframe == market.timeframe
    }

    pub(super) fn label(&self) -> String {
        format!("{} {}", self.instrument.provider_symbol(), self.timeframe)
    }

    pub(super) async fn open(
        self,
        cancellation: &CancellationToken,
    ) -> Result<OpenedMarket, AppError> {
        let Self {
            provider,
            instrument,
            timeframe,
            history_limit,
        } = self;
        let initial = provider
            .history(
                &instrument,
                timeframe,
                HistoryRequest::latest(history_limit)?,
                cancellation.child_token(),
            )
            .await?;
        let mut series = CandleSeries::new(timeframe);
        series
            .replace(initial)
            .map_err(|_| AppError::Invariant("interactive series initialized twice"))?;
        let startup_watermark = series.newest_open_time();
        let (accepted_watermark, accepted_watermark_rx) =
            accepted_watermark_channel(startup_watermark);
        let (reconcile_ack, reconcile_ack_rx) = reconcile_ack_channel();
        let live = provider
            .open_live(LiveRequest {
                instrument: instrument.clone(),
                timeframe,
                startup_watermark,
                accepted_watermark_rx,
                reconcile_ack_rx,
                cancellation: cancellation.child_token(),
            })
            .await?;
        Ok(OpenedMarket {
            provider,
            instrument,
            timeframe,
            series,
            live,
            accepted_watermark,
            reconcile_ack,
        })
    }

    pub(super) async fn prepare_switch(
        self,
        clock: Arc<dyn Clock>,
        cancellation: CancellationToken,
    ) -> Result<PreparedMarket, AppError> {
        let opened = self.open(&cancellation).await?;
        let gate = match opened.observe_gate() {
            Ok(gate) => gate,
            Err(error) => {
                opened.discard().await;
                return Err(error);
            }
        };
        let history = opened.history(clock, &cancellation);
        Ok(PreparedMarket {
            opened,
            history,
            gate,
        })
    }
}

/// Startup enters the terminal between opening the feed and observing the
/// initial rate gate. A switch does both off screen while the old feed stays live.
pub(super) struct OpenedMarket {
    provider: Arc<dyn MarketDataProvider>,
    instrument: Instrument,
    timeframe: Timeframe,
    series: CandleSeries,
    pub(super) live: LiveFeed,
    accepted_watermark: AcceptedWatermarkSender,
    reconcile_ack: ReconcileAckSender,
}

impl OpenedMarket {
    // Opening the feed precedes terminal setup and the initial gate read.
    // On either failure there is no active session to join its producer.
    pub(super) async fn discard(self) {
        self.live.request_shutdown();
        self.live.abort_and_join().await;
    }

    pub(super) fn history(
        &self,
        clock: Arc<dyn Clock>,
        cancellation: &CancellationToken,
    ) -> HistoryCoordinator {
        HistoryCoordinator::new(
            Arc::clone(&self.provider),
            self.instrument.clone(),
            self.timeframe,
            clock,
            cancellation.child_token(),
        )
    }

    pub(super) fn observe_gate(&self) -> Result<ObservedGate, AppError> {
        let observer = self.provider.rate_gate();
        let state = observer
            .current()
            .map_err(|_| ProviderError::Invariant("provider rate gate closed"))?;
        Ok(ObservedGate {
            observer,
            state,
            initial_pending: true,
        })
    }
}

pub(super) struct PreparedMarket {
    pub(super) opened: OpenedMarket,
    pub(super) history: HistoryCoordinator,
    pub(super) gate: ObservedGate,
}

impl PreparedMarket {
    pub(super) fn into_tasks(self) -> MarketTasks {
        MarketTasks {
            live: self.opened.live,
            history: self.history,
        }
    }

    pub(super) fn activate(self, layout: &ChartLayoutResult) -> ActiveMarket {
        let Self {
            opened,
            history,
            gate,
        } = self;
        let chart_state = match layout {
            ChartLayoutResult::LayoutPending { .. } => InteractiveChartState::LayoutPending,
            ChartLayoutResult::Ready { layout } => InteractiveChartState::Ready(
                ChartViewState::interactive(&opened.series, usize::from(layout.main_plot.width)),
            ),
        };
        let renderer_candles = opened.series.iter().cloned().collect();
        let continuity_start = opened.series.newest_open_time();
        ActiveMarket {
            instrument: opened.instrument,
            timeframe: opened.timeframe,
            series: opened.series,
            renderer_candles,
            chart_state,
            interaction: InteractionController::new(),
            tasks: MarketTasks {
                live: opened.live,
                history,
            },
            gate,
            live_open: true,
            producer_finished: false,
            accepted_watermark: opened.accepted_watermark,
            reconcile_ack: opened.reconcile_ack,
            active_generation: None,
            invalidated_generation: None,
            continuity_start,
            connection_status: ConnectionStatus::Connecting,
            display_status: DisplayStatus::Connecting,
            status_detail: None,
        }
    }
}

impl ActiveMarket {
    pub(super) fn accept_generation(&mut self, generation: Option<GapGeneration>) {
        if generation != self.active_generation {
            self.active_generation = generation;
            if generation
                .is_some_and(|new| self.invalidated_generation.is_some_and(|old| new > old))
            {
                self.invalidated_generation = None;
            }
            self.continuity_start = self.series.newest_open_time();
        }
    }

    pub(super) fn publish_watermark(&self) {
        let _ = self
            .accepted_watermark
            .publish(self.series.newest_open_time());
    }

    /// The target itself must be present. A later candle alone never proves
    /// that every open since this generation's starting watermark was accepted.
    pub(super) fn prove_reconciliation(
        &self,
        generation: GapGeneration,
        revision: ReplayRevision,
        target_open_time: i64,
    ) {
        let proved = match self.continuity_start {
            Some(start) => self.series.is_contiguous_through(start, target_open_time),
            None => {
                self.series.index_of_open_time(target_open_time).is_some()
                    && self.series.is_contiguous()
            }
        };
        if proved {
            let _ = self.reconcile_ack.publish(ReconcileAck {
                generation,
                revision,
                through: target_open_time,
            });
        }
    }
}
