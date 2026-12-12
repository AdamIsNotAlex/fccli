//! Resolve the active generation in arrival order before splitting events
//! by priority. A generationless emergency invalidates only the candidate
//! seen so far. A strictly newer generation may follow in the same round.

use crate::{
    error::ProviderError,
    model::{Candle, ConnectionStatus, GapGeneration, MarketEvent, MonoInstant, ReplayRevision},
};

#[derive(Default)]
pub(super) struct LiveBatch {
    pub generation: Option<GapGeneration>,
    pub invalidated: Option<GapGeneration>,
    #[cfg(feature = "test-transport")]
    pub stale: usize,
    pub terminal: Vec<ProviderError>,
    pub recoverable: Vec<(ProviderError, Option<MonoInstant>)>,
    pub last_status: Option<ConnectionStatus>,
    pub reconciliation: Vec<Reconciliation>,
    pub candles: Vec<Candle>,
}

pub(super) struct Reconciliation {
    pub generation: GapGeneration,
    pub revision: ReplayRevision,
    pub target: i64,
    pub candles: Vec<Candle>,
}

fn invalidates_candidate(event: &MarketEvent) -> bool {
    matches!(
        event,
        MarketEvent::RecoverableError {
            generation: None,
            error: ProviderError::QueueSaturated,
            ..
        } | MarketEvent::Status {
            generation: None,
            status: ConnectionStatus::Backoff | ConnectionStatus::Stopped,
        }
    )
}

impl LiveBatch {
    pub(super) fn resolve(
        events: Vec<MarketEvent>,
        current: Option<GapGeneration>,
        invalidated: Option<GapGeneration>,
    ) -> Self {
        let mut floor = invalidated;
        let mut candidate = current.filter(|g| floor.is_none_or(|old| *g > old));
        for event in &events {
            if let Some(tag) = event.generation() {
                if floor.is_none_or(|old| tag > old) {
                    candidate = candidate.max(Some(tag));
                }
            } else if invalidates_candidate(event) && candidate.is_some() {
                floor = candidate.take();
            }
        }

        let mut batch = Self {
            generation: candidate,
            invalidated: floor,
            ..Self::default()
        };
        for event in events {
            if event.generation().is_some_and(|tag| Some(tag) != candidate) {
                #[cfg(feature = "test-transport")]
                {
                    batch.stale += 1;
                }
                continue;
            }
            match event {
                MarketEvent::TerminalError(error) => batch.terminal.push(error),
                MarketEvent::RecoverableError {
                    error,
                    rate_gate_deadline,
                    ..
                } => {
                    batch.recoverable.push((error, rate_gate_deadline));
                }
                MarketEvent::Status { status, .. } => batch.last_status = Some(status),
                MarketEvent::ReconcileBatch {
                    generation,
                    revision,
                    target_open_time,
                    candles,
                } => {
                    batch.reconciliation.push(Reconciliation {
                        generation,
                        revision,
                        target: target_open_time,
                        candles,
                    });
                }
                MarketEvent::Candle { candle, .. } => batch.candles.push(candle),
            }
        }
        batch
    }
}
