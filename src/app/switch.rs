//! One replaceable preparation and a set of bounded cleanup jobs.
//! Superseded handles are never candidates for activation, even if a
//! background task finished just before its cancellation was requested.

use std::{future, sync::Arc};

use tokio::task::{JoinHandle, JoinSet};

use super::{
    App, MarketTasks,
    market::{MarketPlan, PreparedMarket},
};
use crate::{
    chart::FooterPresentation,
    cli::MarketTarget,
    clock::Clock,
    error::{AppError, ProviderError},
    provider::CancellationToken,
};

struct Preparation {
    cancellation: CancellationToken,
    task: JoinHandle<Result<PreparedMarket, AppError>>,
    clock: Arc<dyn Clock>,
}

impl Preparation {
    fn cancel(&self) {
        self.cancellation.cancel();
        self.task.abort();
    }
}

#[derive(Default)]
pub(super) struct SwitchTasks {
    pending: Option<Preparation>,
    retired: JoinSet<Result<(), AppError>>,
}

impl SwitchTasks {
    fn start(&mut self, plan: MarketPlan, clock: Arc<dyn Clock>, cancellation: CancellationToken) {
        debug_assert!(self.pending.is_none());
        let task = tokio::spawn(plan.prepare_switch(Arc::clone(&clock), cancellation.clone()));
        self.pending = Some(Preparation {
            cancellation,
            task,
            clock,
        });
    }

    pub(super) fn cancel_pending(&mut self) {
        if let Some(pending) = self.pending.take() {
            pending.cancel();
            self.retired.spawn(async move {
                match pending.task.await {
                    Ok(Ok(prepared)) => {
                        let tasks = prepared.into_tasks();
                        tasks.request_shutdown();
                        tasks.retire(pending.clock).await
                    }
                    Ok(Err(_)) => Ok(()),
                    Err(error) if error.is_cancelled() => Ok(()),
                    Err(_) => Err(AppError::Invariant("market preparation join failed")),
                }
            });
        }
    }

    fn retire(&mut self, tasks: MarketTasks, clock: Arc<dyn Clock>) {
        tasks.request_shutdown();
        self.retired.spawn(tasks.retire(clock));
    }

    /// Both JoinHandle and JoinSet::join_next are cancellation safe. If an
    /// input or market event wins the outer select the same task stays owned.
    pub(super) async fn next(&mut self) -> Result<Option<PreparedMarket>, String> {
        tokio::select! {
            biased;
            result = async {
                match &mut self.pending {
                    Some(preparation) => (&mut preparation.task).await,
                    None => future::pending().await,
                }
            } => {
                self.pending = None;
                match result {
                    Ok(Ok(market)) => Ok(Some(market)),
                    Ok(Err(error)) => Err(error.to_string()),
                    Err(error) if error.is_cancelled() => Ok(None),
                    Err(_) => Err("market preparation failed".to_owned()),
                }
            }
            Some(result) = self.retired.join_next() => {
                match result {
                    Ok(Ok(())) => Ok(None),
                    Ok(Err(error)) => Err(error.to_string()),
                    Err(error) if error.is_cancelled() => Ok(None),
                    Err(_) => Err("market cleanup failed".to_owned()),
                }
            }
        }
    }

    pub(super) async fn join(&mut self) {
        while self.retired.join_next().await.is_some() {}
    }
}

impl Drop for SwitchTasks {
    fn drop(&mut self) {
        if let Some(preparation) = &self.pending {
            preparation.cancel();
        }
        // JoinSet aborts any retired jobs if the entire session is dropped.
    }
}

impl App {
    pub(super) fn begin_switch(&mut self, target: MarketTarget) {
        // Even a rejected target supersedes an earlier pending preparation.
        self.switches.cancel_pending();
        self.footer = match self.resolve_switch(&target) {
            Ok(plan) if plan.matches(&self.market) => FooterPresentation::Help,
            Ok(plan) => {
                let target = plan.label();
                self.switches.start(
                    plan,
                    Arc::clone(&self.clock),
                    self.root_cancellation.child_token(),
                );
                FooterPresentation::Preparing { target }
            }
            Err(error) => FooterPresentation::Error {
                message: error.to_string(),
            },
        };
        self.dirty = true;
    }

    fn resolve_switch(&self, target: &MarketTarget) -> Result<MarketPlan, ProviderError> {
        let provider = self.providers.get(target.instrument.provider())?;
        MarketPlan::resolve(provider, &target.instrument, target.timeframe)
    }

    pub(super) fn finish_switch(&mut self, result: Result<Option<PreparedMarket>, String>) {
        self.footer = match result {
            Ok(Some(prepared)) => {
                let next = prepared.activate(&self.layout);
                let old = std::mem::replace(&mut self.market, next);
                self.switches.retire(old.tasks, Arc::clone(&self.clock));
                FooterPresentation::Help
            }
            Err(message) => FooterPresentation::Error { message },
            Ok(None) => return,
        };
        self.dirty = true;
    }
}
