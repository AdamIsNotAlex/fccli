//! Producer completion and bounded ownership of live supervisor tasks.

use std::{future::Future, sync::Arc};
use tokio::sync::watch;

use super::{CancellationToken, MarketEventStream};
use crate::{clock::Clock, error::ProviderError, model::MonoInstant};

#[derive(Clone, Debug, PartialEq)]
pub enum ProducerCompletion {
    Running,
    Finished(Result<(), ProviderError>),
}

impl Eq for ProducerCompletion {}

pub struct ProducerCompletionReceiver {
    receiver: watch::Receiver<ProducerCompletion>,
    delivered_finished: bool,
}

impl Clone for ProducerCompletionReceiver {
    fn clone(&self) -> Self {
        Self {
            receiver: self.receiver.clone(),
            delivered_finished: self.delivered_finished,
        }
    }
}

impl ProducerCompletionReceiver {
    pub fn current(&self) -> Result<ProducerCompletion, ProducerCompletionClosed> {
        match self.receiver.has_changed() {
            Ok(_) => Ok(self.receiver.borrow().clone()),
            Err(_) => self.final_value_or_closed(),
        }
    }

    pub async fn changed(&mut self) -> Result<ProducerCompletion, ProducerCompletionClosed> {
        match self.receiver.changed().await {
            Ok(()) => {
                let value = self.receiver.borrow_and_update().clone();
                if matches!(value, ProducerCompletion::Finished(_)) {
                    self.delivered_finished = true;
                }
                Ok(value)
            }
            Err(_) if !self.delivered_finished => {
                let value = self.final_value_or_closed()?;
                self.delivered_finished = true;
                Ok(value)
            }
            Err(_) => Err(ProducerCompletionClosed),
        }
    }

    fn final_value_or_closed(&self) -> Result<ProducerCompletion, ProducerCompletionClosed> {
        let value = self.receiver.borrow().clone();
        match value {
            ProducerCompletion::Finished(_) => Ok(value),
            ProducerCompletion::Running => Err(ProducerCompletionClosed),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProducerCompletionClosed;

pub struct LiveFeed {
    pub events: MarketEventStream,
    pub producer_completion: ProducerCompletionReceiver,
    cancellation: CancellationToken,
    clock: Arc<dyn Clock>,
    supervisor: Option<tokio::task::JoinHandle<Result<(), ProviderError>>>,
}

impl LiveFeed {
    pub fn spawn<F>(
        events: MarketEventStream,
        cancellation: CancellationToken,
        clock: Arc<dyn Clock>,
        supervisor: F,
    ) -> Self
    where
        F: Future<Output = Result<(), ProviderError>> + Send + 'static,
    {
        let (completion_tx, completion_rx) = watch::channel(ProducerCompletion::Running);
        let task = tokio::spawn(async move {
            let result = supervisor.await;
            completion_tx.send_replace(ProducerCompletion::Finished(result.clone()));
            result
        });
        Self {
            events,
            producer_completion: ProducerCompletionReceiver {
                receiver: completion_rx,
                delivered_finished: false,
            },
            cancellation,
            clock,
            supervisor: Some(task),
        }
    }

    pub fn request_shutdown(&self) {
        self.cancellation.cancel();
    }

    pub async fn join(mut self, deadline: MonoInstant) -> Result<(), LiveFeedJoinError> {
        let clock = Arc::clone(&self.clock);
        let outcome = {
            let supervisor = self
                .supervisor
                .as_mut()
                .expect("live-feed supervisor must be owned until join completes");
            tokio::select! {
                biased;
                result = supervisor => Some(result),
                () = clock.sleep_until(deadline) => None,
            }
        };

        match outcome {
            Some(result) => {
                self.supervisor = None;
                map_join_result(result)
            }
            None => {
                self.abort_and_join().await;
                Err(LiveFeedJoinError::DeadlineElapsed)
            }
        }
    }
    pub(crate) async fn abort_and_join(mut self) {
        if let Some(task) = &mut self.supervisor {
            task.abort();
            let _ = task.await;
            self.supervisor = None;
        }
    }
}

impl Drop for LiveFeed {
    fn drop(&mut self) {
        self.cancellation.cancel();
        if let Some(supervisor) = self.supervisor.take() {
            supervisor.abort();
        }
    }
}

fn map_join_result(
    result: Result<Result<(), ProviderError>, tokio::task::JoinError>,
) -> Result<(), LiveFeedJoinError> {
    match result {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(LiveFeedJoinError::Producer(error)),
        Err(error) if error.is_cancelled() => Err(LiveFeedJoinError::Aborted),
        Err(_) => Err(LiveFeedJoinError::JoinFailure),
    }
}

#[derive(Clone, Debug, thiserror::Error, PartialEq)]
pub enum LiveFeedJoinError {
    #[error("live-feed producer failed: {0}")]
    Producer(ProviderError),
    #[error("live-feed join deadline elapsed")]
    DeadlineElapsed,
    #[error("live-feed supervisor was aborted")]
    Aborted,
    #[error("live-feed supervisor join failed")]
    JoinFailure,
}
