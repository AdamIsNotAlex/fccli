//! Monotone gate shared by history, live connections and the UI.

use std::sync::{Arc, Mutex};
use tokio::sync::watch;

use crate::model::RateGateState;

#[derive(Clone)]
pub struct RateGateSnapshot(watch::Receiver<RateGateState>);

impl RateGateSnapshot {
    pub fn current(&self) -> Result<RateGateState, RateGateClosed> {
        self.0.has_changed().map_err(|_| RateGateClosed)?;
        Ok(*self.0.borrow())
    }

    pub async fn changed(&mut self) -> Result<RateGateState, RateGateClosed> {
        self.0.changed().await.map_err(|_| RateGateClosed)?;
        Ok(*self.0.borrow_and_update())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RateGateClosed;

#[derive(Clone)]
pub struct RateGateSender(Arc<Mutex<watch::Sender<RateGateState>>>);

pub fn rate_gate_channel(initial: RateGateState) -> (RateGateSender, RateGateSnapshot) {
    let (sender, receiver) = watch::channel(initial);
    (
        RateGateSender(Arc::new(Mutex::new(sender))),
        RateGateSnapshot(receiver),
    )
}

impl RateGateSender {
    pub fn publish(&self, requested: RateGateState) -> Result<(), RateGateClosed> {
        let sender = self.0.lock().expect("rate gate mutex poisoned");
        if sender.is_closed() {
            return Err(RateGateClosed);
        }

        let current = *sender.borrow();
        let effective = current.merge(requested);

        if effective != current {
            sender.send_replace(effective);
        }
        Ok(())
    }
}
