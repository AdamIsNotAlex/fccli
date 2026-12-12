//! Coalesce pending candles by open time without downgrading known finality.

use std::collections::BTreeMap;

use crate::{
    error::ProviderError,
    model::{Candle, RestFinality},
};

pub(crate) struct KeyedCandleBuffer {
    pending: BTreeMap<i64, Candle>,
    capacity: Option<usize>,
}

impl KeyedCandleBuffer {
    pub(crate) fn unbounded() -> Self {
        Self {
            pending: BTreeMap::new(),
            capacity: None,
        }
    }

    pub(crate) fn bounded(capacity: usize) -> Self {
        Self {
            pending: BTreeMap::new(),
            capacity: Some(capacity),
        }
    }

    pub(crate) fn push(&mut self, candidate: Candle) -> Result<bool, ProviderError> {
        let key = candidate.open_time();
        let Some(current) = self.pending.get(&key) else {
            if self
                .capacity
                .is_some_and(|capacity| self.pending.len() == capacity)
            {
                return Err(ProviderError::QueueSaturated);
            }
            self.pending.insert(key, candidate);
            return Ok(true);
        };
        let replace = current
            .authority()
            .accepts(candidate.authority(), RestFinality::PreserveClosed);
        if replace {
            self.pending.insert(key, candidate);
        }
        Ok(replace)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub(crate) fn len(&self) -> usize {
        self.pending.len()
    }

    pub(crate) fn contains_key(&self, key: i64) -> bool {
        self.pending.contains_key(&key)
    }

    pub(crate) fn pop_first(&mut self) -> Option<Candle> {
        self.pending.pop_first().map(|(_, candle)| candle)
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = &Candle> {
        self.pending.values()
    }
}
