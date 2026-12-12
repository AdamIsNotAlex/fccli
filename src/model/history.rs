//! Validated history windows. An older request ends just before the oldest open.

use crate::error::ModelError;

use super::{UnixMillis, checked_timestamp_add, checked_timestamp_sub};

pub const MAX_HISTORY_LIMIT: u16 = 1_000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HistoryRequestKind {
    Latest,
    Older,
    Gap,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum HistoryBounds {
    Latest,
    Older {
        end_time: UnixMillis,
    },
    Gap {
        start_time: UnixMillis,
        end_time: UnixMillis,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HistoryRequest {
    bounds: HistoryBounds,
    limit: u16,
}

impl HistoryRequest {
    pub fn latest(limit: u16) -> Result<Self, ModelError> {
        validate_limit(limit)?;
        Ok(Self {
            bounds: HistoryBounds::Latest,
            limit,
        })
    }

    pub fn older(oldest_open_time: i64, limit: u16) -> Result<Self, ModelError> {
        validate_limit(limit)?;
        let end_time = UnixMillis::new(checked_timestamp_sub(oldest_open_time, 1)?)?;
        Ok(Self {
            bounds: HistoryBounds::Older { end_time },
            limit,
        })
    }

    pub fn gap(start_time: i64, end_time: i64, limit: u16) -> Result<Self, ModelError> {
        validate_limit(limit)?;
        let start_time = UnixMillis::new(start_time)?;
        let end_time = UnixMillis::new(end_time)?;
        if start_time > end_time {
            return Err(ModelError::InvalidRange);
        }
        Ok(Self {
            bounds: HistoryBounds::Gap {
                start_time,
                end_time,
            },
            limit,
        })
    }

    pub const fn kind(self) -> HistoryRequestKind {
        match self.bounds {
            HistoryBounds::Latest => HistoryRequestKind::Latest,
            HistoryBounds::Older { .. } => HistoryRequestKind::Older,
            HistoryBounds::Gap { .. } => HistoryRequestKind::Gap,
        }
    }

    pub const fn start_time(self) -> Option<i64> {
        match self.bounds {
            HistoryBounds::Gap { start_time, .. } => Some(start_time.get()),
            HistoryBounds::Latest | HistoryBounds::Older { .. } => None,
        }
    }

    pub const fn end_time(self) -> Option<i64> {
        match self.bounds {
            HistoryBounds::Older { end_time } | HistoryBounds::Gap { end_time, .. } => {
                Some(end_time.get())
            }
            HistoryBounds::Latest => None,
        }
    }

    pub const fn limit(self) -> u16 {
        self.limit
    }

    pub fn next_inclusive_start(last_returned_open_time: i64) -> Result<i64, ModelError> {
        checked_timestamp_add(last_returned_open_time, 1)
    }
}

fn validate_limit(limit: u16) -> Result<(), ModelError> {
    if limit == 0 || limit > MAX_HISTORY_LIMIT {
        return Err(ModelError::InvalidLimit {
            limit: usize::from(limit),
        });
    }
    Ok(())
}
