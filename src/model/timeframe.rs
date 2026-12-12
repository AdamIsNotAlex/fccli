//! Interval arithmetic for stored data and validation of exchange candle boundaries.

use std::{fmt, str::FromStr};

use time::{Date, Month, OffsetDateTime, Time};

use crate::error::ModelError;

pub const MIN_TIMESTAMP_MS: i64 = -377_705_116_800_000;
pub const MAX_TIMESTAMP_MS: i64 = 253_402_300_799_999;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum Timeframe {
    Second1,
    Minute1,
    Minute3,
    Minute5,
    Minute15,
    Minute30,
    Hour1,
    Hour2,
    Hour4,
    Hour6,
    Hour8,
    Hour12,
    Day1,
    Day3,
    Week1,
    Month1,
}

impl Timeframe {
    pub const ALL: [Self; 16] = [
        Self::Second1,
        Self::Minute1,
        Self::Minute3,
        Self::Minute5,
        Self::Minute15,
        Self::Minute30,
        Self::Hour1,
        Self::Hour2,
        Self::Hour4,
        Self::Hour6,
        Self::Hour8,
        Self::Hour12,
        Self::Day1,
        Self::Day3,
        Self::Week1,
        Self::Month1,
    ];

    pub const INPUT_SPELLINGS: [(&'static str, Self); 22] = [
        ("s", Self::Second1),
        ("m", Self::Minute1),
        ("h", Self::Hour1),
        ("d", Self::Day1),
        ("w", Self::Week1),
        ("M", Self::Month1),
        ("1s", Self::Second1),
        ("1m", Self::Minute1),
        ("3m", Self::Minute3),
        ("5m", Self::Minute5),
        ("15m", Self::Minute15),
        ("30m", Self::Minute30),
        ("1h", Self::Hour1),
        ("2h", Self::Hour2),
        ("4h", Self::Hour4),
        ("6h", Self::Hour6),
        ("8h", Self::Hour8),
        ("12h", Self::Hour12),
        ("1d", Self::Day1),
        ("3d", Self::Day3),
        ("1w", Self::Week1),
        ("1M", Self::Month1),
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Second1 => "1s",
            Self::Minute1 => "1m",
            Self::Minute3 => "3m",
            Self::Minute5 => "5m",
            Self::Minute15 => "15m",
            Self::Minute30 => "30m",
            Self::Hour1 => "1h",
            Self::Hour2 => "2h",
            Self::Hour4 => "4h",
            Self::Hour6 => "6h",
            Self::Hour8 => "8h",
            Self::Hour12 => "12h",
            Self::Day1 => "1d",
            Self::Day3 => "3d",
            Self::Week1 => "1w",
            Self::Month1 => "1M",
        }
    }
}

impl fmt::Display for Timeframe {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for Timeframe {
    type Err = ModelError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::INPUT_SPELLINGS
            .into_iter()
            .find_map(|(spelling, timeframe)| (spelling == value).then_some(timeframe))
            .ok_or(ModelError::InvalidTimeframe)
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct UnixMillis(i64);

impl UnixMillis {
    pub fn new(value: i64) -> Result<Self, ModelError> {
        validate_timestamp(value)?;
        Ok(Self(value))
    }

    pub const fn get(self) -> i64 {
        self.0
    }

    pub fn checked_add(self, milliseconds: i64) -> Result<Self, ModelError> {
        let value = self
            .0
            .checked_add(milliseconds)
            .ok_or(ModelError::TimestampArithmetic)?;
        Self::new(value)
    }

    pub fn checked_sub(self, milliseconds: i64) -> Result<Self, ModelError> {
        let value = self
            .0
            .checked_sub(milliseconds)
            .ok_or(ModelError::TimestampArithmetic)?;
        Self::new(value)
    }
}

pub fn validate_timestamp(timestamp: i64) -> Result<(), ModelError> {
    if !(MIN_TIMESTAMP_MS..=MAX_TIMESTAMP_MS).contains(&timestamp) {
        return Err(ModelError::TimestampOutOfRange { timestamp });
    }
    Ok(())
}

pub fn checked_timestamp_add(timestamp: i64, milliseconds: i64) -> Result<i64, ModelError> {
    UnixMillis::new(timestamp)?
        .checked_add(milliseconds)
        .map(UnixMillis::get)
}

pub fn checked_timestamp_sub(timestamp: i64, milliseconds: i64) -> Result<i64, ModelError> {
    UnixMillis::new(timestamp)?
        .checked_sub(milliseconds)
        .map(UnixMillis::get)
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct MonoInstant(u64);

impl MonoInstant {
    pub const ZERO: Self = Self(0);

    pub const fn from_nanos(nanoseconds: u64) -> Self {
        Self(nanoseconds)
    }

    pub fn from_millis(milliseconds: u64) -> Result<Self, ModelError> {
        milliseconds
            .checked_mul(1_000_000)
            .map(Self)
            .ok_or(ModelError::InvalidMonoInstant)
    }

    pub const fn as_nanos(self) -> u64 {
        self.0
    }

    pub const fn as_millis(self) -> u64 {
        self.0 / 1_000_000
    }
}

/// Existing feeds use two different alignments for weekly candles.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WeekStart {
    UnixEpoch,
    Monday,
}

impl Timeframe {
    /// Calendar months have no fixed duration.
    pub(crate) const fn fixed_millis(self) -> Option<i64> {
        match self {
            Self::Second1 => Some(1_000),
            Self::Minute1 => Some(60_000),
            Self::Minute3 => Some(180_000),
            Self::Minute5 => Some(300_000),
            Self::Minute15 => Some(900_000),
            Self::Minute30 => Some(1_800_000),
            Self::Hour1 => Some(3_600_000),
            Self::Hour2 => Some(7_200_000),
            Self::Hour4 => Some(14_400_000),
            Self::Hour6 => Some(21_600_000),
            Self::Hour8 => Some(28_800_000),
            Self::Hour12 => Some(43_200_000),
            Self::Day1 => Some(86_400_000),
            Self::Day3 => Some(259_200_000),
            Self::Week1 => Some(604_800_000),
            Self::Month1 => None,
        }
    }

    // Series adjacency is relative to the given open. It deliberately does not
    // require a particular exchange's grid or the first day of a month.
    pub(super) fn predecessor(self, open: i64) -> Option<i64> {
        if let Some(period) = self.fixed_millis() {
            return checked_timestamp_sub(open, period).ok();
        }
        let timestamp = utc(open)?;
        let (year, month) = match timestamp.month() {
            Month::January => (timestamp.year().checked_sub(1)?, Month::December),
            month => (timestamp.year(), month.previous()),
        };
        replace_month(timestamp, year, month)
    }

    pub(super) fn successor(self, open: i64) -> Option<i64> {
        if let Some(period) = self.fixed_millis() {
            return checked_timestamp_add(open, period).ok();
        }
        next_month(utc(open)?)
    }

    /// Wire data has stricter rules than relative series adjacency. Fixed
    /// periods are anchored, and monthly bars must open at 00:00 UTC on day 1.
    pub(crate) fn next_grid_open(self, open: i64, week: WeekStart) -> Option<i64> {
        if let Some(period) = self.fixed_millis() {
            let offset = match (self, week) {
                (Self::Week1, WeekStart::Monday) => 4 * 86_400_000,
                _ => 0,
            };
            if open.checked_sub(offset)?.rem_euclid(period) != 0 {
                return None;
            }
            return open.checked_add(period);
        }
        next_month(month_start(open)?)
    }

    /// Inclusive last open of a page. Also check that its close is representable.
    pub(crate) fn page_last_open(self, start: i64, limit: u16, week: WeekStart) -> Option<i64> {
        let mut upper = start;
        for _ in 1..limit {
            upper = self.next_grid_open(upper, week)?;
        }
        self.next_grid_open(upper, week)?;
        Some(upper)
    }
}

fn utc(timestamp: i64) -> Option<OffsetDateTime> {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(timestamp) * 1_000_000).ok()
}

fn month_start(open: i64) -> Option<OffsetDateTime> {
    let timestamp = utc(open)?;
    (timestamp.day() == 1 && timestamp.time() == Time::MIDNIGHT).then_some(timestamp)
}

pub(crate) fn calendar_month_index(open: i64) -> Option<i64> {
    let timestamp = month_start(open)?;
    Some(i64::from(timestamp.year()) * 12 + i64::from(u8::from(timestamp.month())) - 1)
}

fn next_month(timestamp: OffsetDateTime) -> Option<i64> {
    let (year, month) = match timestamp.month() {
        Month::December => (timestamp.year().checked_add(1)?, Month::January),
        month => (timestamp.year(), month.next()),
    };
    replace_month(timestamp, year, month)
}

fn replace_month(timestamp: OffsetDateTime, year: i32, month: Month) -> Option<i64> {
    let date = Date::from_calendar_date(year, month, timestamp.day()).ok()?;
    let millis = timestamp.replace_date(date).unix_timestamp_nanos() / 1_000_000;
    i64::try_from(millis)
        .ok()
        .filter(|value| validate_timestamp(*value).is_ok())
}

#[cfg(test)]
mod tests {
    use time::macros::datetime;

    use super::*;

    fn millis(timestamp: OffsetDateTime) -> i64 {
        i64::try_from(timestamp.unix_timestamp_nanos() / 1_000_000).unwrap()
    }

    #[test]
    fn wire_grid_alignment_and_relative_adjacency_are_distinct() {
        let week = Timeframe::Week1;
        let monday = 4 * 86_400_000;
        let period = 7 * 86_400_000;
        assert_eq!(week.next_grid_open(0, WeekStart::UnixEpoch), Some(period));
        assert_eq!(week.next_grid_open(0, WeekStart::Monday), None);
        assert_eq!(week.next_grid_open(monday, WeekStart::UnixEpoch), None);
        assert_eq!(
            week.next_grid_open(monday, WeekStart::Monday),
            Some(monday + period)
        );
        assert_eq!(
            week.next_grid_open(monday - period, WeekStart::Monday),
            Some(monday)
        );
        assert_eq!(week.successor(1), Some(period + 1));
        assert_eq!(week.predecessor(1), Some(1 - period));
    }

    #[test]
    fn page_bounds_count_real_months_and_require_a_representable_close() {
        let december = millis(datetime!(2023-12-01 0:00 UTC));
        let february = millis(datetime!(2024-02-01 0:00 UTC));
        let march = millis(datetime!(2024-03-01 0:00 UTC));
        let last = millis(datetime!(9999-12-01 0:00 UTC));
        let month = Timeframe::Month1;
        assert_eq!(
            month.page_last_open(december, 3, WeekStart::Monday),
            Some(february)
        );
        assert_eq!(
            month.next_grid_open(february, WeekStart::UnixEpoch),
            Some(march)
        );
        assert_eq!(
            month.page_last_open(february + 1, 1, WeekStart::Monday),
            None
        );
        assert_eq!(month.page_last_open(last, 1, WeekStart::Monday), None);
        assert_eq!(month.successor(february + 1), Some(march + 1));
        assert_eq!(month.predecessor(march + 1), Some(february + 1));
        assert_eq!(
            month.successor(millis(datetime!(2024-01-31 0:00 UTC))),
            None
        );
    }

    #[test]
    fn fixed_intervals_round_trip_and_keep_all_opens_on_grid() {
        for timeframe in Timeframe::ALL {
            if timeframe == Timeframe::Month1 {
                continue;
            }
            let period = timeframe.fixed_millis().unwrap();
            assert_eq!(timeframe.predecessor(period), Some(0));
            assert_eq!(timeframe.successor(0), Some(period));
            assert_eq!(
                timeframe.page_last_open(-period, 3, WeekStart::UnixEpoch),
                Some(period)
            );
            assert_eq!(timeframe.next_grid_open(1, WeekStart::UnixEpoch), None);
            assert_eq!(timeframe.successor(MAX_TIMESTAMP_MS), None);
            assert_eq!(timeframe.predecessor(MIN_TIMESTAMP_MS), None);
        }
    }
}
