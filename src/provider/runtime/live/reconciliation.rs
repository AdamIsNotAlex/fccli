//! State of one gap reconciliation. Network waits live in generation.rs.
//! The REST cursor, replay revision and page budget advance independently
//! and are retained across batches until the consumer proves continuity.

use std::num::NonZeroU16;

use super::{KeyedCandleBuffer, ReconciliationLimits};
use crate::{
    error::{ErrorContext, ErrorOperation, ProviderError},
    model::{
        Candle, GapGeneration, HistoryRequest, Instrument, MarketEvent, ReplayRevision, Timeframe,
        WeekStart, calendar_month_index,
    },
    provider::ReconcileExpectation,
};

/// Continuation after an inclusive REST page. Some APIs accept any lower
/// bound, while others require the lower bound to be a candle open.
#[derive(Clone, Copy)]
pub(crate) enum GapCursor {
    AfterMillisecond,
    NextOpen(WeekStart),
}

impl GapCursor {
    fn after(self, timeframe: Timeframe, last: i64) -> Result<i64, ProviderError> {
        match self {
            Self::AfterMillisecond => last.checked_add(1),
            Self::NextOpen(week) => timeframe.next_grid_open(last, week),
        }
        .ok_or(ProviderError::Invariant("gap cursor overflow"))
    }
}

pub(super) struct Reconciliation {
    timeframe: Timeframe,
    limits: ReconciliationLimits,
    start: i64,
    confirmed: bool,
    synced_through: Option<i64>,
    pages: usize,
    buffered: KeyedCandleBuffer,
    expected: ReconcileExpectation,
}

pub(super) enum PageProgress {
    More,
    Ready,
}

impl Reconciliation {
    pub(super) fn new(
        generation: GapGeneration,
        timeframe: Timeframe,
        confirmed: Option<i64>,
        first: Candle,
        limits: ReconciliationLimits,
    ) -> Result<Self, ProviderError> {
        let start = confirmed.unwrap_or_else(|| first.open_time());
        let mut state = Self {
            timeframe,
            limits,
            start,
            confirmed: confirmed.is_some(),
            synced_through: None,
            pages: 0,
            buffered: KeyedCandleBuffer::unbounded(),
            expected: ReconcileExpectation {
                generation,
                revision: ReplayRevision(1),
                target_open_time: start,
            },
        };
        // Validate the generation start even when the first socket update
        // predates the accepted watermark and will be discarded.
        state.advance_target(first.open_time())?;
        if first.open_time() >= start {
            state.buffered.push(first)?;
        }
        Ok(state)
    }

    pub(super) fn advance_target(&mut self, candidate: i64) -> Result<(), ProviderError> {
        let target = self.expected.target_open_time.max(candidate);
        if !gap_target_within_generation_span(
            self.timeframe,
            self.start,
            target,
            self.limits.max_successors,
        ) {
            return Err(ProviderError::Protocol {
                context: ErrorContext::operation(ErrorOperation::Reconciliation),
                detail: self.limits.span_exceeded,
            });
        }
        self.expected.target_open_time = target;
        Ok(())
    }

    pub(super) fn buffer(&mut self, candle: Candle) -> Result<(), ProviderError> {
        let open = candle.open_time();
        if !distinct_key_allowed(
            self.buffered.len(),
            self.buffered.contains_key(open),
            self.limits.max_successors,
        ) {
            return Err(ProviderError::Protocol {
                context: ErrorContext::operation(ErrorOperation::Reconciliation),
                detail: self.limits.distinct_exceeded,
            });
        }
        self.advance_target(open)?;
        self.buffered.push(candle)?;
        // Every live observation invalidates the previous acknowledgement,
        // including a second update of an already buffered open.
        let revision = &mut self.expected.revision.0;
        *revision = revision
            .checked_add(1)
            .ok_or(ProviderError::Invariant("replay revision overflow"))?;
        Ok(())
    }

    pub(super) fn next_page(
        &mut self,
        instrument: &Instrument,
        cursor: GapCursor,
        page_limit: NonZeroU16,
    ) -> Result<Option<HistoryRequest>, ProviderError> {
        let target = self.expected.target_open_time;
        let start = match self.synced_through {
            Some(last) if last >= target => return Ok(None),
            Some(last) => cursor.after(self.timeframe, last)?,
            None => self.start,
        };
        if start > target {
            return Ok(None);
        }
        advance_reconciliation_page(
            &mut self.pages,
            self.limits,
            ErrorContext::operation(ErrorOperation::Reconciliation)
                .with_market(instrument, self.timeframe),
        )?;
        let request = HistoryRequest::gap(start, target, page_limit.get())
            .map_err(|_| ProviderError::Invariant("invalid gap history request"))?;
        Ok(Some(request))
    }

    pub(super) fn apply_page(
        &mut self,
        request: HistoryRequest,
        page: Vec<Candle>,
    ) -> Result<PageProgress, ProviderError> {
        let cursor = request.start_time().expect("gap has a start");
        // New live arrivals may have extended the target while REST was
        // pending. Judge progress against the range actually requested.
        let requested = request.end_time().expect("gap has an end");
        let last = page.last().map(Candle::open_time);
        let stalled = ProviderError::GapSyncNoProgress {
            target_open_time: requested,
            last_open_time: last,
        };
        let Some(last) = last else {
            return if !self.confirmed && cursor == self.start {
                Ok(PageProgress::Ready)
            } else {
                Err(stalled)
            };
        };
        if last < cursor {
            return Err(stalled);
        }
        let short = page.len() < usize::from(request.limit());
        let mut accepted = false;
        for candle in page {
            accepted |= self.buffered.push(candle)?;
        }
        self.synced_through = Some(last);
        if last >= self.expected.target_open_time {
            Ok(PageProgress::Ready)
        } else if last < requested && (short || !accepted) {
            Err(stalled)
        } else {
            Ok(PageProgress::More)
        }
    }

    pub(super) fn expectation(&self) -> ReconcileExpectation {
        self.expected
    }

    pub(super) fn batch(&self) -> MarketEvent {
        let ReconcileExpectation {
            generation,
            revision,
            target_open_time,
        } = self.expected;
        MarketEvent::ReconcileBatch {
            generation,
            revision,
            target_open_time,
            candles: self.buffered.values().cloned().collect(),
        }
    }
}

fn distinct_key_allowed(existing_len: usize, key_exists: bool, maximum_successors: usize) -> bool {
    key_exists || existing_len < maximum_successors.saturating_add(1)
}

fn advance_reconciliation_page(
    pages: &mut usize,
    limits: ReconciliationLimits,
    context: ErrorContext,
) -> Result<(), ProviderError> {
    *pages = pages.checked_add(1).ok_or(ProviderError::Invariant(
        "reconciliation page count overflow",
    ))?;
    if *pages > limits.max_pages {
        return Err(ProviderError::Protocol {
            context,
            detail: limits.page_exceeded,
        });
    }
    Ok(())
}

fn gap_target_within_generation_span(
    timeframe: Timeframe,
    start: i64,
    target: i64,
    maximum_successors: usize,
) -> bool {
    if target < start {
        return true;
    }
    let Ok(maximum_successors) = i64::try_from(maximum_successors) else {
        return false;
    };
    if let Some(interval) = timeframe.fixed_millis() {
        return maximum_successors
            .checked_mul(interval)
            .and_then(|span| start.checked_add(span))
            .is_some_and(|maximum| target <= maximum);
    }
    if timeframe != Timeframe::Month1 {
        return false;
    }
    let Some(start_index) = calendar_month_index(start) else {
        return false;
    };
    let Some(target_index) = calendar_month_index(target) else {
        return false;
    };
    target_index
        .checked_sub(start_index)
        .is_some_and(|distance| distance <= maximum_successors)
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub fn gap_target_within_generation_span_for_test(
    timeframe: Timeframe,
    start: i64,
    target: i64,
    maximum_successors: usize,
) -> bool {
    gap_target_within_generation_span(timeframe, start, target, maximum_successors)
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
pub fn reconciliation_page_guard_for_test(
    pages: usize,
    maximum_pages: usize,
) -> Result<(), ProviderError> {
    let limits = ReconciliationLimits {
        max_successors: 1,
        max_pages: maximum_pages,
        span_exceeded: "span",
        page_exceeded: "Hyperliquid gap reconciliation exceeded the per-generation page limit",
        distinct_exceeded: "distinct",
    };
    let mut observed = 0;
    for _ in 0..pages {
        advance_reconciliation_page(
            &mut observed,
            limits,
            ErrorContext::operation(ErrorOperation::Reconciliation),
        )?;
    }
    Ok(())
}

#[cfg(all(feature = "test-transport", not(feature = "production-transport")))]
#[must_use]
pub fn reconciliation_distinct_key_allowed_for_test(
    existing_len: usize,
    key_exists: bool,
    maximum_successors: usize,
) -> bool {
    distinct_key_allowed(existing_len, key_exists, maximum_successors)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn continuation_uses_the_providers_lower_bound_contract() {
        let epoch = GapCursor::NextOpen(WeekStart::UnixEpoch);
        let monday = GapCursor::NextOpen(WeekStart::Monday);
        let february = 1_706_745_600_000; // 2024-02-01 UTC
        let march = 1_709_251_200_000;
        assert_eq!(
            GapCursor::AfterMillisecond.after(Timeframe::Month1, february),
            Ok(february + 1)
        );
        assert_eq!(epoch.after(Timeframe::Month1, february), Ok(march));
        assert_eq!(monday.after(Timeframe::Month1, february), Ok(march));
        assert_eq!(epoch.after(Timeframe::Week1, 0), Ok(604_800_000));
        assert_eq!(monday.after(Timeframe::Week1, 345_600_000), Ok(950_400_000));
        assert!(monday.after(Timeframe::Week1, 0).is_err());
        assert!(
            GapCursor::AfterMillisecond
                .after(Timeframe::Minute1, i64::MAX)
                .is_err()
        );
    }

    #[test]
    fn stale_first_candle_does_not_skip_validation_of_the_monthly_watermark() {
        let limits = ReconciliationLimits {
            max_successors: 1,
            max_pages: 1,
            span_exceeded: "span exceeded",
            page_exceeded: "page exceeded",
            distinct_exceeded: "distinct exceeded",
        };
        let first = Candle::from_ws(0, 1, 1.0, 1.0, 1.0, 1.0, 1.0, false).unwrap();
        let result =
            Reconciliation::new(GapGeneration(1), Timeframe::Month1, Some(1), first, limits);
        assert!(matches!(
            result,
            Err(ProviderError::Protocol {
                detail: "span exceeded",
                ..
            })
        ));
    }
}
