//! Ordered candle storage, finality resolution and view index mappings.

use std::{collections::VecDeque, ops::Range, sync::Arc};

use super::{Candle, FinalityAuthority, RestFinality, Timeframe};

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("candle series replacement is only valid during empty-series initialization")]
pub struct CandleSeriesInitializationError;

mod mutation;
pub use mutation::{IndexMapping, MutationKind, MutationSummary, ResolvedMutation};

#[derive(Clone, Debug, PartialEq)]
pub struct CandleSeries {
    timeframe: Timeframe,
    candles: VecDeque<Candle>,
}

impl CandleSeries {
    #[must_use]
    pub const fn new(timeframe: Timeframe) -> Self {
        Self {
            timeframe,
            candles: VecDeque::new(),
        }
    }

    #[must_use]
    pub const fn timeframe(&self) -> Timeframe {
        self.timeframe
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.candles.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.candles.is_empty()
    }

    #[must_use]
    pub fn get(&self, index: usize) -> Option<&Candle> {
        self.candles.get(index)
    }

    #[must_use]
    pub fn range(&self, range: Range<usize>) -> Option<impl Iterator<Item = &Candle>> {
        (range.start <= range.end && range.end <= self.len()).then(|| {
            self.candles
                .iter()
                .skip(range.start)
                .take(range.end - range.start)
        })
    }

    #[must_use]
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &Candle> + ExactSizeIterator {
        self.candles.iter()
    }
    /// Consumes the series and moves its candles into shared contiguous storage.
    #[must_use]
    pub fn into_arc(self) -> Arc<[Candle]> {
        Arc::from(self.candles.into_iter().collect::<Vec<_>>())
    }

    #[must_use]
    pub fn oldest_open_time(&self) -> Option<i64> {
        self.candles.front().map(Candle::open_time)
    }

    #[must_use]
    pub fn newest_open_time(&self) -> Option<i64> {
        self.candles.back().map(Candle::open_time)
    }

    #[must_use]
    pub fn index_of_open_time(&self, open_time: i64) -> Option<usize> {
        self.candles
            .binary_search_by_key(&open_time, Candle::open_time)
            .ok()
    }

    #[must_use]
    pub fn candle_at_open_time(&self, open_time: i64) -> Option<&Candle> {
        self.index_of_open_time(open_time)
            .and_then(|index| self.candles.get(index))
    }

    #[must_use]
    pub fn is_contiguous(&self) -> bool {
        self.is_range_contiguous(0..self.len())
    }

    #[must_use]
    pub fn is_range_contiguous(&self, range: Range<usize>) -> bool {
        let Some(candles) = self.range(range) else {
            return false;
        };
        let mut candles = candles.peekable();
        let Some(mut previous) = candles.next() else {
            return true;
        };
        candles.all(|next| {
            let contiguous =
                self.timeframe.successor(previous.open_time()) == Some(next.open_time());
            previous = next;
            contiguous
        })
    }

    #[must_use]
    pub fn is_contiguous_through(&self, start_open_time: i64, end_open_time: i64) -> bool {
        let (Some(start), Some(end)) = (
            self.index_of_open_time(start_open_time),
            self.index_of_open_time(end_open_time),
        ) else {
            return false;
        };
        start <= end && self.is_range_contiguous(start..end.saturating_add(1))
    }

    pub fn replace(
        &mut self,
        candles: Vec<Candle>,
    ) -> Result<MutationSummary, CandleSeriesInitializationError> {
        if !self.candles.is_empty() {
            return Err(CandleSeriesInitializationError);
        }
        Ok(self.initialize(candles))
    }

    #[must_use]
    pub fn merge(&mut self, candles: Vec<Candle>) -> MutationSummary {
        if candles.len() == 1 {
            return self.upsert(candles.into_iter().next().expect("length checked"));
        }
        self.merge_batch(candles)
    }

    #[must_use]
    pub fn prepend(&mut self, candles: Vec<Candle>) -> MutationSummary {
        self.merge(candles)
    }

    #[must_use]
    pub fn upsert(&mut self, candle: Candle) -> MutationSummary {
        self.upsert_one(candle)
    }

    #[must_use]
    pub fn append(&mut self, candle: Candle) -> MutationSummary {
        self.upsert_one(candle)
    }

    fn initialize(&mut self, mut input: Vec<Candle>) -> MutationSummary {
        normalize_input(&mut input);
        self.candles = input.into();
        let indices = 0..self.candles.len();
        recompute_rest_adjacency(self.timeframe, &mut self.candles, indices);
        let changes = self
            .candles
            .iter()
            .enumerate()
            .map(|(index, candle)| ResolvedMutation::resolve(index, None, candle));
        MutationSummary::from_changes(IndexMapping::Identity { len: 0 }, changes)
    }

    // The usual live update appends or replaces the newest candle. Avoid a
    // full merge, and only reconsider a predecessor when its successor appears.
    fn upsert_one(&mut self, candidate: Candle) -> MutationSummary {
        let len = self.candles.len();
        let open = candidate.open_time();
        let position = match self.candles.back() {
            Some(newest) if open > newest.open_time() => Err(len),
            Some(newest) if open == newest.open_time() => Ok(len - 1),
            _ => self.candles.binary_search_by_key(&open, Candle::open_time),
        };
        let (index, previous, mapping) = match position {
            Ok(index) => {
                let current = self.candles[index].clone();
                self.candles[index] = merge_equal(&current, candidate);
                recompute_rest_adjacency(self.timeframe, &mut self.candles, [index]);
                (index, Some(current), IndexMapping::Identity { len })
            }
            Err(index) => {
                let predecessor = self.predecessor_index(open);
                if index == len {
                    self.candles.push_back(candidate);
                } else if index == 0 {
                    self.candles.push_front(candidate);
                } else {
                    self.candles.insert(index, candidate);
                }
                let affected = predecessor.into_iter().chain([index]);
                recompute_rest_adjacency(self.timeframe, &mut self.candles, affected);
                (index, None, IndexMapping::insertion(len, index))
            }
        };
        let change = ResolvedMutation::resolve(index, previous.as_ref(), &self.candles[index]);
        MutationSummary::from_changes(mapping, [change])
    }

    fn predecessor_index(&self, open: i64) -> Option<usize> {
        let previous = self.timeframe.predecessor(open)?;
        if self
            .candles
            .back()
            .is_some_and(|last| last.open_time() == previous)
        {
            Some(self.candles.len() - 1)
        } else {
            self.index_of_open_time(previous)
        }
    }

    fn merge_batch(&mut self, mut input: Vec<Candle>) -> MutationSummary {
        let len = self.candles.len();
        let mut mapping = IndexMapping::Identity { len };
        if input.is_empty() {
            return MutationSummary::from_changes(mapping, []);
        }
        normalize_input(&mut input);
        let mut old = std::mem::take(&mut self.candles)
            .into_iter()
            .enumerate()
            .peekable();
        let mut merged = VecDeque::with_capacity(len + input.len());
        let mut changes = Vec::with_capacity(input.len());
        for candidate in input {
            let open = candidate.open_time();
            while let Some((index, candle)) = old.next_if(|(_, c)| c.open_time() < open) {
                mapping.observe(index, merged.len());
                merged.push_back(candle);
            }

            let index = merged.len();
            let previous =
                old.next_if(|(_, c)| c.open_time() == open)
                    .map(|(old_index, current)| {
                        mapping.observe(old_index, index);
                        current
                    });
            let candle = match &previous {
                Some(current) => merge_equal(current, candidate),
                None => candidate,
            };
            merged.push_back(candle);
            changes.push((index, previous));
        }
        for (index, candle) in old {
            mapping.observe(index, merged.len());
            merged.push_back(candle);
        }
        debug_assert_eq!(mapping.len(), len);

        self.candles = merged;
        self.recheck_batch_adjacency(&changes);
        let resolved = changes.into_iter().map(|(index, previous)| {
            ResolvedMutation::resolve(index, previous.as_ref(), &self.candles[index])
        });
        MutationSummary::from_changes(mapping, resolved)
    }

    // A REST row closes when its exact successor is present. Rows outside
    // the interval grid may lie between them, so use a second sorted cursor.
    fn recheck_batch_adjacency(&mut self, changes: &[(usize, Option<Candle>)]) {
        let mut affected = Vec::with_capacity(changes.len().saturating_mul(2));
        affected.extend(changes.iter().map(|(index, _)| *index));
        let mut accepted = changes
            .iter()
            .map(|(index, _)| self.candles[*index].open_time())
            .peekable();
        for (index, candle) in self.candles.iter().enumerate() {
            let Some(successor) = self.timeframe.successor(candle.open_time()) else {
                continue;
            };
            while accepted.next_if(|&open| open < successor).is_some() {}
            if accepted.peek() == Some(&successor) {
                affected.push(index);
            }
        }
        affected.sort_unstable();
        affected.dedup();
        recompute_rest_adjacency(self.timeframe, &mut self.candles, affected);
    }
}

// Stable sorting preserves arrival order for updates with the same open.
// dedup_by passes the later row first and retains the earlier storage slot.
fn normalize_input(input: &mut Vec<Candle>) {
    input.sort_by_key(Candle::open_time);
    input.dedup_by(|later, current| {
        if current.open_time() != later.open_time() {
            return false;
        }
        if current
            .authority()
            .accepts(later.authority(), RestFinality::Recompute)
        {
            std::mem::swap(later, current);
        }
        true
    });
}

fn merge_equal(current: &Candle, candidate: Candle) -> Candle {
    if current
        .authority()
        .accepts(candidate.authority(), RestFinality::Recompute)
    {
        candidate
    } else {
        current.clone()
    }
}

fn recompute_rest_adjacency(
    timeframe: Timeframe,
    candles: &mut VecDeque<Candle>,
    affected: impl IntoIterator<Item = usize>,
) {
    let mut search_index = 0;
    for index in affected {
        if candles[index].authority().is_authoritative() {
            continue;
        }
        let expected = timeframe.successor(candles[index].open_time());
        search_index = search_index.max(index.saturating_add(1));
        while search_index < candles.len()
            && expected.is_some_and(|open_time| candles[search_index].open_time() < open_time)
        {
            search_index += 1;
        }
        let has_successor = expected.is_some_and(|open_time| {
            candles
                .get(search_index)
                .is_some_and(|candidate| candidate.open_time() == open_time)
        });
        candles[index].authority = if has_successor {
            FinalityAuthority::RestProvisionalClosed
        } else {
            FinalityAuthority::RestProvisionalOpen
        };
    }
}
