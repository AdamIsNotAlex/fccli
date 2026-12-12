//! Mutation reports retain exact old-to-new indices without allocating a
//! full map for an append, a replacement or a single suffix shift.

use super::Candle;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MutationKind {
    Inserted,
    Replaced,
    Unchanged,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ResolvedMutation {
    pub open_time: i64,
    pub final_index: usize,
    pub kind: MutationKind,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum IndexMapping {
    Identity {
        len: usize,
    },
    ShiftSuffix {
        len: usize,
        from: usize,
        delta: isize,
    },
    Explicit(Vec<usize>),
}

impl IndexMapping {
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Identity { len } | Self::ShiftSuffix { len, .. } => *len,
            Self::Explicit(indices) => indices.len(),
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[must_use]
    pub fn map(&self, old_index: usize) -> Option<usize> {
        match self {
            Self::Identity { len } => (old_index < *len).then_some(old_index),
            Self::ShiftSuffix { len, from, delta } => {
                if old_index >= *len {
                    return None;
                }
                if old_index < *from {
                    return Some(old_index);
                }
                old_index.checked_add_signed(*delta)
            }
            Self::Explicit(indices) => indices.get(old_index).copied(),
        }
    }
}

// Most changes leave old indices unchanged or shift just one suffix. Expand
// only after observing a second, different shift. Each old index is visited
// exactly once, in order, by CandleSeries::merge_batch.
impl IndexMapping {
    pub(super) fn observe(&mut self, old: usize, new: usize) {
        match self {
            Self::Explicit(indices) => {
                debug_assert_eq!(indices.len(), old);
                indices.push(new);
            }
            _ if self.map(old) == Some(new) => {}
            Self::Identity { len } => {
                let shift = new
                    .checked_sub(old)
                    .expect("a merge cannot remove existing candles");
                *self = Self::ShiftSuffix {
                    len: *len,
                    from: old,
                    delta: isize::try_from(shift).expect("index delta fits in isize"),
                };
            }
            Self::ShiftSuffix { len, .. } => {
                let mut indices = Vec::with_capacity(*len);
                indices.extend((0..old).map(|i| self.map(i).expect("previously mapped index")));
                indices.push(new);
                *self = Self::Explicit(indices);
            }
        }
    }

    pub(super) fn insertion(len: usize, index: usize) -> Self {
        if len == index {
            Self::Identity { len }
        } else {
            Self::ShiftSuffix {
                len,
                from: index,
                delta: 1,
            }
        }
    }
}

impl ResolvedMutation {
    // Compare after REST adjacency has been recomputed. A duplicate input
    // may leave an authoritative candle completely unchanged.
    pub(super) fn resolve(final_index: usize, previous: Option<&Candle>, current: &Candle) -> Self {
        let kind = match previous {
            None => MutationKind::Inserted,
            Some(previous) if previous == current => MutationKind::Unchanged,
            Some(_) => MutationKind::Replaced,
        };
        Self {
            open_time: current.open_time(),
            final_index,
            kind,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MutationSummary {
    pub inserted: usize,
    pub replaced: usize,
    pub unchanged: usize,
    pub old_to_new: IndexMapping,
    pub resolved: Vec<ResolvedMutation>,
    pub empty_input: bool,
    pub duplicate_only: bool,
    pub no_progress: bool,
}

impl MutationSummary {
    pub(super) fn from_changes(
        old_to_new: IndexMapping,
        changes: impl IntoIterator<Item = ResolvedMutation>,
    ) -> Self {
        let (mut inserted, mut replaced, mut unchanged) = (0, 0, 0);
        let resolved: Vec<_> = changes
            .into_iter()
            .inspect(|change| match change.kind {
                MutationKind::Inserted => inserted += 1,
                MutationKind::Replaced => replaced += 1,
                MutationKind::Unchanged => unchanged += 1,
            })
            .collect();
        let empty_input = resolved.is_empty();
        Self {
            inserted,
            replaced,
            unchanged,
            old_to_new,
            resolved,
            empty_input,
            duplicate_only: !empty_input && inserted == 0 && replaced == 0,
            no_progress: inserted == 0,
        }
    }

    pub(crate) const fn changed(&self) -> bool {
        self.inserted != 0 || self.replaced != 0
    }
}
