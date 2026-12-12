//! Sample UTC timestamps once, then fit complete labels to the available cells.

use time::{OffsetDateTime, format_description::FormatItem, macros::format_description};

pub(super) const MIN_UTC_LABELS: usize = 4;
pub(super) const MAX_UTC_LABELS: usize = 8;
pub(super) const UTC_LABEL_GAP: usize = 1;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UtcLabelFormat {
    TimeWithSeconds,
    Time,
    MonthDayTime,
    Date,
    YearMonth,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UtcLabel {
    pub candle_index: usize,
    pub x: u16,
    pub text: String,
}

#[must_use]
pub fn utc_label_format(first_ms: i64, last_ms: i64) -> UtcLabelFormat {
    let span_ms = last_ms.saturating_sub(first_ms).unsigned_abs();
    if span_ms < 60 * 60 * 1_000 {
        UtcLabelFormat::TimeWithSeconds
    } else if span_ms < 24 * 60 * 60 * 1_000 {
        UtcLabelFormat::Time
    } else if span_ms < 90 * 24 * 60 * 60 * 1_000 {
        UtcLabelFormat::MonthDayTime
    } else if span_ms < 2 * 366 * 24 * 60 * 60 * 1_000 {
        UtcLabelFormat::Date
    } else {
        UtcLabelFormat::YearMonth
    }
}

#[must_use]
pub fn format_utc_timestamp(timestamp_ms: i64, format: UtcLabelFormat) -> Option<String> {
    let timestamp =
        OffsetDateTime::from_unix_timestamp_nanos(i128::from(timestamp_ms) * 1_000_000).ok()?;
    let description: &[FormatItem<'static>] = match format {
        UtcLabelFormat::TimeWithSeconds => format_description!("[hour]:[minute]:[second]"),
        UtcLabelFormat::Time => format_description!("[hour]:[minute]"),
        UtcLabelFormat::MonthDayTime => {
            format_description!("[month]-[day] [hour]:[minute]")
        }
        UtcLabelFormat::Date => format_description!("[year]-[month]-[day]"),
        UtcLabelFormat::YearMonth => format_description!("[year]-[month]"),
    };
    timestamp.format(description).ok()
}

/// Selects four to eight complete, non-overlapping UTC labels when the axis can
/// accommodate them, accessing only bounded candidate sets of sampled candles.
/// Labels are packed around their ideal centers with one-cell gaps.
#[must_use]
pub fn select_utc_labels_indexed<T, C>(
    count: usize,
    mut open_time_at: T,
    mut center_at: C,
    axis_x: u16,
    axis_width: u16,
) -> Vec<UtcLabel>
where
    T: FnMut(usize) -> Option<i64>,
    C: FnMut(usize) -> Option<u16>,
{
    if count == 0 || axis_width == 0 {
        return Vec::new();
    }
    let axis_start = u32::from(axis_x);
    let axis_end = axis_start + u32::from(axis_width);
    if axis_end > u32::from(u16::MAX) + 1 {
        return Vec::new();
    }
    let (Some(first_ms), Some(last_ms)) = (open_time_at(0), open_time_at(count - 1)) else {
        return Vec::new();
    };
    let format = utc_label_format(first_ms, last_ms);
    let sampled_count = MAX_UTC_LABELS.min(count);
    if sampled_count < MIN_UTC_LABELS {
        return Vec::new();
    }

    let mut samples: [TimeSample; MAX_UTC_LABELS] = Default::default();
    let samples = &mut samples[..sampled_count];
    let mut previous_center = None;
    // Format once. Narrower selections reuse these same samples so both
    // callbacks and timestamp formatting stay bounded by eight calls.
    for (position, sample) in samples.iter_mut().enumerate() {
        let index = sample_index(position, sampled_count, count);
        let timestamp = if index == 0 {
            Some(first_ms)
        } else if index == count - 1 {
            Some(last_ms)
        } else {
            open_time_at(index)
        };
        let (Some(timestamp), Some(center)) = (timestamp, center_at(index)) else {
            return Vec::new();
        };
        if previous_center.is_some_and(|previous| center < previous) {
            return Vec::new();
        }
        let Some(text) = format_utc_timestamp(timestamp, format) else {
            return Vec::new();
        };
        if !text.is_ascii() {
            return Vec::new();
        }
        *sample = TimeSample {
            index,
            center: u32::from(center),
            text,
        };
        previous_center = Some(center);
    }

    pack_labels(samples, axis_start, axis_end)
}

#[derive(Default)]
struct TimeSample {
    index: usize,
    center: u32,
    text: String,
}

// Include both ends without multiplying the entire source length by position.
fn sample_index(position: usize, count: usize, source_len: usize) -> usize {
    let intervals = count - 1;
    let span = source_len - 1;
    position * (span / intervals) + position * (span % intervals) / intervals
}

#[derive(Clone, Copy, Default)]
struct Placement {
    slot: usize,
    width: u32,
    start: u32,
}

fn pack_labels(samples: &mut [TimeSample], left: u32, right: u32) -> Vec<UtcLabel> {
    let gap = UTC_LABEL_GAP as u32;
    let mut slots = [Placement::default(); MAX_UTC_LABELS];
    for count in (MIN_UTC_LABELS..=samples.len()).rev() {
        let selected = &mut slots[..count];
        let mut occupied = gap * (count as u32 - 1);
        for (position, label) in selected.iter_mut().enumerate() {
            label.slot = sample_index(position, count, samples.len());
            label.width = samples[label.slot].text.len() as u32;
            occupied += label.width;
        }
        if occupied > right - left {
            continue;
        }

        // Push overlapping labels right, then pull any overflowing suffix
        // back left. The aggregate width check guarantees a feasible fit.
        let mut next = left;
        for label in selected.iter_mut() {
            let ideal = samples[label.slot]
                .center
                .saturating_sub(label.width / 2)
                .clamp(left, right - label.width);
            label.start = ideal.max(next);
            next = label.start + label.width + gap;
        }
        let mut end = right;
        for label in selected.iter_mut().rev() {
            label.start = label.start.min(end - label.width);
            end = label.start.saturating_sub(gap);
        }

        let mut labels = Vec::with_capacity(count);
        for label in selected {
            let Ok(x) = u16::try_from(label.start) else {
                return Vec::new();
            };
            let sample = &mut samples[label.slot];
            labels.push(UtcLabel {
                candle_index: sample.index,
                x,
                text: std::mem::take(&mut sample.text),
            });
        }
        return labels;
    }
    Vec::new()
}

/// Slice adapter for [`select_utc_labels_indexed`].
#[must_use]
pub fn select_utc_labels(
    open_times_ms: &[i64],
    centers: &[u16],
    axis_x: u16,
    axis_width: u16,
) -> Vec<UtcLabel> {
    if open_times_ms.len() != centers.len() {
        return Vec::new();
    }
    select_utc_labels_indexed(
        open_times_ms.len(),
        |index| open_times_ms.get(index).copied(),
        |index| centers.get(index).copied(),
        axis_x,
        axis_width,
    )
}
