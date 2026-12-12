//! Bounded tick and label formatting for the terminal chart.

mod utc;

pub use utc::{
    UtcLabel, UtcLabelFormat, format_utc_timestamp, select_utc_labels, select_utc_labels_indexed,
    utc_label_format,
};

const SCIENTIFIC_PRECISION_LIMIT: usize = 9;
const MAX_PRICE_STEP_COARSENINGS: usize =
    ((f64::MAX_EXP - f64::MIN_EXP) as usize + f64::MANTISSA_DIGITS as usize + 1) * 3;

#[derive(Clone, Debug, PartialEq)]
pub struct PriceTick {
    pub value: f64,
    pub label: String,
}

/// Generates bounded, finite price ticks on a 1/2/5 × 10^n grid.
///
/// Invalid or empty ranges return no ticks. All returned ticks have globally
/// distinct, nonempty labels that fit `label_width`; the 1/2/5 step is
/// coarsened or no ticks are returned.
#[must_use]
pub fn price_ticks(low: f64, high: f64, row_count: u16, label_width: u16) -> Vec<PriceTick> {
    if !low.is_finite() || !high.is_finite() || low >= high || row_count == 0 || label_width == 0 {
        return Vec::new();
    }

    let target = usize::from(row_count.clamp(2, 8));
    let span = high - low;
    if !span.is_finite() || span <= 0.0 {
        return Vec::new();
    }
    let Some(mut step) = nice_step(span / (target.saturating_sub(1) as f64)) else {
        return Vec::new();
    };
    let width = usize::from(label_width);

    // Each complete 1/2/5 cycle advances by one decimal exponent. The bound
    // covers the full finite f64 exponent range plus its subnormal mantissa;
    // numeric overflow or a failure to make progress normally terminates first.
    let mut coarsenings = 0;
    loop {
        let values = price_tick_values(low, high, step, target);
        if !values.is_empty()
            && let Some(labels) = fit_distinct_price_labels(&values, step, width)
        {
            return values
                .into_iter()
                .zip(labels)
                .map(|(value, label)| PriceTick { value, label })
                .collect();
        }
        if coarsenings == MAX_PRICE_STEP_COARSENINGS {
            break;
        }
        let Some(coarser) = next_nice_step(step) else {
            break;
        };
        step = coarser;
        coarsenings += 1;
    }
    Vec::new()
}

fn price_tick_values(low: f64, high: f64, step: f64, target: usize) -> Vec<f64> {
    let first = (low / step).ceil() * step;
    if !first.is_finite() {
        return Vec::new();
    }

    let mut values = Vec::with_capacity(target + 1);
    let mut value = first;
    while value <= high && values.len() <= target {
        if value >= low && value.is_finite() {
            let value = normalize_zero(value);
            if values.last().is_none_or(|previous| *previous < value) {
                values.push(value);
            }
        }
        let next = value + step;
        if !next.is_finite() || next <= value {
            break;
        }
        value = next;
    }
    values
}

fn nice_step(raw: f64) -> Option<f64> {
    if !raw.is_finite() || raw <= 0.0 {
        return None;
    }
    let exponent = raw.log10().floor();
    let scale = 10.0_f64.powf(exponent);
    if !scale.is_finite() || scale <= 0.0 {
        return None;
    }
    let fraction = raw / scale;
    let multiplier = if fraction <= 1.0 {
        1.0
    } else if fraction <= 2.0 {
        2.0
    } else if fraction <= 5.0 {
        5.0
    } else {
        10.0
    };
    let step = multiplier * scale;
    step.is_finite().then_some(step)
}
fn next_nice_step(step: f64) -> Option<f64> {
    if !step.is_finite() || step <= 0.0 {
        return None;
    }
    let exponent = step.log10().floor();
    let scale = 10.0_f64.powf(exponent);
    if !scale.is_finite() || scale <= 0.0 {
        return None;
    }
    let fraction = step / scale;
    let next = if fraction < 1.5 {
        2.0 * scale
    } else if fraction < 3.5 {
        5.0 * scale
    } else {
        10.0 * scale
    };
    (next.is_finite() && next > step).then_some(next)
}

fn fit_distinct_price_labels(values: &[f64], step: f64, width: usize) -> Option<Vec<String>> {
    let fixed_precision = decimal_places(step).min(SCIENTIFIC_PRECISION_LIMIT);
    for precision in fixed_precision..=SCIENTIFIC_PRECISION_LIMIT {
        let labels: Vec<_> = values
            .iter()
            .map(|value| format!("{value:.precision$}"))
            .collect();
        if labels_fit_and_are_distinct(&labels, width) {
            return Some(labels);
        }
    }
    for precision in 0..=SCIENTIFIC_PRECISION_LIMIT {
        let labels: Vec<_> = values
            .iter()
            .map(|value| format!("{value:.precision$e}"))
            .collect();
        if labels_fit_and_are_distinct(&labels, width) {
            return Some(labels);
        }
    }
    None
}

fn decimal_places(step: f64) -> usize {
    if step >= 1.0 {
        0
    } else {
        (-step.log10().floor()).max(0.0) as usize
    }
}

fn labels_fit_and_are_distinct(labels: &[String], width: usize) -> bool {
    labels
        .iter()
        .all(|label| !label.is_empty() && label.len() <= width)
        && labels
            .iter()
            .enumerate()
            .all(|(index, label)| !labels[..index].contains(label))
}

fn bounded_scientific(value: f64, width: usize) -> String {
    for precision in (0..=SCIENTIFIC_PRECISION_LIMIT).rev() {
        let candidate = format!("{value:.precision$e}");
        if candidate.len() <= width {
            return candidate;
        }
    }
    String::new()
}

fn normalize_zero(value: f64) -> f64 {
    if value == 0.0 { 0.0 } else { value }
}

/// Formats base-asset volume without changing or rescaling the stored value.
#[must_use]
pub fn format_base_volume(value: f64, width: usize) -> String {
    if !value.is_finite() || width == 0 {
        return String::new();
    }
    let magnitude = value.abs();
    for (scale, suffix) in [
        (1_000_000_000_000.0, "T"),
        (1_000_000_000.0, "B"),
        (1_000_000.0, "M"),
        (1_000.0, "K"),
    ] {
        if magnitude >= scale {
            for precision in (0..=2).rev() {
                let candidate = format!("{:.precision$}{suffix}", value / scale);
                if candidate.len() <= width {
                    return candidate;
                }
            }
            break;
        }
    }
    for precision in (0..=2).rev() {
        let candidate = format!("{value:.precision$}");
        if candidate.len() <= width {
            return candidate;
        }
    }
    bounded_scientific(value, width)
}

pub(super) fn compact_price(value: f64) -> String {
    let magnitude = value.abs();
    let mut text = if magnitude != 0.0 && !(0.0001..1_000_000_000.0).contains(&magnitude) {
        format!("{value:.6e}")
    } else {
        let decimals = if magnitude >= 1_000_000.0 {
            2
        } else if magnitude >= 1.0 {
            6
        } else {
            8
        };
        format!("{value:.decimals$}")
    };
    if !text.contains('e') && text.contains('.') {
        while text.ends_with('0') {
            text.pop();
        }
        if text.ends_with('.') {
            text.pop();
        }
    }
    if text.len() <= 14 {
        text
    } else {
        format!("{value:.6e}").chars().take(14).collect()
    }
}

#[cfg(test)]
mod tests;
