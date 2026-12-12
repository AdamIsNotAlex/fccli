use super::utc::{MAX_UTC_LABELS, MIN_UTC_LABELS, UTC_LABEL_GAP};
use super::*;

#[test]
fn price_ticks_are_finite_monotonic_distinct_and_bounded() {
    for (low, high) in [(0.000_000_001, 0.000_000_009), (1.0e290, 1.8e290)] {
        let ticks = price_ticks(low, high, 20, 14);
        assert!(!ticks.is_empty());
        assert!(
            ticks
                .iter()
                .all(|tick| tick.value.is_finite() && tick.label.len() <= 14)
        );
        assert!(ticks.windows(2).all(|pair| pair[0].value < pair[1].value));
        assert!(ticks.iter().enumerate().all(|(index, tick)| {
            !tick.label.is_empty()
                && !ticks[..index]
                    .iter()
                    .any(|previous| previous.label.as_str() == tick.label.as_str())
        }));
        assert!(
            ticks
                .iter()
                .all(|tick| tick.value >= low && tick.value <= high)
        );
    }
}

#[test]
fn huge_narrow_ranges_coarsen_to_a_finite_fitting_tick_or_omit_it() {
    let low: f64 = 1.0e300;
    let high = low.next_up().next_up().next_up().next_up();
    let ticks = price_ticks(low, high, 8, 5);

    assert_eq!(
        ticks.len(),
        1,
        "coarsening must outlive the old 32-step cutoff"
    );
    assert!(ticks[0].value.is_finite());
    assert!((low..=high).contains(&ticks[0].value));
    assert!(!ticks[0].label.is_empty());
    assert!(ticks[0].label.len() <= 5);
    assert_eq!(ticks[0].label, "1e300");

    assert!(
        price_ticks(low, high, 8, 4).is_empty(),
        "an axis narrower than the shortest finite label must omit the tick"
    );
}

#[test]
fn empty_and_invalid_price_inputs_have_no_labels() {
    assert!(price_ticks(1.0, 1.0, 8, 14).is_empty());
    assert!(price_ticks(f64::NAN, 2.0, 8, 14).is_empty());
    assert!(price_ticks(1.0, 2.0, 0, 14).is_empty());
    assert!(price_ticks(1.0, 2.0, 8, 0).is_empty());
}

#[test]
fn volume_is_compact_bounded_and_does_not_mutate_input() {
    let value = 12_345_678.0;
    assert_eq!(format_base_volume(value, 8), "12.35M");
    assert_eq!(value, 12_345_678.0);
    assert!(format_base_volume(1.0e100, 9).len() <= 9);
    assert_eq!(format_base_volume(f64::INFINITY, 8), "");
    assert_eq!(format_base_volume(1.0, 0), "");
}

#[test]
fn utc_formats_are_exact() {
    let timestamp = 1_704_164_645_000_i64;
    assert_eq!(
        format_utc_timestamp(timestamp, UtcLabelFormat::TimeWithSeconds).as_deref(),
        Some("03:04:05")
    );
    assert_eq!(
        format_utc_timestamp(timestamp, UtcLabelFormat::Time).as_deref(),
        Some("03:04")
    );
    assert_eq!(
        format_utc_timestamp(timestamp, UtcLabelFormat::MonthDayTime).as_deref(),
        Some("01-02 03:04")
    );
    assert_eq!(
        format_utc_timestamp(timestamp, UtcLabelFormat::Date).as_deref(),
        Some("2024-01-02")
    );
    assert_eq!(
        format_utc_timestamp(timestamp, UtcLabelFormat::YearMonth).as_deref(),
        Some("2024-01")
    );
}

#[test]
fn utc_selection_is_whole_nonoverlapping_and_omits_when_too_narrow() {
    let times: Vec<_> = (0..9)
        .map(|index| 1_704_164_645_000 + index * 60_000)
        .collect();
    let centers: Vec<_> = (0..9).map(|index| 5 + index * 12).collect();
    let labels = select_utc_labels(&times, &centers, 0, 110);
    assert!((4..=8).contains(&labels.len()));
    assert!(
        labels.windows(2).all(|pair| {
            u32::from(pair[0].x) + pair[0].text.len() as u32 <= u32::from(pair[1].x)
        })
    );
    assert!(
        labels
            .iter()
            .all(|label| u32::from(label.x) + label.text.len() as u32 <= 110)
    );
    assert!(select_utc_labels(&times, &centers, 0, 20).is_empty());
    assert!(select_utc_labels(&[], &[], 0, 100).is_empty());
}

#[test]
fn indexed_utc_selection_samples_at_most_eight_candles() {
    use std::cell::Cell;

    let count = 1_000_000;
    let time_accesses = Cell::new(0);
    let center_accesses = Cell::new(0);
    let labels = select_utc_labels_indexed(
        count,
        |index| {
            time_accesses.set(time_accesses.get() + 1);
            Some(1_704_164_645_000 + i64::try_from(index).ok()? * 60_000)
        },
        |index| {
            center_accesses.set(center_accesses.get() + 1);
            let scaled = 5 + index * 100 / (count - 1);
            u16::try_from(scaled).ok()
        },
        0,
        110,
    );

    assert!((MIN_UTC_LABELS..=MAX_UTC_LABELS).contains(&labels.len()));
    assert!(time_accesses.get() <= MAX_UTC_LABELS);
    assert!(center_accesses.get() <= MAX_UTC_LABELS);
}

#[test]
fn slice_utc_selector_is_only_an_indexed_adapter() {
    let times: Vec<_> = (0..9)
        .map(|index| 1_704_164_645_000 + index * 60_000)
        .collect();
    let centers: Vec<_> = (0..9).map(|index| 5 + index * 12).collect();

    assert_eq!(
        select_utc_labels(&times, &centers, 0, 110),
        select_utc_labels_indexed(
            times.len(),
            |index| times.get(index).copied(),
            |index| centers.get(index).copied(),
            0,
            110,
        )
    );
    assert!(select_utc_labels(&times, &centers[..8], 0, 110).is_empty());
}

#[test]
fn utc_selection_keeps_edge_labels_whole_when_four_fit() {
    let times: Vec<_> = (0..5)
        .map(|index| 1_704_164_645_000 + index * 1_000)
        .collect();
    let centers = [0, 9, 18, 27, 35];
    let labels = select_utc_labels(&times, &centers, 0, 36);

    assert_eq!(
        labels
            .iter()
            .map(|label| (label.candle_index, label.x, label.text.as_str()))
            .collect::<Vec<_>>(),
        [
            (0, 0, "03:04:05"),
            (1, 9, "03:04:06"),
            (2, 18, "03:04:07"),
            (4, 28, "03:04:09"),
        ]
    );
}

#[test]
fn utc_selection_packs_actual_signed_year_widths() {
    use time::{Date, Month};

    let start = Date::from_calendar_date(-1, Month::January, 1)
        .expect("supported negative year")
        .midnight()
        .assume_utc()
        .unix_timestamp()
        * 1_000;
    let end = Date::from_calendar_date(2_001, Month::January, 1)
        .expect("supported positive year")
        .midnight()
        .assume_utc()
        .unix_timestamp()
        * 1_000;
    let span = end - start;
    let times: Vec<_> = (0_i64..8).map(|index| start + span * index / 7).collect();
    let centers: Vec<_> = (0_u16..8).map(|index| 5 + index * 10).collect();

    let labels = select_utc_labels(&times, &centers, 0, 64);

    assert!(labels.len() >= MIN_UTC_LABELS);
    assert!(labels.iter().any(|label| label.text.starts_with('-')));
    assert!(labels.iter().any(|label| label.text.len() == 8));
    assert!(labels.windows(2).all(|pair| {
        u32::from(pair[0].x) + pair[0].text.len() as u32 + UTC_LABEL_GAP as u32
            <= u32::from(pair[1].x)
    }));
    assert!(
        labels
            .iter()
            .all(|label| { u32::from(label.x) + label.text.len() as u32 <= 64 })
    );
}

#[test]
fn utc_selection_accepts_exclusive_axis_end_65536_and_rejects_overflow() {
    let times: Vec<_> = (0..5)
        .map(|index| 1_704_164_645_000 + index * 1_000)
        .collect();
    let boundary_centers = [65_500, 65_509, 65_518, 65_527, 65_535];
    let labels = select_utc_labels(&times, &boundary_centers, 65_500, 36);

    assert_eq!(labels.len(), 4);
    assert_eq!(labels.first().map(|label| label.x), Some(65_500));
    assert_eq!(labels.last().map(|label| label.x), Some(65_528));
    assert!(
        labels
            .iter()
            .all(|label| { u32::from(label.x) + label.text.len() as u32 <= 65_536 })
    );

    assert!(select_utc_labels(&times, &boundary_centers, 65_535, 2).is_empty());
    assert!(select_utc_labels(&times, &boundary_centers, 65_535, u16::MAX).is_empty());
}

#[test]
fn utc_selection_uses_axis_coordinates_for_nonzero_origins() {
    let times: Vec<_> = (0..5)
        .map(|index| 1_704_164_645_000 + index * 1_000)
        .collect();
    let centers = [7, 16, 25, 34, 42];
    let labels = select_utc_labels(&times, &centers, 7, 36);

    assert_eq!(
        labels
            .iter()
            .map(|label| (label.candle_index, label.x, label.text.as_str()))
            .collect::<Vec<_>>(),
        [
            (0, 7, "03:04:05"),
            (1, 16, "03:04:06"),
            (2, 25, "03:04:07"),
            (4, 35, "03:04:09"),
        ]
    );
    assert!(
        labels.windows(2).all(|pair| {
            u32::from(pair[0].x) + pair[0].text.len() as u32 <= u32::from(pair[1].x)
        })
    );
    assert!(labels.iter().all(|label| {
        u32::from(label.x) >= 7 && u32::from(label.x) + label.text.len() as u32 <= 43
    }));
}
