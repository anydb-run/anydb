//! Regression tests for `GV1_35` probe-side runtime filter normalization,
//! slot tracking, and budget-driven `InSet` downgrade behavior.

#[path = "../src/runtime_filter/probe.rs"]
mod probe;

use anydb_base::OwnedDatum;
use anydb_spi_type::SqlType;
use probe::{
  ProbeFilterPred, ProbeFilterValue, SlotSeen, prepare_scan_runtime_filters,
  probe_filter_matches_row, runtime_filter_range_admitted,
};

#[test]
fn inset_normalization_dedups_and_binary_searches() {
  let pred = ProbeFilterPred::InSet {
    probe_col: 0,
    sql_ty: SqlType::Int8,
    value_li: vec![
      ProbeFilterValue::Int(50),
      ProbeFilterValue::Int(-1),
      ProbeFilterValue::Int(50),
      ProbeFilterValue::Int(7),
    ],
  };
  let mut decode_slot_li = None;
  let mut filter_slot_li = Vec::new();
  let out = prepare_scan_runtime_filters(&[pred], &mut decode_slot_li, &mut filter_slot_li);
  assert_eq!(out.len(), 1);
  assert!(probe_filter_matches_row(&out, &[OwnedDatum::Int8(7)]));
  assert!(probe_filter_matches_row(&out, &[OwnedDatum::Int8(50)]));
  assert!(!probe_filter_matches_row(&out, &[OwnedDatum::Int8(8)]));
}

#[test]
fn slot_seen_tracks_high_column_slots_without_hash_map() {
  let mut seen = SlotSeen::from_slots(&[3, 70]);
  assert!(!seen.insert(3));
  assert!(!seen.insert(70));
  assert!(seen.insert(71));
  assert!(seen.insert(130));
}

#[test]
fn budget_downgrades_inset_to_range() {
  let value_li = (0..1024_i64).map(ProbeFilterValue::Int).collect();
  let pred = ProbeFilterPred::InSet {
    probe_col: 0,
    sql_ty: SqlType::Int8,
    value_li,
  };
  let mut decode_slot_li = Some(Vec::new());
  let mut filter_slot_li = vec![0];
  let out = prepare_scan_runtime_filters(&[pred], &mut decode_slot_li, &mut filter_slot_li);
  assert_eq!(out.len(), 1);
  assert!(matches!(out[0], ProbeFilterPred::Range { .. }));
  assert_eq!(decode_slot_li.as_deref(), Some([0_usize].as_slice()));
  assert_eq!(filter_slot_li, vec![0]);
}

#[test]
fn range_admission_limits_domain_coverage() {
  // Dates are always rejected: day offsets have no dense wire domain.
  assert!(!runtime_filter_range_admitted(SqlType::Date, 0));
  assert!(!runtime_filter_range_admitted(SqlType::Date, 1));
  // Int1 spans at most u8::MAX, so half the domain is 127.
  assert!(runtime_filter_range_admitted(SqlType::Int1, 127));
  assert!(!runtime_filter_range_admitted(SqlType::Int1, 128));
  // Time spans one day of microseconds, so half the domain is 43_200_000_000.
  assert!(runtime_filter_range_admitted(SqlType::Time, 43_200_000_000));
  assert!(!runtime_filter_range_admitted(
    SqlType::Time,
    43_200_000_001
  ));
  // Types without a dense domain skip the coverage check entirely.
  assert!(runtime_filter_range_admitted(SqlType::Text, u64::MAX));
}
