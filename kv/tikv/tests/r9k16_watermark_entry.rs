//! Resolved watermark drops superseded entries eagerly.

use anydb_kv::ResolvedWatermark;

/// One pinned region plus many active regions must keep the entry count
/// bounded across repeated advances.
#[test]
fn r9k16_pinned_region_keeps_entry_cnt_bounded() {
  const LAGGING: u64 = 0;
  const ACTIVE_CNT: u64 = 1000;
  let mut watermark = ResolvedWatermark::new();
  for region_id in 0..=ACTIVE_CNT {
    watermark.seed(region_id, 10);
  }
  for round in 1..=100_000u64 {
    for region_id in 1..=ACTIVE_CNT {
      watermark.observe(region_id, 10 + round);
    }
    assert_eq!(watermark.entry_cnt(), (ACTIVE_CNT + 1) as usize);
    assert_eq!(watermark.len(), (ACTIVE_CNT + 1) as usize);
    assert_eq!(watermark.min_resolved(), Some(10));
  }
  watermark.observe(LAGGING, 20);
  assert_eq!(watermark.min_resolved(), Some(20));
  assert_eq!(watermark.entry_cnt(), (ACTIVE_CNT + 1) as usize);
  watermark.prune(LAGGING);
  assert_eq!(watermark.min_resolved(), Some(10 + 100_000));
  assert_eq!(watermark.entry_cnt(), ACTIVE_CNT as usize);
}
