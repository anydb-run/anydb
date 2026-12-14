//! Incremental resolved watermark over a million regions.

use anydb_kv::ResolvedWatermark;

/// A million regions must be seeded, advanced, retained and pruned without a
/// heap rebuild or a superlinear scan.
#[test]
fn million_region_watermark_updates_incrementally() {
  const REGION_CNT: u64 = 1_000_000;
  let mut watermark = ResolvedWatermark::new();
  for region_id in 0..REGION_CNT {
    watermark.seed(region_id, 10);
  }
  assert_eq!(watermark.len(), REGION_CNT as usize);
  assert_eq!(watermark.min_resolved(), Some(10));

  // Advancing half of the regions keeps the minimum pinned by the rest.
  for region_id in (0..REGION_CNT).step_by(2) {
    watermark.observe(region_id, 20);
  }
  assert_eq!(watermark.min_resolved(), Some(10));

  // Retaining the advanced half retires the rest without rebuilding the heap.
  let kept_li: Vec<u64> = (0..REGION_CNT)
    .filter(|region_id| region_id % 2 == 0)
    .collect();
  watermark.retain(&kept_li);
  assert_eq!(watermark.len(), kept_li.len());
  assert_eq!(watermark.min_resolved(), Some(20));

  watermark.prune(0);
  assert_eq!(watermark.min_resolved(), Some(20));
}

/// A newer observation of one region supersedes its stale heap entry.
#[test]
fn newer_observation_supersedes_the_stale_heap_entry() {
  let mut watermark = ResolvedWatermark::new();
  watermark.seed(1, 5);
  watermark.seed(2, 9);
  assert_eq!(watermark.min_resolved(), Some(5));
  watermark.observe(1, 12);
  assert_eq!(watermark.min_resolved(), Some(9));
  watermark.prune(2);
  assert_eq!(watermark.min_resolved(), Some(12));
}
