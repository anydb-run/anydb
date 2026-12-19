//! Boundary pruning behavior of the resolved watermark heap.

use anydb_kv::ResolvedWatermark;

#[test]
fn prune_first_middle_last_and_only_keeps_watermark_consistent() {
  let mut watermark = ResolvedWatermark::new();
  for (region_id, ts) in [(1, 10), (2, 20), (3, 30), (4, 40), (5, 50)] {
    watermark.seed(region_id, ts);
  }

  // Removing the heap minimum promotes the next region.
  watermark.prune(1);
  assert_eq!(watermark.len(), 4);
  assert_eq!(watermark.entry_cnt(), 4);
  assert_eq!(watermark.min_resolved(), Some(20));
  watermark.observe_existing(1, 100);
  assert_eq!(watermark.len(), 4);
  assert_eq!(watermark.min_resolved(), Some(20));

  // Removing a middle slot compacts the node slab and reverse lookup.
  watermark.prune(3);
  assert_eq!(watermark.len(), 3);
  assert_eq!(watermark.entry_cnt(), 3);
  assert_eq!(watermark.min_resolved(), Some(20));
  watermark.observe_existing(3, 200);
  assert_eq!(watermark.len(), 3);
  assert_eq!(watermark.min_resolved(), Some(20));

  // Removing the tail node leaves the previous slots intact.
  watermark.prune(5);
  assert_eq!(watermark.len(), 2);
  assert_eq!(watermark.entry_cnt(), 2);
  assert_eq!(watermark.min_resolved(), Some(20));

  // Advancing survivors verifies heap positions and reverse lookup agree.
  watermark.observe(2, 30);
  assert_eq!(watermark.min_resolved(), Some(30));
  watermark.observe(4, 50);
  assert_eq!(watermark.min_resolved(), Some(30));
  watermark.observe(2, 60);
  assert_eq!(watermark.min_resolved(), Some(50));

  // Removing the last remaining node empties the watermark.
  watermark.prune(2);
  assert_eq!(watermark.len(), 1);
  assert_eq!(watermark.entry_cnt(), 1);
  assert_eq!(watermark.min_resolved(), Some(50));
  watermark.prune(4);
  assert!(watermark.is_empty());
  assert_eq!(watermark.entry_cnt(), 0);
  assert_eq!(watermark.min_resolved(), None);

  // Repeated revocation is a no-op.
  watermark.prune(4);
  assert!(watermark.is_empty());
  assert_eq!(watermark.min_resolved(), None);
}

#[test]
fn prune_any_slot_keeps_heap_and_reverse_lookup_consistent() {
  const ENTRY_LI: [(u64, u64); 6] = [
    (10, 50),
    (20, 10),
    (30, 70),
    (40, 20),
    (50, 60),
    (60, 30),
  ];

  for removed in ENTRY_LI.map(|(region_id, _)| region_id) {
    let mut watermark = ResolvedWatermark::new();
    for (region_id, ts) in ENTRY_LI {
      watermark.seed(region_id, ts);
    }
    watermark.prune(removed);

    let mut remaining: Vec<(u64, u64)> = ENTRY_LI
      .into_iter()
      .filter(|(region_id, _)| *region_id != removed)
      .collect();
    assert_eq!(watermark.len(), remaining.len());
    assert_eq!(watermark.entry_cnt(), remaining.len());
    let expected_min = remaining.iter().map(|(_, ts)| *ts).min();
    assert_eq!(watermark.min_resolved(), expected_min);

    // A retired region must not resurrect through a late resolution.
    watermark.observe_existing(removed, u64::MAX);
    assert_eq!(watermark.len(), remaining.len());
    assert_eq!(watermark.min_resolved(), expected_min);

    // Advancing every survivor checks heap order and slot reverse lookup.
    for index in 0..remaining.len() {
      let ts = 100 + index as u64;
      watermark.observe(remaining[index].0, ts);
      remaining[index].1 = ts;
      let expected = remaining.iter().map(|(_, ts)| *ts).min();
      assert_eq!(watermark.min_resolved(), expected);
    }
    assert_eq!(watermark.entry_cnt(), remaining.len());
    watermark.prune(removed);
    assert_eq!(watermark.len(), remaining.len());
  }
}

#[test]
fn retired_region_reregisters_and_advances_watermark() {
  let mut watermark = ResolvedWatermark::new();
  watermark.seed(1, 5);
  watermark.seed(2, 9);

  // Retiring one active region through retain drops its stale minimum.
  watermark.retain(&[2]);
  assert_eq!(watermark.len(), 1);
  assert_eq!(watermark.entry_cnt(), 1);
  assert_eq!(watermark.min_resolved(), Some(9));
  watermark.observe_existing(1, 20);
  assert_eq!(watermark.len(), 1);
  assert_eq!(watermark.min_resolved(), Some(9));

  // A region registered after the feed stopped is seeded at the checkpoint.
  watermark.seed(1, 9);
  assert_eq!(watermark.len(), 2);
  assert_eq!(watermark.entry_cnt(), 2);
  assert_eq!(watermark.min_resolved(), Some(9));
  watermark.observe(2, 12);
  assert_eq!(watermark.min_resolved(), Some(9));
  watermark.observe(1, 15);
  assert_eq!(watermark.min_resolved(), Some(12));
  watermark.observe(2, 18);
  assert_eq!(watermark.min_resolved(), Some(15));
}
