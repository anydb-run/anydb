use flat_ht::{ChainCursor, FlatGroupTable, FlatMultiMap, match_byte, match_byte_scalar};

fn splitmix(x: u64) -> u64 {
  let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
  z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
  z ^ (z >> 31)
}

#[test]
fn simd_match_byte_parity() {
  let group = [
    0x80, 0x01, 0x7F, 0x80, 0x01, 0x42, 0x00, 0x7F, 0x80, 0x11, 0x22, 0x01, 0x80, 0x7F, 0x33, 0x00,
  ];
  for needle in 0..=255u8 {
    assert_eq!(
      match_byte(&group, needle),
      match_byte_scalar(&group, needle)
    );
  }
}

#[test]
fn multimap_chains_growth_and_collisions() {
  let mut map = FlatMultiMap::new(0);
  let mut batch = Vec::new();
  for i in 0..50_000u64 {
    if i % 17 == 0 {
      batch.push(None);
    } else {
      batch.push(Some(splitmix(i % 2_000)));
    }
  }
  map.push_many(&batch).unwrap();
  assert_eq!(map.len(), batch.len());

  for key_id in 0..2_000u64 {
    let h = splitmix(key_id);
    let actual: Vec<u32> = map.probe(h).collect();
    let expected: Vec<u32> = batch
      .iter()
      .enumerate()
      .rev()
      .filter_map(|(idx, opt)| (*opt == Some(h)).then_some(idx as u32))
      .collect();
    assert_eq!(actual, expected);
  }

  let query_li: Vec<u64> = (0..100).map(splitmix).collect();
  let mut out = vec![None; 100];
  map.probe_batch(&query_li, &mut out);
  for (i, &h) in query_li.iter().enumerate() {
    assert_eq!(out[i], map.lookup(h));
  }

  map.clear();
  assert!(map.is_empty());
  assert_eq!(map.distinct_len(), 0);
  assert_eq!(map.lookup(splitmix(1)), None);
}

#[test]
fn group_table_distinct_and_collisions() {
  let mut tab = FlatGroupTable::new(4);
  let mut key_li: Vec<u64> = Vec::new();
  // Force identical H2 fingerprints across colliding hashes to exercise full equality checks.
  for i in 0..1_000u64 {
    let h = i;
    let (gid, inserted) = tab
      .find_or_insert(h, |id| key_li[id as usize] == i)
      .unwrap();
    assert!(inserted);
    assert_eq!(gid as usize, key_li.len());
    key_li.push(i);
  }
  for i in 0..1_000u64 {
    let (gid, inserted) = tab
      .find_or_insert(i, |id| key_li[id as usize] == i)
      .unwrap();
    assert!(!inserted);
    assert_eq!(gid as usize, i as usize);
    assert_eq!(tab.find(i, |id| key_li[id as usize] == i), Some(gid));
  }
  assert_eq!(tab.len(), 1_000);
  assert_eq!(tab.find(999_999, |_| true), None);
}

#[test]
fn multimap_cross_batch_cursor_matches_full_chain_across_yields() {
  let mut map = FlatMultiMap::new(16);
  let h_hot = splitmix(7);
  let h_cold = splitmix(8);
  let batch1 = [Some(h_hot), Some(h_cold), Some(h_hot), None, Some(h_hot)];
  let batch2 = [Some(h_hot), Some(h_cold), Some(h_hot)];
  map.push_many(&batch1).unwrap();
  map.push_many(&batch2).unwrap();

  let expected: Vec<u32> = map.probe(h_hot).collect();
  assert_eq!(expected, vec![7, 5, 4, 2, 0]);

  let mut cursor = map.chain_cursor(h_hot);
  let mut resumed = Vec::new();
  // Yield two rows per simulated output batch and resume with a detached cursor.
  while !cursor.is_done() {
    let mut batch_out = Vec::with_capacity(2);
    for _ in 0..2 {
      if let Some(row) = cursor.next_in(&map) {
        batch_out.push(row);
      }
    }
    resumed.extend(batch_out);
  }
  assert_eq!(resumed, expected);
  assert_eq!(cursor.current(), None);
  assert_eq!(ChainCursor::empty().next_in(&map), None);

  // Mid-chain resumption via chain_from matches tail exactly.
  let tail: Vec<u32> = map.chain_from(resumed[1]).collect();
  assert_eq!(tail, vec![5, 4, 2, 0]);
}

#[test]
fn release_and_clear_isolate_stale_cursors_even_after_larger_reuse() {
  let est_map = FlatMultiMap::estimate_heap_bytes(500);
  let mut map = FlatMultiMap::new(500);
  assert!(map.heap_bytes() >= est_map);

  map
    .push_many(&[Some(splitmix(1)), Some(splitmix(2))])
    .unwrap();
  let mut stale_empty = map.chain_cursor(splitmix(1));
  let mut stale_reused = map.chain_cursor(splitmix(2));
  map.release();
  assert_eq!(map.heap_bytes(), 0);
  assert_eq!(map.lookup(splitmix(1)), None);
  assert_eq!(stale_empty.next_in(&map), None);

  // Re-populate more rows than stale_reused's previous row index (`1`): epoch guard must still reject.
  map
    .push_many(&[
      Some(splitmix(3)),
      Some(splitmix(3)),
      Some(splitmix(4)),
      Some(splitmix(5)),
    ])
    .unwrap();
  assert!(map.heap_bytes() > 0);
  assert_eq!(stale_reused.next_in(&map), None);
  assert!(stale_reused.is_done());
  assert_eq!(map.probe(splitmix(3)).collect::<Vec<_>>(), vec![1, 0]);

  let mut stale_after_clear = map.chain_cursor(splitmix(3));
  map.clear();
  map
    .push_many(&[Some(splitmix(6)), Some(splitmix(7)), Some(splitmix(6))])
    .unwrap();
  assert_eq!(stale_after_clear.next_in(&map), None);
  assert_eq!(map.probe(splitmix(6)).collect::<Vec<_>>(), vec![2, 0]);

  let est_group = FlatGroupTable::estimate_heap_bytes(500);
  let mut tab = FlatGroupTable::new(500);
  assert!(tab.heap_bytes() >= est_group);
  let (g0, ins0) = tab.find_or_insert(splitmix(10), |_| false).unwrap();
  assert_eq!((g0, ins0), (0, true));
  tab.release();
  assert_eq!(tab.heap_bytes(), 0);
  assert_eq!(tab.find(splitmix(10), |_| true), None);

  let (g_new, ins_new) = tab.find_or_insert(splitmix(11), |_| false).unwrap();
  assert_eq!((g_new, ins_new), (0, true));
  assert!(tab.heap_bytes() > 0);
}

#[test]
fn extreme_hint_estimation_never_overflows() {
  for hint in [
    0usize,
    1,
    14,
    usize::MAX / 16,
    usize::MAX / 8,
    usize::MAX / 7,
    usize::MAX - 1,
    usize::MAX,
  ] {
    let map_est = FlatMultiMap::estimate_heap_bytes(hint);
    let map_peak = FlatMultiMap::estimate_peak_byte(hint);
    let grp_est = FlatGroupTable::estimate_heap_bytes(hint);
    assert!(map_est > 0);
    assert!(map_peak >= map_est);
    assert!(grp_est > 0);
    assert!(map_est >= grp_est);
  }
}

#[test]
fn peak_byte_estimation_bounds_growth_and_zero_push() {
  let mut map = FlatMultiMap::new(4);
  assert_eq!(map.peak_after_push_byte(0), map.heap_bytes());
  assert_eq!(
    FlatMultiMap::new(0).peak_after_push_byte(64),
    FlatMultiMap::estimate_heap_bytes(64)
  );
  let initial_peak = map.peak_after_push_byte(8);
  assert!(initial_peak >= map.heap_bytes());

  let batch: Vec<Option<u64>> = (0..100).map(|i| Some(splitmix(i))).collect();
  let grow_peak = map.peak_after_push_byte(batch.len());
  map.push_many(&batch).unwrap();
  assert!(grow_peak >= map.heap_bytes());

  map.release();
  assert_eq!(map.peak_after_push_byte(0), 0);
  let after_release_peak = map.peak_after_push_byte(batch.len());
  assert!(after_release_peak >= FlatMultiMap::estimate_heap_bytes(batch.len()));
  map.push_many(&batch).unwrap();
  assert!(after_release_peak >= map.heap_bytes());

  // Extreme add_rows must saturate cleanly without overflow.
  assert!(map.peak_after_push_byte(usize::MAX) >= map.heap_bytes());
}
