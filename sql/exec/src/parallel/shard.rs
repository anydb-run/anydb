//! Balanced contiguous key-range sharding for cross-core parallel scans.

/// One half-open logical key range assigned to a scan worker.
pub type ScanRange = (Vec<u8>, Vec<u8>);

/// Splits sorted disjoint ranges into balanced contiguous worker shards.
///
/// Every input range appears in exactly one shard, and shard boundaries stay
/// aligned with range boundaries so workers never overlap or reorder keys.
pub fn shard_scan_ranges(
  range_li: &[ScanRange],
  shard_cnt: usize,
) -> Vec<Vec<ScanRange>> {
  let shard_cnt = shard_cnt.max(1);
  let mut out_li = vec![Vec::new(); shard_cnt];
  if range_li.is_empty() {
    return out_li;
  }
  let range_cnt = range_li.len();
  let active_shard = shard_cnt.min(range_cnt);
  for (index, range) in range_li.iter().enumerate() {
    let shard = index * active_shard / range_cnt;
    if let Some(ranges) = out_li.get_mut(shard) {
      ranges.push(range.clone());
    }
  }
  out_li
}

/// Splits `row_cnt` rows into balanced contiguous shard row-index lists.
pub(crate) fn shard_row_li(
  row_cnt: usize,
  shard_cnt: usize,
  out_li: &mut [Vec<usize>],
) {
  for rows in out_li.iter_mut() {
    rows.clear();
  }
  let shard_cnt = shard_cnt.min(out_li.len());
  if row_cnt == 0 || shard_cnt == 0 {
    return;
  }
  let rows_per_shard = row_cnt.div_ceil(shard_cnt);
  for row in 0..row_cnt {
    let shard = (row / rows_per_shard).min(shard_cnt - 1);
    if let Some(rows) = out_li.get_mut(shard) {
      rows.push(row);
    }
  }
}
