//! Balanced row-index sharding for cross-core parallel operators.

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
