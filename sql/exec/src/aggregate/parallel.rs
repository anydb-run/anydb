/// Folds a whole batch on the calling core, checking cancellation per row.
pub(crate) fn fold_chunk_for_parallel<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  agg_li: &[AggSpec],
  set: &[usize],
  table: &mut GroupTable,
  chunk: &DataChunk,
  ctx: &ExecContext<D, P, B>,
  mut check_row: impl FnMut(usize) -> Result<()>,
) -> Result<()> {
  let mut cfg = GroupFoldCfg {
    agg_li,
    set,
    key_buf: SmallVec::new(),
    distinct_buf: SmallVec::new(),
    raw_buf: SmallVec::new(),
  };
  let mut col_buf: Vec<Datum<'_>> = Vec::with_capacity(chunk.col_len());
  for row in 0..chunk.row_len() {
    ctx.tick(row)?;
    check_row(row)?;
    fold_group_state(&mut cfg, table, ChunkRow { chunk, row }, &mut col_buf, ctx)?;
  }
  Ok(())
}

/// Splits one input batch into contiguous row shards assigned to workers.
///
/// First-stage workers fold disjoint input shards independently, so the input
/// path never serializes on the group-key hash.
pub(crate) fn partition_chunk_rows_sharded(
  chunk: &DataChunk,
  partition_cnt: usize,
  out_li: &mut [Vec<usize>],
) -> Result<()> {
  for rows in out_li.iter_mut() {
    rows.clear();
  }
  let row_cnt = chunk.row_len();
  let partition_cnt = partition_cnt.min(out_li.len());
  if row_cnt == 0 || partition_cnt == 0 {
    return Ok(());
  }
  let rows_per_part = row_cnt.div_ceil(partition_cnt);
  for row in 0..row_cnt {
    let part = (row / rows_per_part).min(partition_cnt - 1);
    if let Some(rows) = out_li.get_mut(part) {
      rows.push(row);
    }
  }
  Ok(())
}

/// Deterministically shuffles localized groups by the hash of their group key.
pub(crate) fn partition_groups(
  group_li: GroupValueLi,
  partition_cnt: usize,
  out_li: &mut [GroupValueLi],
) -> Result<()> {
  for groups in out_li.iter_mut() {
    groups.clear();
  }
  let partition_cnt = partition_cnt.min(out_li.len()).max(1);
  let mut key_buf = SmallVec::<[u8; 32]>::new();
  let mut dense = Vec::new();
  for (value, state) in group_li {
    dense.clear();
    dense.extend(0..value.len());
    key_buf.clear();
    encode_row_key_into_small(&value, &dense, &mut key_buf)?;
    let part = (ihash::hash64(key_buf.as_slice()) % partition_cnt as u64) as usize;
    if let Some(groups) = out_li.get_mut(part) {
      groups.push((value, state));
    }
  }
  Ok(())
}

/// Merges localized groups produced by another core into a group table.
pub(crate) fn merge_group_li(table: &mut GroupTable, incoming: GroupValueLi) -> Result<()> {
  let mut key_buf = SmallVec::<[u8; 32]>::new();
  let mut dense = SmallVec::<[usize; 8]>::new();
  for (value, state) in incoming {
    key_buf.clear();
    let encoded = if let [one] = value.as_slice() {
      encode_single_key(one.as_datum(), &mut key_buf)
    } else {
      false
    };
    if !encoded {
      dense.clear();
      dense.extend(0..value.len());
      let col_li: Vec<Datum<'_>> = value.iter().map(OwnedDatum::as_datum).collect();
      encode_eq_key_col_li(&col_li, &dense, &mut key_buf)?;
    }
    if let Some(&index) = table.map.get(key_buf.as_slice())
      && let Some((_, existing)) = table.group_li.get_mut(index)
    {
      let before = existing.byte();
      existing.merge_from(state)?;
      let after = existing.byte();
      table.byte = table.byte.saturating_sub(before).saturating_add(after);
      continue;
    }
    let index = table.group_li.len();
    table.map.insert(key_buf.clone(), index);
    table.push_group(value, state);
  }
  Ok(())
}
