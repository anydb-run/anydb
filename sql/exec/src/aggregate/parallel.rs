/// Folds a whole batch on the calling core, checking cancellation per row.
pub(crate) fn fold_chunk_for_parallel<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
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
    fold_group_state(
      &mut cfg,
      table,
      ChunkRow { chunk, row },
      &mut col_buf,
      ctx,
    )?;
  }
  Ok(())
}

/// Partitions the selected rows of one batch by the hash of their group key.
pub(crate) fn partition_chunk_rows(
  chunk: &DataChunk,
  set: &[usize],
  partition_cnt: usize,
  out_li: &mut [Vec<usize>],
) -> Result<()> {
  for rows in out_li.iter_mut() {
    rows.clear();
  }
  let partition_cnt = partition_cnt.max(1);
  let mut col_buf: Vec<Datum<'_>> = Vec::with_capacity(chunk.col_len());
  let mut key_buf = SmallVec::<[u8; 32]>::new();
  let mut raw_buf = SmallVec::<[u8; 64]>::new();
  for row in 0..chunk.row_len() {
    chunk.datum_li_into(row, &mut col_buf)?;
    encode_group_key_into_small(&col_buf, set, &mut key_buf, &mut raw_buf)?;
    let partition = (ihash::hash64(key_buf.as_slice()) % partition_cnt as u64) as usize;
    out_li[partition].push(row);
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
