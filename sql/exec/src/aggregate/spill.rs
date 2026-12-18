const AGG_PART_CNT: u16 = 16;

/// Writes one batch of raw input rows into their group-hash partitions.
async fn partition_group_chunk<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  manager: &mut SpillManager<SpillBackend>,
  set: &[usize],
  chunk: &DataChunk,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  let mut part_li: Vec<Vec<usize>> = vec![Vec::new(); usize::from(AGG_PART_CNT)];
  let mut col_li = Vec::with_capacity(chunk.col_len());
  let mut key_buf = SmallVec::<[u8; 32]>::new();
  let mut raw_buf = SmallVec::<[u8; 64]>::new();
  for index in 0..chunk.row_len() {
    chunk.datum_li_into(index, &mut col_li)?;
    encode_col_key_into_small(&col_li, set, &mut key_buf, &mut raw_buf)?;
    // The partition count is a compile-time constant, so the quotient is a
    // valid `u16` partition index without a fallible conversion.
    let part = (ihash::hash64(key_buf.as_slice()) % u64::from(AGG_PART_CNT)) as usize;
    if let Some(slot) = part_li.get_mut(part) {
      slot.push(index);
    }
  }
  for (part, index_li) in part_li.iter().enumerate() {
    if index_li.is_empty() {
      continue;
    }
    let part_chunk = chunk.select(index_li)?;
    manager
      .write_run(part as u16, &part_chunk, RunFilterKind::None, ctx)
      .await?;
  }
  Ok(())
}
