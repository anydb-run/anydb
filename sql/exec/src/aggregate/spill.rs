const AGG_PART_CNT: u16 = 16;

/// Hash aggregation with grouping sets, exact `DISTINCT` and Grace spilling.
fn estimate_group_row_byte(row: &DataRow, set: &[usize]) -> usize {
  let key_byte: usize = set
    .iter()
    .map(|col| {
      row.get(*col).map_or(0, |value| match value {
        OwnedDatum::Text(text) => text.len(),
        OwnedDatum::Bytea(raw) => raw.len(),
        OwnedDatum::Jsonb(doc) => doc.as_bytes().len(),
        _ => size_of::<OwnedDatum>(),
      })
    })
    .sum();
  key_byte.saturating_add(size_of::<GroupState>()).saturating_add(64)
}

/// Writes one batch of raw input rows into their group-hash partitions.
async fn partition_group_chunk<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  manager: &mut SpillManager<SpillBackend>,
  set: &[usize],
  chunk: &DataChunk,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  let mut part_li: Vec<Vec<DataRow>> = vec![Vec::new(); usize::from(AGG_PART_CNT)];
  let mut key_buf = SmallVec::<[u8; 32]>::new();
  for index in 0..chunk.row_len() {
    let row = chunk
      .row(index)
      .ok_or(Error::Invalid("group partition row is out of range"))?;
    encode_row_key_into_small(&row, set, &mut key_buf)?;
    // The partition count is a compile-time constant, so the quotient is a
    // valid `u16` partition index without a fallible conversion.
    let part = (ihash::hash64(key_buf.as_slice()) % u64::from(AGG_PART_CNT)) as usize;
    part_li[part].push(row);
  }
  for (part, row_li) in part_li.into_iter().enumerate() {
    if row_li.is_empty() {
      continue;
    }
    let part_chunk = DataChunk::from_row_iter(chunk.col_ty().to_vec(), row_li)?;
    manager
      .write_run(part as u16, &part_chunk, RunFilterKind::None, ctx)
      .await?;
  }
  Ok(())
}
