const AGG_PART_CNT: u16 = 16;

/// Hash aggregation with grouping sets, exact `DISTINCT` and Grace spilling.
fn estimate_group_row_byte(row: &DataRow, set: &[usize]) -> usize {
  let key_byte: usize = set
    .iter()
    .map(|col| {
      row.get(*col).map_or(0, |value| match value {
        OwnedDatum::Text(text) => text.len(),
        OwnedDatum::Bytea(raw) => raw.len(),
        OwnedDatum::Jsonb(raw) => raw.len(),
        _ => size_of::<OwnedDatum>(),
      })
    })
    .sum();
  key_byte.saturating_add(size_of::<GroupState>()).saturating_add(64)
}

/// Writes one batch of raw input row_li into their group-hash partitions.
async fn partition_group_row_li<D: SqlDialect, P: SysViewHostSpi>(
  manager: &mut SpillManager<SpillBackend>,
  set: &[usize],
  row_li: Vec<DataRow>,
  input_ty: &[SqlType],
  ctx: &mut ExecContext<D, P>,
) -> Result<()> {
  let mut part_li: Vec<Vec<DataRow>> = vec![Vec::new(); usize::from(AGG_PART_CNT)];
  let mut key_buf = SmallVec::<[u8; 32]>::new();
  for row in row_li {
    encode_row_key_into_small(&row, set, &mut key_buf)?;
    let part = (ihash::hash64(key_buf.as_slice()) % u64::from(AGG_PART_CNT)) as usize;
    if let Some(slot) = part_li.get_mut(part) {
      slot.push(row);
    }
  }
  for (part, row_li) in part_li.into_iter().enumerate() {
    if row_li.is_empty() {
      continue;
    }
    let Ok(part) = u16::try_from(part) else {
      continue;
    };
    let chunk = DataChunk::from_row_li(input_ty.to_vec(), row_li)?;
    manager
      .write_run(part, &chunk, RunFilterKind::None, ctx)
      .await?;
  }
  Ok(())
}
