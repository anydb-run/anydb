// Input materialization and sort helpers shared by blocking operators.
/// Collects every row while charging each materialized row against `work_mem`.
pub(crate) async fn collect_work_mem_async<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  input: &mut PhysExec<B>,
  ctx: &mut ExecContext<D, P, B>,
  limit_byte: usize,
) -> Result<Vec<DataRow>> {
  let mut out = Vec::new();
  let mut used_byte = 0usize;
  while let Some(chunk) = next_boxed(input, ctx).await? {
    ctx.checkpoint().await?;
    for (index, row) in chunk.row_iter().enumerate() {
      ctx.tick(index)?;
      used_byte = used_byte.saturating_add(row_work_mem_byte(&row));
      ensure_work_mem(used_byte, limit_byte)?;
      out.push(row);
    }
  }
  Ok(out)
}

/// Collects at most `max` rows, stopping once the bound is reached.
pub async fn collect_bounded_async<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  input: &mut PhysExec<B>,
  ctx: &mut ExecContext<D, P, B>,
  max: usize,
) -> Result<Vec<DataRow>> {
  let mut out = Vec::new();
  while out.len() < max {
    let Some(chunk) = next_boxed(input, ctx).await? else {
      break;
    };
    ctx.checkpoint().await?;
    for (index, row) in chunk.row_iter().enumerate() {
      ctx.tick(index)?;
      out.push(row);
      if out.len() >= max {
        break;
      }
    }
  }
  Ok(out)
}
