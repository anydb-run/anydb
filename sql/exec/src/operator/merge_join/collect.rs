// Input materialization and sort helpers shared by blocking operators.
/// Collects every row of an input operator.
pub async fn collect_all_async<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  input: &mut PhysExec<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Vec<DataRow>> {
  let mut out = Vec::new();
  while let Some(chunk) = next_boxed(input, ctx).await? {
    ctx.checkpoint().await?;
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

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

fn sort_by_expr<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  row_li: &mut [DataRow],
  key_li: &[ScalarExpr],
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  let mut decorated: Vec<(Vec<OwnedDatum>, usize)> = Vec::with_capacity(row_li.len());
  for (index, row) in row_li.iter().enumerate() {
    ctx.tick(index)?;
    let mut key = Vec::with_capacity(key_li.len());
    for expr in key_li {
      key.push(expr.eval_in(row, ctx)?);
    }
    decorated.push((key, index));
  }
  let used_byte = row_li.iter().fold(0usize, |used, row| {
    used.saturating_add(row_work_mem_byte(row))
  });
  try_sort_by_fallback(
    &mut decorated,
    |left, right| {
      for (left_value, right_value) in left.0.iter().zip(&right.0) {
        match (left_value.is_null(), right_value.is_null()) {
          (true, true) => {}
          (true, false) => return Ordering::Greater,
          (false, true) => return Ordering::Less,
          (false, false) => {
            let order = cmp_datum(left_value, right_value);
            if order != Ordering::Equal {
              return order;
            }
          }
        }
      }
      left.1.cmp(&right.1)
    },
    || ctx.checkpoint_sync(),
    Some((used_byte, ctx.work_mem)),
  )?;
  let original = row_li.to_vec();
  let mut slot_li: Vec<Option<DataRow>> = original.into_iter().map(Some).collect();
  for (position, (_, index)) in decorated.into_iter().enumerate() {
    ctx.tick(position)?;
    if let Some(row) = slot_li.get_mut(index).and_then(Option::take)
      && let Some(slot) = row_li.get_mut(position)
    {
      *slot = row;
    }
  }
  Ok(())
}
