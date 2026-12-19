use super::{in_plan::InSpillWriter, util::*, *};
use super::plan::*;

pub(super) async fn init_decorrelated_in<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  in_state: &mut DecorrelatedIn<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  if in_state.state.is_some() {
    return Ok(());
  }
  if init_int_uncorrelated_in(in_state, ctx).await? {
    return Ok(());
  }
  let val_width = in_state.inner_val_li.len();
  let corr_width = in_state.inner_corr_key_li.len();
  let work_mem = in_state.work_mem.min(ctx.spill_budget()).max(1);

  let mut index = Some(Box::new(InProbeIndex::new(val_width)));
  let mut spill_mgr: Option<SpillManager<SpillBackend>> = None;
  let mut part_buf_li: Vec<Vec<DataRow>> = Vec::new();
  let mut uncorr_flags = (false, false, false);
  let is_uncorr = corr_width == 0;

  let mut corr_buf: SmallVec<[OwnedDatum; 2]> = SmallVec::with_capacity(corr_width);
  let mut val_buf: SmallVec<[OwnedDatum; 2]> = SmallVec::with_capacity(val_width);

  if let Some(inner) = in_state.inner.as_mut() {
    while let Some(chunk) = next_boxed(inner, ctx).await? {
      ctx.checkpoint().await?;
      for (row_index, row) in chunk.row_iter().enumerate() {
        ctx.tick(row_index)?;
        corr_buf.clear();
        let mut corr_null = false;
        for key in &in_state.inner_corr_key_li {
          let val = eval_row_async(ctx, |ctx| key.eval_in(&row, ctx)).await?;
          if val.is_null() {
            corr_null = true;
            break;
          }
          corr_buf.push(val);
        }
        if corr_null {
          continue;
        }
        val_buf.clear();
        for expr in &in_state.inner_val_li {
          val_buf.push(eval_row_async(ctx, |ctx| expr.eval_in(&row, ctx)).await?);
        }

        if let Some(resident) = index.as_mut() {
          resident.insert(&corr_buf, &val_buf)?;
          if resident.used_byte > work_mem {
            let mut manager = match in_state.spill.take() {
              Some(manager) => manager,
              None => context_spill(ctx)?,
            };
            let drained = index.take().ok_or(Error::WorkMemExceeded)?;
            let mut writer = InSpillWriter {
              manager: &mut manager,
              schema: &in_state.spill_schema,
              part_buf_li: (0..=usize::from(IN_PARTIAL_NULL_PART))
                .map(|_| Vec::new())
                .collect(),
              is_uncorr,
              uncorr_flags,
            };
            for (g_idx, group) in drained.groups.iter().enumerate() {
              ctx.tick(g_idx)?;
              if !group.has_any_row {
                continue;
              }
              if is_uncorr {
                writer.uncorr_flags.0 = true;
              }
              if group.has_all_null_val {
                if is_uncorr {
                  writer.uncorr_flags.1 = true;
                } else {
                  let nulls: SmallVec<[OwnedDatum; 2]> =
                    repeat_n(OwnedDatum::Null, val_width).collect();
                  writer.stage_row(&group.corr_key, &nulls, ctx).await?;
                }
              }
            }
            for (e_idx, entry) in drained.full_entries.iter().enumerate() {
              ctx.tick(e_idx)?;
              let corr_key = &drained.groups[entry.group_id as usize].corr_key;
              writer.stage_row(corr_key, &entry.val_li, ctx).await?;
            }
            for (e_idx, entry) in drained.partial_entries.iter().enumerate() {
              ctx.tick(e_idx)?;
              let corr_key = &drained.groups[entry.group_id as usize].corr_key;
              writer.stage_row(corr_key, &entry.val_li, ctx).await?;
            }
            drop(drained);
            part_buf_li = take(&mut writer.part_buf_li);
            uncorr_flags = writer.uncorr_flags;
            spill_mgr = Some(manager);
          }
          continue;
        }

        if let Some(manager) = spill_mgr.as_mut() {
          let mut writer = InSpillWriter {
            manager,
            schema: &in_state.spill_schema,
            part_buf_li: take(&mut part_buf_li),
            is_uncorr,
            uncorr_flags,
          };
          writer.stage_row(&corr_buf, &val_buf, ctx).await?;
          part_buf_li = take(&mut writer.part_buf_li);
          uncorr_flags = writer.uncorr_flags;
        }
      }
    }
  }

  if let Some(mut manager) = spill_mgr {
    let mut writer = InSpillWriter {
      manager: &mut manager,
      schema: &in_state.spill_schema,
      part_buf_li,
      is_uncorr,
      uncorr_flags,
    };
    writer.flush_all(ctx).await?;
    in_state.state = Some(Box::new(DecorrelatedInState(
      DecorrelatedInStateInner::Spilled(Box::new(DecorrelatedInSpill {
        val_width,
        corr_width,
        schema: in_state.spill_schema.clone(),
        spill: manager,
        global_has_any_row: uncorr_flags.0,
        global_has_all_null_val: uncorr_flags.1,
        global_has_partial_null: uncorr_flags.2,
        cached_part: None,
      })),
    )));
  } else {
    let resident = index.unwrap_or_else(|| Box::new(InProbeIndex::new(val_width)));
    in_state.state = Some(Box::new(DecorrelatedInState(
      DecorrelatedInStateInner::Resident(resident),
    )));
  }
  Ok(())
}

/// Builds the compact sorted integer set for an uncorrelated single-column `IN`.
///
/// Returns `false` when the subquery is not an uncorrelated integer `IN`, so
/// the general probe index handles every other shape. When the set exceeds
/// `work_mem`, the collected values stream into the general spill partitions.
async fn init_int_uncorrelated_in<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  in_state: &mut DecorrelatedIn<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<bool> {
  if !in_state.inner_corr_key_li.is_empty()
    || in_state.inner_val_li.len() != 1
    || in_state.spill_schema.len() != 1
    || !matches!(in_state.spill_schema.first(), Some(SqlType::Int8))
  {
    return Ok(false);
  }
  let work_mem = in_state.work_mem.min(ctx.spill_budget()).max(1);
  let mut values: Vec<i64> = Vec::new();
  let mut used_byte = 0usize;
  let mut has_any = false;
  let mut has_null = false;
  let mut spill_mgr: Option<SpillManager<SpillBackend>> = None;
  let mut part_buf_li: Vec<Vec<DataRow>> = (0..=usize::from(IN_PARTIAL_NULL_PART))
    .map(|_| Vec::new())
    .collect();
  let mut uncorr_flags = (false, false, false);

  if let Some(inner) = in_state.inner.as_mut() {
    while let Some(chunk) = next_boxed(inner, ctx).await? {
      ctx.checkpoint().await?;
      for (row_index, row) in chunk.row_iter().enumerate() {
        ctx.tick(row_index)?;
        let val = eval_row_async(ctx, |ctx| in_state.inner_val_li[0].eval_in(&row, ctx)).await?;
        if let Some(manager) = spill_mgr.as_mut() {
          let mut writer = InSpillWriter {
            manager,
            schema: &in_state.spill_schema,
            part_buf_li: take(&mut part_buf_li),
            is_uncorr: true,
            uncorr_flags,
          };
          let tuple = [val];
          writer.stage_row(&[], &tuple, ctx).await?;
          part_buf_li = take(&mut writer.part_buf_li);
          uncorr_flags = writer.uncorr_flags;
          continue;
        }
        if val.is_null() {
          has_any = true;
          has_null = true;
          uncorr_flags = (true, true, false);
          continue;
        }
        let Some(key) = datum_to_i64(&val) else {
          return Err(Error::Invalid(
            "uncorrelated integer IN value is not an integer",
          ));
        };
        has_any = true;
        uncorr_flags.0 = true;
        values.push(key);
        used_byte = used_byte.saturating_add(size_of::<i64>().saturating_mul(2));
        if used_byte > work_mem {
          let mut manager = match in_state.spill.take() {
            Some(manager) => manager,
            None => context_spill(ctx)?,
          };
          let mut writer = InSpillWriter {
            manager: &mut manager,
            schema: &in_state.spill_schema,
            part_buf_li: take(&mut part_buf_li),
            is_uncorr: true,
            uncorr_flags,
          };
          for (index, item) in values.drain(..).enumerate() {
            ctx.tick(index)?;
            let tuple = [OwnedDatum::Int8(item)];
            writer.stage_row(&[], &tuple, ctx).await?;
          }
          part_buf_li = take(&mut writer.part_buf_li);
          uncorr_flags = writer.uncorr_flags;
          spill_mgr = Some(manager);
        }
      }
    }
  }

  if let Some(mut manager) = spill_mgr {
    let mut writer = InSpillWriter {
      manager: &mut manager,
      schema: &in_state.spill_schema,
      part_buf_li,
      is_uncorr: true,
      uncorr_flags,
    };
    writer.flush_all(ctx).await?;
    let flags = writer.uncorr_flags;
    in_state.state = Some(Box::new(DecorrelatedInState(
      DecorrelatedInStateInner::Spilled(Box::new(DecorrelatedInSpill {
        val_width: 1,
        corr_width: 0,
        schema: in_state.spill_schema.clone(),
        spill: manager,
        global_has_any_row: flags.0,
        global_has_all_null_val: flags.1,
        global_has_partial_null: flags.2,
        cached_part: None,
      })),
    )));
    return Ok(true);
  }
  values.sort_unstable();
  values.dedup();
  in_state.state = Some(Box::new(DecorrelatedInState(
    DecorrelatedInStateInner::IntSet(Box::new(IntInSet {
      values,
      has_any_row: has_any,
      has_null,
    })),
  )));
  Ok(true)
}

/// Loads spill partition `part` into a resident [`InProbeIndex`] if it fits within `budget`.
async fn try_load_spill_part<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  spilled: &mut DecorrelatedInSpill,
  part: u16,
  budget: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Option<Box<InProbeIndex>>> {
  if spilled.spill.part_row_cnt(part) == 0 {
    return Ok(Some(Box::new(InProbeIndex::new(spilled.val_width))));
  }
  if spilled.spill.part_byte(part) > budget {
    return Ok(None);
  }
  let reader_li = spilled
    .spill
    .part_reader_li(part, &spilled.schema, None, ctx)
    .await?;
  let mut idx = Box::new(InProbeIndex::new(spilled.val_width));
  for mut reader in reader_li {
    let mut step = 0usize;
    while let Some(row) = reader.next_row(ctx).await? {
      ctx.checkpoint().await?;
      ctx.tick(step)?;
      step = step.saturating_add(1);
      if row.len() < spilled.corr_width.saturating_add(spilled.val_width) {
        continue;
      }
      let (corr_key, val_tuple) = row.split_at(spilled.corr_width);
      idx.insert(corr_key, &val_tuple[..spilled.val_width])?;
      if idx.used_byte > budget {
        return Ok(None);
      }
    }
  }
  Ok(Some(idx))
}

/// Streams spill partition `part` row by row in `O(1)` memory when it exceeds `work_mem`.
async fn stream_spill_part<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  spilled: &mut DecorrelatedInSpill,
  part: u16,
  corr_key: &[OwnedDatum],
  left_val_li: &[OwnedDatum],
  ctx: &mut ExecContext<D, P, B>,
) -> Result<RowMatch> {
  if spilled.spill.part_row_cnt(part) == 0 {
    return Ok(RowMatch::False);
  }
  let reader_li = spilled
    .spill
    .part_reader_li(part, &spilled.schema, None, ctx)
    .await?;
  let mut saw_null = false;
  for mut reader in reader_li {
    let mut step = 0usize;
    while let Some(row) = reader.next_row(ctx).await? {
      ctx.checkpoint().await?;
      ctx.tick(step)?;
      step = step.saturating_add(1);
      if row.len() < spilled.corr_width.saturating_add(spilled.val_width) {
        continue;
      }
      let (row_corr, rest) = row.split_at(spilled.corr_width);
      if spilled.corr_width > 0 && !tuple_eq(row_corr, corr_key) {
        continue;
      }
      match tuple_match_3vl(left_val_li, &rest[..spilled.val_width]) {
        RowMatch::True => return Ok(RowMatch::True),
        RowMatch::Unknown => saw_null = true,
        RowMatch::False => {}
      }
    }
  }
  Ok(if saw_null {
    RowMatch::Unknown
  } else {
    RowMatch::False
  })
}

async fn probe_spilled_part<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  spilled: &mut DecorrelatedInSpill,
  part: u16,
  corr_key: &[OwnedDatum],
  left_val_li: &[OwnedDatum],
  budget: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let cache_hit = spilled
    .cached_part
    .as_ref()
    .is_some_and(|(cached_id, _)| *cached_id == part);
  if !cache_hit {
    spilled.cached_part = None;
    if let Some(loaded) = try_load_spill_part(spilled, part, budget, ctx).await? {
      spilled.cached_part = Some((part, loaded));
    }
  }
  if let Some((_, ref mut idx)) = spilled.cached_part {
    return idx.probe(corr_key, left_val_li, budget, ctx);
  }
  Ok(
    match stream_spill_part(spilled, part, corr_key, left_val_li, ctx).await? {
      RowMatch::True => OwnedDatum::Bool(true),
      RowMatch::Unknown => OwnedDatum::Null,
      RowMatch::False => OwnedDatum::Bool(false),
    },
  )
}

pub(super) async fn probe_decorrelated_in<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  in_state: &mut DecorrelatedIn<B>,
  corr_key: &[OwnedDatum],
  left_val_li: &[OwnedDatum],
  ctx: &mut ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let budget = in_state.work_mem.min(ctx.spill_budget()).max(1);
  if let Some(value) = probe_decorrelated_in_sync(in_state, corr_key, left_val_li, budget, ctx)? {
    return Ok(value);
  }
  let Some(state) = in_state.state.as_mut() else {
    return Ok(OwnedDatum::Bool(false));
  };
  match &mut state.0 {
    DecorrelatedInStateInner::Spilled(spilled) => {
      if spilled.corr_width > 0 {
        let part = in_partition(hash_tuple(corr_key));
        return probe_spilled_part(spilled, part, corr_key, left_val_li, budget, ctx).await;
      }
      if !spilled.global_has_any_row {
        return Ok(OwnedDatum::Bool(false));
      }
      let l_mask = tuple_non_null_mask(left_val_li);
      if l_mask == 0 {
        return Ok(OwnedDatum::Null);
      }
      let full = full_mask(spilled.val_width);
      if l_mask == full {
        let part = in_partition(hash_tuple(left_val_li));
        let hit = probe_spilled_part(spilled, part, &[], left_val_li, budget, ctx).await?;
        if matches!(hit, OwnedDatum::Bool(true)) {
          return Ok(hit);
        }
        if spilled.global_has_all_null_val {
          return Ok(OwnedDatum::Null);
        }
        if spilled.global_has_partial_null {
          let partial_hit =
            probe_spilled_part(spilled, IN_PARTIAL_NULL_PART, &[], left_val_li, budget, ctx)
              .await?;
          if matches!(partial_hit, OwnedDatum::Null) {
            return Ok(OwnedDatum::Null);
          }
        }
        return Ok(OwnedDatum::Bool(false));
      }
      if spilled.global_has_all_null_val {
        return Ok(OwnedDatum::Null);
      }
      for part in 0..=IN_PARTIAL_NULL_PART {
        if let RowMatch::Unknown = stream_spill_part(spilled, part, &[], left_val_li, ctx).await? {
          return Ok(OwnedDatum::Null);
        }
      }
      Ok(OwnedDatum::Bool(false))
    }
    DecorrelatedInStateInner::Resident(_) | DecorrelatedInStateInner::IntSet(_) => Err(
      Error::Invalid("in-memory IN probe was not handled synchronously"),
    ),
  }
}

/// Probes one in-memory IN set without awaiting.
///
/// Returns `None` only for a spilled set, whose partition cache may need an
/// asynchronous disk load. Resident indexes and integer sets are cheap enough
/// to run inside a batch evaluation scope for every outer row.
pub(super) fn probe_decorrelated_in_sync<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  in_state: &mut DecorrelatedIn<B>,
  corr_key: &[OwnedDatum],
  left_val_li: &[OwnedDatum],
  budget: usize,
  ctx: &ExecContext<D, P, B>,
) -> Result<Option<OwnedDatum>> {
  let Some(state) = in_state.state.as_deref_mut() else {
    return Ok(Some(OwnedDatum::Bool(false)));
  };
  match &mut state.0 {
    DecorrelatedInStateInner::Resident(index) => {
      index.probe(corr_key, left_val_li, budget, ctx).map(Some)
    }
    DecorrelatedInStateInner::IntSet(set) => {
      if !set.has_any_row {
        return Ok(Some(OwnedDatum::Bool(false)));
      }
      let Some(left) = left_val_li.first() else {
        return Ok(Some(OwnedDatum::Bool(false)));
      };
      if left.is_null() {
        return Ok(Some(OwnedDatum::Null));
      }
      let Some(key) = datum_to_i64(left) else {
        return Err(Error::Invalid(
          "integer IN probe received a non-integer key",
        ));
      };
      if set.values.binary_search(&key).is_ok() {
        Ok(Some(OwnedDatum::Bool(true)))
      } else if set.has_null {
        Ok(Some(OwnedDatum::Null))
      } else {
        Ok(Some(OwnedDatum::Bool(false)))
      }
    }
    DecorrelatedInStateInner::Spilled(_) => Ok(None),
  }
}

/// Probes `left IN (subquery)` row by row in bounded memory.
///
/// Every candidate row is decided by [`in_value`] on a one-row slice and
/// dropped immediately, so memory stays `O(1)` instead of the whole candidate
/// set, and the scan stops at the first `TRUE`.
pub(super) async fn in_probe_async<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  left: &OwnedDatum,
  child: &mut PhysExec<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let mut saw_null = false;
  while let Some(chunk) = next_boxed(child, ctx).await? {
    ctx.checkpoint().await?;
    for (row_index, row) in chunk.row_iter().enumerate() {
      ctx.tick(row_index)?;
      let one_li = [row];
      let verdict = in_value(left, &one_li, ctx)?;
      if matches!(verdict, OwnedDatum::Bool(true)) {
        return Ok(verdict);
      }
      if matches!(verdict, OwnedDatum::Null) {
        saw_null = true;
      }
    }
  }
  // SQL 3VL: an empty candidate set is `FALSE` even for a `NULL` probe.
  if saw_null {
    Ok(OwnedDatum::Null)
  } else {
    Ok(OwnedDatum::Bool(false))
  }
}

/// Probes `(a, b, ..) = ANY (subquery)` batch by batch in bounded memory.
///
/// The left tuple is evaluated once per outer row before the scan, so a
/// volatile operand such as `nextval` observes exactly one evaluation even
/// when the candidate set drains across several batches. Every batch is then
/// decided by value against [`row_in_value`] and dropped, and the scan stops
/// at the first `TRUE`, so memory stays at one batch instead of the whole
/// candidate set.
pub(super) async fn row_in_probe_async<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  left_li: &[ScalarExpr],
  row: &[OwnedDatum],
  child: &mut PhysExec<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let mut left_val_li = Vec::with_capacity(left_li.len());
  for left in left_li {
    left_val_li.push(eval_row_async(ctx, |ctx| left.eval_in(row, ctx)).await?);
  }
  let mut saw_null = false;
  while let Some(chunk) = next_boxed(child, ctx).await? {
    ctx.checkpoint().await?;
    let candidate_li: Vec<DataRow> = chunk.row_iter().collect();
    if candidate_li.is_empty() {
      continue;
    }
    let verdict = row_in_value(&left_val_li, &candidate_li, ctx)?;
    if matches!(verdict, OwnedDatum::Bool(true)) {
      return Ok(verdict);
    }
    if matches!(verdict, OwnedDatum::Null) {
      saw_null = true;
    }
  }
  // SQL 3VL: an empty candidate set is `FALSE` even for a `NULL` tuple.
  if saw_null {
    Ok(OwnedDatum::Null)
  } else {
    Ok(OwnedDatum::Bool(false))
  }
}
