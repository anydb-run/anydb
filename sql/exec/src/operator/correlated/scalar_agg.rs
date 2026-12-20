use super::*;
use super::key::{
  encode_inner_key_col_li, encode_inner_key_into_agg, encode_inner_key_slot_li,
  encode_inner_key_sync, eval_key_expr_sync, scalar_expr_may_signal,
};
use super::scalar_agg_result::{
  scalar_agg_key_entry_byte, scalar_agg_row_byte, scalar_agg_value_byte,
};
use super::plan::{DecorrelatedScalarAgg, GroupAggStateMap, ScalarAggKey};
use crate::aggregate::feed_group_row_opt;

/// Memory charged for one new scalar aggregate group entry.
fn scalar_agg_group_byte(key: &ScalarAggKey, group_vals: &[OwnedDatum]) -> usize {
  scalar_agg_key_entry_byte(key.len())
    .saturating_add(row_work_mem_byte(group_vals))
    .saturating_add(size_of::<GroupState>())
}

/// Copies direct grouping columns from borrowed lanes for a new group.
fn copy_group_col_li(
  expr_li: &[ScalarExpr],
  col_li: &[Datum<'_>],
  out: &mut Vec<OwnedDatum>,
) -> Result<()> {
  out.clear();
  for expr in expr_li {
    let ScalarExpr::Col(col) = expr else {
      return Err(Error::Invalid("grouping expression is not a direct column"));
    };
    let value = col_li
      .get(*col)
      .copied()
      .ok_or(Error::UnresolvedSlot("column"))?;
    out.push(value.into_owned());
  }
  Ok(())
}

/// Whether the scalar aggregate inner scan can evaluate keys and grouping
/// columns synchronously without losing cooperative wait replay semantics.
fn scalar_agg_inner_sync_safe<B: KvClient>(agg: &DecorrelatedScalarAgg<B>) -> bool {
  agg
    .inner_key_li
    .iter()
    .all(|expr| !scalar_expr_may_signal(expr))
    && agg
      .group_expr_li
      .iter()
      .all(|expr| !scalar_expr_may_signal(expr))
}

/// Whether all key and grouping expressions read direct column slots.
fn scalar_agg_inner_lane_safe<B: KvClient>(agg: &DecorrelatedScalarAgg<B>) -> bool {
  agg
    .inner_key_li
    .iter()
    .all(|expr| matches!(expr, ScalarExpr::Col(_)))
    && agg
      .group_expr_li
      .iter()
      .all(|expr| matches!(expr, ScalarExpr::Col(_)))
}

pub(super) fn eval_agg_scalar<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  agg_row: &[OwnedDatum],
  top_project: Option<&ScalarExpr>,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  match top_project {
    Some(expr) => expr.eval_in(agg_row, ctx),
    None => Ok(agg_row.first().cloned().unwrap_or(OwnedDatum::Null)),
  }
}

pub(super) fn finalize_scalar_agg_groups<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  agg: &DecorrelatedScalarAgg<B>,
  state_map: GroupAggStateMap,
  budget: usize,
  ctx: &ExecContext<D, P, B>,
) -> Result<Option<(ScalarAggFinalized, usize)>> {
  let mut agg_row = Vec::with_capacity(agg.agg_li.len());
  let mut full_row = Vec::with_capacity(agg.group_expr_li.len() + agg.agg_li.len());
  if agg.top_project_uses_outer {
    // Finalize into a flat list first so the source map is freed before the
    // result map allocates, avoiding two full-capacity hash tables at once.
    let mut finalized_li = Vec::with_capacity(state_map.len());
    let mut used_byte = 0usize;
    for (index, (key, (group_vals, state))) in state_map.into_iter().enumerate() {
      ctx.tick(index)?;
      agg_row.clear();
      finalize_group_agg(&agg.agg_li, &agg.agg_out_ty, &state, &mut agg_row, ctx)?;
      full_row.clear();
      full_row.extend_from_slice(&group_vals);
      full_row.extend_from_slice(&agg_row);
      let passes = match &agg.having {
        Some(having) => having.matches_in(&full_row, ctx)?,
        None => true,
      };
      let value = passes.then(|| full_row.clone());
      let entry_byte = scalar_agg_key_entry_byte(key.len())
        .saturating_add(scalar_agg_row_byte(value.as_ref()));
      used_byte = used_byte.saturating_add(entry_byte);
      if used_byte > budget {
        return Ok(None);
      }
      finalized_li.push((key, value));
    }
    Ok(Some((ScalarAggFinalized::AggRow(finalized_li), used_byte)))
  } else {
    let mut finalized_li = Vec::with_capacity(state_map.len());
    let mut used_byte = 0usize;
    for (index, (key, (group_vals, state))) in state_map.into_iter().enumerate() {
      ctx.tick(index)?;
      agg_row.clear();
      finalize_group_agg(&agg.agg_li, &agg.agg_out_ty, &state, &mut agg_row, ctx)?;
      full_row.clear();
      full_row.extend_from_slice(&group_vals);
      full_row.extend_from_slice(&agg_row);
      let passes = match &agg.having {
        Some(having) => having.matches_in(&full_row, ctx)?,
        None => true,
      };
      let value = if passes {
        eval_agg_scalar(&full_row, agg.top_project.as_ref(), ctx)?
      } else {
        OwnedDatum::Null
      };
      let entry_byte = scalar_agg_key_entry_byte(key.len())
        .saturating_add(scalar_agg_value_byte(&value));
      used_byte = used_byte.saturating_add(entry_byte);
      if used_byte > budget {
        return Ok(None);
      }
      finalized_li.push((key, value));
    }
    Ok(Some((ScalarAggFinalized::Value(finalized_li), used_byte)))
  }
}

pub(super) type FinalizedAggRow = (ScalarAggKey, Option<Vec<OwnedDatum>>);

pub(super) enum ScalarAggFinalized {
  Value(Vec<(ScalarAggKey, OwnedDatum)>),
  AggRow(Vec<FinalizedAggRow>),
}


pub(super) fn init_scalar_agg_empty<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  agg: &mut DecorrelatedScalarAgg<B>,
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  let mut agg_row = Vec::with_capacity(agg.agg_li.len());
  if agg.group_expr_li.is_empty() {
    let mut empty_state = new_group_state(&agg.agg_li);
    init_empty_percentile(&agg.agg_li, &mut empty_state, ctx)?;
    finalize_group_agg(
      &agg.agg_li,
      &agg.agg_out_ty,
      &empty_state,
      &mut agg_row,
      ctx,
    )?;
    let empty_passes = match &agg.having {
      Some(having) => having.matches_in(&agg_row, ctx)?,
      None => true,
    };
    if empty_passes {
      if agg.top_project_uses_outer {
        agg.empty_agg_row = Some(agg_row.clone());
      } else {
        agg.empty_value = eval_agg_scalar(&agg_row, agg.top_project.as_ref(), ctx)?;
      }
    } else {
      agg.empty_agg_row = None;
      agg.empty_value = OwnedDatum::Null;
    }
  } else {
    // Explicit `GROUP BY` emits zero rows on an empty group, so a scalar
    // subquery yields `NULL` even for `COUNT(*)`.
    agg.empty_agg_row = None;
    agg.empty_value = OwnedDatum::Null;
  }
  if agg.top_project_uses_outer {
    agg.result_map = None;
    agg.result_agg_map = Some(HashMap::default());
  } else {
    agg.result_map = Some(HashMap::default());
    agg.result_agg_map = None;
  }
  Ok(())
}

/// Scans the inner pipeline once, optionally retaining only keys in `filter`.
///
/// Returns `Ok(None)` when a newly created group state would exceed `budget`,
/// so the caller can switch to bounded outer-key batch aggregation or split
/// the key batch instead of failing on unrelated inner groups.
pub(super) async fn scan_scalar_agg_groups<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  agg: &mut DecorrelatedScalarAgg<B>,
  filter: Option<&HashSet<&[u8]>>,
  budget: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Option<(GroupAggStateMap, usize)>> {
  let lane_inner = scalar_agg_inner_lane_safe(agg);
  let sync_inner = scalar_agg_inner_sync_safe(agg);
  let DecorrelatedScalarAgg {
    inner,
    inner_key_li,
    group_expr_li,
    agg_li,
    partial_layout,
    ..
  } = agg;
  let mut state_map: GroupAggStateMap = HashMap::default();
  let mut used_byte = 0usize;
  let mut key_buf = ScalarAggKey::new();
  let mut distinct_key_buf = SmallVec::<[u8; 32]>::new();
  let Some(inner) = inner.as_mut() else {
    return Ok(Some((state_map, 0)));
  };
  if let Some(layout) = partial_layout {
    if layout.agg_state_li.len() != agg_li.len()
      || layout.group_col_li.len() != inner_key_li.len()
    {
      return Err(Error::Invalid(
        "correlated partial aggregate layout does not match the aggregate",
      ));
    }
    let mut group_pos_li = Vec::with_capacity(group_expr_li.len());
    for expr in group_expr_li.iter() {
      let Some(slot) = direct_col_slot(expr) else {
        return Err(Error::Invalid(
          "grouping expression is not a direct column",
        ));
      };
      let Some(pos) = inner_key_li
        .iter()
        .position(|key| direct_col_slot(key) == Some(slot))
      else {
        return Err(Error::Invalid(
          "grouping expression is not a correlation key",
        ));
      };
      let Some(&col) = layout.group_col_li.get(pos) else {
        return Err(Error::Invalid("partial group column is out of range"));
      };
      group_pos_li.push(col);
    }
    let mut partial_agg_li = agg_li.clone();
    for (spec, state) in partial_agg_li
      .iter_mut()
      .zip(layout.agg_state_li.iter().copied())
    {
      spec.partial = Some(state);
    }
    while let Some(chunk) = next_boxed(inner, ctx).await? {
      ctx.checkpoint().await?;
      let mut col_buf: Vec<Datum<'_>> = Vec::with_capacity(chunk.col_len());
      for row_index in 0..chunk.row_len() {
        ctx.tick(row_index)?;
        if !encode_inner_key_slot_li(&chunk, row_index, &layout.group_col_li, &mut key_buf)?
        {
          continue;
        }
        if filter.is_some_and(|set| !set.contains(key_buf.as_slice())) {
          continue;
        }
        chunk.datum_li_into(row_index, &mut col_buf)?;
        if let Some((_, state)) = state_map.get_mut(key_buf.as_slice()) {
          feed_group_row_opt(
            &partial_agg_li,
            &col_buf,
            state,
            &mut distinct_key_buf,
            ctx,
          )?;
        } else {
          let mut group_vals = Vec::with_capacity(group_pos_li.len());
          for &col in &group_pos_li {
            let value = col_buf
              .get(col)
              .copied()
              .ok_or(Error::UnresolvedSlot("column"))?;
            group_vals.push(value.into_owned());
          }
          let mut state = new_group_state(agg_li);
          feed_group_row_opt(
            &partial_agg_li,
            &col_buf,
            &mut state,
            &mut distinct_key_buf,
            ctx,
          )?;
          let add = scalar_agg_group_byte(&key_buf, &group_vals);
          let next_used = used_byte.saturating_add(add);
          if next_used > budget {
            return Ok(None);
          }
          used_byte = next_used;
          state_map.insert(key_buf.clone(), (group_vals, state));
        }
      }
    }
    return Ok(Some((state_map, used_byte)));
  }
  let lane_key_col_li = lane_inner
    .then(|| {
      inner_key_li
        .iter()
        .map(direct_col_slot)
        .collect::<Option<Vec<_>>>()
    })
    .flatten();
  let mut row_buf = DataRow::new();
  while let Some(chunk) = next_boxed(inner, ctx).await? {
    ctx.checkpoint().await?;
    if lane_inner {
      let mut col_buf: Vec<Datum<'_>> = Vec::with_capacity(chunk.col_len());
      for row_index in 0..chunk.row_len() {
        ctx.tick(row_index)?;
        if let Some(key_col_li) = lane_key_col_li.as_deref() {
          if !encode_inner_key_slot_li(&chunk, row_index, key_col_li, &mut key_buf)? {
            continue;
          }
          if filter.is_some_and(|set| !set.contains(key_buf.as_slice())) {
            continue;
          }
          chunk.datum_li_into(row_index, &mut col_buf)?;
        } else {
          chunk.datum_li_into(row_index, &mut col_buf)?;
          if !encode_inner_key_col_li(inner_key_li, &col_buf, &mut key_buf)? {
            continue;
          }
          if filter.is_some_and(|set| !set.contains(key_buf.as_slice())) {
            continue;
          }
        }
        if let Some((_, state)) = state_map.get_mut(key_buf.as_slice()) {
          feed_group_row_opt(agg_li, &col_buf, state, &mut distinct_key_buf, ctx)?;
        } else {
          let mut group_vals = Vec::with_capacity(group_expr_li.len());
          copy_group_col_li(group_expr_li, &col_buf, &mut group_vals)?;
          let mut state = new_group_state(agg_li);
          feed_group_row_opt(agg_li, &col_buf, &mut state, &mut distinct_key_buf, ctx)?;
          let add = scalar_agg_group_byte(&key_buf, &group_vals);
          let next_used = used_byte.saturating_add(add);
          if next_used > budget {
            return Ok(None);
          }
          used_byte = next_used;
          state_map.insert(key_buf.clone(), (group_vals, state));
        }
      }
    } else if sync_inner {
      for row_index in 0..chunk.row_len() {
        ctx.tick(row_index)?;
        chunk.fill_row(row_index, &mut row_buf);
        if !encode_inner_key_sync(inner_key_li, &row_buf, &mut key_buf, ctx)? {
          continue;
        }
        if filter.is_some_and(|set| !set.contains(key_buf.as_slice())) {
          continue;
        }
        if let Some((_, state)) = state_map.get_mut(key_buf.as_slice()) {
          feed_group_row(agg_li, &row_buf, state, &mut distinct_key_buf, ctx)?;
        } else {
          let mut group_vals = Vec::with_capacity(group_expr_li.len());
          for expr in group_expr_li.iter() {
            group_vals.push(eval_key_expr_sync(expr, &row_buf, ctx)?);
          }
          let mut state = new_group_state(agg_li);
          feed_group_row(agg_li, &row_buf, &mut state, &mut distinct_key_buf, ctx)?;
          let add = scalar_agg_group_byte(&key_buf, &group_vals);
          let next_used = used_byte.saturating_add(add);
          if next_used > budget {
            return Ok(None);
          }
          used_byte = next_used;
          state_map.insert(key_buf.clone(), (group_vals, state));
        }
      }
    } else {
      for row_index in 0..chunk.row_len() {
        ctx.tick(row_index)?;
        chunk.fill_row(row_index, &mut row_buf);
        if !encode_inner_key_into_agg(inner_key_li, &row_buf, &mut key_buf, ctx).await? {
          continue;
        }
        if filter.is_some_and(|set| !set.contains(key_buf.as_slice())) {
          continue;
        }
        if let Some((_, state)) = state_map.get_mut(key_buf.as_slice()) {
          feed_group_row(agg_li, &row_buf, state, &mut distinct_key_buf, ctx)?;
        } else {
          let mut group_vals = Vec::with_capacity(group_expr_li.len());
          for expr in group_expr_li.iter() {
            group_vals.push(eval_row_async(ctx, |ctx| expr.eval_in(&row_buf, ctx)).await?);
          }
          let mut state = new_group_state(agg_li);
          feed_group_row(agg_li, &row_buf, &mut state, &mut distinct_key_buf, ctx)?;
          let add = scalar_agg_group_byte(&key_buf, &group_vals);
          let next_used = used_byte.saturating_add(add);
          if next_used > budget {
            return Ok(None);
          }
          used_byte = next_used;
          state_map.insert(key_buf.clone(), (group_vals, state));
        }
      }
    }
  }
  Ok(Some((state_map, used_byte)))
}
