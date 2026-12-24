//! Consumer for pre-aggregated `EXISTS` inner streams (`GROUP BY key` and
//! `GROUP BY key, MIN(col), MAX(col)`).

use super::*;
use super::exists::{
  ExistsTable, ExistsTwoDistinct, insert_exists_set, insert_two_distinct_datum,
};
use super::exists_generic::{ExistsGeneric, insert_exists_generic};
use super::exists_int::{
  ExistsIntKey, ExistsIntSet, ExistsIntTable, ExistsIntTwoDistinct, exists_ne_int_spec,
  non_null_i64_datum,
};
use super::key::encode_inner_key_slot_li;
use super::plan::{DecorrelatedExists, ExistsPartialAgg, ScalarAggKey};

/// Populates a `HashExists` table from a pre-aggregated inner stream.
///
/// Returns `Ok(true)` when `exists.partial_agg` was present and consumed, or
/// `Ok(false)` when the caller should fall back to scanning raw inner rows.
pub(super) async fn init_decorrelated_exists_partial<
  D: SqlDialect,
  P: SysViewHostSpi,
  B: KvStore,
>(
  exists: &mut DecorrelatedExists<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<bool> {
  let Some(partial) = exists.partial_agg.clone() else {
    return Ok(false);
  };
  let budget = ctx.work_mem.min(ctx.spill_budget()).max(1);
  if let (Some(key_kind), [key_col]) = (exists.int_key_kind, partial.key_col_li.as_slice()) {
    match (partial.min_col, partial.max_col) {
      (Some(min_col), Some(max_col)) => {
        if let Some((outer_col, val_kind)) = exists
          .residual
          .as_ref()
          .and_then(|residual| exists_ne_int_spec(residual, exists.payload_li.len()))
        {
          let table = init_partial_int_two_distinct(
            exists,
            IntTwoDistinctPartialSpec {
              key_kind,
              key_col: *key_col,
              val_kind,
              min_col,
              max_col,
              outer_col,
              budget,
            },
            ctx,
          )
          .await?;
          exists.int_table = Some(table);
          return Ok(true);
        }
      }
      _ => {
        let table = init_partial_int_set(exists, key_kind, *key_col, budget, ctx).await?;
        exists.int_table = Some(table);
        return Ok(true);
      }
    }
  }
  init_partial_generic(exists, &partial, budget, ctx).await?;
  Ok(true)
}

struct IntTwoDistinctPartialSpec {
  key_kind: ExistsIntKey,
  key_col: usize,
  val_kind: ExistsIntKey,
  min_col: usize,
  max_col: usize,
  outer_col: usize,
  budget: usize,
}

async fn init_partial_int_set<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  exists: &mut DecorrelatedExists<B>,
  key_kind: ExistsIntKey,
  key_col: usize,
  budget: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<ExistsIntTable> {
  let mut table = ExistsIntSet::new(key_kind);
  let mut used_byte = 0usize;
  if let Some(inner) = exists.inner.as_mut() {
    while let Some(chunk) = next_boxed(inner, ctx).await? {
      ctx.checkpoint().await?;
      for row_index in 0..chunk.row_len() {
        ctx.tick(row_index)?;
        let raw_key = chunk
          .datum(row_index, key_col)
          .ok_or(Error::UnresolvedSlot("column"))?;
        let Some(key) = non_null_i64_datum(raw_key, key_kind)? else {
          continue;
        };
        let added = table.insert(key);
        if added > 0 {
          used_byte = used_byte.saturating_add(added);
          ensure_work_mem(used_byte, budget)?;
        }
      }
    }
  }
  Ok(ExistsIntTable::Set(table))
}

async fn init_partial_int_two_distinct<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  exists: &mut DecorrelatedExists<B>,
  spec: IntTwoDistinctPartialSpec,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<ExistsIntTable> {
  let mut table = ExistsIntTwoDistinct::new(spec.key_kind, spec.val_kind, spec.outer_col);
  let mut used_byte = 0usize;
  if let Some(inner) = exists.inner.as_mut() {
    while let Some(chunk) = next_boxed(inner, ctx).await? {
      ctx.checkpoint().await?;
      for row_index in 0..chunk.row_len() {
        ctx.tick(row_index)?;
        let raw_key = chunk
          .datum(row_index, spec.key_col)
          .ok_or(Error::UnresolvedSlot("column"))?;
        let Some(key) = non_null_i64_datum(raw_key, spec.key_kind)? else {
          continue;
        };
        let raw_min = chunk
          .datum(row_index, spec.min_col)
          .ok_or(Error::UnresolvedSlot("column"))?;
        let raw_max = chunk
          .datum(row_index, spec.max_col)
          .ok_or(Error::UnresolvedSlot("column"))?;
        // SQL `MIN`/`MAX` both evaluate to `NULL` only when every row in the
        // group has `inner_col IS NULL`. Under SQL 3VL, `NULL <> outer_val` is
        // always `UNKNOWN`, so the group never matches `EXISTS`.
        let min_opt = non_null_i64_datum(raw_min, spec.val_kind)?;
        let max_opt = non_null_i64_datum(raw_max, spec.val_kind)?;
        if let Some(min_val) = min_opt {
          let added = table.insert(key, min_val);
          if added > 0 {
            used_byte = used_byte.saturating_add(added);
            ensure_work_mem(used_byte, spec.budget)?;
          }
        }
        if let Some(max_val) = max_opt {
          let added = table.insert(key, max_val);
          if added > 0 {
            used_byte = used_byte.saturating_add(added);
            ensure_work_mem(used_byte, spec.budget)?;
          }
        }
      }
    }
  }
  Ok(ExistsIntTable::TwoDistinct(table))
}

async fn init_partial_generic<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  exists: &mut DecorrelatedExists<B>,
  partial: &ExistsPartialAgg,
  budget: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  let min_max = partial.min_col.zip(partial.max_col);
  let single_bound = if min_max.is_none() {
    partial.min_col.or(partial.max_col)
  } else {
    None
  };
  let mut set = (min_max.is_none() && single_bound.is_none()).then(HashSet::default);
  let mut two_distinct = if min_max.is_some() {
    let outer_col = exists
      .residual
      .as_ref()
      .and_then(|residual| exists_ne_outer_col(residual, exists.payload_li.len()))
      .ok_or(Error::Invalid(
        "exists partial MinMax layout requires an exact <> residual",
      ))?;
    Some(ExistsTwoDistinct {
      outer_col,
      group_map: HashMap::default(),
    })
  } else {
    None
  };
  let mut generic = single_bound.map(|_| ExistsGeneric::new(1));
  let mut used_byte = 0usize;
  let mut key_buf = ScalarAggKey::new();
  let mut payload_buf = Vec::with_capacity(1);
  let mut eq_buf: SmallVec<[u8; 64]> = SmallVec::new();
  if let Some(inner) = exists.inner.as_mut() {
    while let Some(chunk) = next_boxed(inner, ctx).await? {
      ctx.checkpoint().await?;
      for row_index in 0..chunk.row_len() {
        ctx.tick(row_index)?;
        if !encode_inner_key_slot_li(&chunk, row_index, &partial.key_col_li, &mut key_buf)? {
          continue;
        }
        if let (Some(table), Some((min_col, max_col))) = (two_distinct.as_mut(), min_max) {
          let raw_min = chunk
            .datum(row_index, min_col)
            .ok_or(Error::UnresolvedSlot("column"))?;
          let raw_max = chunk
            .datum(row_index, max_col)
            .ok_or(Error::UnresolvedSlot("column"))?;
          // Skip all-NULL groups so SQL 3VL never turns `NULL <> outer` into true.
          if !raw_min.is_null() {
            used_byte = used_byte.saturating_add(insert_two_distinct_datum(
              &mut table.group_map,
              &key_buf,
              raw_min,
            ));
            ensure_work_mem(used_byte, budget)?;
          }
          if !raw_max.is_null() {
            used_byte = used_byte.saturating_add(insert_two_distinct_datum(
              &mut table.group_map,
              &key_buf,
              raw_max,
            ));
            ensure_work_mem(used_byte, budget)?;
          }
        } else if let (Some(table), Some(bound_col)) = (generic.as_mut(), single_bound) {
          let raw_val = chunk
            .datum(row_index, bound_col)
            .ok_or(Error::UnresolvedSlot("column"))?;
          if !raw_val.is_null() {
            payload_buf.clear();
            payload_buf.push(raw_val.into_owned());
            used_byte = used_byte.saturating_add(insert_exists_generic(
              table,
              &key_buf,
              &mut payload_buf,
              &mut eq_buf,
            ));
            ensure_work_mem(used_byte, budget)?;
          }
        } else if let Some(set) = set.as_mut() {
          used_byte = used_byte.saturating_add(insert_exists_set(set, &key_buf));
          ensure_work_mem(used_byte, budget)?;
        }
      }
    }
  }
  if let Some(table) = two_distinct {
    exists.row_map = Some(ExistsTable::TwoDistinct(table));
  } else if let Some(table) = generic {
    exists.row_map = Some(ExistsTable::Generic(table));
  } else {
    exists.set = set;
  }
  Ok(())
}
