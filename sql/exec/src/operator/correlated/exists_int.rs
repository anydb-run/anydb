use super::*;
use super::exists::exists_ne_outer_col_ty;
use super::key::{direct_col_slot, eval_key_expr_sync, scalar_expr_may_signal};
use super::plan::{DecorrelatedExists, OuterKeyExpr};
use super::prefix::fill_outer_stack;

/// Charged memory bytes per distinct key in [`ExistsIntSet`].
///
/// Accounts for the `i64` key plus 8 bytes of hash-table overhead.
const INT_SET_ENTRY_BYTE: usize = size_of::<i64>() + 8;
/// Charged memory bytes per distinct key in [`ExistsIntTwoDistinct`].
///
/// Accounts for the `i64` key plus the 16-byte [`TwoDistinctI64`] summary.
const INT_TWO_DISTINCT_ENTRY_BYTE: usize = size_of::<i64>() + size_of::<TwoDistinctI64>();

/// Exact single-column integer key domain widened losslessly to `i64`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExistsIntKey {
  /// Signed exact integer types (`Int1`, `Int2`, `Int4`, `Int8`).
  Int,
  /// Calendar date (`Date`, stored as `i32` days since the Unix epoch).
  Date,
}

/// Returns the shared lossless `i64` domain when both correlation sides are
/// compatible exact integers or both are `Date`.
#[inline]
pub(crate) fn exists_int_key_kind(inner_ty: SqlType, outer_ty: SqlType) -> Option<ExistsIntKey> {
  match (inner_ty, outer_ty) {
    (
      SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8,
      SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8,
    ) => Some(ExistsIntKey::Int),
    (SqlType::Date, SqlType::Date) => Some(ExistsIntKey::Date),
    _ => None,
  }
}

/// Returns the lossless `i64` domain for one exact integer or `Date` type.
#[inline]
fn single_int_key_kind(ty: SqlType) -> Option<ExistsIntKey> {
  exists_int_key_kind(ty, ty)
}

/// Recognizes an exact integer or `Date` `inner_col <> outer_col` residual.
pub(super) fn exists_ne_int_spec(
  residual: &Predicate,
  payload_width: usize,
) -> Option<(usize, ExistsIntKey)> {
  let (outer_col, ty) = exists_ne_outer_col_ty(residual, payload_width)?;
  let kind = single_int_key_kind(ty)?;
  Some((outer_col, kind))
}

/// Widens a borrowed datum inside `kind` into an `i64`.
#[inline]
fn datum_as_i64(value: Datum<'_>, kind: ExistsIntKey) -> Option<i64> {
  match kind {
    ExistsIntKey::Int => match value {
      Datum::Int1(v) => Some(i64::from(v)),
      Datum::Int2(v) => Some(i64::from(v)),
      Datum::Int4(v) => Some(i64::from(v)),
      Datum::Int8(v) => Some(v),
      _ => None,
    },
    ExistsIntKey::Date => match value {
      Datum::Date(v) => Some(i64::from(v)),
      _ => None,
    },
  }
}

/// Widens an owned datum inside `kind` into an `i64`.
#[inline]
fn owned_as_i64(value: &OwnedDatum, kind: ExistsIntKey) -> Option<i64> {
  match kind {
    ExistsIntKey::Int => match value {
      OwnedDatum::Int1(v) => Some(i64::from(*v)),
      OwnedDatum::Int2(v) => Some(i64::from(*v)),
      OwnedDatum::Int4(v) => Some(i64::from(*v)),
      OwnedDatum::Int8(v) => Some(*v),
      _ => None,
    },
    ExistsIntKey::Date => match value {
      OwnedDatum::Date(v) => Some(i64::from(*v)),
      _ => None,
    },
  }
}

/// Extracts a non-null `i64` from a borrowed datum, rejecting domain conflicts.
#[inline]
pub(super) fn non_null_i64_datum(value: Datum<'_>, kind: ExistsIntKey) -> Result<Option<i64>> {
  if value.is_null() {
    return Ok(None);
  }
  datum_as_i64(value, kind)
    .map(Some)
    .ok_or(Error::Invalid("exists integer value does not match key domain"))
}

/// Extracts a non-null `i64` from an owned datum, rejecting domain conflicts.
#[inline]
fn non_null_i64_owned(value: &OwnedDatum, kind: ExistsIntKey) -> Result<Option<i64>> {
  if value.is_null() {
    return Ok(None);
  }
  owned_as_i64(value, kind)
    .map(Some)
    .ok_or(Error::Invalid("exists integer value does not match key domain"))
}

/// Compact per-key state for an exact integer `<>` residual.
///
/// Occupies 16 bytes with no heap allocation and no `OwnedDatum` cloning.
#[derive(Clone, Copy)]
pub(super) enum TwoDistinctI64 {
  One(i64),
  Many,
}

impl TwoDistinctI64 {
  /// Updates the summary with one non-null inner integer value.
  #[inline]
  fn push(&mut self, value: i64) {
    if let Self::One(first) = *self
      && first != value
    {
      *self = Self::Many;
    }
  }

  /// Evaluates `inner_col <> outer_val` for a non-null outer integer value.
  #[inline]
  fn matches_ne(self, outer_val: i64) -> bool {
    match self {
      Self::Many => true,
      Self::One(first) => first != outer_val,
    }
  }
}

/// Compact single-column exact integer set for residual-free `EXISTS`.
pub(crate) struct ExistsIntSet {
  key_kind: ExistsIntKey,
  set: HashSet<i64>,
}

impl ExistsIntSet {
  pub(super) fn new(key_kind: ExistsIntKey) -> Self {
    Self {
      key_kind,
      set: HashSet::default(),
    }
  }

  #[inline]
  pub(super) fn insert(&mut self, key: i64) -> usize {
    if self.set.insert(key) {
      INT_SET_ENTRY_BYTE
    } else {
      0
    }
  }

  #[inline]
  fn contains(&self, key: i64) -> bool {
    self.set.contains(&key)
  }
}

/// Compact per-key table for exact integer `inner_col <> outer_col` residuals.
pub(crate) struct ExistsIntTwoDistinct {
  key_kind: ExistsIntKey,
  val_kind: ExistsIntKey,
  outer_col: usize,
  group_map: HashMap<i64, TwoDistinctI64>,
}

impl ExistsIntTwoDistinct {
  pub(super) fn new(key_kind: ExistsIntKey, val_kind: ExistsIntKey, outer_col: usize) -> Self {
    Self {
      key_kind,
      val_kind,
      outer_col,
      group_map: HashMap::default(),
    }
  }

  #[inline]
  pub(super) fn insert(&mut self, key: i64, value: i64) -> usize {
    if let Some(state) = self.group_map.get_mut(&key) {
      state.push(value);
      0
    } else {
      self.group_map.insert(key, TwoDistinctI64::One(value));
      INT_TWO_DISTINCT_ENTRY_BYTE
    }
  }

  #[inline]
  fn matches_i64(&self, key: i64, outer_val: i64) -> bool {
    self
      .group_map
      .get(&key)
      .is_some_and(|state| state.matches_ne(outer_val))
  }
}

/// Compact `i64`-keyed hash table for single-column exact integer `EXISTS`.
pub(crate) enum ExistsIntTable {
  Set(ExistsIntSet),
  TwoDistinct(ExistsIntTwoDistinct),
}

/// Builds a compact integer hash table when the `EXISTS` plan qualifies.
///
/// Returns `Ok(true)` when `exists.int_table` was populated and `Ok(false)`
/// when the caller should fall back to the byte-keyed hash table.
pub(super) async fn init_decorrelated_exists_int<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exists: &mut DecorrelatedExists<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<bool> {
  let Some(key_kind) = exists.int_key_kind else {
    return Ok(false);
  };
  if exists.inner_key_li.len() != 1 || exists.outer_key_li.len() != 1 {
    return Ok(false);
  }
  let payload_mode = exists.residual.is_some();
  let ne_spec = if payload_mode {
    let Some(spec) = exists
      .residual
      .as_ref()
      .and_then(|residual| exists_ne_int_spec(residual, exists.payload_li.len()))
    else {
      return Ok(false);
    };
    Some(spec)
  } else {
    None
  };
  let budget = ctx.work_mem.min(ctx.spill_budget()).max(1);
  let table = match ne_spec {
    None => init_int_set(exists, key_kind, budget, ctx).await?,
    Some((outer_col, val_kind)) => {
      init_int_two_distinct(exists, key_kind, outer_col, val_kind, budget, ctx).await?
    }
  };
  exists.int_table = Some(table);
  Ok(true)
}

async fn init_int_set<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exists: &mut DecorrelatedExists<B>,
  key_kind: ExistsIntKey,
  budget: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<ExistsIntTable> {
  let key_expr = &exists.inner_key_li[0];
  let key_col = direct_col_slot(key_expr);
  let sync_inner = !scalar_expr_may_signal(key_expr);
  let mut table = ExistsIntSet::new(key_kind);
  let mut used_byte = 0usize;
  if let Some(inner) = exists.inner.as_mut() {
    let mut row_buf = DataRow::new();
    while let Some(chunk) = next_boxed(inner, ctx).await? {
      ctx.checkpoint().await?;
      if let Some(col) = key_col {
        for row_index in 0..chunk.row_len() {
          ctx.tick(row_index)?;
          let raw = chunk
            .datum(row_index, col)
            .ok_or(Error::UnresolvedSlot("column"))?;
          let Some(key) = non_null_i64_datum(raw, key_kind)? else {
            continue;
          };
          let added = table.insert(key);
          if added > 0 {
            used_byte = used_byte.saturating_add(added);
            ensure_work_mem(used_byte, budget)?;
          }
        }
      } else {
        for row_index in 0..chunk.row_len() {
          ctx.tick(row_index)?;
          chunk.fill_row(row_index, &mut row_buf);
          let raw = if sync_inner {
            eval_key_expr_sync(key_expr, &row_buf, ctx)?
          } else {
            eval_row_async(ctx, |ctx| key_expr.eval_in(&row_buf, ctx)).await?
          };
          let Some(key) = non_null_i64_owned(&raw, key_kind)? else {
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
  }
  Ok(ExistsIntTable::Set(table))
}

async fn init_int_two_distinct<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exists: &mut DecorrelatedExists<B>,
  key_kind: ExistsIntKey,
  outer_col: usize,
  val_kind: ExistsIntKey,
  budget: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<ExistsIntTable> {
  let key_expr = &exists.inner_key_li[0];
  let payload_expr = exists
    .payload_li
    .first()
    .ok_or(Error::UnresolvedSlot("column"))?;
  let key_col = direct_col_slot(key_expr);
  let payload_col = direct_col_slot(payload_expr);
  let sync_inner = !scalar_expr_may_signal(key_expr) && !scalar_expr_may_signal(payload_expr);
  let mut table = ExistsIntTwoDistinct::new(key_kind, val_kind, outer_col);
  let mut used_byte = 0usize;
  if let Some(inner) = exists.inner.as_mut() {
    let mut row_buf = DataRow::new();
    while let Some(chunk) = next_boxed(inner, ctx).await? {
      ctx.checkpoint().await?;
      if let Some((key_col, payload_col)) = key_col.zip(payload_col) {
        for row_index in 0..chunk.row_len() {
          ctx.tick(row_index)?;
          let raw_key = chunk
            .datum(row_index, key_col)
            .ok_or(Error::UnresolvedSlot("column"))?;
          let Some(key) = non_null_i64_datum(raw_key, key_kind)? else {
            continue;
          };
          let raw_val = chunk
            .datum(row_index, payload_col)
            .ok_or(Error::UnresolvedSlot("column"))?;
          let Some(val) = non_null_i64_datum(raw_val, val_kind)? else {
            continue;
          };
          let added = table.insert(key, val);
          if added > 0 {
            used_byte = used_byte.saturating_add(added);
            ensure_work_mem(used_byte, budget)?;
          }
        }
      } else {
        for row_index in 0..chunk.row_len() {
          ctx.tick(row_index)?;
          chunk.fill_row(row_index, &mut row_buf);
          let raw_key = if sync_inner {
            eval_key_expr_sync(key_expr, &row_buf, ctx)?
          } else {
            eval_row_async(ctx, |ctx| key_expr.eval_in(&row_buf, ctx)).await?
          };
          let Some(key) = non_null_i64_owned(&raw_key, key_kind)? else {
            continue;
          };
          let raw_val = if sync_inner {
            eval_key_expr_sync(payload_expr, &row_buf, ctx)?
          } else {
            eval_row_async(ctx, |ctx| payload_expr.eval_in(&row_buf, ctx)).await?
          };
          let Some(val) = non_null_i64_owned(&raw_val, val_kind)? else {
            continue;
          };
          let added = table.insert(key, val);
          if added > 0 {
            used_byte = used_byte.saturating_add(added);
            ensure_work_mem(used_byte, budget)?;
          }
        }
      }
    }
  }
  Ok(ExistsIntTable::TwoDistinct(table))
}

/// Evaluates one outer row against a compact integer `EXISTS` table.
pub(super) async fn probe_exists_int_row<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  table: &ExistsIntTable,
  outer_key_li: &[OuterKeyExpr],
  row: &[OwnedDatum],
  ctx: &mut ExecContext<D, P, B>,
) -> Result<bool> {
  let Some(outer_key) = outer_key_li.first() else {
    return Ok(false);
  };
  let key_kind = match table {
    ExistsIntTable::Set(set) => set.key_kind,
    ExistsIntTable::TwoDistinct(two) => two.key_kind,
  };
  let key_opt = match outer_key {
    OuterKeyExpr::Col(idx) => {
      let Some(value) = row.get(*idx) else {
        return Ok(false);
      };
      non_null_i64_owned(value, key_kind)?
    }
    OuterKeyExpr::Expr(expr) => {
      let value = eval_row_async(ctx, |ctx| expr.eval_in(row, ctx)).await?;
      non_null_i64_owned(&value, key_kind)?
    }
  };
  let Some(key) = key_opt else {
    return Ok(false);
  };
  match table {
    ExistsIntTable::Set(set) => Ok(set.contains(key)),
    ExistsIntTable::TwoDistinct(two) => {
      let Some(outer_val) = row.get(two.outer_col) else {
        return Ok(false);
      };
      let Some(outer_i64) = non_null_i64_owned(outer_val, two.val_kind)? else {
        return Ok(false);
      };
      Ok(two.matches_i64(key, outer_i64))
    }
  }
}

/// Probes one outer `DataChunk` directly against a compact integer table,
/// avoiding row materialization on direct-column correlation keys.
pub(super) async fn probe_exists_int_chunk<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  table: &ExistsIntTable,
  outer_key_li: &[OuterKeyExpr],
  chunk: &DataChunk,
  outer: Option<&OuterRowCell>,
  parent_outer: Option<&OuterRowCell>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Vec<bool>> {
  let row_cnt = chunk.row_len();
  let mut hits = vec![false; row_cnt];
  let Some(outer_key) = outer_key_li.first() else {
    return Ok(hits);
  };
  if let OuterKeyExpr::Col(key_col) = *outer_key {
    match table {
      ExistsIntTable::Set(set) => {
        for (row_index, hit) in hits.iter_mut().enumerate() {
          ctx.tick(row_index)?;
          let Some(raw) = chunk.datum(row_index, key_col) else {
            continue;
          };
          if let Some(key) = non_null_i64_datum(raw, set.key_kind)? {
            *hit = set.contains(key);
          }
        }
      }
      ExistsIntTable::TwoDistinct(two) => {
        for (row_index, hit) in hits.iter_mut().enumerate() {
          ctx.tick(row_index)?;
          let Some(raw_key) = chunk.datum(row_index, key_col) else {
            continue;
          };
          let Some(key) = non_null_i64_datum(raw_key, two.key_kind)? else {
            continue;
          };
          let Some(raw_val) = chunk.datum(row_index, two.outer_col) else {
            continue;
          };
          if let Some(outer_i64) = non_null_i64_datum(raw_val, two.val_kind)? {
            *hit = two.matches_i64(key, outer_i64);
          }
        }
      }
    }
    return Ok(hits);
  }
  let mut row_buf = DataRow::new();
  for (row_index, hit) in hits.iter_mut().enumerate() {
    ctx.tick(row_index)?;
    chunk.fill_row(row_index, &mut row_buf);
    fill_outer_stack(outer, parent_outer, &row_buf);
    *hit = probe_exists_int_row(table, outer_key_li, &row_buf, ctx).await?;
  }
  Ok(hits)
}
