use super::*;
use super::exists_int::init_decorrelated_exists_int;
use super::key::{
  direct_col_slot, encode_inner_key_into_agg, encode_inner_key_slot_li, encode_inner_key_sync,
  eval_key_expr_sync, expr_has_column, expr_summary_deterministic, is_inner_payload_col,
  scalar_expr_may_signal,
};
use super::plan::{DecorrelatedExists, ScalarAggKey};

/// Deduplicated compact inner payload rows keyed by encoded correlation key.
pub(super) type ExistsRowMap = ExistsTable;

/// Inline encoded correlation key for an existence probe.
///
/// One fixed-width key segment is 13 bytes, so the common single-column key
/// stays inline while wider keys spill to the heap like a `Vec`.
pub(super) type ExistsKey = SmallVec<[u8; 16]>;

/// Deduplicated payload rows grouped by correlation key.
pub struct ExistsGeneric {
  width: usize,
  group_map: HashMap<ExistsKey, ExistsGroup>,
  payload: Vec<OwnedDatum>,
}

impl ExistsGeneric {
  /// Builds an empty generic payload table for rows of `width` columns.
  pub(super) fn new(width: usize) -> Self {
    Self { width, group_map: HashMap::default(), payload: Vec::new() }
  }
}

/// Payload row indices owned by one group inside the flat arena.
struct ExistsGroup {
  row_li: SmallVec<[usize; 1]>,
}

/// Value summary that suffices for one single-column comparison residual.
#[derive(Clone, Copy)]
enum ExistsSummaryKind {
  Min,
  Max,
  TwoDistinct,
}

/// Compact per-key summary for one single-column comparison residual.
pub struct ExistsSummary {
  group_map: HashMap<ExistsKey, ExistsSummaryGroup>,
}

/// Compact per-key state for a single-column `<>` residual.
///
/// Retains at most one distinct non-null inner value; once a second distinct
/// non-null value appears, the entry transitions to `Many` and matches every
/// non-null outer value in O(1) without storing a second datum.
pub(super) enum TwoDistinctState {
  One(OwnedDatum),
  Many,
}

impl TwoDistinctState {
  /// Updates the summary with a borrowed lane datum.
  /// Returns `true` when the state reaches `Many`.
  #[inline]
  pub(super) fn push_datum(&mut self, value: Datum<'_>) -> bool {
    if value.is_null() {
      return matches!(self, Self::Many);
    }
    match self {
      Self::Many => true,
      Self::One(first) => {
        if cmp_lane_datum(value, first) == Ordering::Equal {
          false
        } else {
          *self = Self::Many;
          true
        }
      }
    }
  }

  /// Updates the summary with an owned datum.
  /// Returns `true` when the state reaches `Many`.
  #[inline]
  pub(super) fn push_owned(&mut self, value: OwnedDatum) -> bool {
    if value.is_null() {
      return matches!(self, Self::Many);
    }
    match self {
      Self::Many => true,
      Self::One(first) => {
        if cmp_datum(&value, first) == Ordering::Equal {
          false
        } else {
          *self = Self::Many;
          true
        }
      }
    }
  }

  /// Evaluates `inner_col <> outer_val` under SQL 3VL.
  ///
  /// A `NULL` outer value yields `UNKNOWN` (false in `EXISTS` and ignored by
  /// `NOT EXISTS`).
  #[inline]
  pub(super) fn matches_ne(&self, outer_val: &OwnedDatum) -> bool {
    if outer_val.is_null() {
      return false;
    }
    match self {
      Self::Many => true,
      Self::One(first) => cmp_datum(first, outer_val) != Ordering::Equal,
    }
  }
}

/// Compact per-key table for `inner_col <> outer_col` on exact types.
pub struct ExistsTwoDistinct {
  pub(super) outer_col: usize,
  pub(super) group_map: HashMap<ExistsKey, TwoDistinctState>,
}

/// Up to two candidate payload values kept for one key.
struct ExistsSummaryGroup {
  first: OwnedDatum,
  second: Option<OwnedDatum>,
}

/// Payload table for a residual `EXISTS` subquery.
pub enum ExistsTable {
  /// Arbitrary residual predicates keep all distinct payload rows.
  Generic(ExistsGeneric),
  /// Single-column comparison residuals keep only a value summary.
  Summary(ExistsSummary),
  /// Direct `inner_col <> outer_col` residuals on exact types keep at most one
  /// concrete value plus a `Many` marker for O(1) lookup.
  TwoDistinct(ExistsTwoDistinct),
}

/// Copies a reusable key buffer into map-owned inline storage.
#[inline]
fn exists_key_from_buf(key: &ScalarAggKey) -> ExistsKey {
  ExistsKey::from_slice(key.as_slice())
}

/// Adds a new non-null correlation key to the plain existence set.
pub(super) fn insert_exists_set(set: &mut HashSet<ExistsKey>, key: &ScalarAggKey) -> usize {
  if !set.contains(key.as_slice()) {
    let owned = exists_key_from_buf(key);
    let byte = owned
      .len()
      .saturating_add(size_of::<ExistsKey>())
      .saturating_add(32);
    set.insert(owned);
    return byte;
  }
  0
}

/// Inserts one payload row into the generic flat-arena table, deduplicating
/// only inside the same correlation key.
pub(super) fn insert_exists_generic(
  table: &mut ExistsGeneric,
  key: &ScalarAggKey,
  payload: &[OwnedDatum],
) -> usize {
  let width = table.width;
  if width == 0 {
    return 0;
  }
  let row_byte = row_work_mem_byte(payload).saturating_add(size_of::<usize>());
  if let Some(group) = table.group_map.get_mut(key.as_slice()) {
    let duplicate = group.row_li.iter().any(|&row| {
      let start = row.saturating_mul(width);
      table
        .payload
        .get(start..start.saturating_add(width))
        .is_some_and(|saved| saved == payload)
    });
    if !duplicate {
      let row = table.payload.len() / width;
      table.payload.extend_from_slice(payload);
      group.row_li.push(row);
      return row_byte;
    }
    0
  } else {
    let row = table.payload.len() / width;
    table.payload.extend_from_slice(payload);
    let mut row_li = SmallVec::new();
    row_li.push(row);
    let byte = key
      .len()
      .saturating_add(size_of::<ExistsKey>())
      .saturating_add(32)
      .saturating_add(row_byte);
    table
      .group_map
      .insert(exists_key_from_buf(key), ExistsGroup { row_li });
    byte
  }
}

/// Compares a borrowed lane value with a stored summary value, avoiding a
/// clone for the fixed-width and string types that stay on the fast path.
#[inline]
fn cmp_lane_datum(value: Datum<'_>, stored: &OwnedDatum) -> Ordering {
  match (value, stored) {
    (Datum::Bool(a), OwnedDatum::Bool(b)) => a.cmp(b),
    (Datum::Int1(a), OwnedDatum::Int1(b)) => a.cmp(b),
    (Datum::Uint1(a), OwnedDatum::Uint1(b)) => a.cmp(b),
    (Datum::Int2(a), OwnedDatum::Int2(b)) => a.cmp(b),
    (Datum::Uint2(a), OwnedDatum::Uint2(b)) => a.cmp(b),
    (Datum::Int4(a), OwnedDatum::Int4(b)) => a.cmp(b),
    (Datum::Uint4(a), OwnedDatum::Uint4(b)) => a.cmp(b),
    (Datum::Int8(a), OwnedDatum::Int8(b)) => a.cmp(b),
    (Datum::Uint8(a), OwnedDatum::Uint8(b)) => a.cmp(b),
    (Datum::Int128(a), OwnedDatum::Int128(b)) => a.cmp(b),
    (Datum::Uint128(a), OwnedDatum::Uint128(b)) => a.cmp(b),
    (Datum::Text(a), OwnedDatum::Text(b)) => a.cmp(b.as_str()),
    (Datum::Bytea(a), OwnedDatum::Bytea(b)) => a.cmp(b.as_slice()),
    (Datum::Uuid(a), OwnedDatum::Uuid(b)) => a.cmp(b),
    (Datum::Timestamp(a), OwnedDatum::Timestamp(b)) => a.cmp(b),
    (Datum::Date(a), OwnedDatum::Date(b)) => a.cmp(b),
    (Datum::Time(a), OwnedDatum::Time(b)) => a.cmp(b),
    (Datum::Oid(a), OwnedDatum::Oid(b)) => a.cmp(b),
    (Datum::Numeric(a), OwnedDatum::Numeric(b)) => a.cmp(b),
    _ => cmp_datum(&value.into_owned(), stored),
  }
}

/// Updates a single-column comparison summary from a borrowed lane value.
fn insert_summary_datum(
  group_map: &mut HashMap<ExistsKey, ExistsSummaryGroup>,
  key: &ScalarAggKey,
  kind: ExistsSummaryKind,
  value: Datum<'_>,
) -> usize {
  if value.is_null() {
    return 0;
  }
  if let Some(group) = group_map.get_mut(key.as_slice()) {
    match kind {
      ExistsSummaryKind::Min => {
        if cmp_lane_datum(value, &group.first) == Ordering::Less {
          let owned = value.into_owned();
          let byte = row_work_mem_byte(slice::from_ref(&owned));
          group.first = owned;
          return byte;
        }
      }
      ExistsSummaryKind::Max => {
        if cmp_lane_datum(value, &group.first) == Ordering::Greater {
          let owned = value.into_owned();
          let byte = row_work_mem_byte(slice::from_ref(&owned));
          group.first = owned;
          return byte;
        }
      }
      ExistsSummaryKind::TwoDistinct => {
        if cmp_lane_datum(value, &group.first) == Ordering::Equal {
          return 0;
        }
        if group.second.is_none() {
          let owned = value.into_owned();
          let byte = row_work_mem_byte(slice::from_ref(&owned));
          group.second = Some(owned);
          return byte;
        }
      }
    }
    0
  } else {
    let owned = value.into_owned();
    let byte = key
      .len()
      .saturating_add(size_of::<ExistsKey>())
      .saturating_add(32)
      .saturating_add(row_work_mem_byte(slice::from_ref(&owned)));
    group_map.insert(
      exists_key_from_buf(key),
      ExistsSummaryGroup {
        first: owned,
        second: None,
      },
    );
    byte
  }
}

/// Updates a single-column comparison summary from an owned value.
fn insert_summary_owned(
  group_map: &mut HashMap<ExistsKey, ExistsSummaryGroup>,
  key: &ScalarAggKey,
  kind: ExistsSummaryKind,
  value: OwnedDatum,
) -> usize {
  if value.is_null() {
    return 0;
  }
  if let Some(group) = group_map.get_mut(key.as_slice()) {
    let byte = row_work_mem_byte(slice::from_ref(&value));
    match kind {
      ExistsSummaryKind::Min => {
        if cmp_datum(&value, &group.first) == Ordering::Less {
          group.first = value;
          return byte;
        }
      }
      ExistsSummaryKind::Max => {
        if cmp_datum(&value, &group.first) == Ordering::Greater {
          group.first = value;
          return byte;
        }
      }
      ExistsSummaryKind::TwoDistinct => {
        if cmp_datum(&value, &group.first) == Ordering::Equal {
          return 0;
        }
        if group.second.is_none() {
          group.second = Some(value);
          return byte;
        }
      }
    }
    0
  } else {
    let byte = key
      .len()
      .saturating_add(size_of::<ExistsKey>())
      .saturating_add(32)
      .saturating_add(row_work_mem_byte(slice::from_ref(&value)));
    group_map.insert(
      exists_key_from_buf(key),
      ExistsSummaryGroup {
        first: value,
        second: None,
      },
    );
    byte
  }
}

/// Updates a `TwoDistinct` summary from a borrowed lane value.
pub(super) fn insert_two_distinct_datum(
  group_map: &mut HashMap<ExistsKey, TwoDistinctState>,
  key: &ScalarAggKey,
  value: Datum<'_>,
) -> usize {
  if value.is_null() {
    return 0;
  }
  if let Some(state) = group_map.get_mut(key.as_slice()) {
    let _ = state.push_datum(value);
    0
  } else {
    let owned = value.into_owned();
    let byte = key
      .len()
      .saturating_add(size_of::<ExistsKey>())
      .saturating_add(32)
      .saturating_add(row_work_mem_byte(slice::from_ref(&owned)));
    group_map.insert(exists_key_from_buf(key), TwoDistinctState::One(owned));
    byte
  }
}

/// Updates a `TwoDistinct` summary from an owned value.
fn insert_two_distinct_owned(
  group_map: &mut HashMap<ExistsKey, TwoDistinctState>,
  key: &ScalarAggKey,
  value: OwnedDatum,
) -> usize {
  if value.is_null() {
    return 0;
  }
  if let Some(state) = group_map.get_mut(key.as_slice()) {
    let _ = state.push_owned(value);
    0
  } else {
    let byte = key
      .len()
      .saturating_add(size_of::<ExistsKey>())
      .saturating_add(32)
      .saturating_add(row_work_mem_byte(slice::from_ref(&value)));
    group_map.insert(exists_key_from_buf(key), TwoDistinctState::One(value));
    byte
  }
}

/// Whether `cmp_datum` agrees with SQL `<>` on both sides of `ty`.
///
/// Text uses collation-sensitive equality and floats have signed-zero / NaN
/// edge cases, so those stay on the full predicate evaluator.
#[inline]
fn binary_ne_safe(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Bool | SqlType::Int1 | SqlType::Uint1 | SqlType::Int2 | SqlType::Uint2
      | SqlType::Int4 | SqlType::Uint4 | SqlType::Int8 | SqlType::Uint8
      | SqlType::Int128 | SqlType::Uint128 | SqlType::Date | SqlType::Time
      | SqlType::Timestamp | SqlType::Oid | SqlType::Uuid | SqlType::Bytea
      | SqlType::Numeric
  )
}

/// Recognizes `payload[0] <> outer[col]` (or reversed) for exact types and
/// returns `(outer_col, sql_type)`.
pub(crate) fn exists_ne_outer_col_ty(
  residual: &Predicate,
  payload_width: usize,
) -> Option<(usize, SqlType)> {
  if payload_width != 1 {
    return None;
  }
  let Predicate::Bound(ScalarExpr::Bound(bound)) = residual else {
    return None;
  };
  let col_map = bound.slot.col_map.as_ref()?.as_slice();
  let plan_ref = PlanIr::as_ref(&bound.plan);
  let ExprNode::Binary {
    op: BinaryOp::Ne,
    left,
    right,
  } = plan_ref.expr.node(bound.expr)?
  else {
    return None;
  };
  let left_ty = plan_ref.expr_ty(*left).sql_type;
  let right_ty = plan_ref.expr_ty(*right).sql_type;
  if left_ty == SqlType::Unknown || left_ty != right_ty || !binary_ne_safe(left_ty) {
    return None;
  }
  let left_inner = is_inner_payload_col(&plan_ref, *left, col_map);
  let right_inner = is_inner_payload_col(&plan_ref, *right, col_map);
  let other = if left_inner {
    *right
  } else if right_inner {
    *left
  } else {
    return None;
  };
  let ExprNode::Param(slot) = plan_ref.expr.node(other)? else {
    return None;
  };
  match plan_ref.slot_li.get(*slot as usize)? {
    Slot::OuterRef(reference) if reference.depth == 1 => {
      Some((reference.col_slot as usize, left_ty))
    }
    _ => None,
  }
}

/// Recognizes `payload[0] <> outer[col]` (or reversed) for exact types.
#[inline]
pub(super) fn exists_ne_outer_col(residual: &Predicate, payload_width: usize) -> Option<usize> {
  exists_ne_outer_col_ty(residual, payload_width).map(|(col, _)| col)
}

/// Evaluates `inner_col <> outer_col` against a compact `TwoDistinct` table.
#[inline]
pub(super) fn exists_two_distinct_match(
  table: &ExistsTwoDistinct,
  key: &[u8],
  outer_row: &[OwnedDatum],
) -> bool {
  let Some(outer_val) = outer_row.get(table.outer_col) else {
    return false;
  };
  if outer_val.is_null() {
    return false;
  }
  table
    .group_map
    .get(key)
    .is_some_and(|state| state.matches_ne(outer_val))
}

/// Recognizes a single-column comparison residual that can be answered from a
/// compact per-key summary instead of retaining every distinct payload row.
fn exists_summary_kind(residual: &Predicate, payload_width: usize) -> Option<ExistsSummaryKind> {
  if payload_width != 1 {
    return None;
  }
  let Predicate::Bound(ScalarExpr::Bound(bound)) = residual else {
    return None;
  };
  let col_map = bound.slot.col_map.as_ref()?;
  let col_map = col_map.as_slice();
  let plan_ref = PlanIr::as_ref(&bound.plan);
  let ExprNode::Binary { op, left, right } = plan_ref.expr.node(bound.expr)? else {
    return None;
  };
  if !matches!(
    op,
    BinaryOp::Ne | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge
  ) {
    return None;
  }
  let left_ty = plan_ref.expr_ty(*left).sql_type;
  let right_ty = plan_ref.expr_ty(*right).sql_type;
  if left_ty == SqlType::Unknown || left_ty != right_ty {
    return None;
  }
  let left_inner = is_inner_payload_col(&plan_ref, *left, col_map);
  let right_inner = is_inner_payload_col(&plan_ref, *right, col_map);
  let (inner_left, other) = if left_inner {
    (true, *right)
  } else if right_inner {
    (false, *left)
  } else {
    return None;
  };
  if expr_has_column(&plan_ref, other, 0) || !expr_summary_deterministic(&plan_ref, other, 0) {
    return None;
  }
  Some(match op {
    BinaryOp::Ne => ExistsSummaryKind::TwoDistinct,
    BinaryOp::Lt | BinaryOp::Le if inner_left => ExistsSummaryKind::Min,
    BinaryOp::Gt | BinaryOp::Ge if inner_left => ExistsSummaryKind::Max,
    BinaryOp::Lt | BinaryOp::Le => ExistsSummaryKind::Max,
    BinaryOp::Gt | BinaryOp::Ge => ExistsSummaryKind::Min,
    _ => return None,
  })
}

/// Probes one encoded outer key against a residual `EXISTS` payload table.
pub(super) fn exists_residual_match<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  table: &ExistsTable,
  key: &[u8],
  outer_row: &[OwnedDatum],
  residual: &Predicate,
  ctx: &ExecContext<D, P, B>,
) -> Result<bool> {
  match table {
    ExistsTable::TwoDistinct(two) => Ok(exists_two_distinct_match(two, key, outer_row)),
    ExistsTable::Generic(generic) => {
      let Some(group) = generic.group_map.get(key) else {
        return Ok(false);
      };
      let width = generic.width;
      if width == 0 {
        return Ok(false);
      }
      for &row in &group.row_li {
        let start = row.saturating_mul(width);
        let Some(candidate) = generic.payload.get(start..start.saturating_add(width)) else {
          return Ok(false);
        };
        ctx.tick(0)?;
        if residual.matches_in(candidate, ctx)? {
          return Ok(true);
        }
      }
      Ok(false)
    }
    ExistsTable::Summary(summary) => {
      let Some(group) = summary.group_map.get(key) else {
        return Ok(false);
      };
      ctx.tick(0)?;
      if residual.matches_in(slice::from_ref(&group.first), ctx)? {
        return Ok(true);
      }
      if let Some(second) = &group.second {
        ctx.tick(0)?;
        if residual.matches_in(slice::from_ref(second), ctx)? {
          return Ok(true);
        }
      }
      Ok(false)
    }
  }
}

pub(super) async fn init_decorrelated_exists<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exists: &mut DecorrelatedExists<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  if exists.int_table.is_some() || exists.set.is_some() || exists.row_map.is_some() {
    return Ok(());
  }
  if super::exists_partial::init_decorrelated_exists_partial(exists, ctx).await? {
    return Ok(());
  }
  if init_decorrelated_exists_int(exists, ctx).await? {
    return Ok(());
  }
  let payload_mode = exists.residual.is_some();
  let payload_width = exists.payload_li.len();
  let ne_outer_col = exists
    .residual
    .as_ref()
    .and_then(|residual| exists_ne_outer_col(residual, payload_width));
  let summary_kind = if ne_outer_col.is_some() {
    None
  } else {
    exists
      .residual
      .as_ref()
      .and_then(|residual| exists_summary_kind(residual, payload_width))
  };
  let key_col_li = exists
    .inner_key_li
    .iter()
    .map(direct_col_slot)
    .collect::<Option<Vec<_>>>();
  let payload_col_li = if payload_mode {
    exists
      .payload_li
      .iter()
      .map(direct_col_slot)
      .collect::<Option<Vec<_>>>()
  } else {
    Some(Vec::new())
  };
  let sync_inner = exists
    .inner_key_li
    .iter()
    .all(|expr| !scalar_expr_may_signal(expr))
    && exists
      .payload_li
      .iter()
      .all(|expr| !scalar_expr_may_signal(expr));
  let mut set = (!payload_mode).then(HashSet::default);
  let mut two_distinct = ne_outer_col.map(|outer_col| ExistsTwoDistinct {
    outer_col,
    group_map: HashMap::default(),
  });
  let mut generic = (payload_mode && ne_outer_col.is_none() && summary_kind.is_none()).then(|| {
    ExistsGeneric {
      width: payload_width,
      group_map: HashMap::default(),
      payload: Vec::new(),
    }
  });
  let mut summary = summary_kind.map(|_| ExistsSummary {
    group_map: HashMap::default(),
  });
  let budget = ctx.work_mem.min(ctx.spill_budget()).max(1);
  let mut used_byte = 0usize;
  let mut key_buf = ScalarAggKey::new();
  let mut payload_buf = Vec::with_capacity(payload_width);
  if let Some(inner) = exists.inner.as_mut() {
    let mut row_buf = DataRow::new();
    while let Some(chunk) = next_boxed(inner, ctx).await? {
      ctx.checkpoint().await?;
      if let Some((key_col_li, payload_col_li)) =
        key_col_li.as_deref().zip(payload_col_li.as_deref())
      {
        for row_index in 0..chunk.row_len() {
          ctx.tick(row_index)?;
          if !encode_inner_key_slot_li(&chunk, row_index, key_col_li, &mut key_buf)? {
            continue;
          }
          if let Some(table) = two_distinct.as_mut() {
            let col = payload_col_li
              .first()
              .copied()
              .ok_or(Error::UnresolvedSlot("column"))?;
            let value = chunk
              .datum(row_index, col)
              .ok_or(Error::UnresolvedSlot("column"))?;
            used_byte = used_byte.saturating_add(insert_two_distinct_datum(
              &mut table.group_map,
              &key_buf,
              value,
            ));
            ensure_work_mem(used_byte, budget)?;
          } else if let Some(kind) = summary_kind {
            let col = payload_col_li
              .first()
              .copied()
              .ok_or(Error::UnresolvedSlot("column"))?;
            let value = chunk
              .datum(row_index, col)
              .ok_or(Error::UnresolvedSlot("column"))?;
            let Some(table) = summary.as_mut() else {
              return Err(Error::Invalid("missing exists summary"));
            };
            used_byte = used_byte.saturating_add(insert_summary_datum(
              &mut table.group_map,
              &key_buf,
              kind,
              value,
            ));
            ensure_work_mem(used_byte, budget)?;
          } else if let Some(table) = generic.as_mut() {
            payload_buf.clear();
            for &col in payload_col_li {
              let value = chunk
                .datum(row_index, col)
                .ok_or(Error::UnresolvedSlot("column"))?;
              payload_buf.push(value.into_owned());
            }
            used_byte = used_byte.saturating_add(insert_exists_generic(
              table,
              &key_buf,
              &payload_buf,
            ));
            ensure_work_mem(used_byte, budget)?;
          } else if let Some(set) = set.as_mut() {
            used_byte = used_byte.saturating_add(insert_exists_set(set, &key_buf));
            ensure_work_mem(used_byte, budget)?;
          }
        }
      } else {
        for row_index in 0..chunk.row_len() {
          ctx.tick(row_index)?;
          chunk.fill_row(row_index, &mut row_buf);
          let key_ok = if sync_inner {
            encode_inner_key_sync(&exists.inner_key_li, &row_buf, &mut key_buf, ctx)?
          } else {
            encode_inner_key_into_agg(&exists.inner_key_li, &row_buf, &mut key_buf, ctx).await?
          };
          if !key_ok {
            continue;
          }
          if let Some(table) = two_distinct.as_mut() {
            let payload_expr = exists
              .payload_li
              .first()
              .ok_or(Error::UnresolvedSlot("column"))?;
            let value = if sync_inner {
              eval_key_expr_sync(payload_expr, &row_buf, ctx)?
            } else {
              eval_row_async(ctx, |ctx| payload_expr.eval_in(&row_buf, ctx)).await?
            };
            used_byte = used_byte.saturating_add(insert_two_distinct_owned(
              &mut table.group_map,
              &key_buf,
              value,
            ));
            ensure_work_mem(used_byte, budget)?;
          } else if let Some(kind) = summary_kind {
            let payload_expr = exists
              .payload_li
              .first()
              .ok_or(Error::UnresolvedSlot("column"))?;
            let value = if sync_inner {
              eval_key_expr_sync(payload_expr, &row_buf, ctx)?
            } else {
              eval_row_async(ctx, |ctx| payload_expr.eval_in(&row_buf, ctx)).await?
            };
            let Some(table) = summary.as_mut() else {
              return Err(Error::Invalid("missing exists summary"));
            };
            used_byte = used_byte.saturating_add(insert_summary_owned(
              &mut table.group_map,
              &key_buf,
              kind,
              value,
            ));
            ensure_work_mem(used_byte, budget)?;
          } else if let Some(table) = generic.as_mut() {
            payload_buf.clear();
            if sync_inner {
              for expr in &exists.payload_li {
                payload_buf.push(eval_key_expr_sync(expr, &row_buf, ctx)?);
              }
            } else {
              for expr in &exists.payload_li {
                payload_buf.push(eval_row_async(ctx, |ctx| expr.eval_in(&row_buf, ctx)).await?);
              }
            }
            used_byte = used_byte.saturating_add(insert_exists_generic(
              table,
              &key_buf,
              &payload_buf,
            ));
            ensure_work_mem(used_byte, budget)?;
          } else if let Some(set) = set.as_mut() {
            used_byte = used_byte.saturating_add(insert_exists_set(set, &key_buf));
            ensure_work_mem(used_byte, budget)?;
          }
        }
      }
    }
  }
  if payload_mode {
    exists.row_map = match (two_distinct, generic, summary) {
      (Some(table), _, _) => Some(ExistsTable::TwoDistinct(table)),
      (_, Some(table), _) => Some(ExistsTable::Generic(table)),
      (_, _, Some(table)) => Some(ExistsTable::Summary(table)),
      _ => None,
    };
  } else {
    exists.set = set;
  }
  Ok(())
}
