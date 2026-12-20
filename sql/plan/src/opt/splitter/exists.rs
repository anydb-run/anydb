//! Partial aggregation pushdown analysis for decorrelated `EXISTS` inner scans.

use anydb_base::{ColId, SqlType};
use anydb_expr::{CollationHint, ColumnHint};

use crate::ir::{PlanId, PlanNode, PlanRef};

/// Partial aggregation shape pushed below a decorrelated `HashExists` operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExistsPartialAggKind {
  /// Residual-free `EXISTS`: `GROUP BY inner_key_li` deduplicates matching keys.
  Dedupe,
  /// Single-column `inner_col <> outer_col`: `GROUP BY inner_key_li` with
  /// `MIN(inner_col), MAX(inner_col)` compresses each group to one row.
  MinMax,
}

/// Pushdown specification for a decorrelated `EXISTS` inner base-table scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExistsPartialAggSpec {
  /// Aggregation strategy to execute inside the coprocessor.
  pub kind: ExistsPartialAggKind,
  /// Correlation key column slots on the base scan.
  pub key_slot_li: Vec<u32>,
  /// Base-table column identifiers aligned with `key_slot_li`.
  pub key_col_li: Vec<ColId>,
  /// Inner column slot compared via `<>` (set only for [`ExistsPartialAggKind::MinMax`]).
  pub val_slot: Option<u32>,
  /// Base-table column identifier for `val_slot` (set only for [`ExistsPartialAggKind::MinMax`]).
  pub val_col: Option<ColId>,
  /// SQL type of `val_slot` (set only for [`ExistsPartialAggKind::MinMax`]).
  pub val_ty: Option<SqlType>,
}

/// Whether `MIN`/`MAX` over `ty` preserves exact SQL `<>` 3VL semantics.
///
/// Floats have signed-zero / `NaN` edge cases and text uses collation-sensitive
/// comparison, so only exact binary-comparable types qualify.
pub const fn binary_ne_minmax_safe(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Bool
      | SqlType::Int1
      | SqlType::Uint1
      | SqlType::Int2
      | SqlType::Uint2
      | SqlType::Int4
      | SqlType::Uint4
      | SqlType::Int8
      | SqlType::Uint8
      | SqlType::Int128
      | SqlType::Uint128
      | SqlType::Date
      | SqlType::Time
      | SqlType::Timestamp
      | SqlType::Oid
      | SqlType::Uuid
      | SqlType::Bytea
      | SqlType::Numeric
  )
}

/// Checks whether `val_slot` has an exact, pushable `MIN`/`MAX` wire type.
fn val_slot_minmax_safe(
  col_id: ColId,
  hint: Option<&ColumnHint>,
  val_ty: SqlType,
) -> Option<ColId> {
  if !binary_ne_minmax_safe(val_ty) {
    return None;
  }
  if let Some(hint) = hint {
    if !hint.is_numeric_pushable() || hint.collation == CollationHint::Locale {
      return None;
    }
  } else if val_ty == SqlType::Numeric {
    return None;
  }
  Some(col_id)
}

/// Checks whether a key slot can safely appear in `GROUP BY` inside TiKV.
fn key_slot_safe(hint: Option<&ColumnHint>, fallback_ty: SqlType) -> bool {
  match hint {
    Some(hint) => {
      !matches!(hint.kind, SqlType::Float4 | SqlType::Float8)
        && hint.is_numeric_pushable()
        && hint.collation != CollationHint::Locale
    }
    None => !matches!(fallback_ty, SqlType::Float4 | SqlType::Float8 | SqlType::Numeric | SqlType::Unknown),
  }
}

/// Classifies a decorrelated `EXISTS` base-table scan for `PartialAgg` pushdown.
///
/// - When `val_slot` is `None`, returns [`ExistsPartialAggKind::Dedupe`] to push
///   `GROUP BY key_slot_li` with an empty aggregate list.
/// - When `val_slot` is `Some((slot, ty))`, returns [`ExistsPartialAggKind::MinMax`]
///   to push `GROUP BY key_slot_li` with `MIN(slot), MAX(slot)`.
pub fn analyze_exists_partial_agg(
  plan: &PlanRef<'_>,
  scan_id: PlanId,
  key_slot_li: &[u32],
  val_spec: Option<(u32, SqlType)>,
  col_hint_li: &[ColumnHint],
) -> Option<ExistsPartialAggSpec> {
  if key_slot_li.is_empty() || plan.is_rls_scan(scan_id) {
    return None;
  }
  let PlanNode::Scan(scan) = plan.node(scan_id)? else {
    return None;
  };
  let col_slice = plan
    .col_ref_li
    .get(scan.col_li.start as usize..scan.col_li.end as usize)?;
  let mut key_col_li = Vec::with_capacity(key_slot_li.len());
  for &slot in key_slot_li {
    let idx = usize::try_from(slot).ok()?;
    let &col_id = col_slice.get(idx)?;
    let hint = col_hint_li.get(idx);
    let fallback_ty = hint.map_or(SqlType::Unknown, |item| item.kind);
    if !key_slot_safe(hint, fallback_ty) {
      return None;
    }
    key_col_li.push(col_id);
  }
  match val_spec {
    None => Some(ExistsPartialAggSpec {
      kind: ExistsPartialAggKind::Dedupe,
      key_slot_li: key_slot_li.to_vec(),
      key_col_li,
      val_slot: None,
      val_col: None,
      val_ty: None,
    }),
    Some((val_slot, val_ty)) => {
      let idx = usize::try_from(val_slot).ok()?;
      let &raw_col_id = col_slice.get(idx)?;
      let val_col = val_slot_minmax_safe(raw_col_id, col_hint_li.get(idx), val_ty)?;
      Some(ExistsPartialAggSpec {
        kind: ExistsPartialAggKind::MinMax,
        key_slot_li: key_slot_li.to_vec(),
        key_col_li,
        val_slot: Some(val_slot),
        val_col: Some(val_col),
        val_ty: Some(val_ty),
      })
    }
  }
}
