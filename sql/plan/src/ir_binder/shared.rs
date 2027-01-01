//! Dialect-independent binder rules shared by the AST binders.
//!
//! The PostgreSQL front end binds its own parser AST while MariaDB and Oracle
//! lower `anydb_sql_ir` through [`super::IrBinder`]. Semantic decisions that do
//! not depend on the input AST live here so both paths execute one
//! implementation: numeric promotion, aggregate and window result typing,
//! window-name lookup and conflict-constraint lookup.

use anydb_base::ColId;
use anydb_catalog::ConstraintMeta;
use anydb_expr::{BinaryOp as PlanBinaryOp, CastContext, ExprId, ExprNode, FuncId, can_cast};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::SqlDialect;

use crate::{
  ConstraintNotFoundError, Error, Result, TypeMismatchError,
  catalog::TableSnapshot,
  ir::{
    AggFunc, Assignment, DeferredAutoIdCol, ExprTy, OuterRef, PlanId, PlanIr, Slot, SourceRef,
    SubqueryKind, SubqueryRef, SystemColumn, WindowFunc,
  },
};

/// Nullable boolean result of a predicate expression.
const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};

/// Non-null boolean result of `EXISTS`.
const BOOL_NOT_NULL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: false,
};

/// Sink that owns a plan and records every created expression.
///
/// The PostgreSQL binder keeps expression side tables indexed by `ExprId`, so
/// shared expression helpers cannot write directly to [`PlanIr`] on its
/// behalf. Implementing this trait lets both binders reuse one emitter while
/// each keeps its own expression bookkeeping.
pub trait ExprEmitter {
  /// Mutable plan the helper appends slots, arguments and expressions to.
  fn plan_mut(&mut self) -> &mut PlanIr;
  /// Records one expression node and its type.
  fn emit_expr(&mut self, node: ExprNode, ty: ExprTy) -> Result<ExprId>;
}

impl ExprEmitter for PlanIr {
  fn plan_mut(&mut self) -> &mut PlanIr {
    self
  }

  fn emit_expr(&mut self, node: ExprNode, ty: ExprTy) -> Result<ExprId> {
    self.push_expr(node, ty)
  }
}

/// Chooses the common type of two numeric operands.
///
/// Both operands are promoted to at least `float8` when either is a floating
/// type, `numeric` when either is `numeric`, and otherwise to an integer wide
/// enough for both domains. Mixed signed/unsigned operands reserve one extra
/// bit for the unsigned side: up to 32 bits widen to `int8`, up to 64 bits to
/// `int128`, and beyond that fall back to `numeric`.
pub fn common_numeric_type(left: SqlType, right: SqlType) -> SqlType {
  if left == right {
    return left;
  }
  if left == SqlType::Unknown {
    return right;
  }
  if right == SqlType::Unknown {
    return left;
  }
  if !(left.is_numeric() && right.is_numeric()) {
    return if numeric_rank(left) >= numeric_rank(right) {
      left
    } else {
      right
    };
  }
  if is_float_kind(left) || is_float_kind(right) {
    return SqlType::Float8;
  }
  if left == SqlType::Numeric || right == SqlType::Numeric {
    return SqlType::Numeric;
  }
  let width = int_width(left).max(int_width(right));
  let mixed_signed = int_signed(left) != int_signed(right);
  let signed = int_signed(left) || int_signed(right);
  match (width, signed, mixed_signed) {
    (_, _, true) if width <= 32 => SqlType::Int8,
    // A signed and an unsigned 64-bit value may exceed `int8`.
    (_, _, true) if width <= 64 => SqlType::Int128,
    (_, _, true) => SqlType::Numeric,
    (0..=8, false, _) => SqlType::Uint1,
    (0..=8, true, _) => SqlType::Int1,
    (9..=16, false, _) => SqlType::Uint2,
    (9..=16, true, _) => SqlType::Int2,
    (17..=32, false, _) => SqlType::Uint4,
    (17..=32, true, _) => SqlType::Int4,
    (33..=64, false, _) => SqlType::Uint8,
    (33..=64, true, _) => SqlType::Int8,
    (_, false, _) => SqlType::Uint128,
    (_, true, _) => SqlType::Int128,
  }
}

/// Whether one type is a floating-point operand for numeric promotion.
const fn is_float_kind(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Float4 | SqlType::Float8 | SqlType::BinaryFloat | SqlType::BinaryDouble
  )
}

/// Storage width of an integer type in bits.
const fn int_width(ty: SqlType) -> u8 {
  match ty {
    SqlType::Int1 | SqlType::Uint1 => 8,
    SqlType::Int2 | SqlType::Uint2 | SqlType::Year => 16,
    SqlType::Int4 | SqlType::Uint4 | SqlType::Oid => 32,
    SqlType::Int8 | SqlType::Uint8 => 64,
    SqlType::Int128 | SqlType::Uint128 => 128,
    _ => 0,
  }
}

/// Whether an integer type is signed.
const fn int_signed(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8 | SqlType::Int128
  )
}

/// Width ordering used when operands are not both numeric.
const fn numeric_rank(ty: SqlType) -> u8 {
  match ty {
    SqlType::Int1 | SqlType::Uint1 => 1,
    SqlType::Int2 | SqlType::Uint2 => 2,
    SqlType::Int4 | SqlType::Uint4 | SqlType::Oid => 3,
    SqlType::Int8 | SqlType::Uint8 => 4,
    SqlType::Int128 | SqlType::Uint128 => 5,
    SqlType::Float4 | SqlType::BinaryFloat => 6,
    SqlType::Float8 | SqlType::BinaryDouble | SqlType::Numeric => 7,
    _ => 0,
  }
}

/// Result type of aggregate `func` over one argument of `arg_ty`.
///
/// `count` is always `int8`; integer `sum` widens to `int8` and exact 64-bit
/// and wider sums use `numeric`. An `unknown` argument keeps the PostgreSQL
/// fallback type of its aggregate.
pub const fn agg_result_type(func: AggFunc, arg_ty: SqlType) -> SqlType {
  match func {
    AggFunc::Count => SqlType::Int8,
    AggFunc::Sum => match arg_ty {
      SqlType::Int1
      | SqlType::Uint1
      | SqlType::Int2
      | SqlType::Uint2
      | SqlType::Int4
      | SqlType::Uint4 => SqlType::Int8,
      SqlType::Float4 => SqlType::Float4,
      SqlType::Float8 => SqlType::Float8,
      _ => SqlType::Numeric,
    },
    AggFunc::Avg | AggFunc::VarPop | AggFunc::VarSamp => match arg_ty {
      SqlType::Float4 | SqlType::Float8 => SqlType::Float8,
      _ => SqlType::Numeric,
    },
    AggFunc::Min | AggFunc::Max => {
      if matches!(arg_ty, SqlType::Unknown) {
        SqlType::Text
      } else {
        arg_ty
      }
    }
    AggFunc::ArrayAgg => {
      if matches!(arg_ty, SqlType::Unknown) {
        SqlType::TextArray
      } else {
        arg_ty.array_of()
      }
    }
    AggFunc::BoolAnd | AggFunc::BoolOr | AggFunc::Every => SqlType::Bool,
    AggFunc::BitAnd | AggFunc::BitOr | AggFunc::BitXor => {
      if matches!(arg_ty, SqlType::Unknown) {
        SqlType::Int8
      } else {
        arg_ty
      }
    }
    AggFunc::StringAgg => SqlType::Text,
    AggFunc::JsonbAgg | AggFunc::JsonbObjectAgg => SqlType::Jsonb,
    AggFunc::JsonAgg | AggFunc::JsonObjectAgg => SqlType::Json,
    AggFunc::PercentileCont => {
      if matches!(arg_ty, SqlType::Interval) {
        SqlType::Interval
      } else {
        SqlType::Float8
      }
    }
    AggFunc::PercentileDisc => {
      if matches!(arg_ty, SqlType::Unknown) {
        SqlType::Text
      } else {
        arg_ty
      }
    }
  }
}

/// Resolves a window function name to its shared identity.
///
/// Ordered-set aggregates only exist in grouped form, so they do not resolve
/// as window functions.
pub fn window_func(name: &str) -> Option<WindowFunc> {
  Some(match name {
    "row_number" => WindowFunc::RowNumber,
    "rank" => WindowFunc::Rank,
    "dense_rank" => WindowFunc::DenseRank,
    "percent_rank" => WindowFunc::PercentRank,
    "cume_dist" => WindowFunc::CumeDist,
    "ntile" => WindowFunc::Ntile,
    "lag" => WindowFunc::Lag,
    "lead" => WindowFunc::Lead,
    "first_value" => WindowFunc::FirstValue,
    "last_value" => WindowFunc::LastValue,
    "nth_value" => WindowFunc::NthValue,
    other => match AggFunc::from_name(other)? {
      AggFunc::PercentileCont | AggFunc::PercentileDisc => return None,
      func => WindowFunc::Aggregate(func),
    },
  })
}

/// Result type of window function `func` over an optional argument type.
pub const fn window_result_type(func: WindowFunc, arg_ty: Option<SqlType>) -> SqlType {
  match func {
    WindowFunc::RowNumber | WindowFunc::Rank | WindowFunc::DenseRank | WindowFunc::Ntile => {
      SqlType::Int8
    }
    WindowFunc::PercentRank | WindowFunc::CumeDist => SqlType::Float8,
    WindowFunc::Lag
    | WindowFunc::Lead
    | WindowFunc::FirstValue
    | WindowFunc::LastValue
    | WindowFunc::NthValue => match arg_ty {
      Some(ty) => ty,
      None => SqlType::Text,
    },
    WindowFunc::Aggregate(AggFunc::PercentileCont | AggFunc::PercentileDisc) => SqlType::Text,
    WindowFunc::Aggregate(agg) => agg_result_type(
      agg,
      match arg_ty {
        Some(ty) => ty,
        None => SqlType::Text,
      },
    ),
  }
}

/// Resolves `ON CONFLICT ON CONSTRAINT name` against one table snapshot.
pub fn conflict_constraint<'a>(table: &'a TableSnapshot, name: &str) -> Result<&'a ConstraintMeta> {
  table
    .meta
    .constraint_li
    .iter()
    .find(|meta| meta.name.as_str() == name)
    .ok_or_else(|| {
      Error::ConstraintNotFound(Box::new(ConstraintNotFoundError {
        name: name.into(),
        table: table.meta.name.as_str().into(),
      }))
    })
}

/// Emits a boolean binary comparison.
pub fn emit_bool_binary(
  emit: &mut impl ExprEmitter,
  op: PlanBinaryOp,
  left: ExprId,
  right: ExprId,
) -> Result<ExprId> {
  let left = emit_bpchar_text(emit, left)?;
  let right = emit_bpchar_text(emit, right)?;
  emit.emit_expr(ExprNode::Binary { op, left, right }, BOOL_TY)
}

/// Trims trailing spaces when a blank-padded `character(n)` value crosses into
/// a text operation.
///
/// PostgreSQL ignores trailing spaces in `bpchar` comparisons and removes them
/// when casting `character(n)` to another string type. Values keep their
/// padded storage so plain column output is unchanged.
pub fn emit_bpchar_text(emit: &mut impl ExprEmitter, id: ExprId) -> Result<ExprId> {
  if emit.plan_mut().try_expr_ty(id)?.sql_type != SqlType::Bpchar {
    return Ok(id);
  }
  let arg_li = {
    let plan = emit.plan_mut();
    let start = plan.mark_expr_arg();
    plan.push_expr_arg(id)?;
    plan.expr_arg_range_tail(start)?
  };
  let ty = ExprTy {
    sql_type: SqlType::Text,
    nullable: true,
  };
  let out = emit.emit_expr(
    ExprNode::FuncCall {
      id: FuncId::Rtrim,
      arg_li,
    },
    ty,
  )?;
  emit
    .plan_mut()
    .set_func_name(out, FuncId::Rtrim.sql_name())?;
  Ok(out)
}

/// Emits `left AND right`.
pub fn emit_and(emit: &mut impl ExprEmitter, left: ExprId, right: ExprId) -> Result<ExprId> {
  emit.emit_expr(ExprNode::And(left, right), BOOL_TY)
}

/// Emits `left OR right`.
pub fn emit_or(emit: &mut impl ExprEmitter, left: ExprId, right: ExprId) -> Result<ExprId> {
  emit.emit_expr(ExprNode::Or(left, right), BOOL_TY)
}

/// Emits `NOT expr` with the given nullability.
pub fn emit_not(emit: &mut impl ExprEmitter, expr: ExprId, nullable: bool) -> Result<ExprId> {
  emit.emit_expr(
    ExprNode::Not(expr),
    ExprTy {
      sql_type: SqlType::Bool,
      nullable,
    },
  )
}

/// Operands of one `[NOT] BETWEEN [SYMMETRIC]` predicate.
pub struct BetweenExpr {
  /// Subject compared against the lower bound.
  pub low_subject: ExprId,
  /// Subject compared against the upper bound.
  pub high_subject: ExprId,
  /// Lower bound.
  pub low: ExprId,
  /// Upper bound.
  pub high: ExprId,
  /// Whether `NOT` was present.
  pub negated: bool,
  /// Whether `SYMMETRIC` was present.
  pub symmetric: bool,
}

/// Emits the PostgreSQL expansion of `[NOT] BETWEEN [SYMMETRIC]`.
///
/// `BETWEEN SYMMETRIC` admits either bound order, which expands to the union
/// of both non-symmetric tests; the negated form applies De Morgan so each
/// bound comparison stays explicit.
pub fn emit_between(emit: &mut impl ExprEmitter, bounds: BetweenExpr) -> Result<ExprId> {
  let BetweenExpr {
    low_subject,
    high_subject,
    low,
    high,
    negated,
    symmetric,
  } = bounds;
  if !symmetric {
    let (lo_op, hi_op) = if negated {
      (PlanBinaryOp::Lt, PlanBinaryOp::Gt)
    } else {
      (PlanBinaryOp::Ge, PlanBinaryOp::Le)
    };
    let lower = emit_bool_binary(emit, lo_op, low_subject, low)?;
    let upper = emit_bool_binary(emit, hi_op, high_subject, high)?;
    return if negated {
      emit_or(emit, lower, upper)
    } else {
      emit_and(emit, lower, upper)
    };
  }
  let lower = emit_bool_binary(emit, PlanBinaryOp::Ge, low_subject, low)?;
  let upper = emit_bool_binary(emit, PlanBinaryOp::Le, high_subject, high)?;
  let high_ge = emit_bool_binary(emit, PlanBinaryOp::Ge, high_subject, high)?;
  let low_le = emit_bool_binary(emit, PlanBinaryOp::Le, low_subject, low)?;
  if !negated {
    let first = emit_and(emit, lower, upper)?;
    let second = emit_and(emit, high_ge, low_le)?;
    return emit_or(emit, first, second);
  }
  let low_lt = emit_bool_binary(emit, PlanBinaryOp::Lt, low_subject, low)?;
  let high_gt = emit_bool_binary(emit, PlanBinaryOp::Gt, high_subject, high)?;
  let high_lt = emit_bool_binary(emit, PlanBinaryOp::Lt, high_subject, high)?;
  let low_gt = emit_bool_binary(emit, PlanBinaryOp::Gt, low_subject, low)?;
  let first = emit_or(emit, low_lt, high_gt)?;
  let second = emit_or(emit, high_lt, low_gt)?;
  emit_and(emit, first, second)
}

/// Chooses the common type of two expressions.
///
/// Polymorphic arrays adopt the concrete array type, an implicit cast decides
/// between two casts, and two numeric types use [`common_numeric_type`].
pub fn common_type(left: SqlType, right: SqlType) -> Result<SqlType> {
  if left == right {
    return Ok(left);
  }
  if left == SqlType::Unknown {
    return Ok(right);
  }
  if right == SqlType::Unknown {
    return Ok(left);
  }
  let left_poly_array = matches!(left, SqlType::AnyArray | SqlType::AnyCompatibleArray);
  let right_poly_array = matches!(right, SqlType::AnyArray | SqlType::AnyCompatibleArray);
  if left_poly_array && right.is_array() {
    return Ok(right);
  }
  if right_poly_array && left.is_array() {
    return Ok(left);
  }
  if left.is_numeric() && right.is_numeric() {
    return Ok(common_numeric_type(left, right));
  }
  if can_cast(left, right, CastContext::Implicit) {
    return Ok(right);
  }
  if can_cast(right, left, CastContext::Implicit) {
    return Ok(left);
  }
  Err(Error::TypeMismatch(Box::new(TypeMismatchError {
    from: left.name(),
    to: right.name(),
  })))
}

/// Emits one `AND` or `OR` node, propagating nullability from both operands.
fn emit_bool_pair(
  emit: &mut impl ExprEmitter,
  left: ExprId,
  right: ExprId,
  is_or: bool,
) -> Result<ExprId> {
  let left_nullable = emit.plan_mut().try_expr_ty(left)?.nullable;
  let right_nullable = emit.plan_mut().try_expr_ty(right)?.nullable;
  let ty = ExprTy {
    sql_type: SqlType::Bool,
    nullable: left_nullable || right_nullable,
  };
  let node = if is_or {
    ExprNode::Or(left, right)
  } else {
    ExprNode::And(left, right)
  };
  emit.emit_expr(node, ty)
}

/// Folds an expression list with `AND` or `OR` into a balanced binary tree.
///
/// Adjacent elements are combined bottom-up and an odd trailing element is
/// carried into the next level, keeping the pre-order leaf sequence intact and
/// propagating `nullable`. An empty list yields a non-null boolean constant.
pub fn fold_bool_slice(
  emit: &mut impl ExprEmitter,
  expr_li: &[ExprId],
  is_or: bool,
  empty_value: bool,
) -> Result<ExprId> {
  match *expr_li {
    [] => emit.emit_expr(
      ExprNode::Bool(empty_value),
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: false,
      },
    ),
    [single] => Ok(single),
    [left, right] => emit_bool_pair(emit, left, right, is_or),
    _ => {
      let mut level = Vec::with_capacity(expr_li.len().div_ceil(2));
      let (pairs, rem) = expr_li.as_chunks::<2>();
      for &[left, right] in pairs {
        level.push(emit_bool_pair(emit, left, right, is_or)?);
      }
      if let [tail] = *rem {
        level.push(tail);
      }
      while level.len() > 1 {
        let mut next_len = 0;
        let mut idx = 0;
        while idx + 1 < level.len() {
          let merged = emit_bool_pair(emit, level[idx], level[idx + 1], is_or)?;
          level[next_len] = merged;
          next_len += 1;
          idx += 2;
        }
        if idx < level.len() {
          level[next_len] = level[idx];
          next_len += 1;
        }
        level.truncate(next_len);
      }
      level
        .pop()
        .ok_or(Error::Internal("boolean fold produced no root"))
    }
  }
}

/// Emits `EXISTS (subquery)` with optional `NOT`.
pub fn emit_exists_subquery(
  emit: &mut impl ExprEmitter,
  sub_plan: PlanId,
  negated: bool,
) -> Result<ExprId> {
  let slot = emit.plan_mut().push_slot(Slot::Subquery(SubqueryRef {
    plan: sub_plan,
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }))?;
  let id = emit.emit_expr(ExprNode::Param(slot), BOOL_NOT_NULL_TY)?;
  if negated {
    emit_not(emit, id, false)
  } else {
    Ok(id)
  }
}

/// Emits a scalar subquery with the declared output type.
pub fn emit_scalar_subquery(
  emit: &mut impl ExprEmitter,
  sub_plan: PlanId,
  sql_type: SqlType,
) -> Result<ExprId> {
  let slot = emit.plan_mut().push_slot(Slot::Subquery(SubqueryRef {
    plan: sub_plan,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }))?;
  emit.emit_expr(
    ExprNode::Param(slot),
    ExprTy {
      sql_type,
      nullable: true,
    },
  )
}

/// Emits `left [NOT] IN (subquery)`.
pub fn emit_in_subquery(
  emit: &mut impl ExprEmitter,
  left: ExprId,
  sub_plan: PlanId,
  elem_ty: SqlType,
  negated: bool,
) -> Result<ExprId> {
  let start = emit.plan_mut().mark_expr_arg();
  emit.plan_mut().push_expr_arg(left)?;
  let left_li = emit.plan_mut().expr_arg_range_tail(start)?;
  let slot = emit.plan_mut().push_slot(Slot::Subquery(SubqueryRef {
    plan: sub_plan,
    kind: SubqueryKind::In,
    left_li,
    elem_ty,
  }))?;
  let id = emit.emit_expr(ExprNode::Param(slot), BOOL_TY)?;
  if negated {
    emit_not(emit, id, true)
  } else {
    Ok(id)
  }
}

/// Emits one `CASE` from flattened condition/value pairs.
pub fn emit_case(
  emit: &mut impl ExprEmitter,
  pair_li: &[ExprId],
  default: ExprId,
  sql_type: SqlType,
) -> Result<ExprId> {
  let start = emit.plan_mut().mark_expr_arg();
  for &arg in pair_li {
    emit.plan_mut().push_expr_arg(arg)?;
  }
  let when_li = emit.plan_mut().expr_arg_range_tail(start)?;
  emit.emit_expr(
    ExprNode::Case { when_li, default },
    ExprTy {
      sql_type,
      nullable: true,
    },
  )
}

/// Emits one column reference or correlated outer reference.
pub fn emit_column_ref(
  emit: &mut impl ExprEmitter,
  slot: u32,
  depth: u16,
  sql_type: SqlType,
  nullable: bool,
) -> Result<ExprId> {
  let ty = ExprTy { sql_type, nullable };
  if depth == 0 {
    return emit.emit_expr(ExprNode::Column(slot), ty);
  }
  let slot = emit.plan_mut().push_slot(Slot::OuterRef(OuterRef {
    depth,
    col_slot: slot,
  }))?;
  emit.emit_expr(ExprNode::Param(slot), ty)
}

/// Argument count bounds of one aggregate.
pub const fn agg_arg_bounds(func: AggFunc) -> (usize, usize) {
  match func {
    AggFunc::Count => (0, 1),
    AggFunc::StringAgg | AggFunc::JsonbObjectAgg | AggFunc::JsonObjectAgg => (2, 2),
    _ => (1, 1),
  }
}

/// Argument count bounds of one window function.
pub const fn window_arg_bounds(func: WindowFunc) -> (usize, usize) {
  match func {
    WindowFunc::RowNumber
    | WindowFunc::Rank
    | WindowFunc::DenseRank
    | WindowFunc::PercentRank
    | WindowFunc::CumeDist => (0, 0),
    WindowFunc::Ntile => (1, 1),
    WindowFunc::Lag | WindowFunc::Lead => (1, 3),
    WindowFunc::FirstValue | WindowFunc::LastValue => (1, 1),
    WindowFunc::NthValue => (2, 2),
    WindowFunc::Aggregate(agg) => agg_arg_bounds(agg),
  }
}

/// Resolves one table column by its folded name.
pub fn column_by_name<'a>(
  table: &'a TableSnapshot,
  name: &str,
  case_sensitive: bool,
) -> Result<&'a anydb_catalog::ColumnMeta> {
  let found = if case_sensitive {
    table.col_by_name(name)
  } else {
    table
      .active_col_li()
      .find(|col| col.name.as_str().eq_ignore_ascii_case(name))
  };
  found.ok_or_else(|| Error::UndefinedColumn { name: name.into() })
}

/// Resolves one table column identifier by its folded name.
pub fn column_id_by_name(table: &TableSnapshot, name: &str, case_sensitive: bool) -> Result<ColId> {
  column_by_name(table, name, case_sensitive).map(|col| col.col_id)
}

/// Records the source reference of one data-modification target.
pub fn push_table_source(plan: &mut PlanIr, table: &TableSnapshot) -> Result<()> {
  plan.push_source(SourceRef {
    table_id: table.meta.table_id,
    schema_sig: table.meta.table_version,
  });
  Ok(())
}

/// Resolves one assignment target and records the assignment.
pub fn push_assignment(
  plan: &mut PlanIr,
  table: &TableSnapshot,
  name: &str,
  value: ExprId,
  case_sensitive: bool,
) -> Result<()> {
  let col_id = column_id_by_name(table, name, case_sensitive)?;
  push_assignment_col(plan, col_id, value)
}

/// Records one assignment for an already resolved column identifier.
pub fn push_assignment_col(plan: &mut PlanIr, col_id: ColId, value: ExprId) -> Result<()> {
  plan.push_assignment(Assignment { col_id, value })?;
  Ok(())
}

/// Generated columns deferred to the executor for an upsert plan.
pub fn deferred_auto_id_col_li(
  auto_id_col_li: &[ColId],
  insert_col_li: &[ColId],
  target_col_li: &[ColId],
  has_target: bool,
) -> Vec<DeferredAutoIdCol> {
  if !has_target {
    return Vec::new();
  }
  auto_id_col_li
    .iter()
    .filter(|col_id| !insert_col_li.contains(col_id) && !target_col_li.contains(col_id))
    .map(|col_id| DeferredAutoIdCol { col_id: *col_id })
    .collect()
}

/// Row slot of the leading primary-key column, or `None` without a primary key.
pub fn try_primary_key_slot(table: &TableSnapshot) -> Result<Option<u32>> {
  let Some(pk_li) = table.meta.pk_col_li()? else {
    return Ok(None);
  };
  let Some(first) = pk_li.first().copied() else {
    return Ok(None);
  };
  let Some(slot) = table.active_col_li().position(|col| col.col_id == first) else {
    return Ok(None);
  };
  let slot = u32::try_from(slot).map_err(|_| Error::Internal("primary key slot exceeds u32"))?;
  Ok(Some(slot))
}

/// Row slot of the leading primary-key column, or `None` without a primary key.
pub fn primary_key_slot(table: &TableSnapshot) -> Option<u32> {
  try_primary_key_slot(table).ok().flatten()
}

/// Maps one implicit system column name to its shared identity.
pub fn system_column_of_name(name: &str) -> Option<SystemColumn> {
  Some(match name {
    "tableoid" => SystemColumn::TableOid,
    "xmin" => SystemColumn::Xmin,
    "xmax" => SystemColumn::Xmax,
    "cmin" => SystemColumn::Cmin,
    "cmax" => SystemColumn::Cmax,
    "ctid" => SystemColumn::Ctid,
    _ => return None,
  })
}

/// Implicit system columns declared by `D`, in row order.
pub fn dialect_system_column_li<D: SqlDialect>() -> Vec<SystemColumn> {
  D::IMPLICIT_SYS_COL_LI
    .iter()
    .filter_map(|name| system_column_of_name(name))
    .collect()
}
