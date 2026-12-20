//! `ExprIr` to TiPB expression compilation.

use std::cell::RefCell;

use anydb_base::{Error as BaseError, SqlType};
use anydb_expr::{
  BinaryOp, ColumnHint, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, ParamValue, SchemaHint,
  UnaryOp, is_tikv_pushable,
};
use anydb_kv::{KvError, KvResult, numeric_field_type, wider_sql_type};
use anydb_kv_proto::tipb::{self, ExprType, ScalarFuncSig};
use anydb_tuple::{encode_date_wire, encode_decimal, encode_i64, encode_value_f64};

use crate::{
  Kind, KindMemo, column_ref, family_type, infer_kind, int_literal, literal, needs_cast, null_expr,
  resolve_null_kind, scalar, scalar_with_field, wire_kind,
};

/// Builds an unsigned integer literal.
fn uint_literal(value: u64) -> tipb::Expr {
  literal(
    ExprType::Uint64,
    value.to_be_bytes().to_vec(),
    SqlType::Uint8,
  )
}

/// Builds a float literal.
fn float_literal(value: f64) -> tipb::Expr {
  literal(
    ExprType::Float64,
    encode_value_f64(value).to_be_bytes().to_vec(),
    SqlType::Float8,
  )
}

/// Builds a text literal.
fn text_literal(value: &str) -> tipb::Expr {
  literal(ExprType::String, value.as_bytes().to_vec(), SqlType::Text)
}

/// Compiles one `ExprIr` subtree into a pushable TiPB expression.
pub fn compile_expr_ir(
  ir: &ExprIr<'_>,
  root: ExprId,
  schema: &SchemaHint<'_>,
  policy: EvalPolicy,
) -> KvResult<tipb::Expr> {
  if is_tikv_pushable(ir, root, schema, policy).is_local() {
    return Err(KvError::Coprocessor("expression must stay local"));
  }
  let memo = RefCell::new(vec![None; ir.node_li().len()]);
  compile_node(ir, root, schema, &memo)
}

/// Wraps one already compiled child in a cast when its wire family differs.
fn coerce_compiled(
  ir: &ExprIr<'_>,
  id: ExprId,
  schema: &SchemaHint<'_>,
  target: SqlType,
  child: tipb::Expr,
  memo: &KindMemo,
) -> KvResult<tipb::Expr> {
  let from = resolve_null_kind(infer_kind(ir, id, schema, memo));
  if needs_cast(from, target) {
    Ok(scalar(
      cast_sig(wire_kind(from), wire_kind(target))?,
      target,
      vec![child],
    ))
  } else {
    Ok(child)
  }
}

/// Compiles one child and coerces it to the target wire family.
///
/// A `NULL` literal is emitted with the target family's `FieldType` so a TiKV
/// signature validator such as `Eqreal` or `CaseWhenInt` accepts it.
fn coerce_expr_to(
  ir: &ExprIr<'_>,
  id: ExprId,
  schema: &SchemaHint<'_>,
  target: SqlType,
  memo: &KindMemo,
) -> KvResult<tipb::Expr> {
  let target = resolve_null_kind(target);
  if matches!(ir.node(id), Some(ExprNode::Null)) {
    return Ok(null_expr(target));
  }
  let child = compile_node(ir, id, schema, memo)?;
  coerce_compiled(ir, id, schema, target, child, memo)
}

/// Result type of one built-in function.
pub(super) fn func_ret_kind(func: FuncId, arg_kind: SqlType) -> SqlType {
  // Only built-ins the pushdown classifier can emit need a special case here.
  match func {
    FuncId::Abs | FuncId::Mod => arg_kind,
    FuncId::Ceil | FuncId::Ceiling | FuncId::Floor | FuncId::Round => SqlType::Float8,
    FuncId::BitLength => SqlType::Int4,
    FuncId::Like => SqlType::Bool,
    FuncId::VecL1Distance
    | FuncId::VecL2Distance
    | FuncId::VecCosineDistance
    | FuncId::VecNegativeInnerProduct
    | FuncId::VecL2Norm => SqlType::Float8,
    _ => func.signature().ret,
  }
}

/// Compiles one column reference, restoring a declared `numeric` scale.
///
/// Stored values may omit trailing fractional zeros after an integer cast or
/// an older load. Wrapping the reference in `CastDecimalAsDecimal` with the
/// catalog field type makes TiKV arithmetic and aggregates observe the same
/// scale as a local scan, which applies `apply_numeric_scale` after decoding.
fn numeric_column_expr(slot: u32, kind: SqlType, hint: Option<ColumnHint>) -> tipb::Expr {
  let base = column_ref(slot, kind);
  let Some(hint) = hint else {
    return base;
  };
  if kind != SqlType::Numeric || hint.kind != SqlType::Numeric {
    return base;
  }
  let (Some(prec), Some(scale)) = (hint.numeric_prec, hint.numeric_scale) else {
    return base;
  };
  scalar_with_field(
    ScalarFuncSig::CastDecimalAsDecimal,
    vec![base],
    numeric_field_type(prec, scale),
  )
}

/// Recursively compiles one node with its inferred result type.
fn compile_node(
  ir: &ExprIr<'_>,
  id: ExprId,
  schema: &SchemaHint<'_>,
  memo: &KindMemo,
) -> KvResult<tipb::Expr> {
  let node = ir
    .node(id)
    .ok_or(KvError::Coprocessor("expression index out of range"))?;
  let kind = infer_kind(ir, id, schema, memo);
  match node {
    ExprNode::Null => Ok(literal(ExprType::Null, Vec::new(), SqlType::Unknown)),
    ExprNode::Bool(value) => Ok(literal(
      ExprType::Int64,
      encode_i64(i64::from(*value)).to_vec(),
      SqlType::Bool,
    )),
    ExprNode::Int1(value) => Ok(int_literal(i64::from(*value))),
    ExprNode::Int2(value) => Ok(int_literal(i64::from(*value))),
    ExprNode::Int4(value) => Ok(int_literal(i64::from(*value))),
    ExprNode::Int8(value) => Ok(int_literal(*value)),
    ExprNode::Uint1(value) => Ok(uint_literal(u64::from(*value))),
    ExprNode::Uint2(value) => Ok(uint_literal(u64::from(*value))),
    ExprNode::Uint4(value) => Ok(uint_literal(u64::from(*value))),
    ExprNode::Uint8(value) => Ok(uint_literal(*value)),
    ExprNode::Float4(value) => Ok(float_literal(f64::from(*value))),
    ExprNode::Float8(value) => Ok(float_literal(*value)),
    ExprNode::Text(value) => Ok(text_literal(value)),
    ExprNode::Bytea(value) => Ok(literal(ExprType::Bytes, value.to_vec(), SqlType::Bytea)),
    ExprNode::Uuid(value) => Ok(literal(ExprType::Bytes, value.to_vec(), SqlType::Uuid)),
    ExprNode::SqlUdf(_) => Err(KvError::Coprocessor("SQL UDF cannot run on TiKV")),
    ExprNode::Column(slot) => Ok(numeric_column_expr(*slot, kind, schema.column(*slot))),
    ExprNode::Unary { op, arg } => {
      let arg_type = infer_kind(ir, *arg, schema, memo);
      let family = wire_kind(arg_type);
      let expr = match op {
        UnaryOp::Neg | UnaryOp::Abs => {
          let target = resolve_null_kind(arg_type);
          let child = coerce_expr_to(ir, *arg, schema, target, memo)?;
          let sig = if *op == UnaryOp::Neg {
            unary_neg_sig(wire_kind(target))?
          } else {
            abs_sig(wire_kind(target))
          };
          scalar(sig, target, vec![child])
        }
        UnaryOp::Not => {
          let child = coerce_expr_to(ir, *arg, schema, SqlType::Int8, memo)?;
          scalar(ScalarFuncSig::UnaryNotInt, SqlType::Int8, vec![child])
        }
        UnaryOp::BitNot => {
          // Only a full unsigned 64-bit complement matches the local kernel;
          // the result keeps that unsigned width instead of widening to a
          // signed int64.
          let target = resolve_null_kind(arg_type);
          let child = coerce_expr_to(ir, *arg, schema, target, memo)?;
          scalar(ScalarFuncSig::BitNegSig, target, vec![child])
        }
        UnaryOp::IsNull | UnaryOp::IsNotNull | UnaryOp::IsUnknown => {
          let target = family_type(wire_kind(resolve_null_kind(arg_type)));
          let child = coerce_expr_to(ir, *arg, schema, target, memo)?;
          let inner = scalar(is_null_sig(wire_kind(target)), SqlType::Bool, vec![child]);
          if *op == UnaryOp::IsNotNull {
            scalar(ScalarFuncSig::UnaryNotInt, SqlType::Int8, vec![inner])
          } else {
            inner
          }
        }
        UnaryOp::IsTrue | UnaryOp::IsFalse => {
          let sig = if *op == UnaryOp::IsTrue {
            is_true_sig(family)
          } else {
            is_false_sig(family)
          };
          let target = match sig {
            ScalarFuncSig::IntIsTrue | ScalarFuncSig::IntIsFalse => SqlType::Int8,
            _ => family_type(family),
          };
          let child = coerce_expr_to(ir, *arg, schema, target, memo)?;
          scalar(sig, SqlType::Bool, vec![child])
        }
      };
      Ok(expr)
    }
    ExprNode::Binary { op, left, right } => {
      let operand_type = match op {
        // String concatenation and pattern matching are textual even when one
        // operand is numeric; coercing to the left operand would emit e.g.
        // `Concat(int, str)` and change the result.
        BinaryOp::Concat | BinaryOp::Like | BinaryOp::LikeInsensitive => SqlType::Text,
        _ => resolve_null_kind(
          wider_sql_type(
            infer_kind(ir, *left, schema, memo),
            infer_kind(ir, *right, schema, memo),
          )
          .ok_or(KvError::Coprocessor(
            "binary operand types are incompatible",
          ))?,
        ),
      };
      let left_expr = coerce_expr_to(ir, *left, schema, operand_type, memo)?;
      let right_expr = coerce_expr_to(ir, *right, schema, operand_type, memo)?;
      let sig = binary_sig(*op, wire_kind(operand_type))?;
      let mut child_li = vec![left_expr, right_expr];
      if matches!(op, BinaryOp::Like | BinaryOp::LikeInsensitive) {
        // `impl_like.rs` takes `(target, pattern, escape: &i64)`.
        child_li.push(int_literal(i64::from(b'\\')));
      }
      Ok(scalar(sig, kind, child_li))
    }
    ExprNode::And(left, right) => Ok(scalar(
      ScalarFuncSig::LogicalAnd,
      SqlType::Bool,
      vec![
        coerce_expr_to(ir, *left, schema, SqlType::Int8, memo)?,
        coerce_expr_to(ir, *right, schema, SqlType::Int8, memo)?,
      ],
    )),
    ExprNode::Or(left, right) => Ok(scalar(
      ScalarFuncSig::LogicalOr,
      SqlType::Bool,
      vec![
        coerce_expr_to(ir, *left, schema, SqlType::Int8, memo)?,
        coerce_expr_to(ir, *right, schema, SqlType::Int8, memo)?,
      ],
    )),
    ExprNode::Not(arg) => Ok(scalar(
      ScalarFuncSig::UnaryNotInt,
      SqlType::Int8,
      vec![coerce_expr_to(ir, *arg, schema, SqlType::Int8, memo)?],
    )),
    ExprNode::IsDistinct {
      left,
      right,
      negated,
    } => {
      let operand_type = resolve_null_kind(
        wider_sql_type(
          infer_kind(ir, *left, schema, memo),
          infer_kind(ir, *right, schema, memo),
        )
        .ok_or(KvError::Coprocessor("operand types are incompatible"))?,
      );
      let left_expr = coerce_expr_to(ir, *left, schema, operand_type, memo)?;
      let right_expr = coerce_expr_to(ir, *right, schema, operand_type, memo)?;
      let eq = scalar(
        null_eq_sig(wire_kind(operand_type)),
        SqlType::Bool,
        vec![left_expr, right_expr],
      );
      // `null_eq_sig` returns 1 for equal, so `IS DISTINCT FROM` negates it
      // while `IS NOT DISTINCT FROM` keeps it.
      Ok(if *negated {
        eq
      } else {
        scalar(ScalarFuncSig::UnaryNotInt, SqlType::Int8, vec![eq])
      })
    }
    ExprNode::Case { when_li, default } => {
      let pair_li = ir
        .arg_slice(when_li.clone())
        .ok_or(KvError::Coprocessor("case argument range is invalid"))?;
      let (pair_li, rest) = pair_li.as_chunks::<2>();
      if !rest.is_empty() {
        return Err(KvError::Coprocessor("case argument range is invalid"));
      }
      let mut case_kind = infer_kind(ir, *default, schema, memo);
      for pair in pair_li {
        case_kind = wider_sql_type(case_kind, infer_kind(ir, pair[1], schema, memo))
          .ok_or(KvError::Coprocessor("case branch types are incompatible"))?;
      }
      let case_kind = resolve_null_kind(case_kind);
      let mut child_li = Vec::with_capacity(pair_li.len() * 2 + 1);
      for pair in pair_li {
        child_li.push(coerce_expr_to(ir, pair[0], schema, SqlType::Int8, memo)?);
        child_li.push(coerce_expr_to(ir, pair[1], schema, case_kind, memo)?);
      }
      child_li.push(coerce_expr_to(ir, *default, schema, case_kind, memo)?);
      Ok(scalar(
        case_when_sig(wire_kind(case_kind)),
        case_kind,
        child_li,
      ))
    }
    ExprNode::Coalesce(arg_li) => {
      let arg_li = ir
        .arg_slice(arg_li.clone())
        .ok_or(KvError::Coprocessor("coalesce argument range is invalid"))?;
      let mut coalesce_kind = SqlType::Unknown;
      for arg in arg_li {
        coalesce_kind = wider_sql_type(coalesce_kind, infer_kind(ir, *arg, schema, memo)).ok_or(
          KvError::Coprocessor("coalesce branch types are incompatible"),
        )?;
      }
      let coalesce_kind = resolve_null_kind(coalesce_kind);
      let child_li = arg_li
        .iter()
        .map(|child| coerce_expr_to(ir, *child, schema, coalesce_kind, memo))
        .collect::<KvResult<Vec<_>>>()?;
      Ok(scalar(
        coalesce_sig(wire_kind(coalesce_kind)),
        coalesce_kind,
        child_li,
      ))
    }
    ExprNode::NullIf(left, right) => {
      let left_kind = resolve_null_kind(infer_kind(ir, *left, schema, memo));
      let cmp_kind = resolve_null_kind(
        wider_sql_type(
          infer_kind(ir, *left, schema, memo),
          infer_kind(ir, *right, schema, memo),
        )
        .ok_or(KvError::Coprocessor(
          "nullif operand types are incompatible",
        ))?,
      );
      let left_cmp = coerce_expr_to(ir, *left, schema, cmp_kind, memo)?;
      let right_cmp = coerce_expr_to(ir, *right, schema, cmp_kind, memo)?;
      let eq = scalar(
        null_eq_sig(wire_kind(cmp_kind)),
        SqlType::Bool,
        vec![left_cmp, right_cmp],
      );
      let left_expr = coerce_expr_to(ir, *left, schema, left_kind, memo)?;
      Ok(scalar(
        case_when_sig(wire_kind(left_kind)),
        left_kind,
        vec![eq, null_expr(left_kind), left_expr],
      ))
    }
    ExprNode::Cast { arg, to, type_mod } => {
      if *type_mod >= 0 && cast_type_mod_affected(*to) {
        return Err(KvError::Base(BaseError::Unsupported(
          "cast with a type modifier cannot be pushed to tikv",
        )));
      }
      let child = compile_node(ir, *arg, schema, memo)?;
      let from = wire_kind(infer_kind(ir, *arg, schema, memo));
      Ok(scalar(cast_sig(from, wire_kind(*to))?, *to, vec![child]))
    }
    ExprNode::FuncCall { id: func, arg_li } => {
      let arg_id_li = ir
        .arg_slice(arg_li.clone())
        .ok_or(KvError::Coprocessor("function argument range is invalid"))?;
      // Align with TiKV's `RpnExpressionBuilder`: rounding functions always
      // take a real argument, and `LIKE` always compares text.
      let target = match func {
        FuncId::Ceil | FuncId::Ceiling | FuncId::Floor | FuncId::Round => Some(SqlType::Float8),
        FuncId::Like => Some(SqlType::Text),
        _ => None,
      };
      let arg_expr_li = match target {
        Some(target) => arg_id_li
          .iter()
          .map(|arg| coerce_expr_to(ir, *arg, schema, target, memo))
          .collect::<KvResult<Vec<_>>>()?,
        None => arg_id_li
          .iter()
          .map(|arg| compile_node(ir, *arg, schema, memo))
          .collect::<KvResult<Vec<_>>>()?,
      };
      func_expr(*func, wire_kind(kind), kind, arg_expr_li)
    }
    ExprNode::Param(slot) => compile_param(schema.param_value(*slot)),
    ExprNode::Int128(_) | ExprNode::Uint128(_) => {
      Err(KvError::Coprocessor("expression cannot be pushed to tikv"))
    }
  }
}

/// Inlines one bound parameter value as a typed TiPB literal.
fn compile_param(value: Option<ParamValue<'_>>) -> KvResult<tipb::Expr> {
  let value = value.ok_or(KvError::Coprocessor(
    "parameter value is not available for pushdown",
  ))?;
  Ok(match value {
    ParamValue::Text(text) => text_literal(text),
    ParamValue::Bytea(raw) => literal(ExprType::Bytes, raw.to_vec(), SqlType::Bytea),
    ParamValue::Numeric(text) => {
      let mut raw = Vec::new();
      encode_decimal(text.as_bytes(), &mut raw)
        .map_err(|_| KvError::Coprocessor("decimal literal exceeds the TiKV domain"))?;
      literal(ExprType::MysqlDecimal, raw, SqlType::Numeric)
    }
    ParamValue::NumericDecimal(value) => {
      let mut text = Vec::new();
      value.write_text_bytes(&mut text);
      let mut raw = Vec::new();
      encode_decimal(&text, &mut raw)
        .map_err(|_| KvError::Coprocessor("decimal literal exceeds the TiKV domain"))?;
      literal(ExprType::MysqlDecimal, raw, SqlType::Numeric)
    }
    ParamValue::Int(value) => int_literal(value),
    ParamValue::Uint(value) => uint_literal(value),
    ParamValue::Float(bits) => float_literal(f64::from_bits(bits)),
    ParamValue::Bool(value) => literal(
      ExprType::Int64,
      encode_i64(i64::from(value)).to_vec(),
      SqlType::Bool,
    ),
    ParamValue::Date(day) => literal(
      ExprType::Int64,
      encode_i64(encode_date_wire(day)).to_vec(),
      SqlType::Date,
    ),
    ParamValue::Timestamp(micro) => literal(
      ExprType::Int64,
      encode_i64(micro).to_vec(),
      SqlType::Timestamp,
    ),
  })
}

/// Maps one binary operator to its typed TiPB scalar signature.
pub(super) fn binary_sig(op: BinaryOp, kind: Kind) -> KvResult<ScalarFuncSig> {
  Ok(match op {
    BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
      arith_sig(op, kind)?
    }
    BinaryOp::BitAnd => ScalarFuncSig::BitAndSig,
    BinaryOp::BitOr => ScalarFuncSig::BitOrSig,
    BinaryOp::BitXor => ScalarFuncSig::BitXorSig,
    BinaryOp::Shl => ScalarFuncSig::LeftShift,
    BinaryOp::Shr => ScalarFuncSig::RightShift,
    BinaryOp::Concat => ScalarFuncSig::Concat,
    BinaryOp::Eq => cmp_sig(kind, CmpOp::Eq)?,
    BinaryOp::Ne => cmp_sig(kind, CmpOp::Ne)?,
    BinaryOp::Lt => cmp_sig(kind, CmpOp::Lt)?,
    BinaryOp::Le => cmp_sig(kind, CmpOp::Le)?,
    BinaryOp::Gt => cmp_sig(kind, CmpOp::Gt)?,
    BinaryOp::Ge => cmp_sig(kind, CmpOp::Ge)?,
    BinaryOp::Like => ScalarFuncSig::LikeSig,
    // TiKV 9 implements no case-insensitive `LikeSig`, and `SIMILAR TO` and
    // regex predicates have no coprocessor signature at all.
    BinaryOp::LikeInsensitive
    | BinaryOp::SimilarTo
    | BinaryOp::RegexMatch
    | BinaryOp::RegexMatchInsensitive => {
      return Err(KvError::Coprocessor("regex pushdown is unsupported"));
    }
  })
}

/// Arithmetic signature of one operator family.
fn arith_sig(op: BinaryOp, kind: Kind) -> KvResult<ScalarFuncSig> {
  Ok(match (op, kind) {
    (BinaryOp::Add, Kind::Int | Kind::Uint) => ScalarFuncSig::PlusInt,
    (BinaryOp::Add, Kind::Real) => ScalarFuncSig::PlusReal,
    (BinaryOp::Add, Kind::Decimal) => ScalarFuncSig::PlusDecimal,
    (BinaryOp::Sub, Kind::Int | Kind::Uint) => ScalarFuncSig::MinusInt,
    (BinaryOp::Sub, Kind::Real) => ScalarFuncSig::MinusReal,
    (BinaryOp::Sub, Kind::Decimal) => ScalarFuncSig::MinusDecimal,
    (BinaryOp::Mul, Kind::Int | Kind::Uint) => ScalarFuncSig::MultiplyInt,
    (BinaryOp::Mul, Kind::Real) => ScalarFuncSig::MultiplyReal,
    (BinaryOp::Mul, Kind::Decimal) => ScalarFuncSig::MultiplyDecimal,
    (BinaryOp::Div, Kind::Int | Kind::Uint) => ScalarFuncSig::IntDivideInt,
    (BinaryOp::Div, Kind::Real) => ScalarFuncSig::DivideReal,
    (BinaryOp::Div, Kind::Decimal) => ScalarFuncSig::DivideDecimal,
    (BinaryOp::Mod, Kind::Int | Kind::Uint) => ScalarFuncSig::ModInt,
    (BinaryOp::Mod, Kind::Real) => ScalarFuncSig::ModReal,
    (BinaryOp::Mod, Kind::Decimal) => ScalarFuncSig::ModDecimal,
    _ => return Err(KvError::Coprocessor("unsupported arithmetic operator")),
  })
}

/// Comparison operator family.
#[derive(Clone, Copy)]
enum CmpOp {
  /// Equality.
  Eq,
  /// Inequality.
  Ne,
  /// Less than.
  Lt,
  /// Less than or equal.
  Le,
  /// Greater than.
  Gt,
  /// Greater than or equal.
  Ge,
}

/// Typed comparison signature.
fn cmp_sig(kind: Kind, op: CmpOp) -> KvResult<ScalarFuncSig> {
  Ok(match (kind, op) {
    (Kind::Int | Kind::Uint, CmpOp::Eq) => ScalarFuncSig::Eqint,
    (Kind::Int | Kind::Uint, CmpOp::Ne) => ScalarFuncSig::Neint,
    (Kind::Int | Kind::Uint, CmpOp::Lt) => ScalarFuncSig::Ltint,
    (Kind::Int | Kind::Uint, CmpOp::Le) => ScalarFuncSig::Leint,
    (Kind::Int | Kind::Uint, CmpOp::Gt) => ScalarFuncSig::Gtint,
    (Kind::Int | Kind::Uint, CmpOp::Ge) => ScalarFuncSig::Geint,
    (Kind::Real, CmpOp::Eq) => ScalarFuncSig::Eqreal,
    (Kind::Real, CmpOp::Ne) => ScalarFuncSig::Nereal,
    (Kind::Real, CmpOp::Lt) => ScalarFuncSig::Ltreal,
    (Kind::Real, CmpOp::Le) => ScalarFuncSig::Lereal,
    (Kind::Real, CmpOp::Gt) => ScalarFuncSig::Gtreal,
    (Kind::Real, CmpOp::Ge) => ScalarFuncSig::Gereal,
    (Kind::Decimal, CmpOp::Eq) => ScalarFuncSig::Eqdecimal,
    (Kind::Decimal, CmpOp::Ne) => ScalarFuncSig::Nedecimal,
    (Kind::Decimal, CmpOp::Lt) => ScalarFuncSig::Ltdecimal,
    (Kind::Decimal, CmpOp::Le) => ScalarFuncSig::Ledecimal,
    (Kind::Decimal, CmpOp::Gt) => ScalarFuncSig::Gtdecimal,
    (Kind::Decimal, CmpOp::Ge) => ScalarFuncSig::Gedecimal,
    (Kind::Str, CmpOp::Eq) => ScalarFuncSig::Eqstring,
    (Kind::Str, CmpOp::Ne) => ScalarFuncSig::Nestring,
    (Kind::Str, CmpOp::Lt) => ScalarFuncSig::Ltstring,
    (Kind::Str, CmpOp::Le) => ScalarFuncSig::Lestring,
    (Kind::Str, CmpOp::Gt) => ScalarFuncSig::Gtstring,
    (Kind::Str, CmpOp::Ge) => ScalarFuncSig::Gestring,
    (Kind::Time, CmpOp::Eq) => ScalarFuncSig::Eqtime,
    (Kind::Time, CmpOp::Ne) => ScalarFuncSig::Netime,
    (Kind::Time, CmpOp::Lt) => ScalarFuncSig::Lttime,
    (Kind::Time, CmpOp::Le) => ScalarFuncSig::Letime,
    (Kind::Time, CmpOp::Gt) => ScalarFuncSig::Gttime,
    (Kind::Time, CmpOp::Ge) => ScalarFuncSig::Getime,
    (Kind::Duration, CmpOp::Eq) => ScalarFuncSig::Eqduration,
    (Kind::Duration, CmpOp::Ne) => ScalarFuncSig::Neduration,
    (Kind::Duration, CmpOp::Lt) => ScalarFuncSig::Ltduration,
    (Kind::Duration, CmpOp::Le) => ScalarFuncSig::Leduration,
    (Kind::Duration, CmpOp::Gt) => ScalarFuncSig::Gtduration,
    (Kind::Duration, CmpOp::Ge) => ScalarFuncSig::Geduration,
    (Kind::Json, CmpOp::Eq) => ScalarFuncSig::Eqjson,
    (Kind::Json, CmpOp::Ne) => ScalarFuncSig::Nejson,
    (Kind::Json, CmpOp::Lt) => ScalarFuncSig::Ltjson,
    (Kind::Json, CmpOp::Le) => ScalarFuncSig::Lejson,
    (Kind::Json, CmpOp::Gt) => ScalarFuncSig::Gtjson,
    (Kind::Json, CmpOp::Ge) => ScalarFuncSig::Gejson,
    (Kind::Vector, CmpOp::Eq) => ScalarFuncSig::EqvectorFloat32,
    (Kind::Vector, CmpOp::Ne) => ScalarFuncSig::NevectorFloat32,
    (Kind::Vector, CmpOp::Lt) => ScalarFuncSig::LtvectorFloat32,
    (Kind::Vector, CmpOp::Le) => ScalarFuncSig::LevectorFloat32,
    (Kind::Vector, CmpOp::Gt) => ScalarFuncSig::GtvectorFloat32,
    (Kind::Vector, CmpOp::Ge) => ScalarFuncSig::GevectorFloat32,
    _ => {
      return Err(KvError::Coprocessor(
        "comparison is not supported for this operand type",
      ));
    }
  })
}

/// `NULL`-safe equality signature.
fn null_eq_sig(kind: Kind) -> ScalarFuncSig {
  match kind {
    Kind::Real => ScalarFuncSig::NullEqreal,
    Kind::Decimal => ScalarFuncSig::NullEqdecimal,
    Kind::Str => ScalarFuncSig::NullEqstring,
    Kind::Time => ScalarFuncSig::NullEqtime,
    Kind::Duration => ScalarFuncSig::NullEqduration,
    Kind::Json => ScalarFuncSig::NullEqjson,
    Kind::Vector => ScalarFuncSig::NullEqvectorFloat32,
    _ => ScalarFuncSig::NullEqint,
  }
}

/// Unary negation signature.
fn unary_neg_sig(kind: Kind) -> KvResult<ScalarFuncSig> {
  Ok(match kind {
    Kind::Int | Kind::Uint => ScalarFuncSig::UnaryMinusInt,
    Kind::Real => ScalarFuncSig::UnaryMinusReal,
    Kind::Decimal => ScalarFuncSig::UnaryMinusDecimal,
    _ => {
      return Err(KvError::Coprocessor(
        "unary minus is not supported for this operand type",
      ));
    }
  })
}

/// Absolute value signature.
fn abs_sig(kind: Kind) -> ScalarFuncSig {
  match kind {
    Kind::Uint => ScalarFuncSig::AbsUint,
    Kind::Real => ScalarFuncSig::AbsReal,
    Kind::Decimal => ScalarFuncSig::AbsDecimal,
    _ => ScalarFuncSig::AbsInt,
  }
}

/// `IS NULL` signature.
fn is_null_sig(kind: Kind) -> ScalarFuncSig {
  match kind {
    Kind::Real => ScalarFuncSig::RealIsNull,
    Kind::Decimal => ScalarFuncSig::DecimalIsNull,
    Kind::Str => ScalarFuncSig::StringIsNull,
    Kind::Time => ScalarFuncSig::TimeIsNull,
    Kind::Duration => ScalarFuncSig::DurationIsNull,
    Kind::Json => ScalarFuncSig::JsonIsNull,
    Kind::Vector => ScalarFuncSig::VectorFloat32IsNull,
    _ => ScalarFuncSig::IntIsNull,
  }
}

/// `IS TRUE` signature.
fn is_true_sig(kind: Kind) -> ScalarFuncSig {
  match kind {
    Kind::Real => ScalarFuncSig::RealIsTrue,
    Kind::Decimal => ScalarFuncSig::DecimalIsTrue,
    _ => ScalarFuncSig::IntIsTrue,
  }
}

/// `IS FALSE` signature.
fn is_false_sig(kind: Kind) -> ScalarFuncSig {
  match kind {
    Kind::Real => ScalarFuncSig::RealIsFalse,
    Kind::Decimal => ScalarFuncSig::DecimalIsFalse,
    _ => ScalarFuncSig::IntIsFalse,
  }
}

/// `COALESCE` signature.
fn coalesce_sig(kind: Kind) -> ScalarFuncSig {
  match kind {
    Kind::Real => ScalarFuncSig::CoalesceReal,
    Kind::Decimal => ScalarFuncSig::CoalesceDecimal,
    Kind::Str => ScalarFuncSig::CoalesceString,
    Kind::Time => ScalarFuncSig::CoalesceTime,
    Kind::Duration => ScalarFuncSig::CoalesceDuration,
    Kind::Json => ScalarFuncSig::CoalesceJson,
    Kind::Vector => ScalarFuncSig::CoalesceVectorFloat32,
    _ => ScalarFuncSig::CoalesceInt,
  }
}

/// `CASE WHEN` signature.
fn case_when_sig(kind: Kind) -> ScalarFuncSig {
  match kind {
    Kind::Real => ScalarFuncSig::CaseWhenReal,
    Kind::Decimal => ScalarFuncSig::CaseWhenDecimal,
    Kind::Str => ScalarFuncSig::CaseWhenString,
    Kind::Time => ScalarFuncSig::CaseWhenTime,
    Kind::Duration => ScalarFuncSig::CaseWhenDuration,
    Kind::Json => ScalarFuncSig::CaseWhenJson,
    Kind::Vector => ScalarFuncSig::CaseWhenVectorFloat32,
    _ => ScalarFuncSig::CaseWhenInt,
  }
}

/// Whether a cast target honours a PostgreSQL type modifier.
fn cast_type_mod_affected(to: SqlType) -> bool {
  matches!(
    to,
    SqlType::Varchar
      | SqlType::Char
      | SqlType::Bpchar
      | SqlType::Bit
      | SqlType::VarBit
      | SqlType::Numeric
  )
}

/// Cast signature from one family to another.
fn cast_sig(from: Kind, to: Kind) -> KvResult<ScalarFuncSig> {
  Ok(match (from, to) {
    (Kind::Int | Kind::Uint, Kind::Int | Kind::Uint) => ScalarFuncSig::CastIntAsInt,
    (Kind::Int | Kind::Uint, Kind::Real) => ScalarFuncSig::CastIntAsReal,
    (Kind::Int | Kind::Uint, Kind::Str) => ScalarFuncSig::CastIntAsString,
    (Kind::Int | Kind::Uint, Kind::Decimal) => ScalarFuncSig::CastIntAsDecimal,
    (Kind::Int | Kind::Uint, Kind::Time) => ScalarFuncSig::CastIntAsTime,
    (Kind::Int | Kind::Uint, Kind::Duration) => ScalarFuncSig::CastIntAsDuration,
    (Kind::Int | Kind::Uint, Kind::Json) => ScalarFuncSig::CastIntAsJson,
    (Kind::Real, Kind::Int | Kind::Uint) => ScalarFuncSig::CastRealAsInt,
    (Kind::Real, Kind::Real) => ScalarFuncSig::CastRealAsReal,
    (Kind::Real, Kind::Str) => ScalarFuncSig::CastRealAsString,
    (Kind::Real, Kind::Decimal) => ScalarFuncSig::CastRealAsDecimal,
    (Kind::Real, Kind::Time) => ScalarFuncSig::CastRealAsTime,
    (Kind::Real, Kind::Duration) => ScalarFuncSig::CastRealAsDuration,
    (Kind::Real, Kind::Json) => ScalarFuncSig::CastRealAsJson,
    (Kind::Decimal, Kind::Int | Kind::Uint) => ScalarFuncSig::CastDecimalAsInt,
    (Kind::Decimal, Kind::Real) => ScalarFuncSig::CastDecimalAsReal,
    (Kind::Decimal, Kind::Str) => ScalarFuncSig::CastDecimalAsString,
    (Kind::Decimal, Kind::Decimal) => ScalarFuncSig::CastDecimalAsDecimal,
    (Kind::Decimal, Kind::Time) => ScalarFuncSig::CastDecimalAsTime,
    (Kind::Decimal, Kind::Duration) => ScalarFuncSig::CastDecimalAsDuration,
    (Kind::Decimal, Kind::Json) => ScalarFuncSig::CastDecimalAsJson,
    (Kind::Str, Kind::Int | Kind::Uint) => ScalarFuncSig::CastStringAsInt,
    (Kind::Str, Kind::Real) => ScalarFuncSig::CastStringAsReal,
    (Kind::Str, Kind::Str) => ScalarFuncSig::CastStringAsString,
    (Kind::Str, Kind::Decimal) => ScalarFuncSig::CastStringAsDecimal,
    (Kind::Str, Kind::Time) => ScalarFuncSig::CastStringAsTime,
    (Kind::Str, Kind::Duration) => ScalarFuncSig::CastStringAsDuration,
    (Kind::Str, Kind::Json) => ScalarFuncSig::CastStringAsJson,
    (Kind::Str, Kind::Vector) => ScalarFuncSig::CastStringAsVectorFloat32,
    (Kind::Time, Kind::Int | Kind::Uint) => ScalarFuncSig::CastTimeAsInt,
    (Kind::Time, Kind::Real) => ScalarFuncSig::CastTimeAsReal,
    (Kind::Time, Kind::Str) => ScalarFuncSig::CastTimeAsString,
    (Kind::Time, Kind::Decimal) => ScalarFuncSig::CastTimeAsDecimal,
    (Kind::Time, Kind::Time) => ScalarFuncSig::CastTimeAsTime,
    (Kind::Time, Kind::Duration) => ScalarFuncSig::CastTimeAsDuration,
    (Kind::Time, Kind::Json) => ScalarFuncSig::CastTimeAsJson,
    (Kind::Duration, Kind::Int | Kind::Uint) => ScalarFuncSig::CastDurationAsInt,
    (Kind::Duration, Kind::Real) => ScalarFuncSig::CastDurationAsReal,
    (Kind::Duration, Kind::Str) => ScalarFuncSig::CastDurationAsString,
    (Kind::Duration, Kind::Decimal) => ScalarFuncSig::CastDurationAsDecimal,
    (Kind::Duration, Kind::Time) => ScalarFuncSig::CastDurationAsTime,
    (Kind::Duration, Kind::Duration) => ScalarFuncSig::CastDurationAsDuration,
    (Kind::Duration, Kind::Json) => ScalarFuncSig::CastDurationAsJson,
    (Kind::Json, Kind::Int | Kind::Uint) => ScalarFuncSig::CastJsonAsInt,
    (Kind::Json, Kind::Real) => ScalarFuncSig::CastJsonAsReal,
    (Kind::Json, Kind::Str) => ScalarFuncSig::CastJsonAsString,
    (Kind::Json, Kind::Decimal) => ScalarFuncSig::CastJsonAsDecimal,
    (Kind::Json, Kind::Time) => ScalarFuncSig::CastJsonAsTime,
    (Kind::Json, Kind::Duration) => ScalarFuncSig::CastJsonAsDuration,
    (Kind::Json, Kind::Json) => ScalarFuncSig::CastJsonAsJson,
    (Kind::Vector, Kind::Int | Kind::Uint) => ScalarFuncSig::CastVectorFloat32AsInt,
    (Kind::Vector, Kind::Real) => ScalarFuncSig::CastVectorFloat32AsReal,
    (Kind::Vector, Kind::Str) => ScalarFuncSig::CastVectorFloat32AsString,
    (Kind::Vector, Kind::Decimal) => ScalarFuncSig::CastVectorFloat32AsDecimal,
    (Kind::Vector, Kind::Time) => ScalarFuncSig::CastVectorFloat32AsTime,
    (Kind::Vector, Kind::Duration) => ScalarFuncSig::CastVectorFloat32AsDuration,
    (Kind::Vector, Kind::Json) => ScalarFuncSig::CastVectorFloat32AsJson,
    (Kind::Vector, Kind::Vector) => ScalarFuncSig::CastVectorFloat32AsVectorFloat32,
    _ => {
      return Err(KvError::Coprocessor(
        "cast is not supported for this type combination",
      ));
    }
  })
}

/// Maps one built-in function to a typed TiPB expression.
pub(super) fn func_expr(
  func: FuncId,
  arg_kind: Kind,
  ret_kind: SqlType,
  mut arg_expr_li: Vec<tipb::Expr>,
) -> KvResult<tipb::Expr> {
  match func {
    FuncId::VecL1Distance
    | FuncId::VecL2Distance
    | FuncId::VecCosineDistance
    | FuncId::VecNegativeInnerProduct
    | FuncId::VecL2Norm
    | FuncId::VecDims => {
      let sig = match func {
        FuncId::VecL1Distance => ScalarFuncSig::VecL1DistanceSig,
        FuncId::VecL2Distance => ScalarFuncSig::VecL2DistanceSig,
        FuncId::VecCosineDistance => ScalarFuncSig::VecCosineDistanceSig,
        FuncId::VecNegativeInnerProduct => ScalarFuncSig::VecNegativeInnerProductSig,
        FuncId::VecL2Norm => ScalarFuncSig::VecL2NormSig,
        _ => ScalarFuncSig::VecDimsSig,
      };
      Ok(scalar(sig, ret_kind, arg_expr_li))
    }
    FuncId::Like => {
      // `impl_like.rs` takes `(target, pattern, escape: &i64)`.
      arg_expr_li.push(int_literal(i64::from(b'\\')));
      Ok(scalar(ScalarFuncSig::LikeSig, SqlType::Bool, arg_expr_li))
    }
    FuncId::Abs => Ok(scalar(abs_sig(arg_kind), ret_kind, arg_expr_li)),
    FuncId::Mod => Ok(scalar(
      arith_sig(BinaryOp::Mod, arg_kind)?,
      ret_kind,
      arg_expr_li,
    )),
    FuncId::Ceil | FuncId::Ceiling => Ok(scalar(
      ScalarFuncSig::CeilReal,
      SqlType::Float8,
      arg_expr_li,
    )),
    FuncId::Floor => Ok(scalar(
      ScalarFuncSig::FloorReal,
      SqlType::Float8,
      arg_expr_li,
    )),
    FuncId::Round => Ok(scalar(
      ScalarFuncSig::RoundReal,
      SqlType::Float8,
      arg_expr_li,
    )),
    // `bit_length` counts raw bytes, matching the local UTF-8 byte semantics.
    FuncId::BitLength => Ok(scalar(ScalarFuncSig::BitLength, SqlType::Int4, arg_expr_li)),
    // The byte-wise variants map ASCII only, matching PostgreSQL's C
    // collation; locale-aware case folding stays local.
    FuncId::Lower => Ok(scalar(ScalarFuncSig::Lower, SqlType::Text, arg_expr_li)),
    FuncId::Upper => Ok(scalar(ScalarFuncSig::Upper, SqlType::Text, arg_expr_li)),
    // TiKV removes trailing ASCII spaces and propagates NULL, matching the
    // single-argument PostgreSQL `rtrim` under the C collation.
    FuncId::Rtrim => Ok(scalar(ScalarFuncSig::Rtrim, SqlType::Text, arg_expr_li)),
    // `length` and its aliases count characters in PostgreSQL, so they use the
    // UTF-8 variant instead of the byte-counting `Length`.
    FuncId::Length | FuncId::CharLength | FuncId::CharacterLength => Ok(scalar(
      ScalarFuncSig::CharLengthUtf8,
      SqlType::Int4,
      arg_expr_li,
    )),
    FuncId::OctetLength => Ok(scalar(ScalarFuncSig::Length, SqlType::Int4, arg_expr_li)),
    FuncId::Substr | FuncId::Substring => {
      let sig = if arg_expr_li.len() == 3 {
        ScalarFuncSig::Substring3ArgsUtf8
      } else {
        ScalarFuncSig::Substring2ArgsUtf8
      };
      Ok(scalar(sig, SqlType::Text, arg_expr_li))
    }
    // `position(needle in haystack)` already carries the needle first, like
    // TiKV's `locate(substr, str)`.
    FuncId::Position => Ok(scalar(
      ScalarFuncSig::Locate2ArgsUtf8,
      SqlType::Int4,
      arg_expr_li,
    )),
    FuncId::Strpos => {
      // The function form puts the haystack first; `locate` wants the needle.
      arg_expr_li.swap(0, 1);
      Ok(scalar(
        ScalarFuncSig::Locate2ArgsUtf8,
        SqlType::Int4,
        arg_expr_li,
      ))
    }
    FuncId::RegexpReplace => Ok(scalar(
      ScalarFuncSig::RegexpReplaceSig,
      SqlType::Text,
      arg_expr_li,
    )),
    _ => Err(KvError::Coprocessor("unsupported scalar function")),
  }
}
