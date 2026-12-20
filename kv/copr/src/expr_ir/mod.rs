//! `ExprIr` to TiPB expression compilation.

mod sig;

pub(crate) use sig::func_expr;
use sig::{
  abs_sig, binary_sig, case_when_sig, cast_sig, cast_type_mod_affected, coalesce_sig,
  compile_date_trunc_ts, compile_extract_ts, date_trunc_unit_micro, extract_unit_spec,
  is_false_sig, is_null_sig, is_true_sig, null_eq_sig, unary_neg_sig,
};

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
  KindMemo, column_ref, family_type, infer_kind, int_literal, literal, needs_cast, null_expr,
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

/// Extracts a constant text literal from a node or bound parameter slot.
fn literal_text<'a>(
  ir: &'a ExprIr<'a>,
  id: ExprId,
  schema: &'a SchemaHint<'a>,
) -> Option<&'a str> {
  match ir.node(id)? {
    ExprNode::Text(text) => Some(*text),
    ExprNode::Param(slot) => match schema.param_value(*slot)? {
      ParamValue::Text(text) => Some(text),
      _ => None,
    },
    _ => None,
  }
}

/// Compiles strictly guarded `DateTruncTs` or `ExtractTs` over plain
/// microsecond `timestamp` storage into exact TiKV integer arithmetic.
fn try_compile_temporal(
  ir: &ExprIr<'_>,
  root: ExprId,
  schema: &SchemaHint<'_>,
  policy: EvalPolicy,
  memo: &KindMemo,
) -> KvResult<Option<tipb::Expr>> {
  let Some(ExprNode::FuncCall { id, arg_li }) = ir.node(root) else {
    return Ok(None);
  };
  if !matches!(id, FuncId::DateTruncTs | FuncId::ExtractTs) {
    return Ok(None);
  }
  let Some(arg_id_li) = ir.arg_slice(arg_li.clone()) else {
    return Ok(None);
  };
  let [unit_id, ts_id] = arg_id_li else {
    return Ok(None);
  };
  let Some(unit) = literal_text(ir, *unit_id, schema) else {
    return Ok(None);
  };
  if infer_kind(ir, *ts_id, schema, memo) != SqlType::Timestamp {
    return Ok(None);
  }
  if is_tikv_pushable(ir, *ts_id, schema, policy).is_local() {
    return Err(KvError::Coprocessor("expression must stay local"));
  }
  let ts = compile_node(ir, *ts_id, schema, memo)?;
  let compiled = match id {
    FuncId::DateTruncTs => {
      let Some(unit_micro) = date_trunc_unit_micro(unit) else {
        return Ok(None);
      };
      compile_date_trunc_ts(ts, unit_micro)
    }
    FuncId::ExtractTs => {
      let Some((unit_micro, modulo)) = extract_unit_spec(unit) else {
        return Ok(None);
      };
      compile_extract_ts(ts, unit_micro, modulo)
    }
    _ => return Ok(None),
  };
  Ok(Some(compiled))
}

/// Compiles one `ExprIr` subtree into a pushable TiPB expression.
pub fn compile_expr_ir(
  ir: &ExprIr<'_>,
  root: ExprId,
  schema: &SchemaHint<'_>,
  policy: EvalPolicy,
) -> KvResult<tipb::Expr> {
  let memo = RefCell::new(vec![None; ir.node_li().len()]);
  if let Some(compiled) = try_compile_temporal(ir, root, schema, policy, &memo)? {
    return Ok(compiled);
  }
  if is_tikv_pushable(ir, root, schema, policy).is_local() {
    return Err(KvError::Coprocessor("expression must stay local"));
  }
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

