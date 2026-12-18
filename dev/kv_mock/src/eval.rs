//! TiPB scalar expression evaluation for the in-memory coprocessor.

use std::cmp::Ordering;

use anydb_kv::CoprValue;
use anydb_kv_proto::tipb;
use anydb_tuple::{VectorFloat32Ref, decode_comparable_f64, decode_i64};

use super::CoprRow;

/// MySQL `FieldTypeTp::Blob`, the wire tag the simulator compares against.
const TP_BLOB: i32 = 252;

/// Lossless comparison between signed/unsigned 64-bit integer and `f64` preserving `Ord`.
fn cmp_i128_f64(int_val: i128, float_val: f64) -> Ordering {
  // Exact IEEE-754 bounds bracketing all `i64` (`-2^63`) and `u64` (`2^64`).
  const MIN_I64_F64: f64 = -9_223_372_036_854_775_808.0_f64;
  const MAX_U64_PLUS_1_F64: f64 = 18_446_744_073_709_551_616.0_f64;

  if float_val.is_nan() {
    return if float_val.is_sign_negative() {
      Ordering::Greater
    } else {
      Ordering::Less
    };
  }
  if float_val < MIN_I64_F64 {
    return Ordering::Greater;
  }
  if float_val >= MAX_U64_PLUS_1_F64 {
    return Ordering::Less;
  }
  let trunc = float_val.trunc() as i128;
  match int_val.cmp(&trunc) {
    Ordering::Equal => 0.0_f64
      .partial_cmp(&float_val.fract())
      .unwrap_or(Ordering::Equal),
    ord => ord,
  }
}

/// Compares two values with a strict total order.
pub(super) fn cmp_value(left: &CoprValue, right: &CoprValue) -> Ordering {
  match (left, right) {
    (CoprValue::Null, CoprValue::Null) => Ordering::Equal,
    (CoprValue::Null, _) => Ordering::Less,
    (_, CoprValue::Null) => Ordering::Greater,
    (CoprValue::Int(l), CoprValue::Int(r)) => l.cmp(r),
    (CoprValue::Uint(l), CoprValue::Uint(r)) => l.cmp(r),
    (CoprValue::Int(l), CoprValue::Uint(r)) => i128::from(*l).cmp(&i128::from(*r)),
    (CoprValue::Uint(l), CoprValue::Int(r)) => i128::from(*l).cmp(&i128::from(*r)),
    (CoprValue::Int(l), CoprValue::Float(r)) => cmp_i128_f64(i128::from(*l), *r),
    (CoprValue::Uint(l), CoprValue::Float(r)) => cmp_i128_f64(i128::from(*l), *r),
    (CoprValue::Float(l), CoprValue::Int(r)) => cmp_i128_f64(i128::from(*r), *l).reverse(),
    (CoprValue::Float(l), CoprValue::Uint(r)) => cmp_i128_f64(i128::from(*r), *l).reverse(),
    (CoprValue::Float(l), CoprValue::Float(r)) => l.total_cmp(r),
    (CoprValue::Bytea(l), CoprValue::Bytea(r)) => l.cmp(r),
    (CoprValue::Text(l), CoprValue::Text(r)) => l.cmp(r),
    (CoprValue::Decimal(l), CoprValue::Decimal(r)) => l.cmp(r),
    (CoprValue::Vector(l), CoprValue::Vector(r)) => l
      .iter()
      .zip(r.iter())
      .find_map(|(a, b)| match a.total_cmp(b) {
        Ordering::Equal => None,
        ord => Some(ord),
      })
      .unwrap_or_else(|| l.len().cmp(&r.len())),
    _ => value_kind_rank(left).cmp(&value_kind_rank(right)),
  }
}

/// Deterministic variant rank for heterogeneous value comparisons.
const fn value_kind_rank(value: &CoprValue) -> u8 {
  match value {
    CoprValue::Null => 0,
    CoprValue::Int(_) | CoprValue::Uint(_) | CoprValue::Float(_) => 1,
    CoprValue::Decimal(_) => 2,
    CoprValue::Bytea(_) => 3,
    CoprValue::Text(_) => 4,
    CoprValue::Vector(_) => 5,
  }
}

/// Evaluates one TiPB expression against one row.
pub(super) fn eval_expression(expr: &tipb::Expr, row: &CoprRow) -> CoprValue {
  use tipb::{ExprType, ScalarFuncSig};
  let tp = expr.tp;
  if tp == ExprType::ColumnRef as i32 {
    let slot = read_i64(&expr.val).unwrap_or(-1);
    return usize::try_from(slot)
      .ok()
      .and_then(|slot| row.col_li.get(slot).cloned())
      .unwrap_or(CoprValue::Null);
  }
  if tp == ExprType::Int64 as i32 {
    return read_i64(&expr.val).map_or(CoprValue::Null, CoprValue::Int);
  }
  if tp == ExprType::Uint64 as i32 {
    return read_u64(&expr.val).map_or(CoprValue::Null, CoprValue::Uint);
  }
  if tp == ExprType::Float64 as i32 {
    return read_u64(&expr.val).map_or(CoprValue::Null, |bits| {
      CoprValue::Float(decode_comparable_f64(bits))
    });
  }
  if tp == ExprType::TiDbvectorFloat32 as i32 {
    return decode_vector(&expr.val).map_or(CoprValue::Null, CoprValue::Vector);
  }
  if tp == ExprType::String as i32 || tp == ExprType::Bytes as i32 {
    if let Some(field) = expr.field_type.as_ref() {
      if field.array {
        return decode_vector(&expr.val).map_or(CoprValue::Null, CoprValue::Vector);
      }
      // A `BLOB`/`bytea` literal is binary; decoding it as text would corrupt
      // non-UTF-8 bytes.
      if tp == ExprType::Bytes as i32 && field.tp == TP_BLOB {
        return CoprValue::Bytea(expr.val.clone().into());
      }
    }
    return CoprValue::Text(String::from_utf8_lossy(&expr.val).into_owned().into());
  }
  if tp == ExprType::Null as i32 {
    return CoprValue::Null;
  }
  if tp != ExprType::ScalarFunc as i32 {
    return CoprValue::Null;
  }
  let arg_li: Vec<CoprValue> = expr
    .child_li
    .iter()
    .map(|child| eval_expression(child, row))
    .collect();
  let sig = ScalarFuncSig::try_from(expr.sig).unwrap_or(ScalarFuncSig::Unspecified);
  eval_scalar(sig, &arg_li)
}

/// Evaluates one scalar signature with checked integer arithmetic.
fn eval_scalar(sig: tipb::ScalarFuncSig, arg_li: &[CoprValue]) -> CoprValue {
  use tipb::ScalarFuncSig;
  let left = arg_li.first().cloned().unwrap_or(CoprValue::Null);
  let right = arg_li.get(1).cloned().unwrap_or(CoprValue::Null);
  match sig {
    ScalarFuncSig::LogicalAnd => CoprValue::Int(i64::from(left.is_true() && right.is_true())),
    ScalarFuncSig::LogicalOr => CoprValue::Int(i64::from(left.is_true() || right.is_true())),
    ScalarFuncSig::UnaryNotInt => CoprValue::Int(i64::from(!left.is_true())),
    ScalarFuncSig::UnaryMinusInt => left
      .as_i64()
      .and_then(i64::checked_neg)
      .map_or(CoprValue::Null, CoprValue::Int),
    ScalarFuncSig::PlusInt => int_bin(&left, &right, i64::checked_add),
    ScalarFuncSig::MinusInt => int_bin(&left, &right, i64::checked_sub),
    ScalarFuncSig::MultiplyInt => int_bin(&left, &right, i64::checked_mul),
    ScalarFuncSig::IntDivideInt => match (left.as_i64(), right.as_i64()) {
      (Some(l), Some(r)) => l.checked_div(r).map_or(CoprValue::Null, CoprValue::Int),
      _ => CoprValue::Null,
    },
    ScalarFuncSig::ModInt => match (left.as_i64(), right.as_i64()) {
      (Some(l), Some(r)) => l.checked_rem(r).map_or(CoprValue::Null, CoprValue::Int),
      _ => CoprValue::Null,
    },
    ScalarFuncSig::Eqint => bool_bin(&left, &right, |ord| ord == Ordering::Equal),
    ScalarFuncSig::Neint => bool_bin(&left, &right, |ord| ord != Ordering::Equal),
    ScalarFuncSig::Ltint => bool_bin(&left, &right, |ord| ord == Ordering::Less),
    ScalarFuncSig::Leint => bool_bin(&left, &right, |ord| ord != Ordering::Greater),
    ScalarFuncSig::Gtint => bool_bin(&left, &right, |ord| ord == Ordering::Greater),
    ScalarFuncSig::Geint => bool_bin(&left, &right, |ord| ord != Ordering::Less),
    ScalarFuncSig::Eqstring => bool_text(&left, &right, |l, r| l == r),
    ScalarFuncSig::Concat => {
      CoprValue::Text(format!("{}{}", text_of(&left), text_of(&right)).into())
    }
    ScalarFuncSig::VecL2DistanceSig => vector_distance(&left, &right, vector_l2),
    ScalarFuncSig::VecCosineDistanceSig => vector_distance(&left, &right, vector_cosine),
    ScalarFuncSig::VecNegativeInnerProductSig => vector_distance(&left, &right, vector_negative_ip),
    _ => CoprValue::Null,
  }
}

/// Applies a checked integer binary operator.
fn int_bin(left: &CoprValue, right: &CoprValue, op: impl Fn(i64, i64) -> Option<i64>) -> CoprValue {
  match (left.as_i64(), right.as_i64()) {
    (Some(left), Some(right)) => op(left, right).map_or(CoprValue::Null, CoprValue::Int),
    _ => CoprValue::Null,
  }
}

/// Applies an ordered comparison.
fn bool_bin(left: &CoprValue, right: &CoprValue, pred: impl Fn(Ordering) -> bool) -> CoprValue {
  match (left.as_f64(), right.as_f64()) {
    (Some(left), Some(right)) => {
      let ord = left.partial_cmp(&right).unwrap_or(Ordering::Equal);
      CoprValue::Int(i64::from(pred(ord)))
    }
    _ => CoprValue::Null,
  }
}

/// Applies a text comparison.
fn bool_text(left: &CoprValue, right: &CoprValue, pred: impl Fn(&str, &str) -> bool) -> CoprValue {
  match (left, right) {
    (CoprValue::Text(left), CoprValue::Text(right)) => {
      CoprValue::Int(i64::from(pred(left.as_str(), right.as_str())))
    }
    _ => CoprValue::Null,
  }
}

/// Renders one value as text.
fn text_of(value: &CoprValue) -> String {
  match value {
    CoprValue::Text(text) => text.to_string(),
    CoprValue::Int(value) => value.to_string(),
    CoprValue::Uint(value) => value.to_string(),
    CoprValue::Float(value) => value.to_string(),
    CoprValue::Decimal(value) => value.to_string(),
    CoprValue::Null | CoprValue::Bytea(_) | CoprValue::Vector(_) => String::new(),
  }
}

/// Applies one vector distance kernel.
fn vector_distance(
  left: &CoprValue,
  right: &CoprValue,
  kernel: impl Fn(&[f32], &[f32]) -> Option<f64>,
) -> CoprValue {
  match (left, right) {
    (CoprValue::Vector(left), CoprValue::Vector(right)) => {
      kernel(left, right).map_or(CoprValue::Null, CoprValue::Float)
    }
    _ => CoprValue::Null,
  }
}

/// Squared Euclidean distance.
fn vector_l2(left: &[f32], right: &[f32]) -> Option<f64> {
  if left.len() != right.len() {
    return None;
  }
  let mut sum = 0.0_f64;
  for (l, r) in left.iter().zip(right) {
    let diff = f64::from(*l) - f64::from(*r);
    sum += diff * diff;
  }
  Some(sum)
}

/// Cosine distance.
fn vector_cosine(left: &[f32], right: &[f32]) -> Option<f64> {
  if left.len() != right.len() {
    return None;
  }
  let mut dot = 0.0_f64;
  let mut ln = 0.0_f64;
  let mut rn = 0.0_f64;
  for (l, r) in left.iter().zip(right) {
    dot += f64::from(*l) * f64::from(*r);
    ln += f64::from(*l) * f64::from(*l);
    rn += f64::from(*r) * f64::from(*r);
  }
  if ln == 0.0 || rn == 0.0 {
    return None;
  }
  Some(1.0 - dot / (ln.sqrt() * rn.sqrt()))
}

/// Negative inner product.
fn vector_negative_ip(left: &[f32], right: &[f32]) -> Option<f64> {
  if left.len() != right.len() {
    return None;
  }
  Some(
    -left
      .iter()
      .zip(right)
      .map(|(l, r)| f64::from(*l) * f64::from(*r))
      .sum::<f64>(),
  )
}

/// Decodes one complete `VectorFloat32` wire literal.
fn decode_vector(raw: &[u8]) -> Option<Vec<f32>> {
  let mut cursor = raw;
  let vector = VectorFloat32Ref::decode(&mut cursor).ok()?;
  if !cursor.is_empty() {
    return None;
  }
  Some(
    vector
      .as_raw()
      .as_chunks::<4>()
      .0
      .iter()
      .map(|chunk| f32::from_le_bytes(*chunk))
      .collect(),
  )
}

/// Reads one TiKV comparable signed integer.
fn read_i64(raw: &[u8]) -> Option<i64> {
  decode_i64(raw).ok()
}

/// Reads one big-endian unsigned integer.
fn read_u64(raw: &[u8]) -> Option<u64> {
  let cell: [u8; 8] = raw.get(..8)?.try_into().ok()?;
  Some(u64::from_be_bytes(cell))
}
