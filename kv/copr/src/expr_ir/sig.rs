//! Scalar function signature mapping and TiPB function expression builders.

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, FuncId};
use anydb_kv::{KvError, KvResult, numeric_field_type};
use anydb_kv_proto::tipb::{self, ScalarFuncSig};

use crate::{Kind, int_literal, scalar, scalar_with_field};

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
pub(super) fn null_eq_sig(kind: Kind) -> ScalarFuncSig {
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
pub(super) fn unary_neg_sig(kind: Kind) -> KvResult<ScalarFuncSig> {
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
pub(super) fn abs_sig(kind: Kind) -> ScalarFuncSig {
  match kind {
    Kind::Uint => ScalarFuncSig::AbsUint,
    Kind::Real => ScalarFuncSig::AbsReal,
    Kind::Decimal => ScalarFuncSig::AbsDecimal,
    _ => ScalarFuncSig::AbsInt,
  }
}

/// `IS NULL` signature.
pub(super) fn is_null_sig(kind: Kind) -> ScalarFuncSig {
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
pub(super) fn is_true_sig(kind: Kind) -> ScalarFuncSig {
  match kind {
    Kind::Real => ScalarFuncSig::RealIsTrue,
    Kind::Decimal => ScalarFuncSig::DecimalIsTrue,
    _ => ScalarFuncSig::IntIsTrue,
  }
}

/// `IS FALSE` signature.
pub(super) fn is_false_sig(kind: Kind) -> ScalarFuncSig {
  match kind {
    Kind::Real => ScalarFuncSig::RealIsFalse,
    Kind::Decimal => ScalarFuncSig::DecimalIsFalse,
    _ => ScalarFuncSig::IntIsFalse,
  }
}

/// `COALESCE` signature.
pub(super) fn coalesce_sig(kind: Kind) -> ScalarFuncSig {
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
pub(super) fn case_when_sig(kind: Kind) -> ScalarFuncSig {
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
pub(super) fn cast_type_mod_affected(to: SqlType) -> bool {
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
pub(super) fn cast_sig(from: Kind, to: Kind) -> KvResult<ScalarFuncSig> {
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

/// Returns the fixed microsecond width for a supported `date_trunc` unit.
///
/// Only fixed-width clock units match TiKV integer arithmetic over plain
/// microsecond `timestamp` storage; calendar units (`week`, `month`, `year`,
/// etc.) stay local.
pub(super) fn date_trunc_unit_micro(unit: &str) -> Option<i64> {
  let singular = unit.strip_suffix('s').unwrap_or(unit);
  if singular.eq_ignore_ascii_case("microsecond") {
    Some(1)
  } else if singular.eq_ignore_ascii_case("millisecond") {
    Some(1_000)
  } else if singular.eq_ignore_ascii_case("second") {
    Some(1_000_000)
  } else if singular.eq_ignore_ascii_case("minute") {
    Some(60_000_000)
  } else if singular.eq_ignore_ascii_case("hour") {
    Some(3_600_000_000)
  } else if singular.eq_ignore_ascii_case("day") {
    Some(86_400_000_000)
  } else {
    None
  }
}

/// Returns `(unit_micro, modulo)` for a supported integer-valued `extract` unit.
///
/// Only `minute` (`0..=59`) and `hour` (`0..=23`) produce exact integers for
/// plain microsecond `timestamp` storage; `second` carries fractional
/// microseconds in PostgreSQL, and calendar units stay local.
pub(super) fn extract_unit_spec(unit: &str) -> Option<(i64, i64)> {
  let singular = unit.strip_suffix('s').unwrap_or(unit);
  if singular.eq_ignore_ascii_case("minute") {
    Some((60_000_000, 60))
  } else if singular.eq_ignore_ascii_case("hour") {
    Some((3_600_000_000, 24))
  } else {
    None
  }
}

/// Compiles `date_trunc(unit, ts)` over plain microsecond `timestamp` storage.
///
/// Uses Euclidean floor truncation: `(t - (t % U)) - (if t % U < 0 { U } else { 0 })`.
pub(super) fn compile_date_trunc_ts(ts: tipb::Expr, unit_micro: i64) -> tipb::Expr {
  if unit_micro == 1 {
    return ts;
  }
  let rem = scalar(
    ScalarFuncSig::ModInt,
    SqlType::Int8,
    vec![ts.clone(), int_literal(unit_micro)],
  );
  let rem_neg = scalar(
    ScalarFuncSig::Ltint,
    SqlType::Bool,
    vec![rem.clone(), int_literal(0)],
  );
  let adj = scalar(
    ScalarFuncSig::CaseWhenInt,
    SqlType::Int8,
    vec![rem_neg, int_literal(unit_micro), int_literal(0)],
  );
  let trunc_zero = scalar(ScalarFuncSig::MinusInt, SqlType::Int8, vec![ts, rem]);
  scalar(
    ScalarFuncSig::MinusInt,
    SqlType::Timestamp,
    vec![trunc_zero, adj],
  )
}

/// Compiles `extract(unit FROM ts)` over plain microsecond `timestamp` storage.
///
/// Computes Euclidean floor division and non-negative modulo, then casts to
/// `DECIMAL(2, 0)` to match PostgreSQL's `numeric` return type.
pub(super) fn compile_extract_ts(ts: tipb::Expr, unit_micro: i64, modulo: i64) -> tipb::Expr {
  let quot = scalar(
    ScalarFuncSig::IntDivideInt,
    SqlType::Int8,
    vec![ts.clone(), int_literal(unit_micro)],
  );
  let rem = scalar(
    ScalarFuncSig::ModInt,
    SqlType::Int8,
    vec![ts, int_literal(unit_micro)],
  );
  let rem_neg = scalar(ScalarFuncSig::Ltint, SqlType::Bool, vec![rem, int_literal(0)]);
  let floor_adj = scalar(
    ScalarFuncSig::CaseWhenInt,
    SqlType::Int8,
    vec![rem_neg, int_literal(1), int_literal(0)],
  );
  let floor_div = scalar(ScalarFuncSig::MinusInt, SqlType::Int8, vec![quot, floor_adj]);
  let raw = scalar(
    ScalarFuncSig::ModInt,
    SqlType::Int8,
    vec![floor_div, int_literal(modulo)],
  );
  let raw_neg = scalar(
    ScalarFuncSig::Ltint,
    SqlType::Bool,
    vec![raw.clone(), int_literal(0)],
  );
  let mod_adj = scalar(
    ScalarFuncSig::CaseWhenInt,
    SqlType::Int8,
    vec![raw_neg, int_literal(modulo), int_literal(0)],
  );
  let value = scalar(ScalarFuncSig::PlusInt, SqlType::Int8, vec![raw, mod_adj]);
  scalar_with_field(
    ScalarFuncSig::CastIntAsDecimal,
    vec![value],
    numeric_field_type(2, 0),
  )
}

/// Maps one built-in function to a typed TiPB expression.
pub(crate) fn func_expr(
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
