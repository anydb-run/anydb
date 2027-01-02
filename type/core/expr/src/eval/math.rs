//! Numeric mathematical built-ins.

use core::cmp::Ordering;

use anydb_base::{Datum, OwnedDatum, SqlDecimal};

use super::{
  EvalCtx,
  func_call::arg,
  op::{as_f64, as_i64, eval_binary, eval_unary, float8_to_numeric, to_numeric},
};
use crate::{
  error::{ArgLenData, Error, Result, TypeMismatchData},
  func::FuncId,
  ir::{BinaryOp, UnaryOp},
};

/// Dispatches one mathematical built-in.
pub(crate) fn call<'a>(
  id: FuncId,
  arg_li: &[Datum<'a>],
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  match id {
    FuncId::Abs => eval_unary(UnaryOp::Abs, arg(arg_li, 0, id)?, ctx),
    FuncId::Mod => eval_binary(BinaryOp::Mod, arg(arg_li, 0, id)?, arg(arg_li, 1, id)?, ctx),
    FuncId::Ceil | FuncId::Ceiling => unary_float(arg_li, id, f64::ceil),
    FuncId::Floor => unary_float(arg_li, id, f64::floor),
    FuncId::Trunc => trunc(arg_li, id, ctx),
    FuncId::Round => round(arg_li, id, ctx),
    FuncId::Sqrt => {
      let value = as_f64(arg(arg_li, 0, id)?)?;
      if value < 0.0 {
        return Err(Error::NumericInvalid(
          "cannot take square root of a negative number",
        ));
      }
      Ok(Datum::Float8(value.sqrt()))
    }
    FuncId::Exp => unary_float(arg_li, id, f64::exp),
    FuncId::Ln => {
      let value = as_f64(arg(arg_li, 0, id)?)?;
      if value <= 0.0 {
        return Err(Error::NumericInvalid(
          "cannot take logarithm of a non-positive number",
        ));
      }
      Ok(Datum::Float8(value.ln()))
    }
    FuncId::Log => {
      let (base, value) = match arg_li.len() {
        1 => (10.0, as_f64(arg(arg_li, 0, id)?)?),
        2 => (as_f64(arg(arg_li, 0, id)?)?, as_f64(arg(arg_li, 1, id)?)?),
        _ => {
          return Err(Error::ArgLen(Box::new(ArgLenData {
            name: id.sql_name(),
            expected: 1,
            actual: arg_li.len(),
          })));
        }
      };
      if value <= 0.0 {
        return Err(Error::NumericInvalid(
          "cannot take logarithm of a non-positive number",
        ));
      }
      if base <= 0.0 || base == 1.0 {
        return Err(Error::NumericInvalid("invalid logarithm base"));
      }
      Ok(Datum::Float8(value.ln() / base.ln()))
    }
    FuncId::Log10 => {
      let value = as_f64(arg(arg_li, 0, id)?)?;
      if value <= 0.0 {
        return Err(Error::NumericInvalid(
          "cannot take logarithm of a non-positive number",
        ));
      }
      Ok(Datum::Float8(value.log10()))
    }
    FuncId::Power | FuncId::Pow => {
      let left = arg(arg_li, 0, id)?;
      let right = arg(arg_li, 1, id)?;
      if matches!(left, Datum::Numeric(_)) || matches!(right, Datum::Numeric(_)) {
        let base = to_numeric(left)?;
        let exponent = to_numeric(right)?;
        let out = numeric_pow(base.as_ref(), exponent.as_ref())?;
        return Ok(Datum::Numeric(ctx.alloc_numeric(out)));
      }
      let base = as_f64(left)?;
      let exponent = as_f64(right)?;
      if base == 0.0 && exponent < 0.0 {
        return Err(Error::NumericInvalid(
          "zero raised to a negative power is undefined",
        ));
      }
      if base < 0.0 && exponent.is_finite() && exponent.floor() != exponent {
        return Err(Error::NumericInvalid(
          "cannot raise a negative number to a non-integer power",
        ));
      }
      Ok(Datum::Float8(base.powf(exponent)))
    }
    FuncId::NumericPower => {
      let base = to_numeric(arg(arg_li, 0, id)?)?;
      let exponent = to_numeric(arg(arg_li, 1, id)?)?;
      let out = numeric_pow(base.as_ref(), exponent.as_ref())?;
      Ok(Datum::Numeric(ctx.alloc_numeric(out)))
    }
    FuncId::Sign => {
      let value = as_f64(arg(arg_li, 0, id)?)?;
      // SQL `sign(0)` is zero, including `-0.0`; only a NaN propagates.
      Ok(Datum::Float8(if value == 0.0 {
        0.0
      } else {
        value.signum()
      }))
    }
    FuncId::Random => Ok(Datum::Float8(fastrand::f64())),
    FuncId::WidthBucket => width_bucket(arg_li, id),
    _ => Err(Error::InvalidArgument("not a mathematical function")),
  }
}

/// Evaluates `numeric ^ numeric` with arbitrary real exponents.
fn exact_int_exponent(exp: &SqlDecimal) -> Option<i64> {
  let trunc = exp.to_i128_trunc()?;
  let int_dec = SqlDecimal::from(trunc);
  if &int_dec == exp {
    i64::try_from(trunc).ok()
  } else {
    None
  }
}

fn numeric_int_pow(base: &SqlDecimal, exp: i64) -> Result<SqlDecimal> {
  let one = SqlDecimal::small(1, 0);
  let neg_one = SqlDecimal::small(-1, 0);
  if base == &neg_one {
    return Ok(if exp & 1 == 0 { one } else { neg_one });
  }
  let abs_exp = exp.unsigned_abs();
  if abs_exp > 16_384 {
    let base_f = base
      .to_f64_lossy()
      .ok_or(Error::NumericInvalid("invalid numeric power operand"))?;
    let val = base_f.powf(exp as f64);
    if !val.is_finite() {
      return Err(Error::NumericOutOfRange("numeric power overflow"));
    }
    return float8_to_numeric(val);
  }
  let mut acc = one.clone();
  let mut cur = base.clone();
  let mut rem = abs_exp;
  while rem > 0 {
    if rem & 1 == 1 {
      acc = acc.mul_ref(&cur);
    }
    rem >>= 1;
    if rem > 0 {
      cur = cur.mul_ref(&cur);
    }
    if acc.scale().unwrap_or(0) > 16_383 {
      acc = acc.round(16_383);
    }
    if cur.scale().unwrap_or(0) > 16_383 {
      cur = cur.round(16_383);
    }
    if acc
      .unscaled()
      .is_some_and(|(digits, _)| digits.bits() > 500_000)
      || cur
        .unscaled()
        .is_some_and(|(digits, _)| digits.bits() > 500_000)
    {
      return Err(Error::NumericOutOfRange("numeric power overflow"));
    }
  }
  if exp < 0 {
    if acc.is_zero() {
      return Err(Error::NumericOutOfRange("numeric power overflow"));
    }
    return one
      .div_ref(&acc)
      .ok_or(Error::NumericOutOfRange("numeric power overflow"));
  }
  Ok(acc)
}

fn is_integral_decimal(exp: &SqlDecimal) -> bool {
  exp.is_finite() && &exp.round(0) == exp
}

fn is_odd_integral_decimal(exp: &SqlDecimal) -> bool {
  let two = SqlDecimal::small(2, 0);
  is_integral_decimal(exp) && exp.rem_ref(&two).is_some_and(|rem| !rem.is_zero())
}

fn numeric_pow(base: &SqlDecimal, exp: &SqlDecimal) -> Result<SqlDecimal> {
  let one = SqlDecimal::small(1, 0);
  let zero = SqlDecimal::small(0, 0);
  let neg_one = SqlDecimal::small(-1, 0);

  // Follow PostgreSQL `numeric_power`: NaN^0 = 1 and 1^NaN = 1, all other NaN cases yield NaN.
  if base.is_nan() {
    if exp.is_finite() && exp.is_zero() {
      return Ok(one);
    }
    return Ok(SqlDecimal::NaN);
  }
  if exp.is_nan() {
    if base.is_finite() && base == &one {
      return Ok(one);
    }
    return Ok(SqlDecimal::NaN);
  }

  // Error checks run before infinity rules: 0^(-y) (including 0^(-Inf)) and
  // negative_base^(non_integer) (including +/-Inf or non-integral exponents) are errors.
  if base.is_zero() && exp.is_negative() {
    return Err(Error::NumericInvalid(
      "zero raised to a negative power is undefined",
    ));
  }
  let exp_integral = is_integral_decimal(exp);
  if base.is_negative() && !exp_integral {
    return Err(Error::NumericInvalid(
      "cannot raise a negative number to a non-integer power",
    ));
  }

  // Special-value rules after error checks.
  if base == &one || exp.is_zero() {
    return Ok(one);
  }
  if base.is_zero() {
    return Ok(zero);
  }
  if exp.is_infinite() {
    let abs_gt_one = if base.is_infinite() {
      true
    } else {
      match base.abs_val().cmp(&one) {
        Ordering::Greater => true,
        Ordering::Equal => return Ok(one),
        Ordering::Less => false,
      }
    };
    return Ok(if abs_gt_one != exp.is_negative() {
      SqlDecimal::Infinity
    } else {
      zero
    });
  }
  if base.is_infinite() {
    if !base.is_negative() {
      return Ok(if exp.is_negative() {
        zero
      } else {
        SqlDecimal::Infinity
      });
    }
    if exp.is_negative() {
      return Ok(zero);
    }
    return Ok(if is_odd_integral_decimal(exp) {
      SqlDecimal::NegInfinity
    } else {
      SqlDecimal::Infinity
    });
  }

  if let Some(k) = exact_int_exponent(exp) {
    return numeric_int_pow(base, k);
  }
  if exp_integral && base == &neg_one {
    return Ok(if is_odd_integral_decimal(exp) {
      neg_one
    } else {
      one
    });
  }

  let base_f = base
    .to_f64_lossy()
    .ok_or(Error::NumericInvalid("invalid numeric base"))?;
  let exp_f = exp
    .to_f64_lossy()
    .ok_or(Error::NumericInvalid("invalid numeric exponent"))?;
  let val = base_f.powf(exp_f);
  if val.is_nan() {
    return Err(Error::NumericInvalid("invalid numeric power result"));
  }
  if val.is_infinite() {
    return Err(Error::NumericOutOfRange("numeric power overflow"));
  }
  float8_to_numeric(val)
}

/// Applies one unary float function.
fn unary_float<'a>(arg_li: &[Datum<'a>], id: FuncId, apply: fn(f64) -> f64) -> Result<Datum<'a>> {
  Ok(Datum::Float8(apply(as_f64(arg(arg_li, 0, id)?)?)))
}

/// `round`; `numeric` rounds half away from zero while `float8` uses IEEE 754 round-half-to-even.
fn round<'a>(arg_li: &[Datum<'a>], id: FuncId, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  match arg(arg_li, 0, id)? {
    Datum::Numeric(value) if arg_li.len() == 1 => {
      Ok(Datum::Numeric(ctx.alloc_numeric(value.round(0))))
    }
    Datum::Numeric(value) => {
      let scale = as_i64(arg(arg_li, 1, id)?)?;
      Ok(Datum::Numeric(ctx.alloc_numeric(value.round(scale))))
    }
    value => Ok(Datum::Float8(as_f64(value)?.round_ties_even())),
  }
}

/// `trunc(x)` and `trunc(numeric, scale)`.
///
/// The two-argument form truncates toward zero at the requested scale instead
/// of rounding, so `trunc(1.29, 1)` is `1.2`.
fn trunc<'a>(arg_li: &[Datum<'a>], id: FuncId, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let value = arg(arg_li, 0, id)?;
  let scale = match arg_li.get(1) {
    Some(scale) => Some(as_i64(*scale)?),
    None => None,
  };
  match value {
    Datum::Numeric(value) => {
      let scale = scale.unwrap_or(0);
      // `trunc` keeps the special values instead of failing on them.
      if !value.is_finite() {
        return Ok(Datum::Numeric(ctx.alloc_numeric(value.clone())));
      }
      let out =
        trunc_decimal(value, scale).ok_or(Error::NumericOutOfRange("numeric truncation"))?;
      Ok(Datum::Numeric(ctx.alloc_numeric(out)))
    }
    value => {
      let value = as_f64(value)?;
      match scale {
        Some(scale) => {
          let scale_exponent =
            i32::try_from(scale).map_err(|_| Error::NumericOutOfRange("trunc scale"))?;
          let factor = 10_f64.powi(scale_exponent);
          if factor == 0.0 || !factor.is_finite() {
            return Ok(Datum::Float8(if scale > 0 { value } else { 0.0 }));
          }
          let scaled = value * factor;
          if !scaled.is_finite() && value.is_finite() {
            return Ok(Datum::Float8(value));
          }
          Ok(Datum::Float8(scaled.trunc() / factor))
        }
        None => Ok(Datum::Float8(value.trunc())),
      }
    }
  }
}

/// Truncates a decimal toward zero to `scale` fractional digits.
///
/// The operation works on the exact canonical text, so an arbitrary-precision
/// value keeps every integer digit instead of round-tripping through `i128`.
fn trunc_decimal(value: &SqlDecimal, scale: i64) -> Option<SqlDecimal> {
  let text = value.to_string();
  let (negative, body) = match text.strip_prefix('-') {
    Some(rest) => (true, rest),
    None => (false, text.as_str()),
  };
  let (int_part, frac_part) = match body.split_once('.') {
    Some((int_part, frac_part)) => (int_part, frac_part),
    None => (body, ""),
  };
  if scale >= 0 {
    let keep = usize::try_from(scale)
      .unwrap_or(usize::MAX)
      .min(frac_part.len());
    let mut out = String::with_capacity(int_part.len() + keep + 2);
    if negative {
      out.push('-');
    }
    out.push_str(int_part);
    if keep > 0 {
      out.push('.');
      out.push_str(&frac_part[..keep]);
    }
    return out.parse().ok();
  }
  let cut = usize::try_from(scale.unsigned_abs()).unwrap_or(usize::MAX);
  if int_part.len() <= cut {
    return Some(SqlDecimal::small(0, 0));
  }
  let mut out = String::with_capacity(int_part.len() + 1);
  if negative {
    out.push('-');
  }
  out.push_str(&int_part[..int_part.len() - cut]);
  for _ in 0..cut {
    out.push('0');
  }
  out.parse().ok()
}

/// `width_bucket(op, thresholds[])` and `width_bucket(op, min, max, count)`.
fn width_bucket<'a>(arg_li: &[Datum<'a>], id: FuncId) -> Result<Datum<'a>> {
  let op = as_f64(arg(arg_li, 0, id)?)?;
  if arg_li.len() == 2 {
    let Datum::Array(threshold_li) = arg(arg_li, 1, id)? else {
      return Err(Error::TypeMismatch(Box::new(TypeMismatchData {
        expected: "anyarray",
        actual: super::op::type_name(arg(arg_li, 1, id)?),
      })));
    };
    if threshold_li.is_empty() {
      return Err(Error::InvalidArgument("thresholds must not be empty"));
    }
    let mut lower = f64::NEG_INFINITY;
    let mut bucket: Option<usize> = None;
    for index in 0..threshold_li.len() {
      let value = threshold_li.get_owned(index).unwrap_or(OwnedDatum::Null);
      if value.is_null() {
        return Err(Error::InvalidArgument("thresholds must not contain null"));
      }
      let bound = as_f64(value.as_datum())?;
      if bound.is_nan() {
        return Err(Error::InvalidArgument("thresholds must not contain NaN"));
      }
      if bound < lower {
        return Err(Error::InvalidArgument("thresholds must be ascending"));
      }
      if bucket.is_none() && !op.is_nan() && op < bound {
        bucket = Some(index);
      }
      lower = bound;
    }
    let idx = if op.is_nan() {
      threshold_li.len()
    } else {
      bucket.unwrap_or(threshold_li.len())
    };
    return i32::try_from(idx)
      .map(Datum::Int4)
      .map_err(|_| Error::NumericOutOfRange("width_bucket"));
  }
  let first = as_f64(arg(arg_li, 1, id)?)?;
  let second = as_f64(arg(arg_li, 2, id)?)?;
  let count = as_i64(arg(arg_li, 3, id)?)?;
  if count <= 0 {
    return Err(Error::InvalidArgument("bucket count must be positive"));
  }
  if !first.is_finite() || !second.is_finite() {
    return Err(Error::InvalidArgument("bucket bounds must be finite"));
  }
  if first == second {
    return Err(Error::InvalidArgument("bucket bounds must not be equal"));
  }
  let raw = if first < second {
    if op.is_nan() || op >= second {
      count.saturating_add(1)
    } else if op < first {
      0
    } else {
      bucket_in_range(
        op - first,
        second - first,
        op / 2.0 - first / 2.0,
        second / 2.0 - first / 2.0,
        count,
      )
    }
  } else if op.is_nan() || op > first {
    0
  } else if op <= second {
    count.saturating_add(1)
  } else {
    bucket_in_range(
      first - op,
      first - second,
      first / 2.0 - op / 2.0,
      first / 2.0 - second / 2.0,
      count,
    )
  };
  let value = i32::try_from(raw).map_err(|_| Error::NumericOutOfRange("width_bucket"))?;
  Ok(Datum::Int4(value))
}

/// Computes the 1-based bucket for an in-range operand, splitting by `2.0`
/// when `den` overflows `f64::MAX` and clamping float rounding at `count`.
fn bucket_in_range(num: f64, den: f64, half_num: f64, half_den: f64, count: i64) -> i64 {
  let ratio = if den.is_finite() {
    num / den
  } else {
    half_num / half_den
  };
  let scale = (ratio * count as f64).floor() as i64;
  let clamped = if scale >= count { count - 1 } else { scale };
  clamped.saturating_add(1)
}
