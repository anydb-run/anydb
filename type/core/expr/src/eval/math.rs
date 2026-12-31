//! Numeric mathematical built-ins.

use anydb_base::{Datum, OwnedDatum, SqlDecimal};

use super::{
  EvalCtx,
  func_call::arg,
  op::{as_f64, as_i64, eval_binary, eval_unary},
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
      let base = as_f64(arg(arg_li, 0, id)?)?;
      let exponent = as_f64(arg(arg_li, 1, id)?)?;
      Ok(Datum::Float8(base.powf(exponent)))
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
          Ok(Datum::Float8((value * factor).trunc() / factor))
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
  let scale = scale.clamp(-18, 18);
  let text = value.to_string();
  let (negative, body) = match text.strip_prefix('-') {
    Some(rest) => (true, rest),
    None => (false, text.as_str()),
  };
  let (int_part, frac_part) = match body.split_once('.') {
    Some((int_part, frac_part)) => (int_part, frac_part),
    None => (body, ""),
  };
  let mut out = String::with_capacity(text.len() + 1);
  if negative {
    out.push('-');
  }
  if scale >= 0 {
    let keep = usize::try_from(scale).ok()?;
    out.push_str(int_part);
    if keep > 0 {
      out.push('.');
      for index in 0..keep {
        out.push(
          frac_part
            .as_bytes()
            .get(index)
            .map_or('0', |digit| *digit as char),
        );
      }
    }
  } else {
    let cut = usize::try_from(-scale).ok()?;
    if int_part.len() <= cut {
      out.push('0');
    } else {
      out.push_str(&int_part[..int_part.len() - cut]);
      for _ in 0..cut {
        out.push('0');
      }
    }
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
