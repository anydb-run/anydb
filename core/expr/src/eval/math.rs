//! Numeric mathematical built-ins.

use anydb_base::{Datum, OwnedDatum};

use super::{
  EvalCtx,
  ops::{as_f64, as_i64, eval_binary, eval_unary},
};
use crate::{
  error::{Error, Result},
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
    FuncId::Abs => eval_unary(UnaryOp::Abs, one(arg_li)?, ctx),
    FuncId::Mod => eval_binary(BinaryOp::Mod, one(arg_li)?, two(arg_li)?, ctx),
    FuncId::Ceil | FuncId::Ceiling => unary_float(arg_li, f64::ceil),
    FuncId::Floor => unary_float(arg_li, f64::floor),
    FuncId::Trunc => unary_float(arg_li, f64::trunc),
    FuncId::Round => round(arg_li, ctx),
    FuncId::Sqrt => {
      let value = as_f64(one(arg_li)?)?;
      if value < 0.0 {
        return Err(Error::NumericInvalid(
          "cannot take square root of a negative number",
        ));
      }
      Ok(Datum::Float8(value.sqrt()))
    }
    FuncId::Exp => unary_float(arg_li, f64::exp),
    FuncId::Ln => {
      let value = as_f64(one(arg_li)?)?;
      if value <= 0.0 {
        return Err(Error::NumericInvalid(
          "cannot take logarithm of a non-positive number",
        ));
      }
      Ok(Datum::Float8(value.ln()))
    }
    FuncId::Log => {
      let (base, value) = match arg_li.len() {
        1 => (10.0, as_f64(one(arg_li)?)?),
        2 => (as_f64(one(arg_li)?)?, as_f64(two(arg_li)?)?),
        _ => {
          return Err(Error::ArgLen {
            name: id.sql_name(),
            expected: 1,
            actual: arg_li.len(),
          });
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
      let value = as_f64(one(arg_li)?)?;
      if value <= 0.0 {
        return Err(Error::NumericInvalid(
          "cannot take logarithm of a non-positive number",
        ));
      }
      Ok(Datum::Float8(value.log10()))
    }
    FuncId::Power | FuncId::Pow => {
      let base = as_f64(one(arg_li)?)?;
      let exponent = as_f64(two(arg_li)?)?;
      Ok(Datum::Float8(base.powf(exponent)))
    }
    FuncId::Sign => {
      let value = as_f64(one(arg_li)?)?;
      // SQL `sign(0)` is zero, including `-0.0`; only a NaN propagates.
      Ok(Datum::Float8(if value == 0.0 {
        0.0
      } else {
        value.signum()
      }))
    }
    FuncId::Random => Ok(Datum::Float8(fastrand::f64())),
    FuncId::WidthBucket => width_bucket(arg_li),
    _ => Err(Error::InvalidArgument("not a mathematical function")),
  }
}

/// Applies one unary float function.
fn unary_float<'a>(arg_li: &[Datum<'a>], apply: fn(f64) -> f64) -> Result<Datum<'a>> {
  Ok(Datum::Float8(apply(as_f64(one(arg_li)?)?)))
}

/// `round`; `numeric` keeps its type and rounds half away from zero.
fn round<'a>(arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  match one(arg_li)? {
    Datum::Numeric(value) if arg_li.len() == 1 => {
      Ok(Datum::Numeric(ctx.alloc_numeric(value.round(0))))
    }
    Datum::Numeric(value) => {
      let scale = as_i64(two(arg_li)?)?;
      Ok(Datum::Numeric(ctx.alloc_numeric(value.round(scale))))
    }
    value => Ok(Datum::Float8(as_f64(value)?.round())),
  }
}

/// `width_bucket(op, thresholds[])` and `width_bucket(op, min, max, count)`.
fn width_bucket<'a>(arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  let op = as_f64(one(arg_li)?)?;
  if arg_li.len() == 2 {
    let Datum::Array(threshold_li) = two(arg_li)? else {
      return Err(Error::TypeMismatch {
        expected: "anyarray",
        actual: super::ops::type_name(two(arg_li)?),
      });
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
  let first = as_f64(two(arg_li)?)?;
  let second = as_f64(
    arg_li
      .get(2)
      .copied()
      .ok_or(Error::InvalidArgument("missing bucket bound"))?,
  )?;
  let count = as_i64(
    arg_li
      .get(3)
      .copied()
      .ok_or(Error::InvalidArgument("missing bucket count"))?,
  )?;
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

/// First required argument.
fn one<'a>(arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  arg_li
    .first()
    .copied()
    .ok_or(Error::InvalidArgument("missing argument"))
}

/// Second required argument.
fn two<'a>(arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  arg_li
    .get(1)
    .copied()
    .ok_or(Error::InvalidArgument("missing argument"))
}
