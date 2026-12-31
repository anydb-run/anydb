//! Oracle null handling and `DECODE` lowering.

use core::cmp::Ordering;

use anydb_base::Datum;

use super::{
  super::{EvalCtx, normalize, op::compare_datum},
  req,
};
use crate::{
  error::{ArgLenData, Error, Result},
  func::FuncId,
  text,
};

/// Evaluates `NVL`, `NVL2`, `COALESCE` and `DECODE`.
pub(super) fn call<'a>(
  id: FuncId,
  arg_li: &[Datum<'a>],
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  match id {
    FuncId::Nvl => {
      let first = req(id, arg_li, 0)?;
      if first.is_null() {
        req(id, arg_li, 1)
      } else {
        Ok(first)
      }
    }
    FuncId::Nvl2 => {
      if req(id, arg_li, 0)?.is_null() {
        req(id, arg_li, 2)
      } else {
        req(id, arg_li, 1)
      }
    }
    FuncId::Coalesce => Ok(
      arg_li
        .iter()
        .copied()
        .find(|value| !value.is_null())
        .unwrap_or(Datum::Null),
    ),
    FuncId::OracleDecode => decode(arg_li, ctx),
    _ => Err(Error::InvalidArgument("not a null-handling built-in")),
  }
}

/// Oracle `DECODE(expr, search, result, ..., default)`.
///
/// A `NULL` search value matches a `NULL` expression, unlike SQL `=`.
fn decode<'a>(arg_li: &[Datum<'a>], ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  if arg_li.len() < 3 {
    return Err(Error::ArgLen(Box::new(ArgLenData {
      name: "decode",
      expected: 3,
      actual: arg_li.len(),
    })));
  }
  let Some((subject, rest)) = arg_li.split_first() else {
    return Err(Error::ArgLen(Box::new(ArgLenData {
      name: "decode",
      expected: 3,
      actual: 0,
    })));
  };
  let pair_cnt = rest.len() / 2;
  for index in 0..pair_cnt {
    let search = rest[index * 2];
    let result = rest[index * 2 + 1];
    if decode_equal(*subject, search, ctx)? {
      return Ok(result);
    }
  }
  Ok(if rest.len() % 2 == 1 {
    rest[rest.len() - 1]
  } else {
    Datum::Null
  })
}

/// Compares two values with Oracle `DECODE` rules.
fn decode_equal<'a>(left: Datum<'a>, right: Datum<'a>, ctx: &'a EvalCtx<'a>) -> Result<bool> {
  let left = normalize(ctx, left);
  let right = normalize(ctx, right);
  match (left, right) {
    (Datum::Null, Datum::Null) => Ok(true),
    (Datum::Null, _) | (_, Datum::Null) => Ok(false),
    (left, right) => match compare_datum(left, right) {
      Ok(ordering) => Ok(ordering == Ordering::Equal),
      // Oracle implicitly converts a mixed text/non-text pair through text; a
      // rejection between two non-text operands is a real type error.
      Err(error) => match (left, right) {
        (Datum::Text(_), _) | (_, Datum::Text(_)) => {
          Ok(text::datum_to_text(left) == text::datum_to_text(right))
        }
        _ => Err(error),
      },
    },
  }
}
