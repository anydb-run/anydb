//! MariaDB 13 `VECTOR(N)` literal, dimension and text conversion helpers.

use anydb_base::{Datum, VectorBracket, parse_vector_text};
use zmij::Buffer as ZmijBuffer;

use crate::{
  error::{Error, Result},
  eval::EvalCtx,
  mariadb::MAX_VECTOR_DIM,
};

/// Parses a `VEC_FromText` literal such as `[1, 2.5, -3]`.
///
/// Both square and round brackets are accepted, matching the MariaDB parser.
/// Every element must be finite; `NaN` and both infinities are rejected.
pub fn parse_literal(raw: &str) -> Result<Vec<f32>> {
  let value_li = parse_vector_text(raw, VectorBracket::SquareOrRound)?;
  validate_dim(&value_li, None)?;
  Ok(value_li)
}

/// Validates a vector against an optional declared `VECTOR(N)` dimension.
pub fn validate_dim(value_li: &[f32], expected: Option<u32>) -> Result<()> {
  if let Some(dim) = expected {
    if value_li.len() != dim as usize {
      return Err(Error::InvalidArgument("vector dimension mismatch"));
    }
    return Ok(());
  }
  let dim =
    u32::try_from(value_li.len()).map_err(|_| Error::NumericOutOfRange("vector dimension"))?;
  if !(1..=MAX_VECTOR_DIM).contains(&dim) {
    return Err(Error::NumericOutOfRange("vector dimension"));
  }
  Ok(())
}

/// Renders a vector in `VEC_ToText` bracket form.
pub fn to_text(value_li: &[f32]) -> String {
  let mut out = String::with_capacity(2 + value_li.len() * 4);
  let mut buf = ZmijBuffer::new();
  out.push('[');
  for (index, value) in value_li.iter().enumerate() {
    if index != 0 {
      out.push(',');
    }
    out.push_str(buf.format(*value));
  }
  out.push(']');
  out
}

/// Evaluates `VEC_FromText(text)` into an arena-owned vector.
pub fn from_text<'a>(raw: &str, ctx: &'a EvalCtx<'a>) -> Result<Datum<'a>> {
  let value_li = parse_literal(raw)?;
  Ok(Datum::Vector(ctx.alloc_vector_owned(value_li)))
}
