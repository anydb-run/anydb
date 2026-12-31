//! Vector text parsing shared by the SQL dialects and the plugin ABI.
//!
//! MariaDB accepts both `[1, 2.5]` and `(1, 2.5)`, while pgvector accepts only
//! the square spelling. The bracket policy is the only dialect difference, so
//! one parser keeps every front end bit-identical and avoids a second
//! hand-written loop per crate.

use crate::error::{Error, Result};

/// Bracket spellings accepted by one dialect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorBracket {
  /// Only `[a, b, c]`, the pgvector spelling.
  Square,
  /// `[a, b, c]` or `(a, b, c)`, the MariaDB spelling.
  SquareOrRound,
}

/// Parses one bracketed vector literal into finite `f32` elements.
///
/// Values are normalized so `-0.0` becomes `0.0`; a dimension policy stays with
/// the caller because MariaDB and pgvector enforce different bounds.
pub fn parse_vector_text(raw: &str, brackets: VectorBracket) -> Result<Vec<f32>> {
  let trimmed = raw.trim();
  let inner = match trimmed
    .strip_prefix('[')
    .and_then(|rest| rest.strip_suffix(']'))
  {
    Some(inner) => inner,
    None if brackets == VectorBracket::SquareOrRound => trimmed
      .strip_prefix('(')
      .and_then(|rest| rest.strip_suffix(')'))
      .ok_or(Error::InvalidParameter("vector literal must be bracketed"))?,
    None => return Err(Error::InvalidParameter("vector literal must be bracketed")),
  };
  let mut value_li = Vec::new();
  if !inner.trim().is_empty() {
    for part in inner.split(',') {
      let value = part
        .trim()
        .parse::<f32>()
        .map_err(|_| Error::InvalidParameter("vector element is not a number"))?;
      if !value.is_finite() {
        return Err(Error::NumericNotFinite);
      }
      value_li.push(if value == 0.0 { 0.0 } else { value });
    }
  }
  Ok(value_li)
}
