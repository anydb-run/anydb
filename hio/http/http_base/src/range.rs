//! HTTP byte-range parsing and `Content-Range` formatting (RFC 9110).

use core::{
  error::Error,
  fmt::{self, Write},
};

/// Failure kind for a malformed or unsatisfiable byte range header.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RangeError {
  /// The `bytes=` unit prefix is missing or unsupported.
  UnsupportedUnit,
  /// Comma-separated multi-range requests are not supported.
  MultiRange,
  /// The range specification lacks a `-` delimiter.
  Malformed,
  /// The object has zero length and cannot satisfy a range.
  EmptyObject,
  /// The suffix length is not a decimal integer.
  InvalidSuffix,
  /// The suffix length is zero.
  ZeroSuffix,
  /// The range start is not a decimal integer.
  InvalidStart,
  /// The range start is at or beyond the object length.
  StartOutOfBounds,
  /// The range end is not a decimal integer.
  InvalidEnd,
  /// The range end precedes the range start.
  EndBeforeStart,
  /// The range end is at or beyond the object length in copy-source mode.
  EndOutOfBounds,
}

impl fmt::Display for RangeError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::UnsupportedUnit => "unsupported byte range unit",
      Self::MultiRange => "multi-range requests are unsupported",
      Self::Malformed => "malformed byte range",
      Self::EmptyObject => "empty object cannot satisfy range",
      Self::InvalidSuffix => "invalid suffix byte range",
      Self::ZeroSuffix => "zero-byte suffix range",
      Self::InvalidStart => "invalid range start",
      Self::StartOutOfBounds => "range start exceeds object size",
      Self::InvalidEnd => "invalid range end",
      Self::EndBeforeStart => "range end precedes start",
      Self::EndOutOfBounds => "copy source range exceeds object bounds",
    })
  }
}

impl Error for RangeError {}

fn split_byte_range(header_val: &str, reject_multi: bool) -> Result<(&str, &str), RangeError> {
  let spec = header_val
    .trim()
    .strip_prefix("bytes=")
    .ok_or(RangeError::UnsupportedUnit)?;
  if reject_multi && spec.contains(',') {
    return Err(RangeError::MultiRange);
  }
  let (start_s, end_s) = spec.split_once('-').ok_or(RangeError::Malformed)?;
  Ok((start_s.trim(), end_s.trim()))
}

/// Resolves an HTTP `Range: bytes=...` header into inclusive `(start, end)` bounds.
pub fn parse_byte_range(header_val: &str, total: u64) -> Result<(u64, u64), RangeError> {
  let (start_s, end_s) = split_byte_range(header_val, true)?;
  if total == 0 {
    return Err(RangeError::EmptyObject);
  }
  if start_s.is_empty() {
    let suffix = end_s
      .parse::<u64>()
      .map_err(|_| RangeError::InvalidSuffix)?;
    if suffix == 0 {
      return Err(RangeError::ZeroSuffix);
    }
    return Ok((total.saturating_sub(suffix), total - 1));
  }
  let start = start_s
    .parse::<u64>()
    .map_err(|_| RangeError::InvalidStart)?;
  if start >= total {
    return Err(RangeError::StartOutOfBounds);
  }
  let end = if end_s.is_empty() {
    total - 1
  } else {
    let parsed_end = end_s.parse::<u64>().map_err(|_| RangeError::InvalidEnd)?;
    if parsed_end < start {
      return Err(RangeError::EndBeforeStart);
    }
    parsed_end.min(total - 1)
  };
  Ok((start, end))
}

/// Resolves an `x-amz-copy-source-range` value into inclusive `(start, end)` bounds.
///
/// Unlike [`parse_byte_range`], copy-source ranges require explicit closed bounds
/// fully inside the source object.
pub fn parse_copy_source_range(raw: &str, total: u64) -> Result<(u64, u64), RangeError> {
  let (start_s, end_s) = split_byte_range(raw, false)?;
  let start = start_s
    .parse::<u64>()
    .map_err(|_| RangeError::InvalidStart)?;
  let end = end_s.parse::<u64>().map_err(|_| RangeError::InvalidEnd)?;
  if start > end {
    return Err(RangeError::EndBeforeStart);
  }
  if end >= total {
    return Err(RangeError::EndOutOfBounds);
  }
  Ok((start, end))
}

/// Formats a satisfied `Content-Range` value (`bytes start-end/total`) into `out`.
pub fn format_content_range(start: u64, end: u64, total: u64, out: &mut impl Write) -> fmt::Result {
  write!(out, "bytes {start}-{end}/{total}")
}

/// Formats an unsatisfied `Content-Range` value (`bytes */total`) into `out`.
pub fn format_unsatisfied_content_range(total: u64, out: &mut impl Write) -> fmt::Result {
  write!(out, "bytes */{total}")
}
