//! Lightweight worker function module path validation and canonicalization.

use crate::error::{TypeErr, TypeResult};

/// Validates a relative worker function module path without allocating.
///
/// Rejects empty paths, empty interior segments (`a//b`), `.` / `..`,
/// backslashes, and ASCII control characters (`< 0x20` or `0x7f`).
pub fn validate_fn_module_path(raw: &str) -> TypeResult<()> {
  let trimmed = raw.trim().trim_matches('/');
  if trimmed.is_empty() {
    return Err(TypeErr::InvalidValue("empty function path"));
  }
  for seg in trimmed.split('/') {
    if seg.is_empty()
      || seg == "."
      || seg == ".."
      || seg.bytes().any(|b| b < 0x20 || b == 0x7f || b == b'\\')
    {
      return Err(TypeErr::InvalidValue("invalid segment in function path"));
    }
  }
  Ok(())
}

/// Validates and canonicalizes a relative worker function module path.
///
/// Matches `FnPath::parse_single` segment rules without pulling worker crates
/// into low-level dependencies: trims outer whitespace and `/`, rejects empty
/// paths, empty interior segments (`a//b`), `.` / `..`, backslashes, and ASCII
/// control characters (`< 0x20` or `0x7f`).
pub fn normalize_fn_module_path(raw: &str) -> TypeResult<String> {
  validate_fn_module_path(raw)?;
  let trimmed = raw.trim().trim_matches('/');
  let mut out = String::with_capacity(trimmed.len());
  for seg in trimmed.split('/') {
    if !out.is_empty() {
      out.push('/');
    }
    out.push_str(seg);
  }
  Ok(out)
}
