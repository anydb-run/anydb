//! Lightweight worker function module path validation and canonicalization.

use crate::error::{TypeErr, TypeResult};

/// Validates a relative worker function module path without allocating.
///
/// Rejects empty paths, empty interior segments (`a//b`), `.` / `..`,
/// backslashes, and whitespace or control characters inside a segment
/// (outer whitespace is trimmed before validation).
pub fn validate_fn_module_path(raw: &str) -> TypeResult<()> {
  let trimmed = raw.trim().trim_matches('/');
  if trimmed.is_empty() {
    return Err(TypeErr::InvalidValue("empty function path"));
  }
  for seg in trimmed.split('/') {
    if seg.is_empty()
      || seg == "."
      || seg == ".."
      || seg
        .chars()
        .any(|ch| ch.is_whitespace() || ch.is_control() || ch == '\\')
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
/// paths, empty interior segments (`a//b`), `.` / `..`, backslashes, and
/// whitespace or control characters inside a segment (outer whitespace and
/// leading/trailing `/` are trimmed before validation).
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

/// Returns the deterministic stateless CNAME selector slug of a domain id.
#[must_use]
pub fn cname_slug(domain_id: u64) -> String {
  format!("c{domain_id:x}")
}

/// Parses one deterministic stateless CNAME selector slug back into `domain_id`.
#[must_use]
pub fn parse_cname_slug(slug: &str) -> Option<u64> {
  let hex = slug.strip_prefix('c')?;
  if hex.is_empty() {
    return None;
  }
  u64::from_str_radix(hex, 16).ok()
}
