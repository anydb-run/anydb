//! Shared PostgreSQL `$libdir` module path probing and safety checks.
//!
//! The `.control` preprocessing and the loader must agree on which module
//! spellings are acceptable, otherwise a script could substitute a path that
//! the loader rejects or vice versa. One probe keeps both halves identical.

use std::path::PathBuf;

use crate::error::{AbiError, Result};

/// Resolves one PostgreSQL `module_pathname` against `lib_dir_li`.
///
/// Returns `Ok(Some(path))` when an existing file is found, `Ok(None)` when a
/// bare module name has no visible file yet, and an error when the spec is
/// empty, traverses `..`, or names an absolute file outside every configured
/// root.
pub(crate) fn resolve_module_so(mod_spec: &str, lib_dir_li: &[PathBuf]) -> Result<Option<PathBuf>> {
  let trimmed = mod_spec.trim();
  if trimmed.is_empty() {
    return Err(AbiError::DynamicLoad(format!(
      "invalid module path \"{mod_spec}\""
    )));
  }
  if trimmed.split(['/', '\\']).any(|part| part == "..") {
    return Err(AbiError::DynamicLoad(format!(
      "module path traversal is not allowed: \"{mod_spec}\""
    )));
  }
  if trimmed.starts_with('/') || trimmed.starts_with('\\') {
    // An absolute module path is only accepted when it stays inside a
    // configured library directory (tests and deployments register their own
    // extension roots).
    let candidate = PathBuf::from(trimmed);
    let allowed = lib_dir_li.iter().any(|dir| candidate.starts_with(dir)) && candidate.is_file();
    return if allowed {
      Ok(Some(candidate))
    } else {
      Err(AbiError::DynamicLoad(format!(
        "module path is outside the configured library directories: \"{mod_spec}\""
      )))
    };
  }
  let stem = trimmed.strip_prefix("$libdir/").unwrap_or(trimmed);
  for dir in lib_dir_li {
    for file_name in [
      stem.to_owned(),
      format!("{stem}.so"),
      format!("lib{stem}.so"),
    ] {
      let candidate = dir.join(file_name);
      if candidate.is_file() {
        return Ok(Some(candidate));
      }
    }
  }
  Ok(None)
}
