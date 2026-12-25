//! Shared PostgreSQL `$libdir` module path probing and safety checks.
//!
//! The `.control` preprocessing and the loader must agree on which module
//! spellings are acceptable, otherwise a script could substitute a path that
//! the loader rejects or vice versa. One probe keeps both halves identical.

use std::{
  fs::canonicalize,
  io::ErrorKind,
  path::{Path, PathBuf},
};

use crate::error::{AbiError, Result};

/// Canonicalizes configured library root directories once before probing or opening.
fn canonical_lib_roots(lib_dir_li: &[PathBuf]) -> Vec<PathBuf> {
  lib_dir_li
    .iter()
    .filter_map(|dir| canonicalize(dir).ok())
    .collect()
}

/// Validates that `path` resolves directly to a regular file inside `canon_dir_li`.
fn verify_in_canon_roots(
  path: &Path,
  canon_dir_li: &[PathBuf],
  display_spec: &str,
) -> Result<PathBuf> {
  let canon = canonicalize(path).map_err(|err| {
    AbiError::DynamicLoad(format!(
      "module path is outside the configured library directories or unreadable \"{display_spec}\": {err}"
    ))
  })?;
  let allowed = canon.is_file() && canon_dir_li.iter().any(|dir| canon.starts_with(dir));
  if allowed {
    Ok(canon)
  } else {
    Err(AbiError::DynamicLoad(format!(
      "module path is outside the configured library directories: \"{display_spec}\""
    )))
  }
}

/// Verifies immediately before `dlopen` that `path` still canonicalizes to a regular file under `lib_dir_li`.
pub(crate) fn verify_path_in_roots(path: &Path, lib_dir_li: &[PathBuf]) -> Result<PathBuf> {
  let canon_dir_li = canonical_lib_roots(lib_dir_li);
  let spec = path.to_string_lossy();
  verify_in_canon_roots(path, &canon_dir_li, &spec)
}

/// Resolves one PostgreSQL `module_pathname` against `lib_dir_li`.
///
/// Returns `Ok(Some(path))` when an existing canonical file inside one of the
/// configured roots is found, `Ok(None)` when a bare module name has no
/// visible file yet, and an error when the spec is empty, traverses `..`,
/// resolves through a symlink outside the configured root, or names an
/// absolute file outside every configured root.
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
  let canon_dir_li = canonical_lib_roots(lib_dir_li);
  if trimmed.starts_with('/') || trimmed.starts_with('\\') {
    let candidate = PathBuf::from(trimmed);
    return verify_in_canon_roots(&candidate, &canon_dir_li, mod_spec).map(Some);
  }
  let stem = trimmed.strip_prefix("$libdir/").unwrap_or(trimmed);
  for canon_dir in &canon_dir_li {
    for file_name in [
      stem.to_owned(),
      format!("{stem}.so"),
      format!("lib{stem}.so"),
    ] {
      let candidate = canon_dir.join(file_name);
      // Use a single `canonicalize` call instead of `symlink_metadata` + `canonicalize`.
      let canon = match canonicalize(&candidate) {
        Ok(canon) => canon,
        Err(err) if err.kind() == ErrorKind::NotFound => continue,
        Err(err) => {
          return Err(AbiError::DynamicLoad(format!(
            "could not resolve module \"{mod_spec}\": {err}"
          )));
        }
      };
      if !canon.starts_with(canon_dir) {
        return Err(AbiError::DynamicLoad(format!(
          "module path escapes configured library directory: \"{mod_spec}\""
        )));
      }
      if canon.is_file() {
        return Ok(Some(canon));
      }
    }
  }
  Ok(None)
}
