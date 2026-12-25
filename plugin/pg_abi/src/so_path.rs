//! Shared PostgreSQL `$libdir` module path probing and safety checks.
//!
//! The `.control` preprocessing and the loader must agree on which module
//! spellings are acceptable, otherwise a script could substitute a path that
//! the loader rejects or vice versa. One probe keeps both halves identical.

use std::{
  fs::{canonicalize, symlink_metadata},
  path::PathBuf,
};

use crate::error::{AbiError, Result};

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
  let canon_dir_li: Vec<PathBuf> = lib_dir_li
    .iter()
    .filter_map(|dir| canonicalize(dir).ok())
    .collect();
  if trimmed.starts_with('/') || trimmed.starts_with('\\') {
    // An absolute module path is only accepted when its canonical target stays
    // inside a canonical configured library directory.
    let candidate = PathBuf::from(trimmed);
    let canon = canonicalize(&candidate).map_err(|err| {
      AbiError::DynamicLoad(format!(
        "module path is outside the configured library directories or unreadable \"{mod_spec}\": {err}"
      ))
    })?;
    let allowed = canon.is_file() && canon_dir_li.iter().any(|dir| canon.starts_with(dir));
    return if allowed {
      Ok(Some(canon))
    } else {
      Err(AbiError::DynamicLoad(format!(
        "module path is outside the configured library directories: \"{mod_spec}\""
      )))
    };
  }
  let stem = trimmed.strip_prefix("$libdir/").unwrap_or(trimmed);
  for canon_dir in &canon_dir_li {
    for file_name in [
      stem.to_owned(),
      format!("{stem}.so"),
      format!("lib{stem}.so"),
    ] {
      let candidate = canon_dir.join(file_name);
      if symlink_metadata(&candidate).is_err() {
        continue;
      }
      let canon = canonicalize(&candidate).map_err(|err| {
        AbiError::DynamicLoad(format!("could not resolve module \"{mod_spec}\": {err}"))
      })?;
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
