//! Shared loader for the official NestedText test suite snapshot.

use std::{
  collections::BTreeMap,
  env::var_os,
  fs,
  path::{Path, PathBuf},
};

use serde::Deserialize;

#[derive(Deserialize)]
pub struct Suite {
  pub load_tests: BTreeMap<String, Case>,
}

#[derive(Deserialize)]
pub struct Case {
  pub load_in: Option<String>,
  /// `null` means an empty document, with no value to write back
  pub load_out: Option<sonic_rs::Value>,
  pub load_err: Option<sonic_rs::Value>,
}

/// Official suite path: `NT_OFFICIAL_TESTS` takes priority, otherwise the built-in snapshot inside `nt_syntax`
fn tests_path() -> Option<PathBuf> {
  if let Some(p) = var_os("NT_OFFICIAL_TESTS") {
    return Some(p.into());
  }
  let path =
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../nt_syntax/tests/official_tests/tests.json");
  path.is_file().then_some(path)
}

/// Load the official suite; returns `None` when the snapshot is absent (release package)
pub fn load_suite() -> Option<Suite> {
  let path = tests_path()?;
  let data = fs::read_to_string(&path)
    .unwrap_or_else(|e| panic!("读取官方测试集 {} 失败: {e}", path.display()));
  Some(sonic_rs::from_str(&data).unwrap())
}
