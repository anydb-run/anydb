//! Shared loader for the official NestedText test suite.

use std::{
  collections::BTreeMap,
  env::var_os,
  fs,
  path::{Path, PathBuf},
};

use serde::{Deserialize, de::DeserializeOwned};

#[derive(Deserialize)]
pub struct Suite<C> {
  pub load_tests: BTreeMap<String, C>,
}

/// Official suite path: `NT_OFFICIAL_TESTS` takes precedence, otherwise use the built-in snapshot
fn tests_path() -> PathBuf {
  var_os("NT_OFFICIAL_TESTS")
    .map(Into::into)
    .unwrap_or_else(|| {
      Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/official_tests/tests.json")
    })
}

pub fn load_suite<C: DeserializeOwned>() -> Suite<C> {
  let path = tests_path();
  let data = fs::read_to_string(&path)
    .unwrap_or_else(|e| panic!("读取官方测试集 {} 失败: {e}", path.display()));
  sonic_rs::from_str(&data).unwrap()
}
