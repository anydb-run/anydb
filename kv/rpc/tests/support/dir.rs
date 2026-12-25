//! Shared temporary directory allocator for `anydb_kv_rpc` integration tests.

use core::cell::Cell;
use std::{
  env, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

thread_local! {
  static TMP_DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

/// Creates a clean per-test temporary directory under `env::temp_dir()`.
pub fn next_test_dir(tag: &str) -> PathBuf {
  let seq = TMP_DIR_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-kvrpc-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}
