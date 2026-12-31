//! Shared temporary directory allocator for `anydb_kv_rpc` integration tests.

use core::sync::atomic::{AtomicU64, Ordering};
use std::{env, fs, io::ErrorKind, path::PathBuf, process};

/// Claims a fresh directory without removing another test's cache.
pub fn next_test_dir(tag: &str) -> PathBuf {
  static NEXT: AtomicU64 = AtomicU64::new(0);
  loop {
    let seq = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = env::temp_dir().join(format!("anydb-kvrpc-{tag}-{}-{seq}", process::id()));
    match fs::create_dir(&dir) {
      Ok(()) => return dir,
      Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
      Err(err) => panic!("failed to create {}: {err}", dir.display()),
    }
  }
}
