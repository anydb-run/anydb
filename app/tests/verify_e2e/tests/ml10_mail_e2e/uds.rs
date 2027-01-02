//! Temporary directory and short Unix domain socket helpers for ML10 E2E tests.

use core::sync::atomic::{AtomicU64, Ordering};
use std::{
  env, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

/// Removes one test directory even when the owning test unwinds.
pub(crate) struct DirGuard(pub(crate) PathBuf);

impl Drop for DirGuard {
  fn drop(&mut self) {
    // reason: best-effort cleanup when test drops guard.
    let _ = fs::remove_dir_all(&self.0);
  }
}

static UDS_SEQ: AtomicU64 = AtomicU64::new(0);

/// Creates a short directory under `/tmp` so admin Unix socket paths stay under `sun_path` limits.
pub(crate) fn short_uds_dir() -> (PathBuf, DirGuard) {
  let seq = UDS_SEQ.fetch_add(1, Ordering::Relaxed);
  let dir = PathBuf::from(format!("/tmp/adb-ml10-{}-{seq}", process::id()));
  // reason: clear any stale directory from a previously crashed run using the same pid.
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create short ml10 uds dir");
  let guard = DirGuard(dir.clone());
  (dir, guard)
}

/// Creates a unique per-test directory under `env::temp_dir()`.
pub(crate) fn unique_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-ml10-{tag}-{}-{nonce}", process::id()));
  // reason: ensure a clean test root directory before creating it.
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create ml10 dir");
  dir
}
