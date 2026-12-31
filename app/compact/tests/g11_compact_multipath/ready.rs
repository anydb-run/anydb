//! Readiness polling helper for `g11_compact_multipath_test`.

use std::{
  fs,
  path::{Path, PathBuf},
  time::{Duration, Instant},
};

use hio::time::sleep;

use crate::support::{ChildGuard, spawn_compactd};

pub(super) async fn spawn_ready_compactd(dir: &Path, needle: &str) -> (u32, ChildGuard, PathBuf) {
  let ready = dir.join("ready.txt");
  let (pid, guard) = spawn_compactd(dir, &ready);
  let dl = Instant::now() + Duration::from_secs(10);
  while !fs::read_to_string(&ready)
    .unwrap_or_default()
    .contains(needle)
  {
    assert!(Instant::now() < dl, "compactd not ready (`{needle}`)");
    sleep(Duration::from_millis(5)).await;
  }
  (pid, guard, ready)
}
