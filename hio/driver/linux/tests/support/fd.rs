//! Per-process descriptor accounting.

use std::{
  fs,
  sync::{Mutex, MutexGuard},
};

/// Serializes process-wide descriptor assertions across parallel tests.
#[expect(
  clippy::disallowed_types,
  reason = "process-wide descriptor counts must not race parallel tests"
)]
static FD_LOCK: Mutex<()> = Mutex::new(());

/// Acquires the descriptor lock, ignoring a poisoned writer.
pub fn fd_lock() -> MutexGuard<'static, ()> {
  FD_LOCK.lock().unwrap_or_else(|err| err.into_inner())
}

/// Number of descriptors this process currently holds open.
pub fn open_fd_cnt() -> usize {
  fs::read_dir("/proc/self/fd")
    .expect("fd directory is unavailable")
    .count()
}
