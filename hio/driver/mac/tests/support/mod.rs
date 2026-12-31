//! Process-wide measurements must exclude sibling tests in this binary.
use std::{
  fs,
  sync::{Mutex, MutexGuard, PoisonError},
};

pub(super) fn process_guard() -> MutexGuard<'static, ()> {
  #[expect(
    clippy::disallowed_types,
    reason = "descriptor counts are process-wide"
  )]
  static LOCK: Mutex<()> = Mutex::new(());
  LOCK.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The directory iterator owns one descriptor during each measurement.
pub(super) fn open_fd_cnt() -> usize {
  fs::read_dir("/dev/fd")
    .expect("list the open descriptors")
    .flatten()
    .count()
}
