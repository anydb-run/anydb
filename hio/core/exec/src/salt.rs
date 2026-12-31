//! Lightweight per-process instance salts shared by idempotency keys and temporary names.

use core::ptr;
use std::{
  process,
  time::{SystemTime, UNIX_EPOCH},
};

pub use crypto_base::splitmix64;

/// Derives a non-zero lightweight process-instance salt from `seq` mixed with
/// wall-clock nanoseconds, the runtime monotonic clock, process id, and a stack address.
///
/// The monotonic term contributes only when a runtime context is entered; the
/// wall-clock, process, and address terms still distinguish processes and calls.
#[must_use]
pub fn instance_salt(seq: u64) -> u64 {
  let nanos = match SystemTime::now().duration_since(UNIX_EPOCH) {
    Ok(dur) => match u64::try_from(dur.as_nanos()) {
      Ok(ns) => ns,
      Err(_) => dur.as_secs().wrapping_mul(1_000_000_007),
    },
    Err(_) => 0,
  };
  let mono_ns = crate::try_now_ns().unwrap_or_default();
  let marker = 0_u8;
  let addr = ptr::from_ref(&marker) as usize as u64;
  let pid = u64::from(process::id());
  let mixed = splitmix64(nanos ^ mono_ns.rotate_left(11) ^ seq.rotate_left(17))
    ^ splitmix64(addr ^ pid.rotate_left(33));
  mixed.max(1)
}
