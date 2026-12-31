//! Explicit process-heap trimming for idle reclamation hooks.
//!
//! Segmented queue destructors never call `malloc_trim` on hot teardown paths
//! so burst teardowns cannot stall reactor threads behind glibc's global heap
//! lock. Idle maintenance hooks may invoke [`trim_process_heap`] explicitly at
//! low frequency.

#[cfg(feature = "test-support")]
use core::sync::atomic::{AtomicUsize, Ordering};

#[cfg(feature = "test-support")]
static TRIM_CALL: AtomicUsize = AtomicUsize::new(0);

#[cfg(all(feature = "std", target_os = "linux", target_env = "gnu", not(miri)))]
mod imp {
  /// Asks the glibc allocator to return freed heap pages to the OS kernel.
  #[cold]
  #[inline(never)]
  pub(super) fn trim_process_heap() -> bool {
    // SAFETY: `malloc_trim(0)` takes no pointers and only releases free heap
    // pages back to the kernel.
    unsafe { libc::malloc_trim(0) != 0 }
  }
}

#[cfg(not(all(feature = "std", target_os = "linux", target_env = "gnu", not(miri))))]
mod imp {
  /// No allocator-wide trim exists on this target.
  #[inline]
  pub(super) fn trim_process_heap() -> bool {
    false
  }
}

/// Explicitly asks the OS allocator to release free heap pages back to the
/// kernel.
///
/// Intended for low-frequency idle reclaim hooks, never hot `Drop` paths.
#[inline]
pub fn trim_process_heap() -> bool {
  #[cfg(feature = "test-support")]
  TRIM_CALL.fetch_add(1, Ordering::Relaxed);
  imp::trim_process_heap()
}

/// Number of explicit trim requests observed by the test harness.
#[cfg(feature = "test-support")]
pub(super) fn trim_call_count() -> usize {
  TRIM_CALL.load(Ordering::Relaxed)
}
