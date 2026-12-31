//! Host and bare implementations of the few cold operations the scheduler
//! cannot express with `core` alone.
//!
//! Every helper here is out of line or cold: a task poll, a reference release or
//! a parked loop calls one only on a panic path, a reference-count exhaustion or
//! a driver failure. The hot scheduling path stays free of them.

#[cfg(feature = "std")]
use std::{
  panic::{AssertUnwindSafe, catch_unwind},
  process::abort,
};

/// Runs `f`, containing a panic raised by a destructor, a waker or a driver hook.
///
/// On the host a panic unwinds, so it is caught and reported as `Err(())`. A bare
/// build uses `panic = "abort"`, where a panic never reaches the caller; the
/// closure therefore simply runs and its value is returned.
#[inline]
pub(crate) fn guard_unwind<R>(f: impl FnOnce() -> R) -> Result<R, ()> {
  #[cfg(feature = "std")]
  {
    catch_unwind(AssertUnwindSafe(f)).map_err(|_| ())
  }
  #[cfg(not(feature = "std"))]
  {
    // Under panic-abort no unwind can cross this call.
    Ok(f())
  }
}

/// Terminates because a counter reached a value the design forbids.
///
/// The count cannot be recovered: continuing would let a reader observe a
/// wrapped counter. The host aborts the process, while a bare build panics and
/// the `panic = "abort"` profile halts immediately.
#[cold]
#[inline(never)]
pub(crate) fn abort_on_overflow() -> ! {
  #[cfg(feature = "std")]
  {
    abort()
  }
  #[cfg(not(feature = "std"))]
  {
    panic!("counter overflow")
  }
}
