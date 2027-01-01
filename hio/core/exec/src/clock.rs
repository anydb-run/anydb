//! Monotonic `Instant` projection over the executor single-core clock.
//!
//! The kernel measures time in nanoseconds on one core thread. Callers that
//! need a [`std::time::Instant`] - timeout budgets, cache sinks, storage
//! health - read this module instead of each crate keeping a private copy, so
//! every layer compares instants projected from one anchor and observes the
//! same timeline while a virtual clock advances.
//!
//! When the entered context carries an executor-installed clock anchor, the
//! reading is projected from that anchor so it stays aligned with `Instant`
//! deadlines resolved onto the timer wheel. Otherwise the first reading anchors
//! a host instant on this thread to the executor timeline, and outside any
//! executor the reading keeps advancing from the last projected instant
//! instead of dropping back to the host wall time.

use core::{cell::Cell, time::Duration};
use std::time::Instant;

use crate::{
  ExecError,
  queue::{CoreInner, try_current_ctx_clock_anchor},
  tls, try_now_ns,
};

thread_local! {
  /// Host instant anchored to the executor timeline on the first reading.
  static EXEC_INSTANT_ANCHOR: Cell<Option<(Instant, u64)>> = const { Cell::new(None) };
  /// Last observed `(host, projected)` pair so readings never regress when the
  /// thread leaves the executor after a virtual clock moved into the future.
  static OFF_EXEC_INSTANT: Cell<Option<(Instant, Instant)>> = const { Cell::new(None) };
}

/// Projects `now_ns` from `anchor_inst` read at `anchor_ns`.
#[inline]
fn project_instant(anchor_inst: Instant, anchor_ns: u64, now_ns: u64) -> Instant {
  anchor_inst + Duration::from_nanos(now_ns.saturating_sub(anchor_ns))
}

/// Cached monotonic instant projected from the entered `hio_exec` clock,
/// returning `None` when no context is entered.
///
/// Uses the per-tick cached reading (`cached_now_ns` / `cached_now_instant`)
/// without issuing a host clock syscall when an anchor is installed.
#[inline]
pub fn try_cached_now_instant() -> Option<Instant> {
  let ptr = tls::with_state(|state| state.core_ctx().get()).flatten()?;
  // SAFETY: an entered context block stays live for the duration of this call.
  let inner = unsafe { ptr.as_ref() };
  if let Some(inst) = inner.cached_now_instant.get() {
    return Some(inst);
  }
  let now_ns = inner.cached_now_ns.get();
  if let Some((anchor_inst, anchor_ns)) = inner.clock_anchor.get() {
    return anchor_inst.checked_add(Duration::from_nanos(now_ns.saturating_sub(anchor_ns)));
  }
  Some(EXEC_INSTANT_ANCHOR.with(|cell| {
    let (anchor_inst, anchor_ns) = match cell.get() {
      Some(pair) if now_ns >= pair.1 => pair,
      _ => {
        let pair = (Instant::now(), now_ns);
        cell.set(Some(pair));
        pair
      }
    };
    project_instant(anchor_inst, anchor_ns, now_ns)
  }))
}

/// Records the exiting context's projected instant into `OFF_EXEC_INSTANT`
/// when the outermost `CoreGuard` leaves this thread, moving the host clock
/// calibration off the hot in-executor `now_instant()` path.
#[inline]
pub(crate) fn sync_off_exec_on_exit(inner: &CoreInner) {
  let projected = if let Some(inst) = inner.cached_now_instant.get() {
    Some(inst)
  } else if let Some((anchor_inst, anchor_ns)) = inner.clock_anchor.get() {
    let now_ns = inner.cached_now_ns.get();
    anchor_inst.checked_add(Duration::from_nanos(now_ns.saturating_sub(anchor_ns)))
  } else {
    let now_ns = inner.cached_now_ns.get();
    EXEC_INSTANT_ANCHOR.with(|cell| match cell.get() {
      Some((anchor_inst, anchor_ns)) if now_ns >= anchor_ns => {
        anchor_inst.checked_add(Duration::from_nanos(now_ns - anchor_ns))
      }
      _ => None,
    })
  };
  let Some(projected) = projected else {
    return;
  };
  let host_now = Instant::now();
  OFF_EXEC_INSTANT.with(|cell| {
    let monotonic = match cell.get() {
      Some((prev_host, prev_proj)) => {
        let elapsed = host_now.saturating_duration_since(prev_host);
        (prev_proj + elapsed).max(host_now)
      }
      None => host_now,
    };
    cell.set(Some((host_now, projected.max(monotonic))));
  });
}

/// Current monotonic instant projected from the active `hio_exec` nanosecond
/// clock.
///
/// Returns [`ExecError::NoExecutor`] when no context is entered.
#[inline]
pub fn try_now_instant() -> Result<Instant, ExecError> {
  let now_ns = try_now_ns()?;
  if let Some((anchor_inst, anchor_ns)) = try_current_ctx_clock_anchor() {
    return Ok(project_instant(anchor_inst, anchor_ns, now_ns));
  }
  Ok(EXEC_INSTANT_ANCHOR.with(|cell| {
    let (anchor_inst, anchor_ns) = match cell.get() {
      Some(pair) if now_ns >= pair.1 => pair,
      _ => {
        let pair = (Instant::now(), now_ns);
        cell.set(Some(pair));
        pair
      }
    };
    project_instant(anchor_inst, anchor_ns, now_ns)
  }))
}

/// Current monotonic instant projected from the active `hio_exec` cached
/// nanosecond clock.
///
/// Inside an entered context this reads the per-tick cached instant with zero
/// host clock syscalls; off-executor monotonicity across exit is synchronized on
/// the outermost `CoreGuard` drop. Outside an executor the reading advances
/// from the last projected instant by the elapsed host time.
#[inline]
pub fn now_instant() -> Instant {
  if let Some(projected) = try_cached_now_instant() {
    return projected;
  }
  let host_now = Instant::now();
  OFF_EXEC_INSTANT.with(|cell| {
    let reading = match cell.get() {
      Some((prev_host, prev_proj)) => {
        let elapsed = host_now.saturating_duration_since(prev_host);
        (prev_proj + elapsed).max(host_now)
      }
      None => host_now,
    };
    cell.set(Some((host_now, reading)));
    reading
  })
}
