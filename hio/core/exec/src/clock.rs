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

/// Adds `dur` to `base`, saturating at the platform `Instant` upper bound
/// instead of panicking or returning `None` across an overflow boundary.
#[inline]
pub(crate) fn add_instant_saturating(base: Instant, dur: Duration) -> Instant {
  if let Some(inst) = base.checked_add(dur) {
    return inst;
  }
  saturate_instant_add(base, dur)
}

#[cold]
#[inline(never)]
fn saturate_instant_add(base: Instant, dur: Duration) -> Instant {
  let mut lo = 0_u64;
  let mut hi = dur.as_secs();
  while lo < hi {
    let mid = hi - ((hi - lo) >> 1);
    if base.checked_add(Duration::from_secs(mid)).is_some() {
      lo = mid;
    } else {
      hi = mid - 1;
    }
  }
  let base_secs = base.checked_add(Duration::from_secs(lo)).unwrap_or(base);
  let max_subsec = if lo == dur.as_secs() {
    dur.subsec_nanos()
  } else {
    999_999_999
  };
  let mut sub_lo = 0_u32;
  let mut sub_hi = max_subsec;
  while sub_lo < sub_hi {
    let mid = sub_hi - ((sub_hi - sub_lo) >> 1);
    if base_secs
      .checked_add(Duration::from_nanos(u64::from(mid)))
      .is_some()
    {
      sub_lo = mid;
    } else {
      sub_hi = mid - 1;
    }
  }
  base_secs
    .checked_add(Duration::from_nanos(u64::from(sub_lo)))
    .unwrap_or(base_secs)
}

/// Projects `now_ns` from `anchor_inst` read at `anchor_ns`.
#[inline]
pub(crate) fn project_instant(anchor_inst: Instant, anchor_ns: u64, now_ns: u64) -> Instant {
  add_instant_saturating(
    anchor_inst,
    Duration::from_nanos(now_ns.saturating_sub(anchor_ns)),
  )
}

/// Cached telemetry monotonic instant projected from the entered `hio_exec`
/// clock, returning `None` when no context is entered.
///
/// Uses the per-tick cached reading (`cached_now_ns` / `cached_now_instant`)
/// without issuing a host clock syscall; in a timer-free loop this telemetry
/// reading may lag up to one reclaim sample stride (64 turns). Callers
/// computing exact timeout budgets inside an entered context should use
/// [`try_now_instant`] or [`now_instant`].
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
    return Some(project_instant(anchor_inst, anchor_ns, now_ns));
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
    Some(project_instant(anchor_inst, anchor_ns, now_ns))
  } else {
    let now_ns = inner.cached_now_ns.get();
    EXEC_INSTANT_ANCHOR.with(|cell| match cell.get() {
      Some((anchor_inst, anchor_ns)) if now_ns >= anchor_ns => {
        Some(project_instant(anchor_inst, anchor_ns, now_ns))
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
        add_instant_saturating(prev_proj, elapsed).max(host_now)
      }
      None => host_now,
    };
    cell.set(Some((host_now, projected.max(monotonic))));
  });
}

/// Current monotonic instant projected from the active `hio_exec` nanosecond
/// clock.
///
/// This is the exact timeout clock: if a timer-free turn skipped reading the
/// driving clock, `try_now_instant` refreshes from that clock before projecting
/// onto the active anchor. Returns [`ExecError::NoExecutor`] when no context
/// is entered.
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

/// Current monotonic instant projected from the active `hio_exec` clock.
///
/// Inside an entered context this delegates to the exact timeout clock
/// [`try_now_instant`], refreshing a stale reading left by timer-free turns and
/// saturating at the platform bound instead of falling back to the host clock.
/// Outside an executor the reading advances from the last projected instant by
/// the elapsed host time.
#[inline]
pub fn now_instant() -> Instant {
  if let Ok(projected) = try_now_instant() {
    return projected;
  }
  let host_now = Instant::now();
  OFF_EXEC_INSTANT.with(|cell| {
    let reading = match cell.get() {
      Some((prev_host, prev_proj)) => {
        let elapsed = host_now.saturating_duration_since(prev_host);
        add_instant_saturating(prev_proj, elapsed).max(host_now)
      }
      None => host_now,
    };
    cell.set(Some((host_now, reading)));
    reading
  })
}
