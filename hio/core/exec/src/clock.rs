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

use crate::{ExecError, queue::try_current_ctx_clock_anchor, try_now_ns};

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

/// Current monotonic instant projected from the active `hio_exec` nanosecond
/// clock.
///
/// The first reading anchors a host [`Instant`] to the executor timeline so
/// virtual clocks stay deterministic while deadlines created from host instants
/// remain in the same domain. Outside an executor the reading advances from the
/// last projected instant by the elapsed host time, so sleep time is preserved
/// instead of falling back to a smaller host `Instant::now()`.
#[inline]
pub fn now_instant() -> Instant {
  let host_now = Instant::now();
  match try_now_instant() {
    Ok(projected) => {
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
      projected
    }
    Err(_) => OFF_EXEC_INSTANT.with(|cell| {
      let reading = match cell.get() {
        Some((prev_host, prev_proj)) => {
          let elapsed = host_now.saturating_duration_since(prev_host);
          (prev_proj + elapsed).max(host_now)
        }
        None => host_now,
      };
      cell.set(Some((host_now, reading)));
      reading
    }),
  }
}
