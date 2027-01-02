//! A pipeline contributes one delta per `(org, resource, user, hour)` bucket.
#[cfg(feature = "test-support")]
use core::cell::Cell;
use core::{future::poll_fn, pin::pin};
#[cfg(feature = "test-support")]
use std::rc::Rc;
#[cfg(not(unix))]
use std::time::Instant;

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, UserId};
use anydb_usage::{HOUR_MS, UsageSink};
use anydb_usage_worker::{FlushError, UsageBuffer};
#[cfg(unix)]
use rustix::time::{ClockId, clock_gettime};

/// Whether metering work is compiled into this build.
pub const METERING_ENABLED: bool = !cfg!(feature = "no-metering");

/// Shared across connections on one worker. The sink belongs to VALKEY only.
///
/// The production default (`MANUAL = false`) reuses the timestamp supplied by
/// the caller, so the monomorphized hot path has no branch and performs no
/// clock read.
pub struct Meter<const MANUAL: bool = false> {
  buffer: UsageBuffer,
  sink: UsageSink,
  #[cfg(feature = "test-support")]
  clock: Option<Rc<Cell<u64>>>,
}

impl Meter<false> {
  pub fn new(sink: UsageSink) -> Self {
    Self {
      buffer: UsageBuffer::default(),
      sink,
      #[cfg(feature = "test-support")]
      clock: None,
    }
  }

  /// Builds a meter with explicit worker batch thresholds for controlled tests.
  #[cfg(feature = "test-support")]
  #[must_use]
  pub fn with_limits(sink: UsageSink, flush_threshold: usize, hard_cap: usize) -> Self {
    Self {
      buffer: UsageBuffer::with_limits(flush_threshold, hard_cap),
      sink,
      clock: None,
    }
  }

  /// Builds a meter whose bucket hour follows a caller-controlled clock.
  ///
  /// The injected clock is read only on the `MANUAL = true` monomorphization; the
  /// production meter keeps the caller timestamp exactly as before.
  #[cfg(feature = "test-support")]
  #[must_use]
  pub fn with_clock(sink: UsageSink, now_ms: Rc<Cell<u64>>) -> Meter<true> {
    Meter {
      buffer: UsageBuffer::default(),
      sink,
      clock: Some(now_ms),
    }
  }
}

impl<const MANUAL: bool> Meter<MANUAL> {
  #[inline]
  fn resolve_ms(&self, recorded_ms: u64) -> u64 {
    #[cfg(feature = "test-support")]
    if MANUAL {
      return self.clock.as_ref().map_or(recorded_ms, |clock| clock.get());
    }
    recorded_ms
  }

  /// Resolves the metering hour of one timestamp.
  #[inline]
  pub(crate) fn hour(&self, now: u64) -> u64 {
    self.resolve_ms(now) / HOUR_MS
  }

  pub(crate) fn record(
    &self,
    org: OrgId,
    resource: DatabaseId,
    user: UserId,
    now: u64,
    delta: RawUsageDelta,
  ) {
    if !METERING_ENABLED {
      return;
    }
    self.record_hour(org, resource, user, self.hour(now), delta);
  }

  /// Records usage into an already resolved metering hour.
  pub(crate) fn record_hour(
    &self,
    org: OrgId,
    resource: DatabaseId,
    user: UserId,
    hour: u64,
    delta: RawUsageDelta,
  ) {
    if !METERING_ENABLED {
      return;
    }
    if self.buffer.record((org, resource, user, hour), delta).1 {
      self.flush();
    }
  }

  /// Called by the worker timer, including when all connections are idle.
  pub fn flush(&self) {
    if METERING_ENABLED {
      self.buffer.flush(Some(&self.sink));
    }
  }

  pub async fn shutdown(&self) -> Result<(), FlushError> {
    if METERING_ENABLED {
      self.buffer.shutdown(Some(self.sink.clone())).await
    } else {
      Ok(())
    }
  }

  /// Distinct buckets currently retained by this worker.
  #[inline]
  #[must_use]
  pub fn pending_cnt(&self) -> usize {
    self.buffer.pending_cnt()
  }

  /// Buckets dropped after the worker-local hard cap was reached.
  #[inline]
  #[must_use]
  pub fn dropped_cnt(&self) -> u64 {
    self.buffer.dropped_cnt()
  }

  /// Batches handed off to the collector since construction.
  #[inline]
  #[must_use]
  pub fn flush_cnt(&self) -> u64 {
    self.buffer.flush_cnt()
  }

  /// Handoff attempts deferred because the queue or sink was unavailable.
  #[inline]
  #[must_use]
  pub fn deferred_cnt(&self) -> u64 {
    self.buffer.deferred_cnt()
  }
}

/// Reads the monotonic clock via vDSO (`CLOCK_MONOTONIC`) instead of
/// `CLOCK_THREAD_CPUTIME_ID`, avoiding kernel syscalls on each poll boundary.
/// Under single-core cooperative scheduling, no other task runs within a
/// synchronous `Future::poll()` window, so monotonic deltas capture active
/// execution while excluding `.await` suspension intervals.
#[cfg(unix)]
#[inline]
fn monotonic_ns() -> u64 {
  let ts = clock_gettime(ClockId::Monotonic);
  (ts.tv_sec as u64)
    .saturating_mul(1_000_000_000)
    .saturating_add(ts.tv_nsec as u64)
}

#[cfg(unix)]
#[inline]
fn poll_timer_start() -> u64 {
  monotonic_ns()
}

#[cfg(unix)]
#[inline]
fn poll_timer_elapsed_ns(start: u64) -> u64 {
  monotonic_ns().saturating_sub(start)
}

/// Captures the monotonic clock on non-Unix targets (`QueryPerformanceCounter`
/// on Windows) with zero allocations.
#[cfg(not(unix))]
#[inline]
fn poll_timer_start() -> Instant {
  Instant::now()
}

#[cfg(not(unix))]
#[inline]
fn poll_timer_elapsed_ns(start: Instant) -> u64 {
  u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

/// Accumulates synchronous poll execution time via single-core cooperative
/// monotonic timestamps, excluding socket waits, storage waits, and
/// unrelated futures across `.await` boundaries.
pub(crate) async fn cpu_time<T>(future: impl Future<Output = T>, total: &mut u64) -> T {
  if !METERING_ENABLED {
    return future.await;
  }
  let mut future = pin!(future);
  poll_fn(|cx| {
    let start = poll_timer_start();
    let poll = future.as_mut().poll(cx);
    *total = total.saturating_add(poll_timer_elapsed_ns(start));
    poll
  })
  .await
}
