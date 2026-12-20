//! Thread CPU accounting for cooperative, asynchronous database requests.
//! Only the outer request owns a meter. Nested operators and scripts call checkpoint().
use core::{
  cell::{Cell, RefCell},
  future::Future,
  mem::MaybeUninit,
  num::NonZeroU32,
  pin::Pin,
  task::{Context, Poll},
};
use std::{
  io,
  rc::Rc,
  time::{Duration, Instant},
};

use hio::{
  sync::{WatchRx, WatchTx, mpsc, watch},
  time::{Sleep, sleep},
};
use ihash::HashMap;

use crate::{BoundedLru, Error, OrgId, Result, RoleId, UserId};

mod clock;
mod group;
mod org;
pub use clock::{FastClockKind, fast_clock_kind, fast_ns, is_thread_pinned, refresh_fast_clock};
use clock::VERIFY_SLICE_NS;
pub use group::{GroupCache, GroupCacheStat, GroupLookup, GroupPolicy};
use org::{CurrentOrgScope, take_resolved_org};
pub use org::{
  ORG_WEIGHT_DEFAULT, OrgScheduler, current_org, org_charge, org_pause, org_sched_group,
  org_set_weight, org_weight, register_resolved_org,
};

/// No wall-clock fallback: failed samples are not a valid billable duration.
pub trait CpuClock {
  fn thread_ns() -> Result<u64>;
}

/// Calibrated user-space monotonic clock (`rdtsc` / `cntvct_el0` / `CLOCK_MONOTONIC` vDSO).
#[derive(Debug)]
pub struct MonotonicClock;

impl CpuClock for MonotonicClock {
  #[inline]
  fn thread_ns() -> Result<u64> {
    fast_ns()
  }
}

#[derive(Debug)]
pub struct ThreadClock;

impl CpuClock for ThreadClock {
  #[inline]
  fn thread_ns() -> Result<u64> {
    let mut time = MaybeUninit::<libc::timespec>::uninit();
    // SAFETY: clock_gettime writes one timespec to a valid, aligned output pointer.
    if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, time.as_mut_ptr()) } != 0 {
      return Err(io::Error::last_os_error().into());
    }
    // SAFETY: the successful call initialized both timespec fields.
    let time = unsafe { time.assume_init() };
    Ok(
      (time.tv_sec as u64)
        .saturating_mul(1_000_000_000)
        .saturating_add(time.tv_nsec as u64),
    )
  }
}

#[derive(Clone, Copy)]
struct Segment {
  read: fn() -> Result<u64>,
  start: u64,
  remaining: u64,
  nested: u64,
  /// Baseline `CLOCK_THREAD_CPUTIME_ID` sample for exact verification on long
  /// slices or limit crossings; `u64::MAX` when verification is disabled.
  verify_anchor: u64,
}

thread_local! {
  // Never retain a borrowed pointer or a CPU sample across a scheduler suspension.
  static CURRENT:Cell<Option<Segment>>=const{Cell::new(None)};
}

#[inline]
fn raw_elapsed(segment: Segment) -> Result<u64> {
  (segment.read)()?
    .checked_sub(segment.start)
    .and_then(|n| n.checked_sub(segment.nested))
    .ok_or(Error::Internal("thread CPU clock moved backwards"))
}

struct SliceElapsed {
  bill_ns: u64,
  raw_ns: u64,
  verified_anchor: Option<u64>,
}

#[inline]
fn finish_elapsed(segment: Segment) -> Result<SliceElapsed> {
  let fast = raw_elapsed(segment)?;
  if segment.verify_anchor == u64::MAX || (fast < VERIFY_SLICE_NS && fast < segment.remaining) {
    return Ok(SliceElapsed {
      bill_ns: fast,
      raw_ns: fast,
      verified_anchor: None,
    });
  }
  // Rare long-slice or limit-crossing path: verify against thread CPU time so
  // OS preemption or blocking syscalls never trigger false CPU limits.
  let thread_now = ThreadClock::thread_ns()?;
  let thread_delta = thread_now.saturating_sub(segment.verify_anchor);
  Ok(SliceElapsed {
    bill_ns: fast.min(thread_delta),
    raw_ns: fast,
    verified_anchor: Some(thread_now),
  })
}

/// Cooperative guard for VM loops, executor batches and pre-commit boundaries.
#[inline]
pub fn checkpoint() -> Result<()> {
  if let Some(segment) = CURRENT.get()
    && segment.remaining != u64::MAX
  {
    let fast = raw_elapsed(segment)?;
    if fast >= segment.remaining {
      if segment.verify_anchor == u64::MAX {
        return Err(Error::CpuLimit);
      }
      let thread_delta = ThreadClock::thread_ns()?.saturating_sub(segment.verify_anchor);
      if fast.min(thread_delta) >= segment.remaining {
        return Err(Error::CpuLimit);
      }
    }
  }
  Ok(())
}

struct Restore(Option<Segment>);
impl Drop for Restore {
  fn drop(&mut self) {
    CURRENT.set(self.0);
  }
}

/// Budget shared by a parent statement meter and its worker children.
///
/// Every poll charges both its own local counter (for billing) and this
/// shared total, so a worker and the session that spawned it can never
/// together exceed the statement group limit.
#[derive(Debug)]
struct SharedBudget {
  used: Cell<u64>,
  limit: Cell<u64>,
}

/// One statement, including all retries and incremental fetches.
#[derive(Debug)]
pub struct CpuMeter {
  used: Cell<u64>,
  limit: u64,
  read: fn() -> Result<u64>,
  shared: Option<Rc<SharedBudget>>,
  org: Option<OrgId>,
  anchor: Cell<u64>,
}

impl CpuMeter {
  /// Standalone deployments without a group policy still collect CPU usage.
  ///
  /// Hot-path polling uses the calibrated user-space monotonic clock and
  /// reserves `CLOCK_THREAD_CPUTIME_ID` for rare long-slice or limit-crossing
  /// verification.
  pub fn new(group_ms: Option<NonZeroU32>) -> Self {
    let anchor = if group_ms.is_some() {
      ThreadClock::thread_ns().unwrap_or(u64::MAX)
    } else {
      u64::MAX
    };
    Self::with_clock_org::<MonotonicClock>(group_ms, take_resolved_org(), anchor)
  }

  /// Creates an inline scalar meter with an explicit nanosecond budget.
  ///
  /// Avoids both `Rc<SharedBudget>` heap allocation and per-request
  /// `CLOCK_THREAD_CPUTIME_ID` syscalls.
  #[must_use]
  pub fn from_scalar(used_ns: u64, limit_ns: u64) -> Self {
    Self {
      used: Cell::new(used_ns),
      limit: limit_ns,
      read: fast_ns,
      shared: None,
      org: take_resolved_org(),
      anchor: Cell::new(u64::MAX),
    }
  }

  pub fn with_clock<C: CpuClock>(group_ms: Option<NonZeroU32>) -> Self {
    Self::with_clock_org::<C>(group_ms, None, u64::MAX)
  }

  /// Binds this meter to an authenticated organization for fair scheduling.
  #[must_use]
  pub const fn with_org(mut self, org: OrgId) -> Self {
    self.org = Some(org);
    self
  }

  fn with_clock_org<C: CpuClock>(
    group_ms: Option<NonZeroU32>,
    org: Option<OrgId>,
    anchor: u64,
  ) -> Self {
    Self {
      used: Cell::new(0),
      limit: group_ms.map_or(u64::MAX, |n| u64::from(n.get()) * 1_000_000),
      read: C::thread_ns,
      shared: None,
      org,
      anchor: Cell::new(anchor),
    }
  }

  pub fn used_ns(&self) -> u64 {
    self.used.get()
  }

  /// Effective shared usage when children exist, otherwise this meter's local count.
  #[inline]
  pub fn budget_used_ns(&self) -> u64 {
    self
      .shared
      .as_ref()
      .map_or_else(|| self.used.get(), |shared| shared.used.get())
  }

  /// Effective group limit in nanoseconds (`u64::MAX` when unlimited).
  #[inline]
  pub fn limit_ns(&self) -> u64 {
    self
      .shared
      .as_ref()
      .map_or(self.limit, |shared| shared.limit.get())
  }

  /// Whether this meter currently holds a heap-allocated shared budget handle.
  #[inline]
  pub fn has_shared(&self) -> bool {
    self.shared.is_some()
  }

  /// Releases the shared budget allocation when no child meter still holds it.
  pub fn release_shared_if_idle(&mut self) -> bool {
    if let Some(shared) = &self.shared
      && Rc::strong_count(shared) == 1
    {
      self.shared = None;
      return true;
    }
    self.shared.is_none()
  }

  /// Clears accumulated usage and installs a new group limit.
  ///
  /// Releases any idle shared budget handle back to inline scalar state.
  pub fn reset(&mut self, group_ms: Option<NonZeroU32>) {
    // A caller reusing a meter resolved the policy without constructing a new
    // meter, so discard any pending organization handoff.
    let _ = take_resolved_org();
    self.used.set(0);
    self.limit = group_ms.map_or(u64::MAX, |n| u64::from(n.get()) * 1_000_000);
    self.anchor.set(u64::MAX);
    if let Some(shared) = &self.shared {
      if Rc::strong_count(shared) == 1 {
        self.shared = None;
      } else {
        shared.used.set(0);
        shared.limit.set(self.limit);
      }
    }
  }

  /// Creates a child meter that shares this meter's remaining group budget.
  ///
  /// The child keeps its own local counter for billing while every poll also
  /// charges the shared total. Reusing the same parent across frames keeps
  /// all children on one shared total instead of stale per-frame snapshots.
  pub fn child(&mut self) -> Self {
    let shared = match &self.shared {
      Some(shared) => Rc::clone(shared),
      None => {
        let shared = Rc::new(SharedBudget {
          used: Cell::new(self.used.get()),
          limit: Cell::new(self.limit),
        });
        self.shared = Some(Rc::clone(&shared));
        shared
      }
    };
    Self {
      used: Cell::new(0),
      limit: self.limit,
      read: self.read,
      shared: Some(shared),
      org: self.org,
      anchor: Cell::new(self.anchor.get()),
    }
  }

  /// Adds CPU time consumed by a child meter to this meter's billing count.
  ///
  /// The child already charged the shared budget while it ran, so this only
  /// updates the local counter used by statement billing.
  pub fn absorb(&mut self, used: u64) {
    self.used.set(self.used.get().saturating_add(used));
  }

  /// Charges CPU measured outside this meter handle to both local and shared totals.
  pub fn charge_external(&mut self, used: u64) {
    self.used.set(self.used.get().saturating_add(used));
    if let Some(shared) = &self.shared {
      shared.used.set(shared.used.get().saturating_add(used));
    }
  }

  pub fn check(&self) -> Result<()> {
    if self.budget_used_ns() >= self.limit_ns() {
      return Err(Error::CpuLimit);
    }
    Ok(())
  }

  /// Charges one synchronous section and returns its value.
  ///
  /// The section still runs when the meter is already exhausted, so callers
  /// can keep an already committed result and encode the limit reply
  /// themselves. Call [`Self::check`] before starting new work.
  pub fn bill<T>(&mut self, f: impl FnOnce() -> T) -> Result<T> {
    let start = (self.read)()?;
    let used = self.budget_used_ns();
    let limit = self.limit_ns();
    let active = Segment {
      read: self.read,
      start,
      remaining: limit.saturating_sub(used),
      nested: 0,
      verify_anchor: self.anchor.get(),
    };
    let mut restore = Restore(CURRENT.replace(Some(active)));
    let _org_scope = CurrentOrgScope::enter(self.org);
    let value = f();
    let Some(segment) = CURRENT.get() else {
      return Err(Error::Internal("missing CPU segment"));
    };
    let measured = finish_elapsed(segment)?;
    if let Some(new_anchor) = measured.verified_anchor {
      self.anchor.set(new_anchor);
    }
    if let Some(org) = self.org {
      org_charge(org, measured.bill_ns);
    }
    self
      .used
      .set(self.used.get().saturating_add(measured.bill_ns));
    if let Some(shared) = &self.shared {
      shared
        .used
        .set(shared.used.get().saturating_add(measured.bill_ns));
    }
    if let Some(outer) = &mut restore.0 {
      outer.nested = outer
        .nested
        .saturating_add(measured.raw_ns)
        .saturating_add(segment.nested);
    }
    Ok(value)
  }

  /// Interrupt a cancellation-safe future even when the last poll consumed its budget.
  pub fn run<F: Future>(&mut self, future: F) -> impl Future<Output = Result<F::Output>> {
    self.measure::<true, _>(future)
  }

  /// Measure a future whose effects require explicit checkpoints at safe boundaries.
  /// The caller owns commit semantics: never replace an already committed result with a timeout.
  pub fn track<F: Future>(&mut self, future: F) -> impl Future<Output = Result<F::Output>> {
    self.measure::<false, _>(future)
  }

  /// Measures a worker future and publishes its local CPU count even when the
  /// caller drops or cancels the request before completion.
  pub fn track_observed<F: Future>(
    &mut self,
    published: Rc<Cell<u64>>,
    future: F,
  ) -> impl Future<Output = Result<F::Output>> {
    MeasureFut::<false, F> {
      meter: self,
      future,
      publish: Some(published),
      checked: false,
      throttle: None,
    }
  }

  fn measure<const INTERRUPT: bool, F: Future>(
    &mut self,
    future: F,
  ) -> impl Future<Output = Result<F::Output>> {
    MeasureFut::<INTERRUPT, F> {
      meter: self,
      future,
      publish: None,
      checked: false,
      throttle: None,
    }
  }
}

/// Single-copy future backing [`CpuMeter::run`], [`CpuMeter::track`], and
/// [`CpuMeter::track_observed`].
struct MeasureFut<'a, const INTERRUPT: bool, F> {
  meter: &'a mut CpuMeter,
  future: F,
  publish: Option<Rc<Cell<u64>>>,
  checked: bool,
  throttle: Option<Pin<Box<Sleep>>>,
}

impl<const INTERRUPT: bool, F> MeasureFut<'_, INTERRUPT, F> {
  fn publish_used(&self) {
    if let Some(published) = &self.publish {
      let used = self.meter.used.get();
      if used > published.get() {
        published.set(used);
      }
    }
  }
}

impl<const INTERRUPT: bool, F> Drop for MeasureFut<'_, INTERRUPT, F> {
  fn drop(&mut self) {
    self.publish_used();
  }
}

impl<const INTERRUPT: bool, F: Future> Future for MeasureFut<'_, INTERRUPT, F> {
  type Output = Result<F::Output>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: Structural pin projection; `future` is never moved out while pinned.
    let me = unsafe { self.get_unchecked_mut() };
    if !me.checked {
      me.checked = true;
      if let Err(err) = me.meter.check() {
        me.publish_used();
        return Poll::Ready(Err(err));
      }
    }
    if me.throttle.is_none()
      && let Some(org) = me.meter.org
    {
      let pause = org_pause(org);
      if pause != 0 {
        me.throttle = Some(Box::pin(sleep(Duration::from_nanos(pause))));
      }
    }
    if let Some(throttle) = me.throttle.as_mut()
      && throttle.as_mut().poll(cx).is_pending()
    {
      return Poll::Pending;
    }
    me.throttle = None;
    let start = match (me.meter.read)() {
      Ok(start) => start,
      Err(err) => {
        me.publish_used();
        return Poll::Ready(Err(err));
      }
    };
    let used = me.meter.budget_used_ns();
    let limit = me.meter.limit_ns();
    let active = Segment {
      read: me.meter.read,
      start,
      remaining: limit.saturating_sub(used),
      nested: 0,
      verify_anchor: me.meter.anchor.get(),
    };
    let mut restore = Restore(CURRENT.replace(Some(active)));
    let _org_scope = CurrentOrgScope::enter(me.meter.org);
    // SAFETY: `me.future` stays pinned for the lifetime of `self`.
    let result = unsafe { Pin::new_unchecked(&mut me.future) }.poll(cx);
    let Some(segment) = CURRENT.get() else {
      me.publish_used();
      return Poll::Ready(Err(Error::Internal("missing CPU segment")));
    };
    let measured = match finish_elapsed(segment) {
      Ok(measured) => measured,
      Err(err) => {
        me.publish_used();
        return Poll::Ready(Err(err));
      }
    };
    if let Some(new_anchor) = measured.verified_anchor {
      me.meter.anchor.set(new_anchor);
    }
    if let Some(org) = me.meter.org {
      org_charge(org, measured.bill_ns);
    }
    me.meter
      .used
      .set(me.meter.used.get().saturating_add(measured.bill_ns));
    if let Some(shared) = &me.meter.shared {
      shared
        .used
        .set(shared.used.get().saturating_add(measured.bill_ns));
    }
    if let Some(outer) = &mut restore.0 {
      // Inline polling of an independent request must not charge its parent too.
      outer.nested = outer
        .nested
        .saturating_add(measured.raw_ns)
        .saturating_add(segment.nested);
    }
    // Publish on every poll so a parent cancellation observes the latest child CPU.
    me.publish_used();
    if INTERRUPT && let Err(err) = me.meter.check() {
      return Poll::Ready(Err(err));
    }
    match result {
      Poll::Ready(value) => Poll::Ready(Ok(value)),
      Poll::Pending => Poll::Pending,
    }
  }
}

