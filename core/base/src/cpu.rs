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

use hio::sync::{WatchRx, WatchTx, mpsc, watch};
use ihash::HashMap;

use crate::{BoundedLru, Error, OrgId, Result, RoleId, UserId};

/// No wall-clock fallback: failed samples are not a valid billable duration.
pub trait CpuClock {
  fn thread_ns() -> Result<u64>;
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
}

thread_local! {
  // Never retain a borrowed pointer or a CPU sample across a scheduler suspension.
  static CURRENT:Cell<Option<Segment>>=const{Cell::new(None)};
}

fn elapsed(segment: Segment) -> Result<u64> {
  (segment.read)()?
    .checked_sub(segment.start)
    .and_then(|n| n.checked_sub(segment.nested))
    .ok_or(Error::Internal("thread CPU clock moved backwards"))
}

/// Cooperative guard for VM loops, executor batches and pre-commit boundaries.
#[inline]
pub fn checkpoint() -> Result<()> {
  if let Some(segment) = CURRENT.get()
    && segment.remaining != u64::MAX
    && elapsed(segment)? >= segment.remaining
  {
    return Err(Error::CpuLimit);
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
}

impl CpuMeter {
  /// Standalone deployments without a group policy still collect CPU usage.
  pub fn new(group_ms: Option<NonZeroU32>) -> Self {
    Self::with_clock::<ThreadClock>(group_ms)
  }

  pub fn with_clock<C: CpuClock>(group_ms: Option<NonZeroU32>) -> Self {
    Self {
      used: Cell::new(0),
      limit: group_ms.map_or(u64::MAX, |n| u64::from(n.get()) * 1_000_000),
      read: C::thread_ns,
      shared: None,
    }
  }

  pub fn used_ns(&self) -> u64 {
    self.used.get()
  }

  /// Clears accumulated usage and installs a new group limit.
  ///
  /// Callers reuse one parent meter across sequential requests of a long
  /// connection, so a steady request creates no new shared allocation.
  pub fn reset(&mut self, group_ms: Option<NonZeroU32>) {
    self.used.set(0);
    self.limit = group_ms.map_or(u64::MAX, |n| u64::from(n.get()) * 1_000_000);
    if let Some(shared) = &self.shared {
      shared.used.set(0);
      shared.limit.set(self.limit);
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
    }
  }

  /// Adds CPU time consumed by a child meter to this meter's billing count.
  ///
  /// The child already charged the shared budget while it ran, so this only
  /// updates the local counter used by statement billing.
  pub fn absorb(&mut self, used: u64) {
    self.used.set(self.used.get().saturating_add(used));
  }

  pub fn check(&self) -> Result<()> {
    let used = self
      .shared
      .as_ref()
      .map_or_else(|| self.used.get(), |shared| shared.used.get());
    let limit = self
      .shared
      .as_ref()
      .map_or(self.limit, |shared| shared.limit.get());
    if used >= limit {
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
    let used = self
      .shared
      .as_ref()
      .map_or_else(|| self.used.get(), |shared| shared.used.get());
    let limit = self
      .shared
      .as_ref()
      .map_or(self.limit, |shared| shared.limit.get());
    let active = Segment {
      read: self.read,
      start,
      remaining: limit.saturating_sub(used),
      nested: 0,
    };
    let mut restore = Restore(CURRENT.replace(Some(active)));
    let value = f();
    let Some(segment) = CURRENT.get() else {
      return Err(Error::Internal("missing CPU segment"));
    };
    let elapsed = elapsed(segment)?;
    self.used.set(self.used.get().saturating_add(elapsed));
    if let Some(shared) = &self.shared {
      shared.used.set(shared.used.get().saturating_add(elapsed));
    }
    if let Some(outer) = &mut restore.0 {
      outer.nested = outer
        .nested
        .saturating_add(elapsed)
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
    let start = match (me.meter.read)() {
      Ok(start) => start,
      Err(err) => {
        me.publish_used();
        return Poll::Ready(Err(err));
      }
    };
    let used = me
      .meter
      .shared
      .as_ref()
      .map_or_else(|| me.meter.used.get(), |shared| shared.used.get());
    let limit = me
      .meter
      .shared
      .as_ref()
      .map_or(me.meter.limit, |shared| shared.limit.get());
    let active = Segment {
      read: me.meter.read,
      start,
      remaining: limit.saturating_sub(used),
      nested: 0,
    };
    let mut restore = Restore(CURRENT.replace(Some(active)));
    // SAFETY: `me.future` stays pinned for the lifetime of `self`.
    let result = unsafe { Pin::new_unchecked(&mut me.future) }.poll(cx);
    let Some(segment) = CURRENT.get() else {
      me.publish_used();
      return Poll::Ready(Err(Error::Internal("missing CPU segment")));
    };
    let elapsed = match elapsed(segment) {
      Ok(elapsed) => elapsed,
      Err(err) => {
        me.publish_used();
        return Poll::Ready(Err(err));
      }
    };
    me.meter
      .used
      .set(me.meter.used.get().saturating_add(elapsed));
    if let Some(shared) = &me.meter.shared {
      shared.used.set(shared.used.get().saturating_add(elapsed));
    }
    if let Some(outer) = &mut restore.0 {
      // Inline polling of an independent request must not charge its parent too.
      outer.nested = outer
        .nested
        .saturating_add(elapsed)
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

type BindingMap = HashMap<(OrgId, RoleId), Rc<Cell<NonZeroU32>>>;

/// Worker-local policy, keyed only by trusted login identities. Role IDs are engine-local.
#[derive(Default)]
pub struct GroupPolicy {
  fallback: Cell<Option<NonZeroU32>>,
  granted: RefCell<BindingMap>,
  source: RefCell<Option<Rc<GroupCache>>>,
}

impl GroupPolicy {
  /// Activate group limits. A refresh must not affect a running statement.
  pub fn set_default(&self, ms: NonZeroU32) {
    self.fallback.set(Some(ms))
  }

  /// The control plane resolves membership and grants before binding the winning group.
  /// A shared handle allows a group-wide update without rewriting user entries.
  pub fn bind(&self, org: OrgId, login: RoleId, group: Option<Rc<Cell<NonZeroU32>>>) {
    let mut granted = self.granted.borrow_mut();
    if let Some(group) = group {
      granted.insert((org, login), group);
    } else {
      granted.remove(&(org, login));
    }
  }

  pub fn limit(&self, org: OrgId, login: RoleId) -> Option<NonZeroU32> {
    self
      .granted
      .borrow()
      .get(&(org, login))
      .map(|group| group.get())
      .or(self.fallback.get())
  }

  /// Attach the shared worker cache. Only the control plane owns the receiver.
  pub fn attach(&self, cache: Rc<GroupCache>) {
    self.enable();
    self.source.replace(Some(cache));
  }

  /// Returns the attached cache counters, or `None` without a metadata source.
  #[inline]
  pub fn cache_stat(&self) -> Option<GroupCacheStat> {
    self.source.borrow().as_ref().map(|cache| cache.stat())
  }

  /// A configured source is authoritative, including for unbound legacy logins.
  pub async fn resolve(
    &self,
    org: OrgId,
    login: RoleId,
    user: Option<UserId>,
  ) -> Result<Option<NonZeroU32>> {
    let cache = self.source.borrow().clone();
    if let Some(cache) = cache {
      return cache.resolve(user.map(|id| (org, id))).await.map(Some);
    }
    Ok(self.limit(org, login))
  }

  /// Enable the default group at service startup without overriding a configured policy.
  pub fn enable(&self) {
    if self.fallback.get().is_none() {
      self.fallback.set(NonZeroU32::new(1_000));
    }
  }
}

type Owner = Option<(OrgId, UserId)>;
type CachedLimit = (Instant, NonZeroU32);

#[derive(Clone, Copy)]
enum Response {
  Loading(Option<CachedLimit>),
  Ready(CachedLimit),
  Failed(Instant),
}
const CACHE_CAP: usize = 4096;
const MAX_PENDING: usize = 256;

/// One cold lookup. None identifies the shared default, never a role-derived user ID.
pub struct GroupLookup {
  pub owner: Owner,
  pub started: Instant,
  reply: WatchTx<Response>,
}

impl GroupLookup {
  /// A failed lookup must never grant a default or reuse a revoked group.
  pub fn complete(self, limit: Option<NonZeroU32>) {
    let response = match limit {
      Some(ms) => Response::Ready((self.started, ms)),
      None => Response::Failed(Instant::now()),
    };
    let _ = self.reply.send(response);
  }
}

/// Bounded per-worker cache. One in-flight read serves all callers for an owner.
pub struct GroupCache {
  entry: BoundedLru<Owner, WatchRx<Response>>,
  tx: mpsc::Sender<GroupLookup>,
  ttl: Duration,
  stat: Cell<GroupCacheStat>,
}

/// Monotonic counters of one worker's group policy cache.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GroupCacheStat {
  /// Settled entries served without waiting.
  pub hit: u64,
  /// Callers coalesced onto an in-flight lookup or refresh.
  pub merge: u64,
  /// Background refreshes scheduled for active entries.
  pub refresh: u64,
  /// Requests rejected because no valid policy could be obtained.
  pub reject: u64,
}

impl GroupCache {
  pub fn channel(ttl: Duration) -> (Rc<Self>, mpsc::Receiver<GroupLookup>) {
    let (tx, rx) = mpsc::channel(MAX_PENDING);
    (
      Rc::new(Self {
        entry: BoundedLru::with_const_cap::<CACHE_CAP>(),
        tx,
        ttl,
        stat: Cell::new(GroupCacheStat::default()),
      }),
      rx,
    )
  }

  /// Returns the counters accumulated on this worker without touching storage.
  #[inline]
  pub fn stat(&self) -> GroupCacheStat {
    self.stat.get()
  }

  #[inline]
  fn record_hit(&self) {
    let mut stat = self.stat.get();
    stat.hit = stat.hit.saturating_add(1);
    self.stat.set(stat);
  }

  #[inline]
  fn record_merge(&self) {
    let mut stat = self.stat.get();
    stat.merge = stat.merge.saturating_add(1);
    self.stat.set(stat);
  }

  #[inline]
  fn record_refresh(&self) {
    let mut stat = self.stat.get();
    stat.refresh = stat.refresh.saturating_add(1);
    self.stat.set(stat);
  }

  #[inline]
  fn record_reject(&self) {
    let mut stat = self.stat.get();
    stat.reject = stat.reject.saturating_add(1);
    self.stat.set(stat);
  }

  async fn resolve(&self, owner: Owner) -> Result<NonZeroU32> {
    let mut rx = match self.entry.get(&owner) {
      Some(rx) => {
        let snapshot = *rx.borrow();
        match snapshot {
          Response::Ready((at, ms)) if at.elapsed() < self.ttl => {
            self.record_hit();
            // Active users refresh in the background. An idle user has no timer.
            if at.elapsed() >= self.ttl / 2 && self.request(owner, Some((at, ms))).is_ok() {
              self.record_refresh();
            }
            return Ok(ms);
          }
          Response::Loading(Some((at, ms))) if at.elapsed() < self.ttl => {
            self.record_merge();
            return Ok(ms);
          }
          Response::Loading(_) if rx.has_changed().is_ok() => {
            self.record_merge();
            rx
          }
          Response::Failed(at) if at.elapsed() < self.ttl.min(Duration::from_millis(250)) => {
            self.record_reject();
            return Err(Error::Internal("CPU group policy unavailable"));
          }
          _ => self.request_cold(owner)?,
        }
      }
      None => self.request_cold(owner)?,
    };
    let _ = rx.changed().await;
    let result = *rx.borrow();
    match result {
      Response::Ready((at, ms)) if at.elapsed() < self.ttl => Ok(ms),
      _ => {
        self.record_reject();
        Err(Error::Internal("CPU group policy unavailable"))
      }
    }
  }

  fn request_cold(&self, owner: Owner) -> Result<WatchRx<Response>> {
    self
      .request(owner, None)
      .inspect_err(|_| self.record_reject())
  }

  fn request(&self, owner: Owner, previous: Option<CachedLimit>) -> Result<WatchRx<Response>> {
    let (reply, rx) = watch::channel(Response::Loading(previous));
    self
      .tx
      .try_send(GroupLookup {
        owner,
        started: Instant::now(),
        reply,
      })
      .map_err(|_| Error::Internal("CPU group policy unavailable"))?;
    self.entry.insert(owner, rx.clone());
    Ok(rx)
  }
}
