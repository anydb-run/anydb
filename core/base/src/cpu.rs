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
  rt::tuning::{SchedGroup, try_set_group_share},
  sync::{WatchRx, WatchTx, mpsc, watch},
  time::{Sleep, sleep, try_now_ns},
};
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

/// Default relative scheduling weight of one organization on a contended core.
pub const ORG_WEIGHT_DEFAULT: NonZeroU32 = match NonZeroU32::new(1_000) {
  Some(weight) => weight,
  None => NonZeroU32::MIN,
};

/// Window keeping an organization in the contention set after its last poll.
const ORG_ACTIVE_WINDOW_NS: u64 = 20_000_000;
/// Virtual-time slack before an organization yields to a competing organization.
const ORG_QUANTUM_NS: u64 = 250_000;
/// Longest cooperative pause inserted for one over-share organization.
const ORG_MAX_PAUSE_NS: u64 = 2_000_000;
/// Virtual-time threshold triggering a common-offset rebase.
const ORG_REBASE_NS: u64 = 1_u64 << 50;
/// First hio scheduling group reserved for per-organization foreground work.
const ORG_GROUP_BASE: u8 = 3;
/// Number of hio groups available for per-organization foreground work.
const ORG_GROUP_CNT: usize = 5;

#[derive(Debug, Clone, Copy)]
struct OrgEntry {
  weight: u32,
  vruntime: u64,
  last_active_ns: u64,
}

/// Per-core virtual-time scheduler among authenticated organizations.
///
/// CPU time is charged per organization instead of per connection or statement,
/// so adding users, databases or connections inside one organization cannot
/// raise its share against another organization. A lone active organization is
/// never throttled; only competing organizations pay relative weight.
#[derive(Debug, Default)]
pub struct OrgScheduler {
  entry: HashMap<OrgId, OrgEntry>,
}

impl OrgScheduler {
  /// Creates an empty scheduler with default equal weights.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Current relative weight of `org`, defaulting to equal weight.
  #[must_use]
  pub fn weight(&self, org: OrgId) -> NonZeroU32 {
    self
      .entry
      .get(&org)
      .and_then(|entry| NonZeroU32::new(entry.weight))
      .unwrap_or(ORG_WEIGHT_DEFAULT)
  }

  /// Updates the relative weight of `org` without touching accumulated usage.
  pub fn set_weight(&mut self, org: OrgId, weight: NonZeroU32) {
    let entry = self.entry.entry(org).or_insert(OrgEntry {
      weight: weight.get(),
      vruntime: 0,
      last_active_ns: 0,
    });
    entry.weight = weight.get();
  }

  #[inline]
  fn active_at(entry: &OrgEntry, now_ns: u64) -> bool {
    now_ns.saturating_sub(entry.last_active_ns) <= ORG_ACTIVE_WINDOW_NS
  }

  /// Whether `org` consumed CPU within the contention window.
  #[must_use]
  pub fn is_active(&self, org: OrgId, now_ns: u64) -> bool {
    self
      .entry
      .get(&org)
      .is_some_and(|entry| Self::active_at(entry, now_ns))
  }

  fn min_active(&self, now_ns: u64, skip: Option<OrgId>) -> Option<u64> {
    self
      .entry
      .iter()
      .filter(|(org, entry)| Some(**org) != skip && Self::active_at(entry, now_ns))
      .map(|(_, entry)| entry.vruntime)
      .min()
  }

  /// Marks `org` runnable and normalizes a returning organization.
  pub fn begin(&mut self, org: OrgId, now_ns: u64) {
    let was_active = self.is_active(org, now_ns);
    if was_active {
      if let Some(entry) = self.entry.get_mut(&org) {
        entry.last_active_ns = now_ns;
      }
      return;
    }
    let floor = self.min_active(now_ns, Some(org)).unwrap_or(0);
    let entry = self.entry.entry(org).or_insert(OrgEntry {
      weight: ORG_WEIGHT_DEFAULT.get(),
      vruntime: floor,
      last_active_ns: now_ns,
    });
    entry.vruntime = floor;
    entry.last_active_ns = now_ns;
  }

  /// Charges actual CPU nanoseconds consumed by `org`.
  pub fn charge(&mut self, org: OrgId, used_ns: u64, now_ns: u64) {
    self.begin(org, now_ns);
    let contended = self.min_active(now_ns, Some(org)).is_some();
    let Some(entry) = self.entry.get_mut(&org) else {
      return;
    };
    if !contended {
      // Without contention a lone organization may use all idle CPU.
      entry.vruntime = 0;
      return;
    }
    let scaled = u128::from(used_ns).saturating_mul(u128::from(ORG_WEIGHT_DEFAULT.get()))
      / u128::from(entry.weight);
    entry.vruntime = entry
      .vruntime
      .saturating_add(u64::try_from(scaled).unwrap_or(u64::MAX));
    let Some(min) = self.min_active(now_ns, None) else {
      return;
    };
    if min <= ORG_REBASE_NS {
      return;
    }
    for entry in self.entry.values_mut() {
      if Self::active_at(entry, now_ns) {
        entry.vruntime = entry.vruntime.saturating_sub(min);
      }
    }
  }

  /// Returns how long `org` should pause so competing organizations can catch up.
  ///
  /// Zero means the organization may run immediately, including when it is the
  /// only active organization on the core.
  #[must_use]
  pub fn pause_ns(&self, org: OrgId, now_ns: u64) -> u64 {
    let Some(entry) = self
      .entry
      .get(&org)
      .filter(|entry| Self::active_at(entry, now_ns))
    else {
      return 0;
    };
    let Some(min) = self.min_active(now_ns, Some(org)) else {
      return 0;
    };
    if entry.vruntime <= min.saturating_add(ORG_QUANTUM_NS) {
      return 0;
    }
    let excess = entry.vruntime - min;
    let delay = u128::from(excess).saturating_mul(u128::from(entry.weight))
      / u128::from(ORG_WEIGHT_DEFAULT.get());
    let delay = u64::try_from(delay).unwrap_or(u64::MAX);
    delay.clamp(1, ORG_MAX_PAUSE_NS)
  }
}

#[derive(Default)]
struct OrgGroupMap {
  slot_li: [Option<OrgId>; ORG_GROUP_CNT],
}

impl OrgGroupMap {
  fn group_of(&self, org: OrgId) -> Option<SchedGroup> {
    let slot = self.slot_li.iter().position(|owner| *owner == Some(org))?;
    SchedGroup::from_raw(ORG_GROUP_BASE + u8::try_from(slot).ok()?)
  }
}

thread_local! {
  static ORG_SCHED: RefCell<OrgScheduler> = RefCell::new(OrgScheduler::new());
  static ORG_GROUP: RefCell<OrgGroupMap> = RefCell::new(OrgGroupMap::default());
  static RESOLVED_ORG: Cell<Option<OrgId>> = const { Cell::new(None) };
  static CURRENT_ORG: Cell<Option<OrgId>> = const { Cell::new(None) };
}

fn org_now_ns() -> Option<u64> {
  try_now_ns().ok()
}

/// Updates the relative scheduling weight of one authenticated organization.
pub fn org_set_weight(org: OrgId, weight: NonZeroU32) {
  ORG_SCHED.with(|sched| sched.borrow_mut().set_weight(org, weight));
  let group = ORG_GROUP.with(|groups| groups.borrow().group_of(org));
  if let Some(group) = group {
    let _ = try_set_group_share(group, weight);
  }
}

/// Current relative scheduling weight of `org` on this core.
#[must_use]
pub fn org_weight(org: OrgId) -> NonZeroU32 {
  ORG_SCHED.with(|sched| sched.borrow().weight(org))
}

/// Publishes the authenticated organization resolved by [`GroupPolicy::resolve`]
/// so the next meter on this task captures it without changing engine call sites.
pub fn register_resolved_org(org: OrgId) {
  RESOLVED_ORG.set(Some(org));
}

fn take_resolved_org() -> Option<OrgId> {
  RESOLVED_ORG.take()
}

/// Organization executing the current metered poll, if any.
#[must_use]
pub fn current_org() -> Option<OrgId> {
  CURRENT_ORG.get()
}

/// hio scheduling group assigned to `org` for foreground work.
///
/// Up to [`ORG_GROUP_CNT`] active organizations get distinct WFQ groups so
/// many connections from one organization cannot crowd another's RPC tasks.
/// Excess organizations fall back to the shared foreground group while the
/// cooperative virtual-time scheduler still bounds their overall CPU share.
#[must_use]
pub fn org_sched_group(org: OrgId) -> Option<SchedGroup> {
  if org.get() == 0 {
    return None;
  }
  let now_ns = org_now_ns()?;
  let weight = org_weight(org);
  let (group, assigned) = ORG_GROUP.with(|groups| {
    let mut groups = groups.borrow_mut();
    if let Some(group) = groups.group_of(org) {
      return Some((group, false));
    }
    let slot = groups
      .slot_li
      .iter()
      .position(Option::is_none)
      .or_else(|| {
        groups.slot_li.iter().position(|owner| {
          owner
            .is_some_and(|owner| !ORG_SCHED.with(|sched| sched.borrow().is_active(owner, now_ns)))
        })
      })?;
    groups.slot_li[slot] = Some(org);
    let group = SchedGroup::from_raw(ORG_GROUP_BASE + u8::try_from(slot).ok()?)?;
    Some((group, true))
  })?;
  if assigned {
    let _ = try_set_group_share(group, weight);
  }
  Some(group)
}

/// Marks `org` active and returns the cooperative pause needed before polling.
pub fn org_pause(org: OrgId) -> u64 {
  let Some(now_ns) = org_now_ns() else {
    return 0;
  };
  ORG_SCHED.with(|sched| {
    let mut sched = sched.borrow_mut();
    sched.begin(org, now_ns);
    sched.pause_ns(org, now_ns)
  })
}

/// Charges actual thread CPU nanoseconds consumed by `org`.
pub fn org_charge(org: OrgId, used_ns: u64) {
  if let Some(now_ns) = org_now_ns() {
    ORG_SCHED.with(|sched| sched.borrow_mut().charge(org, used_ns, now_ns));
  }
}

struct CurrentOrgScope(Option<OrgId>);

impl CurrentOrgScope {
  #[inline]
  fn enter(org: Option<OrgId>) -> Self {
    Self(CURRENT_ORG.replace(org))
  }
}

impl Drop for CurrentOrgScope {
  #[inline]
  fn drop(&mut self) {
    CURRENT_ORG.set(self.0);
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
}

impl CpuMeter {
  /// Standalone deployments without a group policy still collect CPU usage.
  pub fn new(group_ms: Option<NonZeroU32>) -> Self {
    Self::with_clock_org::<ThreadClock>(group_ms, take_resolved_org())
  }

  pub fn with_clock<C: CpuClock>(group_ms: Option<NonZeroU32>) -> Self {
    Self::with_clock_org::<C>(group_ms, None)
  }

  /// Binds this meter to an authenticated organization for fair scheduling.
  #[must_use]
  pub const fn with_org(mut self, org: OrgId) -> Self {
    self.org = Some(org);
    self
  }

  fn with_clock_org<C: CpuClock>(group_ms: Option<NonZeroU32>, org: Option<OrgId>) -> Self {
    Self {
      used: Cell::new(0),
      limit: group_ms.map_or(u64::MAX, |n| u64::from(n.get()) * 1_000_000),
      read: C::thread_ns,
      shared: None,
      org,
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
    // A caller reusing a meter resolved the policy without constructing a new
    // meter, so discard any pending organization handoff.
    let _ = take_resolved_org();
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
      org: self.org,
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
    let _org_scope = CurrentOrgScope::enter(self.org);
    let value = f();
    let Some(segment) = CURRENT.get() else {
      return Err(Error::Internal("missing CPU segment"));
    };
    let elapsed = elapsed(segment)?;
    if let Some(org) = self.org {
      org_charge(org, elapsed);
    }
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
    let _org_scope = CurrentOrgScope::enter(me.meter.org);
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
    if let Some(org) = me.meter.org {
      org_charge(org, elapsed);
    }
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
      let (limit, weight) = cache.resolve(org, user).await?;
      if org_weight(org) != weight {
        org_set_weight(org, weight);
      }
      register_resolved_org(org);
      return Ok(Some(limit));
    }
    let limit = self.limit(org, login);
    register_resolved_org(org);
    Ok(limit)
  }

  /// Enable the default group at service startup without overriding a configured policy.
  pub fn enable(&self) {
    if self.fallback.get().is_none() {
      self.fallback.set(NonZeroU32::new(1_000));
    }
  }
}

type Owner = Option<(OrgId, UserId)>;
type CacheKey = (OrgId, Option<UserId>);

#[derive(Clone, Copy)]
struct CachedPolicy {
  at: Instant,
  limit: NonZeroU32,
  weight: NonZeroU32,
}

#[derive(Clone, Copy)]
enum Response {
  Loading(Option<CachedPolicy>),
  Ready(CachedPolicy),
  Failed(Instant),
}
const CACHE_CAP: usize = 4096;
const MAX_PENDING: usize = 256;

/// One cold lookup resolved by an organization and an optional user.
pub struct GroupLookup {
  /// Authorized organization whose scheduling weight is requested.
  pub org: OrgId,
  pub owner: Owner,
  pub started: Instant,
  reply: WatchTx<Response>,
}

impl GroupLookup {
  /// A failed lookup must never grant a default or reuse a revoked group.
  pub fn complete(self, limit: Option<NonZeroU32>) {
    self.complete_with_weight(limit, ORG_WEIGHT_DEFAULT);
  }

  /// Completes the lookup with both the group CPU limit and the org weight.
  pub fn complete_with_weight(self, limit: Option<NonZeroU32>, weight: NonZeroU32) {
    let response = match limit {
      Some(limit) => Response::Ready(CachedPolicy {
        at: self.started,
        limit,
        weight,
      }),
      None => Response::Failed(Instant::now()),
    };
    let _ = self.reply.send(response);
  }
}

/// Bounded per-worker cache. One in-flight read serves all callers for an owner.
pub struct GroupCache {
  entry: BoundedLru<CacheKey, WatchRx<Response>>,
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

  async fn resolve(&self, org: OrgId, user: Option<UserId>) -> Result<(NonZeroU32, NonZeroU32)> {
    let key = (org, user);
    let owner = user.map(|id| (org, id));
    let mut rx = match self.entry.get(&key) {
      Some(rx) => {
        let snapshot = *rx.borrow();
        match snapshot {
          Response::Ready(policy) if policy.at.elapsed() < self.ttl => {
            self.record_hit();
            // Active users refresh in the background. An idle user has no timer.
            if policy.at.elapsed() >= self.ttl / 2 && self.request(org, owner, Some(policy)).is_ok()
            {
              self.record_refresh();
            }
            return Ok((policy.limit, policy.weight));
          }
          Response::Loading(Some(policy)) if policy.at.elapsed() < self.ttl => {
            self.record_merge();
            return Ok((policy.limit, policy.weight));
          }
          Response::Loading(_) if rx.has_changed().is_ok() => {
            self.record_merge();
            rx
          }
          Response::Failed(at) if at.elapsed() < self.ttl.min(Duration::from_millis(250)) => {
            self.record_reject();
            return Err(Error::Internal("CPU group policy unavailable"));
          }
          _ => self.request_cold(org, owner)?,
        }
      }
      None => self.request_cold(org, owner)?,
    };
    let _ = rx.changed().await;
    let result = *rx.borrow();
    match result {
      Response::Ready(policy) if policy.at.elapsed() < self.ttl => {
        Ok((policy.limit, policy.weight))
      }
      _ => {
        self.record_reject();
        Err(Error::Internal("CPU group policy unavailable"))
      }
    }
  }

  fn request_cold(&self, org: OrgId, owner: Owner) -> Result<WatchRx<Response>> {
    self
      .request(org, owner, None)
      .inspect_err(|_| self.record_reject())
  }

  fn request(
    &self,
    org: OrgId,
    owner: Owner,
    previous: Option<CachedPolicy>,
  ) -> Result<WatchRx<Response>> {
    let (reply, rx) = watch::channel(Response::Loading(previous));
    self
      .tx
      .try_send(GroupLookup {
        org,
        owner,
        started: Instant::now(),
        reply,
      })
      .map_err(|_| Error::Internal("CPU group policy unavailable"))?;
    self
      .entry
      .insert((org, owner.map(|(_, user)| user)), rx.clone());
    Ok(rx)
  }
}
