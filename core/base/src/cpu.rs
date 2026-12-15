//! Thread CPU accounting for cooperative, asynchronous database requests.
//! Only the outer request owns a meter. Nested operators and scripts call checkpoint().
use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  mem::MaybeUninit,
  num::NonZeroU32,
  pin::pin,
  task::Poll,
};
use std::{
  io,
  rc::Rc,
  time::{Duration, Instant},
};

use hio::sync::{WatchRx, WatchTx, mpsc, watch};
use ihash::HashMap;

use crate::{BoundedLru, Error, Result, RoleId, TenantId, UserId};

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

/// One statement, including all retries and incremental fetches.
#[derive(Debug)]
pub struct CpuMeter {
  used: u64,
  limit: u64,
  read: fn() -> Result<u64>,
}

impl CpuMeter {
  /// Standalone deployments without a group policy still collect CPU usage.
  pub fn new(group_ms: Option<NonZeroU32>) -> Self {
    Self::with_clock::<ThreadClock>(group_ms)
  }

  pub fn with_clock<C: CpuClock>(group_ms: Option<NonZeroU32>) -> Self {
    Self {
      used: 0,
      limit: group_ms.map_or(u64::MAX, |n| u64::from(n.get()) * 1_000_000),
      read: C::thread_ns,
    }
  }

  pub const fn used_ns(&self) -> u64 {
    self.used
  }

  pub fn check(&self) -> Result<()> {
    if self.used >= self.limit {
      return Err(Error::CpuLimit);
    }
    Ok(())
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

  async fn measure<const INTERRUPT: bool, F: Future>(&mut self, future: F) -> Result<F::Output> {
    self.check()?;
    let mut future = pin!(future);
    poll_fn(|cx| {
      let start = (self.read)()?;
      let active = Segment {
        read: self.read,
        start,
        remaining: self.limit.saturating_sub(self.used),
        nested: 0,
      };
      let mut restore = Restore(CURRENT.replace(Some(active)));
      let result = future.as_mut().poll(cx);
      let segment = CURRENT
        .get()
        .ok_or(Error::Internal("missing CPU segment"))?;
      let elapsed = elapsed(segment)?;
      self.used = self.used.saturating_add(elapsed);
      if let Some(outer) = &mut restore.0 {
        // Inline polling of an independent request must not charge its parent too.
        outer.nested = outer
          .nested
          .saturating_add(elapsed)
          .saturating_add(segment.nested);
      }
      if INTERRUPT {
        self.check()?;
      }
      match result {
        Poll::Ready(value) => Poll::Ready(Ok(value)),
        Poll::Pending => Poll::Pending,
      }
    })
    .await
  }
}

type BindingMap = HashMap<(TenantId, RoleId), Rc<Cell<NonZeroU32>>>;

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
  pub fn bind(&self, tenant: TenantId, login: RoleId, group: Option<Rc<Cell<NonZeroU32>>>) {
    let mut granted = self.granted.borrow_mut();
    if let Some(group) = group {
      granted.insert((tenant, login), group);
    } else {
      granted.remove(&(tenant, login));
    }
  }

  pub fn limit(&self, tenant: TenantId, login: RoleId) -> Option<NonZeroU32> {
    self
      .granted
      .borrow()
      .get(&(tenant, login))
      .map(|group| group.get())
      .or(self.fallback.get())
  }

  /// Attach the shared worker cache. Only the control plane owns the receiver.
  pub fn attach(&self, cache: Rc<GroupCache>) {
    self.enable();
    self.source.replace(Some(cache));
  }

  /// A configured source is authoritative, including for unbound legacy logins.
  pub async fn resolve(
    &self,
    tenant: TenantId,
    login: RoleId,
    user: Option<UserId>,
  ) -> Result<Option<NonZeroU32>> {
    let cache = self.source.borrow().clone();
    if let Some(cache) = cache {
      return cache.resolve(user.map(|id| (tenant, id))).await.map(Some);
    }
    Ok(self.limit(tenant, login))
  }

  /// Enable the default group at service startup without overriding a configured policy.
  pub fn enable(&self) {
    if self.fallback.get().is_none() {
      self.fallback.set(NonZeroU32::new(10));
    }
  }
}

type Owner = Option<(TenantId, UserId)>;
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
}

impl GroupCache {
  pub fn channel(ttl: Duration) -> (Rc<Self>, mpsc::Receiver<GroupLookup>) {
    let (tx, rx) = mpsc::channel(MAX_PENDING);
    (
      Rc::new(Self {
        entry: BoundedLru::with_const_cap::<CACHE_CAP>(),
        tx,
        ttl,
      }),
      rx,
    )
  }

  async fn resolve(&self, owner: Owner) -> Result<NonZeroU32> {
    let mut rx = match self.entry.get(&owner) {
      Some(rx) => {
        let snapshot = *rx.borrow();
        match snapshot {
          Response::Ready((at, ms)) if at.elapsed() < self.ttl => {
            // Active users refresh in the background. An idle user has no timer.
            if at.elapsed() >= self.ttl / 2 {
              let _ = self.request(owner, Some((at, ms)));
            }
            return Ok(ms);
          }
          Response::Loading(Some((at, ms))) if at.elapsed() < self.ttl => return Ok(ms),
          Response::Loading(_) if rx.has_changed().is_ok() => rx,
          Response::Failed(at) if at.elapsed() < self.ttl.min(Duration::from_millis(250)) => {
            return Err(Error::Internal("CPU group policy unavailable"));
          }
          _ => self.request(owner, None)?,
        }
      }
      None => self.request(owner, None)?,
    };
    let _ = rx.changed().await;
    let result = *rx.borrow();
    match result {
      Response::Ready((at, ms)) if at.elapsed() < self.ttl => Ok(ms),
      _ => Err(Error::Internal("CPU group policy unavailable")),
    }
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
