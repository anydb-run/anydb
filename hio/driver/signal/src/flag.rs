//! Cross-thread shutdown latch, reload generation and synchronously armed
//! signal watches.
//!
//! The latch and the generation counter are the values here that cross a core
//! boundary: a signal watch advances them on the executor thread while any
//! other thread polls them. A single atomic byte encodes "not hit", "hit by
//! this kind" and "hit manually", and a monotonic epoch lets several pollers
//! each track their own cursor, so each poll costs one acquire load and needs
//! no lock. The first cause that sets the latch keeps it: later deliveries can
//! neither overwrite the recorded kind nor turn a signal into a manual request.
//!
//! A watch is always armed before its task is spawned. A delivery that lands
//! right after the arming call is therefore queued by the backend instead of
//! lost in the window before the task first runs.

use std::{
  future::Future,
  pin::Pin,
  rc::Rc,
  sync::atomic::Ordering,
  task::{Context, Poll},
};

use hio_exec::{JoinHandle, try_spawn_local};
use hio_trait::{SignalDriver, SignalKind, SignalSet};

use crate::{
  error::SignalError,
  signal::{Control, ControlEvent, Signal},
};

/// Latch value meaning no signal and no manual request has arrived.
const FLAG_IDLE: u8 = 0;
/// Latch value set by [`ShutdownFlag::set`] instead of a signal.
const FLAG_MANUAL: u8 = u8::MAX;

mod wait_inner {
  #![expect(
    clippy::disallowed_types,
    reason = "ShutdownFlag crosses core/thread boundaries and wakes parked waiters on set"
  )]

  use std::{
    fmt::{Debug, Formatter, Result as FmtResult},
    mem::replace,
    sync::{
      Arc, Mutex, PoisonError,
      atomic::{AtomicU8, AtomicU64, Ordering},
    },
    task::Waker,
  };

  use super::FLAG_IDLE;

  /// One slot in the cross-thread waiter slab.
  pub(super) enum WaitSlot {
    /// Active waiter registration with its allocation epoch.
    Occupied { epoch: u64, waker: Waker },
    /// Free slot chained onto `WaitSlab::free_head`.
    Vacant { next_free: Option<usize> },
  }

  /// O(1) free-list slab of parked shutdown waiters.
  pub(super) struct WaitSlab {
    slot_li: Vec<WaitSlot>,
    free_head: Option<usize>,
    next_epoch: u64,
  }

  impl WaitSlab {
    /// Creates an empty waiter slab.
    const fn new() -> Self {
      Self {
        slot_li: Vec::new(),
        free_head: None,
        next_epoch: 1,
      }
    }

    /// Inserts `waker` and returns its `(slot_index, epoch)` token.
    fn insert(&mut self, waker: Waker) -> (usize, u64) {
      let epoch = self.next_epoch;
      self.next_epoch = self.next_epoch.wrapping_add(1);
      while let Some(idx) = self.free_head {
        if let WaitSlot::Vacant { next_free } = self.slot_li[idx] {
          self.free_head = next_free;
          self.slot_li[idx] = WaitSlot::Occupied { epoch, waker };
          return (idx, epoch);
        }
        self.free_head = None;
      }
      let idx = self.slot_li.len();
      self.slot_li.push(WaitSlot::Occupied { epoch, waker });
      (idx, epoch)
    }

    /// Refreshes `waker` if `(idx, epoch)` is still registered.
    ///
    /// Returns `Ok(stale)` while still parked, or `Err(())` when already woken.
    fn refresh(&mut self, idx: usize, epoch: u64, waker: &Waker) -> Result<Option<Waker>, ()> {
      let Some(WaitSlot::Occupied {
        epoch: cur_epoch,
        waker: cur,
      }) = self.slot_li.get_mut(idx)
      else {
        return Err(());
      };
      if *cur_epoch != epoch {
        return Err(());
      }
      if cur.will_wake(waker) {
        return Ok(None);
      }
      Ok(Some(replace(cur, waker.clone())))
    }

    /// Removes `(idx, epoch)` if still occupied, returning its waker for drop outside the lock.
    fn remove(&mut self, idx: usize, epoch: u64) -> Option<Waker> {
      let matches = matches!(
        self.slot_li.get(idx),
        Some(WaitSlot::Occupied { epoch: cur_epoch, .. }) if *cur_epoch == epoch
      );
      if !matches {
        return None;
      }
      let prev = replace(
        &mut self.slot_li[idx],
        WaitSlot::Vacant {
          next_free: self.free_head,
        },
      );
      self.free_head = Some(idx);
      match prev {
        WaitSlot::Occupied { waker, .. } => Some(waker),
        WaitSlot::Vacant { .. } => None,
      }
    }

    /// Drains all currently occupied slots into `out` and returns them to the free list.
    fn drain_into(&mut self, out: &mut Vec<Waker>) {
      for (idx, slot) in self.slot_li.iter_mut().enumerate() {
        if matches!(slot, WaitSlot::Occupied { .. }) {
          let prev = replace(
            slot,
            WaitSlot::Vacant {
              next_free: self.free_head,
            },
          );
          self.free_head = Some(idx);
          if let WaitSlot::Occupied { waker, .. } = prev {
            out.push(waker);
          }
        }
      }
    }
  }

  /// Shared atomic state and cross-thread waiter list for [`super::ShutdownFlag`].
  pub(super) struct FlagInner {
    pub(super) raw: AtomicU8,
    waiters: Mutex<WaitSlab>,
  }

  impl FlagInner {
    /// Creates a new shared shutdown state initialized to idle.
    pub(super) fn new_shared() -> Arc<Self> {
      Arc::new(Self {
        raw: AtomicU8::new(FLAG_IDLE),
        waiters: Mutex::new(WaitSlab::new()),
      })
    }

    /// Removes `(idx, epoch)` outside the ready path (used on future drop).
    pub(super) fn remove_waiter(&self, idx: usize, epoch: u64) -> Option<Waker> {
      let mut slab = self.waiters.lock().unwrap_or_else(PoisonError::into_inner);
      slab.remove(idx, epoch)
    }

    /// Drains all parked waiters when the latch transitions from idle.
    pub(super) fn drain_waiters(&self) -> Vec<Waker> {
      let mut slab = self.waiters.lock().unwrap_or_else(PoisonError::into_inner);
      if slab.slot_li.is_empty() {
        return Vec::new();
      }
      let mut out = Vec::new();
      slab.drain_into(&mut out);
      out
    }

    /// Registers or refreshes `waker` while holding the waiter lock, re-checking
    /// `raw` under the lock so a concurrent `set()` can never miss a registration.
    pub(super) fn poll_waiter(
      &self,
      slot: &mut Option<(usize, u64)>,
      waker: &Waker,
    ) -> (bool, Option<Waker>) {
      let mut slab = self.waiters.lock().unwrap_or_else(PoisonError::into_inner);
      if self.raw.load(Ordering::Acquire) != FLAG_IDLE {
        let stale = slot.take().and_then(|(idx, epoch)| slab.remove(idx, epoch));
        return (true, stale);
      }
      if let Some((idx, epoch)) = *slot {
        match slab.refresh(idx, epoch, waker) {
          Ok(stale) => (false, stale),
          Err(()) => {
            *slot = None;
            (true, None)
          }
        }
      } else {
        *slot = Some(slab.insert(waker.clone()));
        (false, None)
      }
    }
  }

  impl Debug for FlagInner {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
      f.debug_struct("FlagInner")
        .field("raw", &self.raw.load(Ordering::Relaxed))
        .finish()
    }
  }

  /// Shared handle type stored by [`super::ShutdownFlag`].
  pub(super) type SharedFlag = Arc<FlagInner>;
  /// Shared reload counter stored by [`super::ReloadFlag`].
  pub(super) type SharedReload = Arc<AtomicU64>;
}

use wait_inner::{FlagInner, SharedFlag, SharedReload};

/// Latch value that records `kind`.
#[inline]
const fn encode(kind: SignalKind) -> u8 {
  kind.index() as u8 + 1
}

/// Kind recorded by `raw`, or `None` for an idle or manually set latch.
#[inline]
const fn decode(raw: u8) -> Option<SignalKind> {
  match raw {
    FLAG_IDLE | FLAG_MANUAL => None,
    _ => SignalKind::from_index(raw as usize - 1),
  }
}

/// Lock-free shutdown latch shared by the signal watch and its pollers.
///
/// Cloning is cheap and every clone observes the same latch, so a worker
/// thread can poll [`Self::hit`] or await [`Self::wait`] while the executor
/// keeps the watch task armed or another thread calls [`Self::set`].
#[derive(Debug, Clone)]
pub struct ShutdownFlag {
  /// Encoded latch state and cross-thread waiter list.
  inner: SharedFlag,
}

impl Default for ShutdownFlag {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl ShutdownFlag {
  /// Creates a latch that no signal has set yet.
  #[inline]
  pub fn new() -> Self {
    Self {
      inner: FlagInner::new_shared(),
    }
  }

  /// Whether a signal or a manual request already set the latch.
  #[inline]
  pub fn hit(&self) -> bool {
    self.inner.raw.load(Ordering::Acquire) != FLAG_IDLE
  }

  /// Kind that set the latch, or `None` when it is idle or manually set.
  #[inline]
  pub fn kind(&self) -> Option<SignalKind> {
    decode(self.inner.raw.load(Ordering::Acquire))
  }

  /// Returns a future that resolves once this latch is set.
  ///
  /// When [`Self::hit`] is already true, the first poll completes immediately
  /// without locking. Otherwise the waiter parks until [`Self::set`],
  /// [`Self::set_kind`], or an armed signal watch transitions the latch from
  /// idle, waking across threads with zero timer polling.
  #[inline]
  pub fn wait(&self) -> ShutdownWait<'_> {
    ShutdownWait {
      flag: self,
      slot: None,
    }
  }

  /// Sets the latch manually, without recording a signal kind.
  ///
  /// The first cause wins: a latch a signal already set keeps the kind it
  /// recorded, so a manual request that lands later never erases it.
  #[inline]
  pub fn set(&self) {
    self.record(FLAG_MANUAL);
  }

  /// Sets the latch and records `kind` as the cause.
  ///
  /// The first cause wins: with several watches armed, every delivery after the
  /// first leaves the recorded kind untouched, so a later signal cannot rewrite
  /// the reason the shutdown started. [`Self::reset`] is the only way to arm the
  /// latch for a new cause.
  #[inline]
  pub fn set_kind(&self, kind: SignalKind) {
    self.record(encode(kind));
  }

  /// Clears the latch.
  #[inline]
  pub fn reset(&self) {
    self.inner.raw.store(FLAG_IDLE, Ordering::Release);
  }

  /// Stores `val` when the latch is still idle, waking all parked waiters on
  /// the `FLAG_IDLE -> val` transition.
  ///
  /// The loop only spins when a concurrent [`Self::reset`] put the latch back to
  /// idle between the load and the compare-exchange; a latch that already holds
  /// a cause is never overwritten.
  #[inline]
  fn record(&self, val: u8) {
    let mut cur = self.inner.raw.load(Ordering::Acquire);
    while cur == FLAG_IDLE {
      match self.inner.raw.compare_exchange_weak(
        FLAG_IDLE,
        val,
        Ordering::AcqRel,
        Ordering::Acquire,
      ) {
        Ok(_) => {
          let waker_li = self.inner.drain_waiters();
          for waker in waker_li {
            waker.wake();
          }
          return;
        }
        Err(seen) => cur = seen,
      }
    }
  }

  /// Arms `set` and records the kind of every delivery on this latch.
  pub fn watch<D: SignalDriver>(
    &self,
    driver: Rc<D>,
    set: SignalSet,
  ) -> Result<SignalWatch, SignalError> {
    let flag = self.clone();
    watch_with(driver, set, move |kind| flag.set_kind(kind))
  }

  /// Arms the supported kinds of [`SignalSet::TERM`] and records them.
  pub fn watch_shutdown<D: SignalDriver>(&self, driver: Rc<D>) -> Result<SignalWatch, SignalError> {
    let flag = self.clone();
    watch_shutdown_with(driver, move |kind| flag.set_kind(kind))
  }

  /// Arms the supported kinds of [`SignalSet::SHUTDOWN`] and records them.
  pub fn watch_shutdown_all<D: SignalDriver>(
    &self,
    driver: Rc<D>,
  ) -> Result<SignalWatch, SignalError> {
    let flag = self.clone();
    watch_shutdown_all_with(driver, move |kind| flag.set_kind(kind))
  }
}

/// Future returned by [`ShutdownFlag::wait`].
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct ShutdownWait<'a> {
  flag: &'a ShutdownFlag,
  slot: Option<(usize, u64)>,
}

impl Future for ShutdownWait<'_> {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    if self.flag.hit() {
      if let Some((idx, epoch)) = self.slot.take() {
        let stale = self.flag.inner.remove_waiter(idx, epoch);
        drop(stale);
      }
      return Poll::Ready(());
    }
    let (ready, stale) = self.flag.inner.poll_waiter(&mut self.slot, cx.waker());
    drop(stale);
    if ready {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  }
}

impl Drop for ShutdownWait<'_> {
  fn drop(&mut self) {
    if let Some((idx, epoch)) = self.slot.take() {
      let stale = self.flag.inner.remove_waiter(idx, epoch);
      drop(stale);
    }
  }
}

/// Lock-free reload generation shared by the signal watch and its pollers.
///
/// Every reload delivery bumps a monotonic epoch. A poller keeps its own
/// cursor, so several threads can observe the same reload independently, and
/// reloads that land between two polls collapse into one observed change
/// without ever being lost.
#[derive(Debug, Clone, Default)]
pub struct ReloadFlag {
  /// Monotonic generation, advanced by [`Self::trigger`].
  epoch: SharedReload,
}

impl ReloadFlag {
  /// Creates a flag at generation zero.
  #[inline]
  pub fn new() -> Self {
    Self::default()
  }

  /// Current generation.
  #[inline]
  pub fn epoch(&self) -> u64 {
    self.epoch.load(Ordering::Acquire)
  }

  /// Reports whether the generation advanced past `seen`, updating the cursor.
  ///
  /// Returns `true` and stores the current generation in `seen` when it
  /// changed, `false` otherwise.
  #[inline]
  pub fn changed(&self, seen: &mut u64) -> bool {
    let cur = self.epoch();
    if cur == *seen {
      return false;
    }
    *seen = cur;
    true
  }

  /// Advances the generation and returns the new value.
  #[inline]
  pub fn trigger(&self) -> u64 {
    self.epoch.fetch_add(1, Ordering::AcqRel).wrapping_add(1)
  }

  /// Arms [`SignalSet::RELOAD`] and advances the generation on each delivery.
  ///
  /// Returns [`SignalError::Unsupported`] on a backend without a reload
  /// signal, such as Windows.
  pub fn watch<D: SignalDriver>(&self, driver: Rc<D>) -> Result<SignalWatch, SignalError> {
    self.watch_set(driver, SignalSet::RELOAD)
  }

  /// Arms `set` and advances the generation on each delivery.
  ///
  /// Only the kinds the backend delivers are armed; an empty intersection is
  /// rejected with [`SignalError::Unsupported`].
  pub fn watch_set<D: SignalDriver>(
    &self,
    driver: Rc<D>,
    set: SignalSet,
  ) -> Result<SignalWatch, SignalError> {
    let flag = self.clone();
    watch_with(driver, set, move |_| {
      flag.trigger();
    })
  }
}

/// Handle of one armed signal watch task.
///
/// Dropping the handle detaches the task, so the watch stays armed; call
/// [`Self::cancel`] or [`Self::abort`] to stop it.
pub struct SignalWatch {
  /// Task receiving the deliveries, taken exactly once on abort or drop.
  join: Option<JoinHandle<()>>,
}

impl SignalWatch {
  /// Wraps the join handle of a freshly spawned watch task.
  #[inline]
  fn new(join: JoinHandle<()>) -> Self {
    Self { join: Some(join) }
  }

  /// Requests cancellation; the task drops the watch when it is next polled.
  #[inline]
  pub fn cancel(&self) {
    if let Some(join) = &self.join {
      join.cancel();
    }
  }

  /// Cancels the task and releases the handle.
  pub fn abort(mut self) {
    if let Some(join) = self.join.take() {
      join.abort();
    }
  }

  /// Whether the watch task already stopped.
  #[inline]
  pub fn is_finished(&self) -> bool {
    self.join.as_ref().is_none_or(JoinHandle::is_finished)
  }
}

impl Drop for SignalWatch {
  fn drop(&mut self) {
    if let Some(join) = self.join.take() {
      join.detach();
    }
  }
}

/// Arms `set` synchronously, then forwards every delivery to `on_hit`.
///
/// The watch is opened before the task is spawned, so a signal raised right
/// after this call returns is queued by the backend. When no executor context
/// is entered, the just-opened watch is released and
/// [`SignalError::NoRuntime`] is returned instead of leaving a stray watch
/// armed.
pub fn watch_with<D: SignalDriver, F>(
  driver: Rc<D>,
  set: SignalSet,
  mut on_hit: F,
) -> Result<SignalWatch, SignalError>
where
  F: FnMut(SignalKind) + 'static,
{
  // `open_supported` keeps only the kinds the backend delivers and rejects an
  // empty intersection, so the watch armed here is always meaningful.
  let mut sig = Signal::open_supported(driver, set)?;
  spawn_watch(async move {
    loop {
      match sig.recv().await {
        Ok(kind) => on_hit(kind),
        Err(_) => break,
      }
    }
  })
}

/// Arms the supported kinds of [`SignalSet::TERM`] and forwards deliveries.
pub fn watch_shutdown_with<D: SignalDriver, F>(
  driver: Rc<D>,
  on_hit: F,
) -> Result<SignalWatch, SignalError>
where
  F: FnMut(SignalKind) + 'static,
{
  watch_with(driver, SignalSet::TERM, on_hit)
}

/// Arms the supported kinds of [`SignalSet::SHUTDOWN`] and forwards deliveries.
pub fn watch_shutdown_all_with<D: SignalDriver, F>(
  driver: Rc<D>,
  on_hit: F,
) -> Result<SignalWatch, SignalError>
where
  F: FnMut(SignalKind) + 'static,
{
  watch_with(driver, SignalSet::SHUTDOWN, on_hit)
}

/// Arms [`SignalSet::RELOAD`] and calls `on_reload` for every delivery.
pub fn watch_reload_with<D: SignalDriver, F>(
  driver: Rc<D>,
  mut on_reload: F,
) -> Result<SignalWatch, SignalError>
where
  F: FnMut() + 'static,
{
  watch_with(driver, SignalSet::RELOAD, move |_| on_reload())
}

/// Arms the default [`Control`] flow and forwards each event to `on_event`.
///
/// The control watch is opened synchronously, before the task is spawned, so a
/// signal raised right after this call returns is queued by the backend. When
/// no executor context is entered, the just-opened watch is released and
/// [`SignalError::NoRuntime`] is returned instead of leaving a stray watch
/// armed.
pub fn watch_control_with<D: SignalDriver, F>(
  driver: Rc<D>,
  mut on_event: F,
) -> Result<SignalWatch, SignalError>
where
  F: FnMut(ControlEvent) + 'static,
{
  let mut ctrl = Control::open(driver)?;
  spawn_watch(async move {
    loop {
      match ctrl.recv().await {
        Ok(event) => on_event(event),
        Err(_) => break,
      }
    }
  })
}

/// Spawns a watch task and maps a missing executor context onto
/// [`SignalError::NoRuntime`].
///
/// A failed spawn drops `fut` before returning, so the watch handle it owns is
/// released synchronously and the backend watch is disarmed.
pub(crate) fn spawn_watch(
  fut: impl Future<Output = ()> + 'static,
) -> Result<SignalWatch, SignalError> {
  match try_spawn_local(fut) {
    Ok(join) => Ok(SignalWatch::new(join)),
    Err(_) => Err(SignalError::NoRuntime),
  }
}
