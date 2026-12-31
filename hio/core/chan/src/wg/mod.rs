//! Single-word packed Futex + async `WaitGroup` and zero-allocation `InlineWaitGroup`.

use core::{
  cell::Cell,
  future::poll_fn,
  mem,
  ptr::NonNull,
  sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering},
  task::{Poll, Waker},
  time::Duration,
};
#[cfg(feature = "rt")]
use std::sync::Arc;
use std::time::Instant;

use hio_queue::{Backoff, barrier, park};

#[cfg(feature = "rt")]
use crate::ui_wake::{ChanUiGate, UiWakeHook};
use crate::{
  shared::deadline_after,
  wait::{WaitHandle, replace_wait_handle},
};

mod mutex;

use mutex::WgMutex;

const WG_SHIFT: u32 = 3;
const WG_UNIT: usize = 1 << WG_SHIFT;
const WG_FUTEX_BIT: usize = 1 << 0;
const WG_ASYNC_BIT: usize = 1 << 1;
const WG_WAIT_MASK: usize = WG_FUTEX_BIT | WG_ASYNC_BIT;
/// Largest active count the packed word can hold before the shifted value
/// spills into the flag bits.
const WG_MAX_CNT: usize = usize::MAX >> WG_SHIFT;

const WGI_GUARD_SHIFT: u32 = 3;
const WGI_GUARD_UNIT: u64 = 1 << WGI_GUARD_SHIFT;
const WGI_OWNER_SHIFT: u32 = 33;
const WGI_OWNER_UNIT: u64 = 1 << WGI_OWNER_SHIFT;
const WGI_GUARD_MASK: u64 = (WGI_OWNER_UNIT - 1) & !((1u64 << WGI_GUARD_SHIFT) - 1);
const WGI_FUTEX_BIT: u64 = 1 << 0;
const WGI_ASYNC_BIT: u64 = 1 << 1;
const WGI_UI_BIT: u64 = 1 << 2;
const WGI_WAIT_MASK: u64 = WGI_FUTEX_BIT | WGI_ASYNC_BIT;
const WGI_ANY_WAIT_MASK: u64 = WGI_WAIT_MASK | WGI_UI_BIT;

/// Slab of async waiters plus a reusable wake buffer.
///
/// A cancelled async wait must not leave a stale waker behind: the list is
/// shared by every waiter, so a later `wake_all_waiter` would otherwise wake a
/// task that no longer waits. Every future owns one slot for its whole life, so
/// registration overwrites that slot instead of scanning the list.
struct WgList {
  /// One optional handle per reserved slot; `None` means the owner registered
  /// but was already woken (the slot stays reserved until its future drops).
  slot_li: Vec<Option<WaitHandle>>,
  /// Slots whose owner has dropped and which a later waiter may reuse.
  free_li: Vec<usize>,
  /// Scratch vector the wake path drains registrations into, so a periodic wake
  /// stops allocating once it reached its high-water mark.
  wake_buf: Vec<WaitHandle>,
}

impl WgList {
  #[inline]
  const fn new() -> Self {
    Self {
      slot_li: Vec::new(),
      free_li: Vec::new(),
      wake_buf: Vec::new(),
    }
  }

  /// Reserves a slot for a new waiter in O(1).
  #[inline]
  fn insert(&mut self, handle: WaitHandle) -> usize {
    match self.free_li.pop() {
      Some(slot) => {
        self.slot_li[slot] = Some(handle);
        slot
      }
      None => {
        self.slot_li.push(Some(handle));
        self.slot_li.len() - 1
      }
    }
  }

  /// Refreshes an owned slot unless it already targets `waker`.
  ///
  /// Returns the handle it replaced so the caller can drop it after the list
  /// lock is released.
  #[inline]
  fn set(&mut self, slot: usize, waker: &Waker) -> Option<WaitHandle> {
    replace_wait_handle(&mut self.slot_li[slot], waker)
  }

  /// Releases a slot back to the free list; call once, when its future drops.
  ///
  /// Returns the residual handle so the caller can drop it outside the lock.
  #[inline]
  fn remove(&mut self, slot: usize) -> Option<WaitHandle> {
    self.free_li.push(slot);
    self.slot_li[slot].take()
  }

  /// Whether every registered slot is already empty.
  #[inline]
  fn is_idle(&self) -> bool {
    self.slot_li.iter().all(Option::is_none)
  }

  /// Moves every registered handle into `into`, leaving slots reserved but empty.
  #[inline]
  fn take_all(&mut self, into: &mut Vec<WaitHandle>) {
    for slot in &mut self.slot_li {
      if let Some(handle) = slot.take() {
        into.push(handle);
      }
    }
  }
}

/// Drains every registered handle into a detached buffer under the list lock;
/// the caller wakes them after releasing it.
#[inline]
fn drain_wake_buf(list: &mut WgList) -> Vec<WaitHandle> {
  let mut buf = mem::take(&mut list.wake_buf);
  list.take_all(&mut buf);
  buf
}

/// Returns a drained buffer so the next wake reuses its capacity.
#[inline]
fn recycle_waker_li(list: &WgMutex<WgList>, mut buf: Vec<WaitHandle>) {
  if buf.capacity() == 0 {
    return;
  }
  buf.clear();
  let mut guard = list.lock();
  if buf.capacity() > guard.wake_buf.capacity() {
    guard.wake_buf = buf;
  }
}

/// Owns exactly one slab slot in the shared wait list for the lifetime of one future.
struct WgWaiter<'a> {
  waker_li: &'a WgMutex<WgList>,
  /// The single slot this future owns, assigned on first registration.
  slot: Cell<Option<usize>>,
}

impl<'a> WgWaiter<'a> {
  #[inline]
  fn new(waker_li: &'a WgMutex<WgList>) -> Self {
    Self {
      waker_li,
      slot: Cell::new(None),
    }
  }

  /// Writes this guard's slot with `waker`; call under the list lock.
  ///
  /// Returns the handle this registration replaced, which the caller drops
  /// after releasing the lock: a waker destructor must never run while the
  /// registry mutex is held.
  #[inline]
  fn remember(&self, waker_li: &mut WgList, waker: &Waker) -> Option<WaitHandle> {
    match self.slot.get() {
      Some(slot) => waker_li.set(slot, waker),
      None => {
        self
          .slot
          .set(Some(waker_li.insert(WaitHandle::from_waker(waker))));
        None
      }
    }
  }

  /// Releases this guard's slot from `waker_li`; call under the list lock.
  ///
  /// Returns the residual handle so the caller can drop it outside the lock.
  #[inline]
  fn release(&self, waker_li: &mut WgList) -> Option<WaitHandle> {
    self.slot.take().and_then(|slot| waker_li.remove(slot))
  }
}

impl Drop for WgWaiter<'_> {
  fn drop(&mut self) {
    if let Some(slot) = self.slot.take() {
      let residual = self.waker_li.lock().remove(slot);
      drop(residual);
    }
  }
}

/// Blocking and async parking core shared by both wait groups.
///
/// It owns the futex and the waiter list; each group keeps only its packed
/// count, wait bits and threshold check, and supplies the readiness test, bit
/// publication and UI-hook closures.
struct WgPark {
  futex: AtomicU32,
  waker_li: WgMutex<WgList>,
}

impl WgPark {
  #[inline]
  const fn new() -> Self {
    Self {
      futex: AtomicU32::new(0),
      waker_li: WgMutex::new(WgList::new()),
    }
  }

  /// Releases `waiter`'s slot and clears the group's async bit when no other
  /// async waiter remains registered.
  ///
  /// The bit clears under the list lock that also guards registration, so a
  /// peer that registers and publishes concurrently either keeps the bit set
  /// or is ordered after this clear and republishes it.
  fn release_async_bit(&self, waiter: &WgWaiter<'_>, disarm: impl Fn()) {
    let mut guard = self.waker_li.lock();
    let residual = waiter.release(&mut guard);
    if guard.is_idle() {
      disarm();
    }
    drop(guard);
    drop(residual);
  }

  /// Parks `futex` until `ready` reports done or `deadline` expires.
  ///
  /// `publish` sets this waiter's bit after the wait word is reset; the caller
  /// owns that bit ordering. Every exit returns the current readiness, so a
  /// timeout that raced the last release still reports success. The shared bit
  /// is never cleared here: peers may still be parked, and only the wake path
  /// may drop it after waking them.
  #[inline]
  fn park_until(
    &self,
    deadline: Option<Instant>,
    mut ready: impl FnMut() -> bool,
    mut publish: impl FnMut(),
  ) -> bool {
    loop {
      if let Some(dl) = deadline
        && Instant::now() >= dl
      {
        return ready();
      }
      self.futex.store(0, Ordering::Release);
      publish();
      // Cold parking edge: order the registration before the recheck.
      barrier::park_fence();
      if ready() {
        return true;
      }
      match deadline {
        None => park::wait(&self.futex, 0),
        Some(dl) => {
          let now = Instant::now();
          if now >= dl {
            return ready();
          }
          let _ = park::wait_timeout(&self.futex, 0, dl - now);
        }
      }
      if ready() {
        return true;
      }
    }
  }

  /// Spins briefly, then parks until `ready` reports done or `deadline` expires.
  #[inline]
  fn wait_deadline(
    &self,
    deadline: Option<Instant>,
    mut ready: impl FnMut() -> bool,
    publish: impl FnMut(),
  ) -> bool {
    if ready() {
      return true;
    }
    let mut backoff = Backoff::new();
    while !backoff.is_done() {
      backoff.snooze();
      if ready() {
        return true;
      }
    }
    self.park_until(deadline, ready, publish)
  }

  /// Registers `waker`, publishes the group's async bit, then drains every
  /// queued waiter when the count already dropped. Completion clears the bit
  /// again once no async waiter is left registered.
  async fn wait_async(
    &self,
    ready: impl Fn() -> bool,
    arm: impl Fn(&WgWaiter<'_>, &mut WgList, &Waker) -> Option<WaitHandle>,
    publish: impl Fn(),
    disarm: impl Fn(),
    on_ready: impl Fn(),
  ) {
    let waiter = WgWaiter::new(&self.waker_li);
    poll_fn(|cx| {
      if ready() {
        self.release_async_bit(&waiter, &disarm);
        on_ready();
        return Poll::Ready(());
      }
      let replaced = {
        let mut guard = self.waker_li.lock();
        let replaced = arm(&waiter, &mut guard, cx.waker());
        publish();
        replaced
      };
      // The replaced handle belongs to this task, so it is dropped after the
      // lock: its destructor may not run while the registry mutex is held.
      drop(replaced);
      // Cold parking edge: order the registration before the recheck.
      barrier::park_fence();
      if ready() {
        // The count already dropped, so every queued waiter is runnable: wake
        // them instead of dropping their wakers.
        let wake_li = self.take_wakers();
        self.wake_wakers(wake_li);
        self.release_async_bit(&waiter, &disarm);
        on_ready();
        return Poll::Ready(());
      }
      Poll::Pending
    })
    .await;
  }

  /// Clears the group's wait bits under the list lock and drains the async
  /// wakers when the closure reports they were armed.
  #[inline]
  fn drain<B>(&self, clear: impl FnOnce() -> (B, bool)) -> (B, Vec<WaitHandle>) {
    let mut guard = self.waker_li.lock();
    let (bits, async_armed) = clear();
    let wake_li = if async_armed {
      drain_wake_buf(&mut guard)
    } else {
      Vec::new()
    };
    (bits, wake_li)
  }

  /// Wakes a parked blocking waiter.
  #[inline]
  fn wake_futex(&self) {
    self.futex.store(1, Ordering::Release);
    park::wake_all(&self.futex);
  }

  #[inline]
  fn take_wakers(&self) -> Vec<WaitHandle> {
    let mut guard = self.waker_li.lock();
    drain_wake_buf(&mut guard)
  }

  #[inline]
  fn wake_wakers(&self, mut wake_li: Vec<WaitHandle>) {
    for handle in wake_li.drain(..) {
      handle.wake();
    }
    recycle_waker_li(&self.waker_li, wake_li);
  }
}

/// Zero-heap-allocation embeddable wait group waking waiters once `active <= THRESHOLD`.
pub struct InlineWaitGroup<const THRESHOLD: usize = 0> {
  state: AtomicUsize,
  park: WgPark,
}

impl<const THRESHOLD: usize> Default for InlineWaitGroup<THRESHOLD> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<const THRESHOLD: usize> InlineWaitGroup<THRESHOLD> {
  /// Constructs an empty inline wait group with zero active guards.
  #[inline]
  pub const fn new() -> Self {
    Self {
      state: AtomicUsize::new(0),
      park: WgPark::new(),
    }
  }

  /// Increments the active count by `delta`.
  ///
  /// # Panics
  ///
  /// Panics when `delta` or the running count after adding it exceeds
  /// `WG_MAX_CNT`; the packed word would otherwise wrap into the waiter flag
  /// bits in release builds.
  #[inline]
  pub fn add(&self, delta: usize) {
    if delta == 0 {
      return;
    }
    assert!(
      delta <= WG_MAX_CNT,
      "WaitGroup count overflows the packed word"
    );
    let prev = self.state.fetch_add(delta * WG_UNIT, Ordering::Relaxed);
    // The single `delta` check above keeps this subtraction in range; the
    // running total still has to fit so a second `add` cannot wrap the count.
    assert!(
      (prev >> WG_SHIFT) <= WG_MAX_CNT - delta,
      "WaitGroup count overflows the packed word"
    );
  }

  /// Decrements the active count by `1`, waking waiters if count reaches `<= THRESHOLD`.
  #[inline]
  pub fn done(&self) {
    self.done_many(1);
  }

  /// Decrements the active count by `delta`, waking waiters if remaining count `<= THRESHOLD`.
  ///
  /// # Panics
  ///
  /// Panics when `delta` exceeds the current count, which an unmatched `add`
  /// or a double `done` produces; the subtraction would otherwise wrap to a
  /// huge value and never wake the registered waiters.
  #[inline]
  pub fn done_many(&self, delta: usize) {
    if delta == 0 {
      return;
    }
    let prev = self.state.fetch_sub(delta * WG_UNIT, Ordering::AcqRel);
    let prev_cnt = prev >> WG_SHIFT;
    assert!(prev_cnt >= delta, "WaitGroup count underflow");
    if prev_cnt - delta <= THRESHOLD {
      // Count and waiter bits share `state`, so coherence alone closes the wake
      // edge: a waiter that missed this decrement is ordered after it, and its
      // own readiness recheck then observes the new count. No fence is needed.
      if (self.state.load(Ordering::Acquire) & WG_WAIT_MASK) != 0 {
        self.wake_all_waiter();
      }
    }
  }

  /// Current active guard count.
  #[inline]
  pub fn cnt(&self) -> usize {
    self.state.load(Ordering::Acquire) >> WG_SHIFT
  }

  /// Returns `true` when active count is already `<= THRESHOLD`.
  #[inline]
  pub fn is_ready(&self) -> bool {
    self.cnt() <= THRESHOLD
  }

  fn wake_all_waiter(&self) {
    let (prev, wake_li) = self.park.drain(|| {
      let prev = self.state.fetch_and(!WG_WAIT_MASK, Ordering::AcqRel);
      (prev, (prev & WG_ASYNC_BIT) != 0)
    });

    if (prev & WG_FUTEX_BIT) != 0 {
      self.park.wake_futex();
    }
    if (prev & WG_ASYNC_BIT) != 0 {
      self.park.wake_wakers(wake_li);
    }
  }

  /// Blocks the calling thread until active count falls to `<= THRESHOLD`.
  pub fn wait(&self) {
    let _ = self.wait_deadline(None);
  }

  /// Blocks for at most `dur` until active count falls to `<= THRESHOLD`; returns `false` on timeout.
  pub fn wait_timeout(&self, dur: Duration) -> bool {
    self.wait_deadline(Some(deadline_after(Instant::now(), dur)))
  }

  fn wait_deadline(&self, deadline: Option<Instant>) -> bool {
    self.park.wait_deadline(
      deadline,
      || self.is_ready(),
      || {
        self.state.fetch_or(WG_FUTEX_BIT, Ordering::AcqRel);
      },
    )
  }

  /// Awaits asynchronously with zero heap allocation when uncontended until active count falls to `<= THRESHOLD`.
  pub async fn wait_async(&self) {
    self
      .park
      .wait_async(
        || self.is_ready(),
        |waiter, list, waker| waiter.remember(list, waker),
        || {
          self.state.fetch_or(WG_ASYNC_BIT, Ordering::AcqRel);
        },
        || {
          self.state.fetch_and(!WG_ASYNC_BIT, Ordering::AcqRel);
        },
        || {},
      )
      .await;
  }
}

struct WaitGroupInner<T> {
  state: AtomicU64,
  threshold: AtomicUsize,
  park: WgPark,
  #[cfg(feature = "rt")]
  ui_hook: WgMutex<Option<UiWakeHook>>,
  data: T,
}

impl<T> WaitGroupInner<T> {
  #[cold]
  #[inline(never)]
  fn wake_if_ready(&self, cnt: usize) {
    if cnt <= self.threshold.load(Ordering::Acquire) {
      // `SeqCst` probe: the threshold update publishes with `SeqCst`, and the
      // waiter's registration is a `SeqCst` RMW on `state`, so the pair closes
      // the wake edge without a standalone fence.
      if (self.state.load(Ordering::SeqCst) & WGI_ANY_WAIT_MASK) == 0 {
        return;
      }
      let (prev, wake_li) = self.park.drain(|| {
        let prev = self.state.fetch_and(!WGI_WAIT_MASK, Ordering::AcqRel);
        (prev, (prev & WGI_ASYNC_BIT) != 0)
      });
      if (prev & WGI_FUTEX_BIT) != 0 {
        self.park.wake_futex();
      }
      if (prev & WGI_ASYNC_BIT) != 0 {
        self.park.wake_wakers(wake_li);
      }
      #[cfg(feature = "rt")]
      if (prev & WGI_UI_BIT) != 0 {
        let adapter = self
          .ui_hook
          .lock()
          .as_ref()
          .and_then(UiWakeHook::try_take_wake);
        if let Some(a) = adapter {
          a.wake_ui();
        }
      }
    }
  }
}

/// Shareable blocking and async wait group with shared context `T` and dynamic threshold control.
///
/// Packs wait bits, guard count, and owner count in a single `AtomicU64`, so [`WaitGroup::guard`]
/// and guard drops execute one atomic update without separate `Arc` refcount RMWs.
pub struct WaitGroup<T = ()> {
  ptr: NonNull<WaitGroupInner<T>>,
}

// SAFETY: `WaitGroupInner<T>` synchronizes shared references across threads via `AtomicU64` and `Mutex`.
unsafe impl<T: Send + Sync> Send for WaitGroup<T> {}
// SAFETY: `&WaitGroup<T>` only touches synchronization primitives and shared `&T`.
unsafe impl<T: Send + Sync> Sync for WaitGroup<T> {}

impl WaitGroup<()> {
  /// Creates a wait group with unit context and threshold `0`.
  #[inline]
  pub fn new() -> Self {
    Self::with_threshold((), 0)
  }
}

impl Default for WaitGroup<()> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<T> WaitGroup<T> {
  /// Creates a wait group carrying shared state `data` with threshold `0`.
  #[inline]
  pub fn with_data(data: T) -> Self {
    Self::with_threshold(data, 0)
  }

  /// Creates a wait group carrying `data` that wakes when active count drops to `<= threshold`.
  pub fn with_threshold(data: T, threshold: usize) -> Self {
    // SAFETY: `Box::into_raw` transfers ownership to the pointer, which the
    // group's Drop later reconstructs; the box never aliases.
    let ptr = unsafe {
      NonNull::new_unchecked(Box::into_raw(Box::new(WaitGroupInner {
        state: AtomicU64::new(WGI_OWNER_UNIT),
        threshold: AtomicUsize::new(threshold),
        park: WgPark::new(),
        #[cfg(feature = "rt")]
        ui_hook: WgMutex::new(None),
        data,
      })))
    };
    Self { ptr }
  }

  #[inline(always)]
  fn inner(&self) -> &WaitGroupInner<T> {
    // SAFETY: live `WaitGroup` contributes `WGI_OWNER_UNIT` keeping `self.ptr` valid.
    unsafe { self.ptr.as_ref() }
  }

  /// Spawns an RAII [`WaitGuard`] incrementing active count by `1`.
  #[inline]
  pub fn guard(&self) -> WaitGuard<T> {
    self
      .inner()
      .state
      .fetch_add(WGI_GUARD_UNIT, Ordering::Relaxed);
    WaitGuard { ptr: self.ptr }
  }

  /// Dynamically adjusts the concurrency threshold, waking waiters immediately if newly satisfied.
  #[inline]
  pub fn set_threshold(&self, threshold: usize) {
    let inner = self.inner();
    // `SeqCst`: the threshold change is the publication paired with the wake probe.
    inner.threshold.store(threshold, Ordering::SeqCst);
    inner.wake_if_ready(self.cnt());
  }

  /// Current dynamic threshold value.
  #[inline]
  pub fn threshold(&self) -> usize {
    self.inner().threshold.load(Ordering::Acquire)
  }

  /// Current active guard count.
  #[inline]
  pub fn cnt(&self) -> usize {
    ((self.inner().state.load(Ordering::Acquire) & WGI_GUARD_MASK) >> WGI_GUARD_SHIFT) as usize
  }

  /// Returns `true` when active count is already `<= threshold`.
  #[inline]
  pub fn is_ready(&self) -> bool {
    self.cnt() <= self.threshold()
  }

  /// Shared reference to embedded context `T`.
  #[inline]
  pub fn data(&self) -> &T {
    &self.inner().data
  }

  /// Blocks until active count drops to `<= threshold`.
  pub fn wait(&self) {
    let _ = self.wait_deadline(None);
  }

  /// Blocks for at most `dur` until active count drops to `<= threshold`.
  pub fn wait_timeout(&self, dur: Duration) -> bool {
    self.wait_deadline(Some(deadline_after(Instant::now(), dur)))
  }

  fn wait_deadline(&self, deadline: Option<Instant>) -> bool {
    let inner = self.inner();
    inner.park.wait_deadline(
      deadline,
      || self.is_ready(),
      || {
        // `SeqCst`: the wait registration paired with the `SeqCst` wake probe.
        inner.state.fetch_or(WGI_FUTEX_BIT, Ordering::SeqCst);
      },
    )
  }

  /// Awaits asynchronously until active count falls to `<= threshold`.
  pub async fn wait_async(&self) {
    let inner = self.inner();
    inner
      .park
      .wait_async(
        || self.is_ready(),
        |waiter, list, waker| {
          let replaced = waiter.remember(list, waker);
          #[cfg(feature = "rt")]
          if (inner.state.load(Ordering::Acquire) & WGI_UI_BIT) != 0
            && let Some(hook) = inner.ui_hook.lock().as_ref()
          {
            hook.arm();
          }
          replaced
        },
        || {
          // `SeqCst`: the wait registration paired with the `SeqCst` wake probe.
          inner.state.fetch_or(WGI_ASYNC_BIT, Ordering::SeqCst);
        },
        || {
          inner.state.fetch_and(!WGI_ASYNC_BIT, Ordering::SeqCst);
        },
        || {
          #[cfg(feature = "rt")]
          if (inner.state.load(Ordering::Acquire) & WGI_UI_BIT) != 0
            && let Some(hook) = inner.ui_hook.lock().as_ref()
          {
            hook.reset_idle();
          }
        },
      )
      .await;
  }

  /// Binds a coalesced UI wake adapter notified once active count drops to `<= threshold`.
  #[cfg(feature = "rt")]
  pub fn bind_ui_wake<A: hio_trait::UiWakeAdapter + 'static>(&self, adapter: A) -> Arc<ChanUiGate> {
    let (hook, gate) = UiWakeHook::new(adapter);
    let inner = self.inner();
    *inner.ui_hook.lock() = Some(hook);
    inner.state.fetch_or(WGI_UI_BIT, Ordering::Release);
    gate
  }
}

impl<T> Clone for WaitGroup<T> {
  #[inline]
  fn clone(&self) -> Self {
    self
      .inner()
      .state
      .fetch_add(WGI_OWNER_UNIT, Ordering::Relaxed);
    Self { ptr: self.ptr }
  }
}

impl<T> Drop for WaitGroup<T> {
  #[inline]
  fn drop(&mut self) {
    let prev = self
      .inner()
      .state
      .fetch_sub(WGI_OWNER_UNIT, Ordering::AcqRel);
    if (prev >> WGI_OWNER_SHIFT) == 1 && (prev & WGI_GUARD_MASK) == 0 {
      // SAFETY: this was the last `WaitGroup` owner and zero `WaitGuard`s exist.
      unsafe { drop(Box::from_raw(self.ptr.as_ptr())) };
    }
  }
}

mod guard;
pub use guard::WaitGuard;
