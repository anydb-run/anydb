//! Cross-platform user-space I/O priority scheduler (`IoSched` / `IoClass`).
//!
//! Enforces weighted fair queueing and inflight disk cost limits directly above
//! [`FsDriver`](hio_trait::FsDriver) using plain `Cell`/`RefCell` and intrusive
//! wait lists (`hio_slab::IntrusiveList`), keeping the fast path completely free of
//! atomics and heap allocations across Linux, macOS and Windows.

mod class;

use core::{
  cell::{Cell, RefCell},
  fmt::{Debug, Formatter, Result as FmtResult},
  future::Future,
  mem::offset_of,
  num::{NonZeroU32, NonZeroU64},
  pin::Pin,
  ptr::NonNull,
  task::{Context, Poll},
};

use class::{BACKGROUND_CFG, LATENCY_CFG, STREAMING_CFG};
pub use class::{IoClass, IoClassCfg, IoOpKind, MAX_IO_CLASS};
use hio_slab::{IntrusiveList, LinkNode, LinkTarget, WakerSlot};
use hio_trait::{
  BufResult, DEFAULT_IO_SHARE, FsDriver, FsExtDriver, IoBuf, IoBufMut, IoVecBuf, IoVecBufMut,
};

use crate::File;

/// Default inflight weighted byte/IOPS budget before throttling kicks in (4 MiB equivalent).
pub const DEFAULT_MAX_INFLIGHT_COST: u64 = 4 * 1024 * 1024;

/// Scaling numerator for weighted virtual cost accounting.
const COST_SHARE_BASE: u128 = DEFAULT_IO_SHARE as u128;

/// Fractional bits of the precomputed reciprocal share.
///
/// A charge becomes one multiply and one shift instead of a 128-bit division,
/// and the reciprocal error stays far below one unit of virtual cost over a
/// full scheduling window.
const RECIP_SHIFT: u32 = 32;

/// Precomputes the fixed-point reciprocal of `share` scaled by [`COST_SHARE_BASE`].
///
/// Shares that divide `COST_SHARE_BASE << RECIP_SHIFT` exactly, such as the
/// default `1000` and the common `100`, convert without any error.
#[inline]
const fn inv_share_of(share: NonZeroU32) -> u64 {
  ((COST_SHARE_BASE << RECIP_SHIFT) / share.get() as u128) as u64
}

/// Virtual cost ceiling that triggers a rebase.
///
/// Staying at a quarter of `u128::MAX` leaves room for the next `charge` delta
/// before saturation, so a rebase never loses the ordering between classes.
const VCOST_REBASE_LIMIT: u128 = u128::MAX >> 2;

const STATE_IDLE: u8 = 0;
const STATE_QUEUED: u8 = 1;
const STATE_GRANTED: u8 = 2;

/// Stack-pinned intrusive wait node inside [`IoPermitFut`].
///
/// Fields are ordered by descending alignment so the only padding left is the
/// tail needed to align the whole value.
#[repr(C)]
struct IoWaiter {
  link: LinkNode,
  cost: u64,
  waker: WakerSlot,
  state: Cell<u8>,
  class_idx: u8,
}

// SAFETY: `link` stays pinned at `NODE_OFFSET` for as long as the waiter can be
// linked into `IoSchedState::queue_li`.
unsafe impl LinkTarget for IoWaiter {
  const NODE_OFFSET: usize = offset_of!(IoWaiter, link);
}

impl IoWaiter {
  const fn new(class_idx: u8, cost: u64) -> Self {
    Self {
      link: LinkNode::new(),
      class_idx,
      cost,
      state: Cell::new(STATE_IDLE),
      waker: WakerSlot::new(),
    }
  }
}

struct IoSchedState {
  cfg_li: [IoClassCfg; MAX_IO_CLASS],
  inv_share_li: [u64; MAX_IO_CLASS],
  vcost_li: [u128; MAX_IO_CLASS],
  queue_li: [IntrusiveList<IoWaiter>; MAX_IO_CLASS],
  active_mask: u8,
  queued_cnt: usize,
}

impl IoSchedState {
  const fn new() -> Self {
    // Tuned out-of-the-box asymmetric defaults: Latency > Streaming >
    // Background. The latency profile doubles as the base entry, so every
    // class beyond the two overrides below keeps it.
    let mut cfg_li = [LATENCY_CFG; MAX_IO_CLASS];
    cfg_li[IoClass::STREAMING.index()] = STREAMING_CFG;
    cfg_li[IoClass::BACKGROUND.index()] = BACKGROUND_CFG;
    let mut inv_share_li = [0; MAX_IO_CLASS];
    let mut idx = 0;
    while idx < MAX_IO_CLASS {
      inv_share_li[idx] = inv_share_of(cfg_li[idx].share);
      idx += 1;
    }
    Self {
      cfg_li,
      inv_share_li,
      vcost_li: [0; MAX_IO_CLASS],
      queue_li: [const { IntrusiveList::new() }; MAX_IO_CLASS],
      active_mask: 0,
      queued_cnt: 0,
    }
  }

  fn min_active_vcost(&self) -> u128 {
    // The lowest virtual cost of an active class is exactly the class the
    // admission pass would pick, so one scan serves both callers.
    match self.pick_min_class() {
      Some(idx) => self.vcost_li[idx],
      None => 0,
    }
  }

  fn normalize_on_enqueue(&mut self, idx: usize) {
    let bit = 1_u8 << idx;
    if (self.active_mask & bit) == 0 {
      let floor = self.min_active_vcost();
      if self.vcost_li[idx] < floor {
        self.vcost_li[idx] = floor;
      }
      self.active_mask |= bit;
    }
  }

  fn pick_min_class(&self) -> Option<usize> {
    let mut rem = self.active_mask;
    if rem == 0 {
      return None;
    }
    let mut best_idx = rem.trailing_zeros() as usize;
    let mut best_v = self.vcost_li[best_idx];
    rem &= rem - 1;
    while rem != 0 {
      let idx = rem.trailing_zeros() as usize;
      rem &= rem - 1;
      let v = self.vcost_li[idx];
      if v < best_v {
        best_v = v;
        best_idx = idx;
      }
    }
    Some(best_idx)
  }

  #[inline]
  fn charge(&mut self, idx: usize, cost: u64) {
    let scaled = u128::from(cost) * u128::from(self.inv_share_li[idx]);
    let delta = (scaled >> RECIP_SHIFT).max(1);
    self.vcost_li[idx] = self.vcost_li[idx].saturating_add(delta);
    if self.vcost_li[idx] > VCOST_REBASE_LIMIT {
      // Subtract the same floor from every class, so the relative order that
      // drives `pick_min_class` is preserved. Classes below the floor (only
      // possible while inactive) clamp to zero and are raised to the active
      // floor by `normalize_on_enqueue` when they return.
      let min_v = self.min_active_vcost();
      for v in &mut self.vcost_li {
        *v = v.saturating_sub(min_v);
      }
    }
  }

  fn push_waiter(&mut self, idx: usize, waiter: NonNull<IoWaiter>) {
    self.normalize_on_enqueue(idx);
    // SAFETY: `waiter` is pinned inside `IoPermitFut` until unlinked.
    unsafe { self.queue_li[idx].push_back(waiter) };
    self.queued_cnt += 1;
  }

  /// Accounts for one waiter leaving the queue of `idx`.
  #[inline]
  fn on_dequeue(&mut self, idx: usize) {
    self.queued_cnt -= 1;
    if self.queue_li[idx].is_empty() {
      self.active_mask &= !(1_u8 << idx);
    }
  }

  unsafe fn remove_waiter(&mut self, idx: usize, waiter: NonNull<IoWaiter>) -> bool {
    // SAFETY: caller upholds pinning for the duration of link lifetime.
    let removed = unsafe { self.queue_li[idx].remove(waiter) };
    if removed {
      self.on_dequeue(idx);
    }
    removed
  }

  fn pop_front_waiter(&mut self, idx: usize) -> Option<NonNull<IoWaiter>> {
    let node = self.queue_li[idx].pop_front()?;
    self.on_dequeue(idx);
    Some(node)
  }

  /// Clears weighted virtual cost once no class has queued waiters.
  ///
  /// Without this an isolated `vcost` left by a previous busy window would keep
  /// delaying the next high-priority `Latency` request long after that window
  /// ended; `normalize_on_enqueue` alone cannot remove debt for the class that
  /// enqueues last.
  #[inline]
  fn reset_idle_vcost(&mut self) {
    if self.active_mask == 0 {
      self.vcost_li = [0; MAX_IO_CLASS];
    }
  }
}

/// Cross-platform single-core user-space I/O priority scheduler.
pub struct IoSched {
  max_cost: Cell<u64>,
  inflight_cost: Cell<u64>,
  state: RefCell<IoSchedState>,
}

impl IoSched {
  /// Creates a scheduler permitting `max_inflight_cost` weighted bytes in flight.
  #[inline]
  pub const fn new(max_inflight_cost: NonZeroU64) -> Self {
    Self {
      max_cost: Cell::new(max_inflight_cost.get()),
      inflight_cost: Cell::new(0),
      state: RefCell::new(IoSchedState::new()),
    }
  }

  /// Creates a scheduler with [`DEFAULT_MAX_INFLIGHT_COST`].
  #[inline]
  pub const fn with_default() -> Self {
    Self::new(NonZeroU64::MIN.saturating_add(DEFAULT_MAX_INFLIGHT_COST - 1))
  }

  /// Current maximum inflight cost budget.
  #[inline]
  pub fn max_cost(&self) -> u64 {
    self.max_cost.get()
  }

  /// Current total weighted cost of in-flight I/O requests.
  #[inline]
  pub fn inflight_cost(&self) -> u64 {
    self.inflight_cost.get()
  }

  /// Number of requests currently waiting in the scheduler queues.
  #[inline]
  pub fn queued_cnt(&self) -> usize {
    self.state.borrow().queued_cnt
  }

  /// Updates the fair share for `class` without locks or atomics.
  ///
  /// The new weight applies from the next admission onward, including requests
  /// already queued: virtual cost is charged at grant time, not when the
  /// request was created.
  #[inline]
  pub fn set_share(&self, class: IoClass, share: NonZeroU32) {
    let mut state = self.state.borrow_mut();
    state.cfg_li[class.index()].share = share;
    state.inv_share_li[class.index()] = inv_share_of(share);
  }

  /// Reads the current fair share configured for `class`.
  #[inline]
  pub fn share(&self, class: IoClass) -> u32 {
    self.state.borrow().cfg_li[class.index()].share.get()
  }

  /// Replaces the full configuration of `class`.
  #[inline]
  pub fn set_class_cfg(&self, class: IoClass, cfg: IoClassCfg) {
    let mut state = self.state.borrow_mut();
    state.cfg_li[class.index()] = cfg;
    state.inv_share_li[class.index()] = inv_share_of(cfg.share);
  }

  /// Acquires scheduler admission for one I/O operation in `class`.
  #[inline]
  pub fn acquire(&self, class: IoClass, kind: IoOpKind, byte_cnt: usize) -> IoPermitFut<'_> {
    let cost = self.state.borrow().cfg_li[class.index()].request_cost(kind, byte_cnt);
    IoPermitFut {
      sched: self,
      waiter: IoWaiter::new(class.as_u8(), cost),
    }
  }

  /// Runs a scheduled positional read on `file` and returns the filled buffer.
  pub async fn read_at<D: FsDriver, B: IoBufMut>(
    &self,
    class: IoClass,
    file: &File<D>,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    let _permit = self.acquire(class, IoOpKind::Read, buf.buf_cap()).await;
    file.read_at(buf, off).await
  }

  /// Runs a scheduled positional write on `file` and returns the source buffer.
  pub async fn write_at<D: FsDriver, B: IoBuf>(
    &self,
    class: IoClass,
    file: &File<D>,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    let _permit = self.acquire(class, IoOpKind::Write, buf.buf_len()).await;
    file.write_at(buf, off).await
  }

  /// Runs a scheduled scatter/gather read on `file`.
  pub async fn readv_at<D: FsExtDriver, B: IoVecBufMut>(
    &self,
    class: IoClass,
    file: &File<D>,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    let _permit = self.acquire(class, IoOpKind::Read, buf.total_cap()).await;
    file.readv_at(buf, off).await
  }

  /// Runs a scheduled scatter/gather write on `file`.
  pub async fn writev_at<D: FsExtDriver, B: IoVecBuf>(
    &self,
    class: IoClass,
    file: &File<D>,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    let _permit = self.acquire(class, IoOpKind::Write, buf.total_len()).await;
    file.writev_at(buf, off).await
  }

  fn can_admit_fast(&self, cost: u64) -> bool {
    let inflight = self.inflight_cost.get();
    let max_cost = self.max_cost.get();
    // An empty queue keeps arrival order strict; the `inflight == 0` arm lets a
    // request larger than the whole budget run once the device is idle, so an
    // oversized transfer can never wait forever on a budget it cannot fit.
    self.state.borrow().queued_cnt == 0
      && (inflight == 0 || inflight.saturating_add(cost) <= max_cost)
  }

  /// Admits `cost` on the fast path and charges its virtual cost.
  ///
  /// Returns `false` without side effects when the queue is non-empty or the
  /// current inflight cost leaves no headroom.
  #[inline]
  fn try_admit(&self, class_idx: usize, cost: u64) -> bool {
    if !self.can_admit_fast(cost) {
      return false;
    }
    self
      .inflight_cost
      .set(self.inflight_cost.get().saturating_add(cost));
    self.state.borrow_mut().charge(class_idx, cost);
    true
  }

  fn release_cost(&self, cost: u64) {
    self
      .inflight_cost
      .set(self.inflight_cost.get().saturating_sub(cost));
    self.dispatch();
  }

  /// Drops fair-share debt once every class is idle and nothing is in flight.
  #[inline]
  fn settle_idle(&self) {
    if self.inflight_cost.get() != 0 {
      return;
    }
    self.state.borrow_mut().reset_idle_vcost();
  }

  fn dispatch(&self) {
    loop {
      let max_cost = self.max_cost.get();
      let inflight = self.inflight_cost.get();
      let waker = {
        let mut st = self.state.borrow_mut();
        let Some(idx) = st.pick_min_class() else {
          break;
        };
        let Some(front_ptr) = st.queue_li[idx].peek_front() else {
          st.active_mask &= !(1_u8 << idx);
          continue;
        };
        // SAFETY: queued waiter lives inside its pinned `IoPermitFut`.
        let front = unsafe { front_ptr.as_ref() };
        if inflight != 0 && inflight.saturating_add(front.cost) > max_cost {
          break;
        }
        if st.pop_front_waiter(idx).is_none() {
          continue;
        }
        self.inflight_cost.set(inflight.saturating_add(front.cost));
        st.charge(idx, front.cost);
        front.state.set(STATE_GRANTED);
        front.waker.take()
      };
      if let Some(waker) = waker {
        waker.wake();
      }
    }
    self.settle_idle();
  }
}

impl Default for IoSched {
  #[inline]
  fn default() -> Self {
    Self::with_default()
  }
}

impl Debug for IoSched {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("IoSched")
      .field("max_cost", &self.max_cost.get())
      .field("inflight_cost", &self.inflight_cost.get())
      .field("queued_cnt", &self.queued_cnt())
      .finish()
  }
}

/// RAII admission permit returned by [`IoSched::acquire`].
pub struct IoPermit<'a> {
  sched: &'a IoSched,
  cost: u64,
}

impl IoPermit<'_> {
  /// Weighted cost units currently held by this permit.
  #[inline]
  pub fn cost(&self) -> u64 {
    self.cost
  }
}

impl Drop for IoPermit<'_> {
  #[inline]
  fn drop(&mut self) {
    self.sched.release_cost(self.cost);
  }
}

/// Zero-allocation future returned by [`IoSched::acquire`].
#[must_use = "an I/O permit future does nothing unless awaited"]
pub struct IoPermitFut<'a> {
  sched: &'a IoSched,
  waiter: IoWaiter,
}

impl Debug for IoPermitFut<'_> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("IoPermitFut")
      .field("class", &self.waiter.class_idx)
      .field("cost", &self.waiter.cost)
      .field("state", &self.waiter.state.get())
      .finish()
  }
}

impl<'a> IoPermitFut<'a> {
  /// Materialises the permit of an already granted waiter.
  ///
  /// The permit is built before the stored waker is dropped so that a panicking
  /// custom `Waker::drop` unwinds through the permit and releases the inflight
  /// cost charged at grant time, instead of leaking it.
  #[inline]
  fn take_granted_permit(&self) -> IoPermit<'a> {
    let sched = self.sched;
    let cost = self.waiter.cost;
    self.waiter.state.set(STATE_IDLE);
    let permit = IoPermit { sched, cost };
    drop(self.waiter.waker.take());
    permit
  }
}

impl<'a> Future for IoPermitFut<'a> {
  type Output = IoPermit<'a>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.as_ref().get_ref();
    let sched = this.sched;
    let class_idx = usize::from(this.waiter.class_idx);
    let cost = this.waiter.cost;
    match this.waiter.state.get() {
      STATE_GRANTED => return Poll::Ready(this.take_granted_permit()),
      STATE_QUEUED => {
        let old = this.waiter.waker.refresh(cx.waker());
        // Dropping the previous waker may re-enter the scheduler and grant this
        // waiter, so the state is read again afterwards.
        drop(old);
        if this.waiter.state.get() == STATE_GRANTED {
          return Poll::Ready(this.take_granted_permit());
        }
        return Poll::Pending;
      }
      _ => {}
    }

    if sched.try_admit(class_idx, cost) {
      return Poll::Ready(IoPermit { sched, cost });
    }

    // Link before cloning the waker. Cloning (and later replacing the previous
    // waker) is the only user code that can run between the failed admission
    // probe and returning `Pending`; a custom waker may re-enter the scheduler.
    // With the waiter already linked such a re-entry sees it and may grant it,
    // so one probe suffices and no wake-up can be lost.
    this.waiter.state.set(STATE_QUEUED);
    let ptr = NonNull::from(&this.waiter);
    sched.state.borrow_mut().push_waiter(class_idx, ptr);
    let old = this.waiter.waker.replace(Some(cx.waker().clone()));
    drop(old);
    // Re-entrant grant during the clone/replace above is honoured here.
    if this.waiter.state.get() == STATE_GRANTED {
      return Poll::Ready(this.take_granted_permit());
    }
    Poll::Pending
  }
}

impl Drop for IoPermitFut<'_> {
  fn drop(&mut self) {
    let this = &*self;
    let sched = this.sched;
    match this.waiter.state.get() {
      STATE_QUEUED => {
        this.waiter.state.set(STATE_IDLE);
        let ptr = NonNull::from(&this.waiter);
        // SAFETY: node stays pinned inside this future across removal.
        unsafe {
          let _ = sched
            .state
            .borrow_mut()
            .remove_waiter(usize::from(this.waiter.class_idx), ptr);
        }
        // Removing a waiter can unblock the front of another class, so run the
        // admission pass instead of only settling the idle counters; otherwise a
        // cancelled request would leave a grantable waiter queued until the next
        // completion.
        sched.dispatch();
      }
      STATE_GRANTED => {
        this.waiter.state.set(STATE_IDLE);
        sched.release_cost(this.waiter.cost);
      }
      _ => {}
    }
    drop(this.waiter.waker.take());
  }
}
