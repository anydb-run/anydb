//! Multi-waiter registry: intrusive async nodes plus stack-pinned blocking nodes.

use core::{
  mem::{offset_of, size_of},
  ptr::{self, NonNull},
  sync::atomic::{AtomicU8, Ordering},
  task::Waker,
  time::Duration,
};
use std::{thread, time::Instant};

use hio_queue::{CachePad, barrier};
use hio_slab::IntrusiveList;
use parking_lot::Mutex;

#[cfg(feature = "rt")]
use crate::ui_wake::UiWakeHook;
use crate::{
  sel_state::{SelHandle, SelState},
  shared::deadline_after,
  wait::{
    BlockNode, NODE_CLOSED, NODE_WAIT, NODE_WOKEN, WaitHandle, WaitNode, WaitReg, current_tid,
    node_waker, probe_has_waiter, probe_wait_u8, probe_wait_u8_after_rmw, replace_wait_handle,
  },
};

const MW_EMPTY: u8 = 0;
const MW_WAIT_BIT: u8 = 1 << 0;
const MW_SEL_BIT: u8 = 1 << 1;
const MW_CLOSED_BIT: u8 = 1 << 2;
const MW_UI_BIT: u8 = 1 << 3;
/// Mirrored from `ChanShared::close_rx_and_drain` when the last receiver drops.
const MW_RX_CLOSED_BIT: u8 = 1 << 4;
/// Any bit that can require a wake: waiter, selector, or UI gate.
const MW_ANY_WAIT: u8 = MW_WAIT_BIT | MW_SEL_BIT | MW_UI_BIT;

struct MultiWaitInner {
  /// Async waiters in arrival order; nodes stay pinned on their own stacks.
  async_li: IntrusiveList<WaitNode>,
  /// Blocking waiters in arrival order; nodes stay pinned on their own stacks.
  block_li: IntrusiveList<BlockNode>,
  closed: bool,
  rx_closed: bool,
  sel_li: Vec<SelHandle>,
  /// `true` while a bound selector is armed and no sender found it awake.
  sel_armed: bool,
  #[cfg(feature = "rt")]
  ui_hook: Option<UiWakeHook>,
}

impl MultiWaitInner {
  const fn new() -> Self {
    Self {
      async_li: IntrusiveList::new(),
      block_li: IntrusiveList::new(),
      closed: false,
      rx_closed: false,
      sel_li: Vec::new(),
      sel_armed: false,
      #[cfg(feature = "rt")]
      ui_hook: None,
    }
  }

  /// `true` while at least one bound selector intends to be armed.
  #[inline]
  fn any_sel_intent(&self) -> bool {
    self.sel_li.iter().any(SelHandle::intent_armed)
  }

  #[inline]
  fn compute_state(&self) -> u8 {
    let mut s = MW_EMPTY;
    if !self.async_li.is_empty() || !self.block_li.is_empty() {
      s |= MW_WAIT_BIT;
    }
    if self.sel_armed && !self.sel_li.is_empty() {
      s |= MW_SEL_BIT;
    }
    if self.closed {
      s |= MW_CLOSED_BIT;
    }
    if self.rx_closed {
      s |= MW_RX_CLOSED_BIT;
    }
    #[cfg(feature = "rt")]
    if self.ui_hook.is_some() {
      s |= MW_UI_BIT;
    }
    s
  }
}

/// Hot line of [`MultiWait`]: the probe word and the wake-protocol mode.
///
/// Both fields share one padded line so the per-message probe never touches a
/// second line just to learn the protocol mode.
#[repr(C)]
struct MwHot {
  st: AtomicU8,
  sc: bool,
  local: bool,
}

/// Zero-heap-allocation intrusive registry for MP / MC ends.
///
/// The hot `state` probe and the cold `inner` mutex live on separate 128B lines,
/// so senders checking for waiters never bounce the line a holder mutates.
#[repr(C, align(128))]
pub struct MultiWait {
  state: CachePad<MwHot>,
  inner: CachePad<Mutex<MultiWaitInner>>,
}

// The probe word and both protocol flags must share one padded hot line.
const _: () = assert!(size_of::<MwHot>() <= 16);
// The mutex-protected registry must never share the hot probe's padded line.
const _: () = assert!(offset_of!(MultiWait, inner) >= size_of::<CachePad<MwHot>>());

// SAFETY: `inner` mutex serializes all intrusive link accesses; `state` is atomic.
unsafe impl Send for MultiWait {}
// SAFETY: concurrent callers synchronize through `state` and `inner` mutex.
unsafe impl Sync for MultiWait {}

impl Default for MultiWait {
  fn default() -> Self {
    Self::new()
  }
}

impl MultiWait {
  /// Constructs an empty multi-waiter registry without heap allocation.
  #[inline]
  pub const fn new() -> Self {
    Self {
      state: CachePad::new(MwHot {
        st: AtomicU8::new(MW_EMPTY),
        sc: false,
        local: false,
      }),
      inner: CachePad::new(Mutex::new(MultiWaitInner::new())),
    }
  }

  /// Publishes a registration state a waker must observe before it rechecks.
  ///
  /// `Release`, paired with the waiter-side closing edge: `sc_edge` on SC-mode
  /// channels (where the producer runs the matching `sc_edge`) or `heavy_barrier`
  /// under the asymmetric membarrier protocol with the producer's `light_barrier`.
  #[inline]
  fn publish_state(&self, val: u8) {
    self.state.st.store(val, Ordering::Release);
  }

  /// Derives `sel_armed` from the armed state of every bound selector, so one
  /// selector disarming never hides a peer that still sleeps on this registry.
  fn sync_sel_armed(&self) {
    let mut guard = self.inner.lock();
    guard.sel_armed = guard.any_sel_intent();
    self.publish_state(guard.compute_state());
  }

  /// Slow wake path executed only when `try_wake_one` or `wake_one` observes a waiter bit.
  #[inline(never)]
  fn wake_one_with(&self, fast: u8) -> Option<bool> {
    if (fast & MW_ANY_WAIT) == 0 {
      return None;
    }
    let sc = self.sc();

    enum WakeAction {
      None,
      Async(WaitHandle, u64),
    }

    // Thread handle of the blocking waiter, copied out under the mutex before the
    // handoff is published. Once the owner observes `BLOCK_WOKEN` it may return and
    // drop its stack-pinned node, so the handle must be used only after the unlock.
    let mut block_wake = None;
    let (action, sel_wake, ui_wake) = {
      let mut guard = self.inner.lock();
      // Hand the token to the oldest blocking waiter. The node is linked, so its
      // owner still waits: publish the state before the unlock. The owner leaves
      // without taking this mutex, so the wake cannot self-deadlock.
      let mut block = false;
      // The mutex is held, so any popped node is linked and pinned by its owner.
      if let Some(node) = guard.block_li.pop_front() {
        // SAFETY: `node` is pinned until its owner observes `BLOCK_WOKEN`.
        let nr = unsafe { node.as_ref() };
        block_wake = Some(nr.wake.clone());
        nr.publish_wake();
        block = true;
      }
      let action = if !block {
        match guard.async_li.pop_front() {
          // SAFETY: `node` was pinned by caller and stays alive until unlink or lock drop.
          Some(node) => unsafe {
            let nr = node.as_ref();
            let tid = nr.tid.get();
            let waker = (*node_waker(node.as_ptr())).take();
            // Publish last: `cancel_async`'s lock-free fast path treats an
            // `Acquire` sighting of this state as proof that the node was
            // already unlinked and its waker taken, so the owner may drop the
            // node at once.
            nr.state.store(NODE_WOKEN, Ordering::Release);
            match waker {
              Some(w) => WakeAction::Async(w, tid),
              None => WakeAction::None,
            }
          },
          None => WakeAction::None,
        }
      } else {
        WakeAction::None
      };
      // Collect armed selectors only when one is armed, avoiding stack zero-init
      // of an 8-slot handle array on selector-free wakes.
      let sel_wake = if guard.sel_armed {
        let mut inline_li: [Option<SelHandle>; 8] = [const { None }; 8];
        let mut spill_li: Vec<SelHandle> = Vec::new();
        let mut inline_cnt = 0;
        for s in &guard.sel_li {
          if s.is_waiting_sc(sc) {
            let handle = s.clone();
            if inline_cnt < inline_li.len() {
              inline_li[inline_cnt] = Some(handle);
              inline_cnt += 1;
            } else {
              spill_li.push(handle);
            }
          }
        }
        // Intent, not published wait state: a selector between `arm_all(true)`
        // and its wait publication is not `is_armed` yet, and dropping it here
        // would lose every later wake for it.
        guard.sel_armed = guard.any_sel_intent();
        Some((inline_li, inline_cnt, spill_li))
      } else {
        None
      };
      #[cfg(feature = "rt")]
      let ui_wake = guard.ui_hook.as_ref().and_then(UiWakeHook::try_take_wake);
      #[cfg(not(feature = "rt"))]
      let ui_wake: Option<()> = None;
      self
        .state
        .st
        .store(guard.compute_state(), Ordering::Release);
      (action, sel_wake, ui_wake)
    };

    let mut all_local = true;
    let mut woke = false;
    if let Some(t) = block_wake {
      t.unpark();
      all_local = false;
      woke = true;
    }
    if let Some((mut inline_li, inline_cnt, spill_li)) = sel_wake {
      for s in inline_li.iter_mut().take(inline_cnt).flatten() {
        all_local &= s.waiter_is_local();
        s.notify_sc(sc);
        woke = true;
      }
      for s in spill_li {
        all_local &= s.waiter_is_local();
        s.notify_sc(sc);
        woke = true;
      }
    }
    match action {
      WakeAction::None => {}
      WakeAction::Async(waker, waiter_tid) => {
        waker.wake();
        all_local &= waiter_tid != 0 && waiter_tid == current_tid();
        woke = true;
      }
    }

    #[cfg(feature = "rt")]
    if let Some(adapter) = ui_wake {
      adapter.wake_ui();
      all_local = false;
      woke = true;
    }
    #[cfg(not(feature = "rt"))]
    let _ = ui_wake;

    woke.then_some(all_local)
  }

  /// Probes waiter visibility once before dispatching single- or multi-waiter wakes.
  #[inline]
  fn probe_fast(&self, after_rmw: bool) -> u8 {
    if after_rmw {
      probe_wait_u8_after_rmw(self.state.local, self.state.sc, &self.state.st)
    } else {
      probe_wait_u8(self.state.local, self.state.sc, &self.state.st)
    }
  }

  /// Probes waiter visibility and wakes at most one waiter, returning `rx_closed`.
  #[inline]
  fn probe_wake_one_pub(&self, after_rmw: bool) -> (Option<bool>, bool) {
    let fast = self.probe_fast(after_rmw);
    let wake = if (fast & MW_ANY_WAIT) != 0 {
      self.wake_one_with(fast)
    } else {
      None
    };
    (wake, (fast & MW_RX_CLOSED_BIT) != 0)
  }

  /// Probes waiter visibility and wakes up to `cnt` waiters, returning `rx_closed`.
  #[inline]
  fn probe_wake_many_pub(&self, after_rmw: bool, cnt: usize) -> bool {
    let fast = self.probe_fast(after_rmw);
    if (fast & MW_ANY_WAIT) != 0 {
      self.wake_many(cnt);
    }
    (fast & MW_RX_CLOSED_BIT) != 0
  }
}

impl WaitReg for MultiWait {
  type AsyncNode = WaitNode;

  #[inline]
  fn new_async_node() -> WaitNode {
    WaitNode::new_async()
  }

  unsafe fn reg_async(&self, node: &WaitNode, waker: &Waker) -> bool {
    let old = {
      let mut guard = self.inner.lock();
      if guard.closed {
        node.state.store(NODE_CLOSED, Ordering::Release);
        return false;
      }
      let node_ptr = ptr::from_ref(node).cast_mut();
      // SAFETY: `guard` holds exclusive lock; `node` stays pinned until unlinked.
      let old = unsafe { replace_wait_handle(&mut *node_waker(node_ptr), waker) };
      // SAFETY: same lock and pinning contract.
      unsafe {
        (*node_ptr).tid.set(current_tid());
        // A node still in `NODE_WAIT` is already linked; the fresh node and a
        // re-registration after `NODE_WOKEN` both need a push.
        if node.status() != NODE_WAIT {
          guard.async_li.push_back(NonNull::new_unchecked(node_ptr));
        }
      }
      #[cfg(feature = "rt")]
      if let Some(hook) = guard.ui_hook.as_ref() {
        hook.arm();
      }
      node.state.store(NODE_WAIT, Ordering::Release);
      self.publish_state(guard.compute_state());
      old
    };
    // A replaced handle may drop the last reference of another task, whose
    // destructor can touch this registry, so it must not run under the lock.
    drop(old);
    true
  }

  #[inline]
  unsafe fn reg_async_edge(&self, node: &WaitNode, waker: &Waker) -> bool {
    let old = {
      let mut guard = self.inner.lock();
      if guard.closed {
        node.state.store(NODE_CLOSED, Ordering::Release);
        return false;
      }
      let node_ptr = ptr::from_ref(node).cast_mut();
      // SAFETY: `guard` holds exclusive lock; `node` stays pinned until unlinked.
      let old = unsafe { replace_wait_handle(&mut *node_waker(node_ptr), waker) };
      // SAFETY: same lock and pinning contract.
      unsafe {
        (*node_ptr).tid.set(current_tid());
        if node.status() != NODE_WAIT {
          guard.async_li.push_back(NonNull::new_unchecked(node_ptr));
        }
      }
      #[cfg(feature = "rt")]
      if let Some(hook) = guard.ui_hook.as_ref() {
        hook.arm();
      }
      node.state.store(NODE_WAIT, Ordering::Release);
      let next_st = guard.compute_state();
      if !self.local() && self.sc() {
        // Publish `MW_WAIT_BIT` via `SeqCst` swap (`XCHG` on x86_64) while
        // still holding the lock, ensuring every new waiter closes the Dekker edge.
        self.state.st.swap(next_st, Ordering::SeqCst);
      } else {
        self.publish_state(next_st);
      }
      old
    };
    // A replaced handle may drop the last reference of another task, whose
    // destructor can touch this registry, so it must not run under the lock.
    drop(old);
    // Every async registration on a shared channel needs a Dekker fence before
    // re-checking readiness so senders on other threads cannot miss the new waiter.
    if !self.local() {
      if self.sc() {
        barrier::sc_fence_after_rmw();
      } else {
        barrier::heavy_barrier();
      }
    }
    true
  }

  unsafe fn cancel_async(&self, node: &WaitNode) -> bool {
    // A waker already handed this node its token: it unlinked the node and took
    // the waker under the registry lock before publishing `NODE_WOKEN`, so the
    // cancel needs neither the lock nor a list probe. This is the steady-state
    // wake-then-push-then-cancel path of a full ring.
    if node.status() == NODE_WOKEN {
      return true;
    }
    let node_ptr = ptr::from_ref(node).cast_mut();
    let (was_linked, old_waker) = {
      let mut guard = self.inner.lock();
      // SAFETY: `guard` protects `node`'s intrusive links and `waker` slot.
      let unlinked = unsafe { guard.async_li.remove(NonNull::new_unchecked(node_ptr)) };
      // SAFETY: `guard` held exclusively.
      let old = unsafe { (*node_waker(node_ptr)).take() };
      self.publish_state(guard.compute_state());
      (unlinked, old)
    };
    drop(old_waker);
    !was_linked && node.status() == NODE_WOKEN
  }

  type BlockSlot = BlockNode;

  #[inline]
  fn new_block_slot() -> BlockNode {
    BlockNode::new()
  }

  unsafe fn reg_blocking(&self, slot: &BlockNode) -> bool {
    let node_ptr = ptr::from_ref(slot).cast_mut();
    let mut guard = self.inner.lock();
    if guard.closed {
      return false;
    }
    slot.reset();
    // SAFETY: the mutex is held and `slot` stays pinned until `finish_blocking`.
    unsafe { guard.block_li.push_back(NonNull::new_unchecked(node_ptr)) };
    self.publish_state(guard.compute_state());
    true
  }

  unsafe fn park_blocking(&self, slot: &BlockNode, timeout: Option<Duration>) {
    match timeout {
      None => {
        while !slot.woken() {
          thread::park();
        }
      }
      Some(dur) => {
        let deadline = deadline_after(Instant::now(), dur);
        loop {
          if slot.woken() {
            return;
          }
          let now = Instant::now();
          if now >= deadline {
            return;
          }
          thread::park_timeout(deadline - now);
        }
      }
    }
  }

  unsafe fn finish_blocking(&self, slot: &BlockNode) -> bool {
    if slot.woken() {
      // The waker copied our thread handle out under the mutex before publishing
      // this state, so the node is free to unwind without another lock.
      return true;
    }
    let node_ptr = ptr::from_ref(slot).cast_mut();
    let mut guard = self.inner.lock();
    // SAFETY: the mutex is held and `slot` is pinned by the caller.
    let removed = unsafe { guard.block_li.remove(NonNull::new_unchecked(node_ptr)) };
    self.publish_state(guard.compute_state());
    // A node missing from the list was taken by a waker before it could publish
    // `BLOCK_WOKEN`; that wake is still ours to pass on.
    !removed
  }

  const TRACK_WAITER: bool = true;
  const HAS_MULTI_WAITER: bool = true;

  #[inline]
  fn sc(&self) -> bool {
    self.state.sc
  }

  #[inline]
  fn set_sc(&mut self, sc: bool) {
    self.state.sc = sc;
  }

  #[inline]
  fn local(&self) -> bool {
    self.state.local
  }

  #[inline]
  fn set_local(&mut self, local: bool) {
    self.state.local = local;
  }

  #[inline]
  fn has_waiter(&self) -> bool {
    probe_has_waiter(&self.state.st, self.state.local, self.state.sc, MW_ANY_WAIT)
  }

  #[inline]
  fn wake_one(&self) -> Option<bool> {
    let fast = self.state.st.load(Ordering::Acquire);
    if (fast & MW_ANY_WAIT) == 0 {
      return None;
    }
    self.wake_one_with(fast)
  }

  #[inline]
  fn try_wake_one(&self) -> Option<bool> {
    self.try_wake_one_pub().0
  }

  #[inline]
  fn try_wake_many(&self, cnt: usize) {
    let _ = self.try_wake_many_pub(cnt);
  }

  #[inline]
  fn try_wake_one_after_rmw(&self) -> Option<bool> {
    self.try_wake_one_after_rmw_pub().0
  }

  #[inline]
  fn try_wake_many_after_rmw(&self, cnt: usize) {
    let _ = self.try_wake_many_after_rmw_pub(cnt);
  }

  #[inline]
  fn mark_rx_closed(&self) {
    let mut guard = self.inner.lock();
    guard.rx_closed = true;
    self.publish_state(guard.compute_state());
  }

  #[inline]
  fn is_rx_closed(&self) -> bool {
    (self.state.st.load(Ordering::Acquire) & MW_RX_CLOSED_BIT) != 0
  }

  #[inline]
  fn try_wake_one_pub(&self) -> (Option<bool>, bool) {
    self.probe_wake_one_pub(false)
  }

  #[inline]
  fn try_wake_one_after_rmw_pub(&self) -> (Option<bool>, bool) {
    self.probe_wake_one_pub(true)
  }

  #[inline]
  fn try_wake_many_pub(&self, cnt: usize) -> bool {
    self.probe_wake_many_pub(false, cnt)
  }

  #[inline]
  fn try_wake_many_after_rmw_pub(&self, cnt: usize) -> bool {
    self.probe_wake_many_pub(true, cnt)
  }

  fn add_sel(&self, sel: SelHandle) -> bool {
    let mut guard = self.inner.lock();
    // A selector occupies at most one slot per kernel, so a repeated
    // registration from the same `SelState` is rejected.
    if guard
      .sel_li
      .iter()
      .any(|s| s.state_ptr() == sel.state_ptr())
    {
      return false;
    }
    guard.sel_li.push(sel);
    self.publish_state(guard.compute_state());
    // Multi-consumer ends may still be shared by distinct selectors.
    true
  }

  fn remove_sel(&self, state_ptr: *const SelState) {
    let mut guard = self.inner.lock();
    guard.sel_li.retain(|s| s.state_ptr() != state_ptr);
    guard.sel_armed = guard.any_sel_intent();
    self.publish_state(guard.compute_state());
  }

  fn arm_sel(&self) {
    self.sync_sel_armed();
  }

  fn disarm_sel(&self) {
    self.sync_sel_armed();
  }

  fn close(&self) {
    let (block_li, waker_li, sel_li, ui_wake) = {
      let mut guard = self.inner.lock();
      guard.closed = true;
      let mut block_li = Vec::new();
      // The mutex is held, so every linked node is pinned by its owner.
      while let Some(node) = guard.block_li.pop_front() {
        // SAFETY: `node` is pinned until its owner observes `BLOCK_WOKEN`.
        let nr = unsafe { node.as_ref() };
        block_li.push(nr.wake.clone());
        nr.publish_wake();
      }
      let mut waker_li = Vec::new();
      // `guard` protects all linked `WaitNode` elements.
      while let Some(node) = guard.async_li.pop_front() {
        // SAFETY: `node` stays pinned until unlink under this mutex.
        unsafe {
          let nr = node.as_ref();
          if let Some(w) = (*node_waker(node.as_ptr())).take() {
            waker_li.push(w);
          }
          // Publish after the take, like `NODE_WOKEN`, so a state observation
          // always implies the node is fully unlinked and the waker moved out.
          nr.state.store(NODE_CLOSED, Ordering::Release);
        }
      }
      let sel_li = guard.sel_li.clone();
      #[cfg(feature = "rt")]
      let ui_wake = guard.ui_hook.as_ref().and_then(UiWakeHook::try_take_wake);
      #[cfg(not(feature = "rt"))]
      let ui_wake: Option<()> = None;
      self
        .state
        .st
        .store(guard.compute_state(), Ordering::Release);
      (block_li, waker_li, sel_li, ui_wake)
    };
    let sc = self.sc();

    for waker in block_li {
      waker.unpark();
    }
    for w in waker_li {
      w.wake();
    }
    for s in sel_li {
      s.notify_sc(sc);
    }
    #[cfg(feature = "rt")]
    if let Some(adapter) = ui_wake {
      adapter.wake_ui();
    }
    #[cfg(not(feature = "rt"))]
    let _ = ui_wake;
  }

  #[inline]
  fn is_closed(&self) -> bool {
    (self.state.st.load(Ordering::Acquire) & MW_CLOSED_BIT) != 0
  }

  #[cfg(feature = "rt")]
  fn set_ui_hook(&self, hook: UiWakeHook) {
    let mut guard = self.inner.lock();
    guard.ui_hook = Some(hook);
    self.publish_state(guard.compute_state());
  }

  #[cfg(feature = "rt")]
  #[inline]
  fn reset_ui(&self) {
    if (self.state.st.load(Ordering::Relaxed) & MW_UI_BIT) == 0 {
      return;
    }
    let guard = self.inner.lock();
    if let Some(hook) = guard.ui_hook.as_ref() {
      hook.reset_idle();
    }
  }
}
