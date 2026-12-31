//! Wait-registry contract shared by every channel end.

use core::{task::Waker, time::Duration};

use hio_queue::barrier;

use crate::sel_state::{SelHandle, SelState};
#[cfg(feature = "rt")]
use crate::ui_wake::UiWakeHook;

/// Abstraction over single-waiter, multi-waiter, and no-op wait registries.
pub trait WaitReg: Send + Sync + Default {
  /// Stack-pinned registration node needed while an async waiter is queued.
  type AsyncNode: Send;

  /// Builds an unqueued async wait node for slow-path registration.
  fn new_async_node() -> Self::AsyncNode;

  /// Registers an async `waker` on stack-pinned `node`, replacing if already registered.
  ///
  /// Returns `false` if the registry is already closed.
  ///
  /// # Safety
  ///
  /// `node` must remain pinned and valid until unlinked via `cancel_async` or woken by this registry.
  unsafe fn reg_async(&self, node: &Self::AsyncNode, waker: &Waker) -> bool;

  /// Registers an async `waker` on `node` and closes the parking barrier edge.
  ///
  /// Returns `false` if the registry is already closed.
  ///
  /// # Safety
  ///
  /// `node` must remain pinned and valid until unlinked via `cancel_async` or woken by this registry.
  #[inline]
  unsafe fn reg_async_edge(&self, node: &Self::AsyncNode, waker: &Waker) -> bool {
    // SAFETY: forwarded from this method's contract.
    if unsafe { self.reg_async(node, waker) } {
      self.park_edge();
      true
    } else {
      false
    }
  }

  /// Cancels an async wait on `node`, returning `true` if `node` was already woken and needs baton-pass.
  ///
  /// # Safety
  ///
  /// `node` must point to the `AsyncNode` previously passed to `reg_async`.
  unsafe fn cancel_async(&self, node: &Self::AsyncNode) -> bool;

  /// Stack-pinned blocking wait slot needed while a blocking waiter is queued.
  type BlockSlot: Send;

  /// Builds a blocking wait slot for slow-path registration.
  fn new_block_slot() -> Self::BlockSlot;

  /// Registers the calling thread on `slot` as a blocking waiter.
  ///
  /// Returns `false` once the registry is closed.
  ///
  /// # Safety
  ///
  /// `slot` must stay pinned until [`Self::finish_blocking`] returns.
  unsafe fn reg_blocking(&self, slot: &Self::BlockSlot) -> bool;

  /// Parks until a wake token is handed over or `timeout` elapses.
  ///
  /// # Safety
  ///
  /// `slot` must stay pinned until [`Self::finish_blocking`] returns.
  unsafe fn park_blocking(&self, slot: &Self::BlockSlot, timeout: Option<Duration>);

  /// Releases the blocking registration, `true` when a wake token must be passed on.
  ///
  /// # Safety
  ///
  /// `slot` must be the one passed to [`Self::reg_blocking`] and stay pinned.
  unsafe fn finish_blocking(&self, slot: &Self::BlockSlot) -> bool;

  /// Whether this registry tracks waiters (`false` for `DummyWait` unbounded TX ends).
  const TRACK_WAITER: bool;

  /// Whether multiple concurrent futures may register on this end (`true` for `MultiWait`).
  ///
  /// Single-waiter ends skip post-wake queue emptiness/fullness probes on baton handoff.
  const HAS_MULTI_WAITER: bool;

  /// Whether this end uses the SC wake protocol (fixed at channel construction).
  ///
  /// SC mode pairs `hio_queue::barrier::sc_edge` on both sides: the hot producer
  /// fences between publishing the item and probing this registry, and the cold
  /// waiter fences between publishing its registration and rechecking the queue.
  /// This costs a few hardware-fence cycles per message instead of the
  /// asymmetric protocol's process-wide `membarrier` / `FlushProcessWriteBuffers`
  /// flush on the waiter side, which every park would otherwise pay, and it
  /// costs nothing at all on targets that order a release store before a later
  /// acquire load. Blocking and async ends alike default to `async_sc`; only a
  /// constructor with a protocol reason of its own sets the flag explicitly.
  /// `set_sc` runs only on a fresh channel before any handle is shared.
  fn sc(&self) -> bool;

  /// Selects the wake protocol of a fresh, uniquely owned registry.
  fn set_sc(&mut self, sc: bool);

  /// Whether this end is pinned to its creating thread by a `!Send` handle.
  ///
  /// Both ends of a local channel only ever run on one thread, so program order
  /// already orders the item publish against the wait-state probe and the
  /// registration against the queue recheck. Every cross-core fence on the wake
  /// edge is then dead weight and is skipped. The flag is fixed at construction,
  /// like [`Self::sc`].
  fn local(&self) -> bool;

  /// Marks a fresh, uniquely owned registry as same-thread-only.
  fn set_local(&mut self, local: bool);

  /// Closes the park registration edge before the queue recheck.
  ///
  /// SC-mode ends pair a hardware fence with the producer's `sc_edge`, the
  /// asymmetric protocol pairs a process-wide flush with the producer's
  /// `light_barrier`, and a local end skips the edge: its registration and
  /// recheck already run in program order on one thread.
  #[inline]
  fn park_edge(&self) {
    if self.local() {
      return;
    }
    if self.sc() {
      barrier::sc_edge();
    } else {
      barrier::heavy_barrier();
    }
  }

  /// Returns `true` if a waiting thread, task, or selector may be present (unlocked fast check).
  ///
  /// Implementations delegate to `probe_has_waiter`, which forwards to
  /// `probe_wait_u8` with the end's `local` / `sc` mode. An asymmetric end runs
  /// `light_barrier` (paired with the parked waiter's `heavy_barrier`), an SC
  /// end runs the `sc_probe` `StoreLoad` edge, and a local end loads with
  /// `Acquire` only.
  fn has_waiter(&self) -> bool;

  /// Wakes at most one waiter and notifies registered selectors.
  ///
  /// Returns `None` when nothing was waiting, `Some(true)` when a home-core
  /// task was woken, or `Some(false)` for any remote, blocking, or selector wake.
  fn wake_one(&self) -> Option<bool>;

  /// Runs the producer-side fence after a queue push that already executed its
  /// synchronizing RMW, checks for waiters once, and wakes one if present.
  fn try_wake_one_after_rmw(&self) -> Option<bool>;

  /// Runs the producer-side fence after a queue push that already executed its
  /// synchronizing RMW, checks for waiters once, and wakes up to `cnt` if present.
  fn try_wake_many_after_rmw(&self, cnt: usize);

  /// Runs the producer-side wake fence, checks for waiters once, and wakes one if present.
  fn try_wake_one(&self) -> Option<bool>;

  /// Runs the producer-side wake fence, checks for waiters once, and wakes up to `cnt` if present.
  fn try_wake_many(&self, cnt: usize);

  /// Mirrors the receiver-side final drop onto this receiver wait registry's hot probe word.
  #[inline]
  fn mark_rx_closed(&self) {}

  /// Reads whether the receiver side has already dropped from the hot probe word.
  #[inline]
  fn is_rx_closed(&self) -> bool {
    false
  }

  /// Combines [`Self::try_wake_one_after_rmw`] with the mirrored `rx_closed` bit from one probe.
  #[inline]
  fn try_wake_one_after_rmw_pub(&self) -> (Option<bool>, bool) {
    (self.try_wake_one_after_rmw(), self.is_rx_closed())
  }

  /// Combines [`Self::try_wake_one`] with the mirrored `rx_closed` bit from one probe.
  #[inline]
  fn try_wake_one_pub(&self) -> (Option<bool>, bool) {
    (self.try_wake_one(), self.is_rx_closed())
  }

  /// Combines [`Self::try_wake_many_after_rmw`] with the mirrored `rx_closed` bit from one probe.
  #[inline]
  fn try_wake_many_after_rmw_pub(&self, cnt: usize) -> bool {
    self.try_wake_many_after_rmw(cnt);
    self.is_rx_closed()
  }

  /// Combines [`Self::try_wake_many`] with the mirrored `rx_closed` bit from one probe.
  #[inline]
  fn try_wake_many_pub(&self, cnt: usize) -> bool {
    self.try_wake_many(cnt);
    self.is_rx_closed()
  }

  /// Wakes up to `cnt` waiters after a batch freed or delivered that many slots.
  ///
  /// The fan-out is capped: each woken peer re-probes the queue and forwards
  /// the baton on its next miss, so waking more than a handful per batch would
  /// only add lock acquisitions and syscalls.
  #[inline]
  fn wake_many(&self, cnt: usize) {
    for _ in 0..cnt.min(WAKE_FANOUT_MAX) {
      let _ = self.wake_one();
    }
  }

  /// Installs a `Select` / `Multiplex` readiness hook.
  ///
  /// A bound hook costs its senders nothing until [`Self::arm_sel`].
  ///
  /// Returns `false` when this registry is already bound to that `SelState`
  /// (and, for a single-waiter end, to any selector at all): a kernel occupies
  /// at most one slot per selector. Multi-waiter registries still accept hooks
  /// from distinct selectors.
  fn add_sel(&self, sel: SelHandle) -> bool;

  /// Removes any selector hooks matching `state_ptr`.
  fn remove_sel(&self, state_ptr: *const SelState);

  /// Marks the bound selector as about to wait, so `has_waiter` reports it.
  fn arm_sel(&self);

  /// Marks the bound selector as polling again, the mirror of [`Self::arm_sel`].
  fn disarm_sel(&self);

  /// Marks this end closed and wakes every waiter and selector.
  fn close(&self);

  /// Returns `true` once `close` has been called on this registry.
  fn is_closed(&self) -> bool;

  /// Binds a coalesced UI wake hook onto this registry (`#[cfg(feature = "rt")]`).
  #[cfg(feature = "rt")]
  fn set_ui_hook(&self, hook: UiWakeHook);

  /// Resets the bound UI gate back to `UI_IDLE` when draining (`#[cfg(feature = "rt")]`).
  #[cfg(feature = "rt")]
  fn reset_ui(&self);
}

/// Upper bound on peers woken by one batch operation.
const WAKE_FANOUT_MAX: usize = 8;
