//! Park-only core wake taps shared by background maintenance tasks.
//!
//! A hook fires once per completed park of the owning core, so a task that
//! awaits the tap's notifier rechecks on every real core wake and stays parked
//! otherwise. The one forbidden shape is a tap combined with an in-loop timer:
//! the hook fires after the timer's own park completes and re-feeds the
//! notifier, which turns the loop into a fixed-rate spin. Every user here
//! therefore awaits a tap with a bare `notified` await only, and arms timers
//! only after the tap is removed.

use core::{cell::Cell, sync::atomic::Ordering};
use std::rc::Rc;

use hio_exec::{
  RECLAIM_INTERVAL_NS, ReclaimSlot, WakeHookId, WeakReclaim, register_wake_hook, try_cached_now_ns,
  try_now_ns, try_register_wake_hook, unregister_wake_hook,
};
use hio_sync::Notify;
use hio_trait::ReclaimHook;
use rusty_alloc::{
  alloc::{collect, stats},
  heap::Stats,
  init::{ABANDONED_COUNT, heap_box_fast},
};
use sd_reload::DrainGate;

/// Removes the registered hook when its owner task goes away.
pub(crate) struct WakeHookGuard(WakeHookId);

impl Drop for WakeHookGuard {
  fn drop(&mut self) {
    let _ = unregister_wake_hook(self.0);
  }
}

/// One registered park-only wake tap of the current core.
///
/// The tap pairs the notifier with its hook guard so a task can drop the whole
/// tap before it arms any timer and re-register it when it goes idle again.
pub(crate) struct WakeTap {
  notify: Rc<Notify>,
  _guard: WakeHookGuard,
}

impl WakeTap {
  /// Registers a notifier that fires whenever the core leaves park.
  #[must_use]
  pub(crate) fn register() -> Self {
    let notify = Rc::new(Notify::new());
    let hook_notify = Rc::clone(&notify);
    let guard = WakeHookGuard(register_wake_hook(Rc::new(move || {
      hook_notify.notify_one()
    })));
    Self {
      notify,
      _guard: guard,
    }
  }

  /// Waits for the next core wake.
  ///
  /// A permit left behind by an earlier hook firing lets this resolve once
  /// without a wake; the following call parks, so the tap never spins.
  pub(crate) async fn wait(&self) {
    self.notify.notified().await;
  }
}

/// Park-only wake hook forwarding every core wake to a drain gate's idle waiters.
pub(crate) struct GateIdleWake {
  notify: Rc<Notify>,
  _guard: Option<WakeHookGuard>,
}

impl GateIdleWake {
  /// Registers a gate progress notifier that fires after every core park.
  pub(crate) fn register(gate: &DrainGate) -> Self {
    let notify = Rc::new(Notify::new());
    let hook_notify = Rc::clone(&notify);
    let hook_gate = gate.clone();
    let guard = try_register_wake_hook(Rc::new(move || {
      hook_gate.notify_idle_progress();
      hook_notify.notify_one();
    }))
    .ok()
    .map(WakeHookGuard);
    Self {
      notify,
      _guard: guard,
    }
  }

  /// Waits for the next forwarded core wake.
  pub(crate) async fn wait(&self) {
    self.notify.notified().await;
  }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct AllocActivity {
  generic: u64,
  extends: u64,
  pages_fresh: u64,
  pages_retired: u64,
  segments: u64,
  segments_freed: u64,
  large_allocs: u64,
  huge_allocs: u64,
  realloc_in_place: u64,
  realloc_moved: u64,
  reclaims: u64,
  purges: u64,
  allocs: u64,
  frees: u64,
  delayed_frees: u64,
}

impl AllocActivity {
  fn from_stats(s: &Stats) -> Self {
    Self {
      generic: s.generic,
      extends: s.extends,
      pages_fresh: s.pages_fresh,
      pages_retired: s.pages_retired,
      segments: s.segments,
      segments_freed: s.segments_freed,
      large_allocs: s.large_allocs,
      huge_allocs: s.huge_allocs,
      realloc_in_place: s.realloc_in_place,
      realloc_moved: s.realloc_moved,
      reclaims: s.reclaims,
      purges: s.purges,
      allocs: s.allocs,
      frees: s.frees,
      delayed_frees: s.delayed_frees,
    }
  }

  fn capture() -> Self {
    let cur = stats();
    Self::from_stats(&cur)
  }
}

fn has_pending_heap_work() -> bool {
  let hb = heap_box_fast();
  if hb.is_null() {
    return false;
  }
  // SAFETY: `heap_box_fast()` returns either this thread's live `HeapBox` or
  // the static `EMPTY_HEAP_BOX` sentinel; we perform atomic/raw reads only
  // without forming `&mut`, and `heap` is mutated solely by this owning thread.
  unsafe {
    let has_delayed = (*hb).delayed.head.load(Ordering::Relaxed) != 0;
    let heap_ptr = (*hb).heap.get();
    let has_large_cache = !(*heap_ptr).large_cache.is_null();
    has_delayed || has_large_cache
  }
}

/// Core-local reclaim state driving `rusty_alloc` page collection after I/O wakes.
pub(crate) struct AllocatorReclaim {
  pending_ticks: Cell<u8>,
  last_purges: Cell<u64>,
  last_freed: Cell<u64>,
  last_activity: Cell<AllocActivity>,
  last_reclaim_ns: Cell<u64>,
}

impl AllocatorReclaim {
  fn has_alloc_activity(&self) -> bool {
    AllocActivity::capture() != self.last_activity.get()
  }

  fn on_post_park_wake(&self, now_ns: Option<u64>) {
    // Only external wakes (`pending_ticks == 0` or early wake before the next
    // reclaim deadline), observed allocator activity, or pending delayed/large
    // frees arm a new reclaim pass; a scheduled 1 Hz timer wake decays to 0.
    let early_wake = now_ns.is_some_and(|now| {
      now
        < self
          .last_reclaim_ns
          .get()
          .saturating_add(RECLAIM_INTERVAL_NS)
    });
    if self.pending_ticks.get() == 0
      || early_wake
      || self.has_alloc_activity()
      || has_pending_heap_work()
    {
      self.pending_ticks.set(2);
    }
  }
}

impl ReclaimHook for AllocatorReclaim {
  fn on_reclaim(&self, now_ns: u64) {
    self.last_reclaim_ns.set(now_ns);
    let force = ABANDONED_COUNT.load(Ordering::Relaxed) > 0;
    collect(force);
    let cur = stats();
    let grew = cur.purges > self.last_purges.get() || cur.segments_freed > self.last_freed.get();
    self.last_purges.set(cur.purges);
    self.last_freed.set(cur.segments_freed);
    self.last_activity.set(AllocActivity::from_stats(&cur));
    if grew {
      self.pending_ticks.set(2);
    } else {
      self
        .pending_ticks
        .set(self.pending_ticks.get().saturating_sub(1));
    }
  }

  fn has_reclaim(&self) -> bool {
    self.pending_ticks.get() > 0
      || self.has_alloc_activity()
      || has_pending_heap_work()
      || ABANDONED_COUNT.load(Ordering::Relaxed) > 0
  }
}

/// RAII guard mounting [`AllocatorReclaim`] and its post-park wake hook on the active core.
pub(crate) struct AllocReclaimGuard {
  _reclaim: ReclaimSlot,
  _wake: Option<WakeHookGuard>,
  _state: Rc<AllocatorReclaim>,
}

impl AllocReclaimGuard {
  /// Registers allocator reclamation and its post-park wake tap on the current core.
  #[must_use]
  pub(crate) fn register() -> Self {
    let init = stats();
    let init_now_ns = try_cached_now_ns()
      .or_else(|| try_now_ns().ok())
      .unwrap_or(0);
    let state = Rc::new(AllocatorReclaim {
      pending_ticks: Cell::new(0),
      last_purges: Cell::new(init.purges),
      last_freed: Cell::new(init.segments_freed),
      last_activity: Cell::new(AllocActivity::from_stats(&init)),
      last_reclaim_ns: Cell::new(init_now_ns),
    });
    let reclaim = ReclaimSlot::new();
    let hook: Rc<dyn ReclaimHook> = Rc::new(WeakReclaim::new(&state));
    let _ = reclaim.arm(hook);
    let wake_state = Rc::downgrade(&state);
    let wake = try_register_wake_hook(Rc::new(move || {
      if let Some(st) = wake_state.upgrade() {
        st.on_post_park_wake(try_cached_now_ns());
      }
    }))
    .ok()
    .map(WakeHookGuard);
    // Snapshot after registration allocations so `register()` itself does not
    // look like fresh user heap activity on an idle core.
    let settled = stats();
    state.last_purges.set(settled.purges);
    state.last_freed.set(settled.segments_freed);
    state.last_activity.set(AllocActivity::from_stats(&settled));
    Self {
      _reclaim: reclaim,
      _wake: wake,
      _state: state,
    }
  }
}
