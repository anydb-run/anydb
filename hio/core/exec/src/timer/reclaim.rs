//! 1 Hz reclaim-hook registry.

use alloc::{
  rc::{Rc, Weak},
  vec::Vec,
};
use core::{
  cell::{Cell, RefCell},
  marker::PhantomData,
};

use hio_slab::{GenSlab, ReadyKey, WeakHookList};
use hio_trait::ReclaimHook;

use super::entry::{try_register_reclaim, unregister_reclaim};
use crate::{ExecError, portable::guard_unwind};

/// Period of the idle-memory reclaim tick, in nanoseconds.
pub const RECLAIM_INTERVAL_NS: u64 = 1_000_000_000;

/// Handle of one registered reclaim hook.
///
/// The value records the context that accepted the registration together with
/// the encoded [`ReadyKey`] of the hook in that context's generation-tagged slot
/// table. An unregister therefore finds the entry in O(1), a stale handle can
/// never name a hook that reused the slot, and a slot that drops while another
/// context is entered still resolves its own owner.
///
/// The value is `!Send`: `ctx_id` is unique only within the owning thread, so a
/// handle moved to another thread would either miss the owner in that thread's
/// context map or collide with a local context of the same identifier.
///
/// ```compile_fail
/// fn need_send<T: Send>() {}
/// need_send::<hio_exec::ReclaimId>();
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ReclaimId {
  /// Context that accepted the registration.
  pub(crate) ctx_id: u32,
  /// Encoded slot key inside that context's hook table.
  pub(crate) key: ReadyKey,
  /// `ctx_id` is unique only within the owning thread.
  _marker: PhantomData<*mut ()>,
}

/// One executor registration owned by the value that needs the reclaim tick.
///
/// The slot keeps registration idempotent, records the handle a hook needs for
/// self-removal, and unregisters on drop. An owner that learns its target is
/// gone while the hook itself is still held by the executor calls
/// [`ReclaimSlot::disarm`], because the hook cannot be dropped while the
/// registry owns it.
///
/// # Thread affinity
///
/// A slot is `!Send + !Sync`: a [`ReclaimId`] only names a hook in the core
/// context that registered it, so moving the slot to another core is a compile
/// error.
///
/// ```compile_fail
/// fn need_send<T: Send>() {}
/// need_send::<hio_exec::ReclaimSlot>();
/// ```
pub struct ReclaimSlot {
  /// Handle of the successful registration.
  id: Cell<Option<ReclaimId>>,
  /// Keeps the slot on the core whose context owns the registration.
  _marker: PhantomData<*mut ()>,
}

impl ReclaimSlot {
  /// Builds an unarmed slot.
  #[inline]
  pub const fn new() -> Self {
    Self {
      id: Cell::new(None),
      _marker: PhantomData,
    }
  }

  /// Whether a hook is already registered.
  #[inline]
  pub fn is_armed(&self) -> bool {
    self.id.get().is_some()
  }

  /// Handle of the registered hook, when armed.
  #[inline]
  pub fn id(&self) -> Option<ReclaimId> {
    self.id.get()
  }

  /// Registers `hook` once on the entered core context.
  ///
  /// Later calls return the existing handle without touching the registry, so
  /// a request path can repeat the call on every lookup. The registration
  /// failure is returned unchanged; nothing is cached, so the next call retries
  /// it once a context is entered.
  pub fn arm(&self, hook: Rc<dyn ReclaimHook>) -> Result<ReclaimId, ExecError> {
    if let Some(id) = self.id.get() {
      return Ok(id);
    }
    let id = try_register_reclaim(hook)?;
    self.id.set(Some(id));
    Ok(id)
  }

  /// Records a handle registered through an [`Executor`](crate::Executor).
  ///
  /// An executor-owned registration does not pass through the context helper,
  /// so the caller hands the handle here to keep drop and self-removal working.
  #[inline]
  pub fn track(&self, id: ReclaimId) -> ReclaimId {
    self.id.set(Some(id));
    id
  }

  /// Removes the hook from its executor and returns whether one was armed.
  ///
  /// The hook is resolved through the owning context recorded in the handle, so
  /// no context needs to be entered. Once the owner is gone its `clear` already
  /// released every hook, so there is nothing left to remove.
  pub fn disarm(&self) -> bool {
    self.id.take().is_some_and(unregister_reclaim)
  }
}

impl Default for ReclaimSlot {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl Drop for ReclaimSlot {
  fn drop(&mut self) {
    // The handle names its owner, so dropping outside the drive loop still
    // removes the hook; a destroyed owner already released it in `clear`.
    if let Some(id) = self.id.take() {
      unregister_reclaim(id);
    }
  }
}

/// One registered hook paired with its generation-guarded slot key.
struct HookSlot<H: ?Sized> {
  key: Cell<ReadyKey>,
  hook: Rc<H>,
}

impl ReclaimHook for HookSlot<dyn ReclaimHook> {
  #[inline]
  fn on_reclaim(&self, now_ns: u64) {
    self.hook.on_reclaim(now_ns);
  }

  #[inline]
  fn has_reclaim(&self) -> bool {
    self.hook.has_reclaim()
  }

  #[inline]
  fn is_alive(&self) -> bool {
    self.hook.is_alive()
  }
}

/// Keyed slot storage paired with [`WeakHookList`] for reusable live-buffer
/// draining, dead-hook pruning, and reclaim-readiness checks.
struct WeakSlotStore<H: ?Sized> {
  slot_tbl: RefCell<GenSlab<Rc<HookSlot<H>>>>,
  hook_li: RefCell<WeakHookList<HookSlot<H>>>,
  /// Cached count of live registered slots for O(1) empty and no-hook fast paths.
  live_cnt: Cell<usize>,
  /// Nesting depth of the live snapshots held by a dispatch.
  drain_depth: Cell<usize>,
  /// Whether a removal during a snapshot still owes a compaction pass.
  compact_pending: Cell<bool>,
  /// Weak entries inspected by the compaction passes, for visit-budget tests.
  #[cfg(feature = "test-support")]
  unlink_visits: Cell<usize>,
}

impl<H: ?Sized> WeakSlotStore<H> {
  #[inline]
  fn new() -> Self {
    Self {
      slot_tbl: RefCell::new(GenSlab::new()),
      hook_li: RefCell::new(WeakHookList::new()),
      live_cnt: Cell::new(0),
      drain_depth: Cell::new(0),
      compact_pending: Cell::new(false),
      #[cfg(feature = "test-support")]
      unlink_visits: Cell::new(0),
    }
  }

  fn insert(&self, hook: Rc<H>) -> ReadyKey {
    let slot = Rc::new(HookSlot {
      key: Cell::new(ReadyKey::new(0, 0)),
      hook,
    });
    let key = self.slot_tbl.borrow_mut().insert(Rc::clone(&slot));
    self.live_cnt.set(self.live_cnt.get() + 1);
    slot.key.set(key);
    self.hook_li.borrow_mut().register_rc(&slot);
    key
  }

  fn remove(&self, key: ReadyKey) -> bool {
    let removed = self.slot_tbl.borrow_mut().remove(key);
    let was_removed = removed.is_some();
    if was_removed {
      self.live_cnt.set(self.live_cnt.get().saturating_sub(1));
    }
    // Drop the removed handle outside any borrow so a re-entrant `Drop`
    // cannot collide with `slot_tbl` or `hook_li`.
    drop(removed);
    if was_removed {
      self.compact_sparse();
    }
    was_removed
  }

  /// Drops stale weak entries once they outnumber the live slots, or once the
  /// live table is empty.
  ///
  /// A snapshot still in flight defers the pass to its outermost release, so
  /// unregistering inside a callback never rescans the weak table per removal.
  /// The table is walked once per halving of the live set, which keeps the
  /// visits of a whole batch unlink linear in the registered slots.
  fn compact_sparse(&self) {
    if self.drain_depth.get() != 0 {
      self.compact_pending.set(true);
      return;
    }
    let live_cnt = self.slot_tbl.borrow().len();
    let mut hook_li = self.hook_li.borrow_mut();
    if live_cnt != 0 && hook_li.len() <= live_cnt.saturating_mul(2) {
      return;
    }
    #[cfg(feature = "test-support")]
    self
      .unlink_visits
      .set(self.unlink_visits.get() + hook_li.len());
    hook_li.reclaim_idle();
  }

  #[inline]
  fn is_empty(&self) -> bool {
    self.live_cnt.get() == 0
  }

  #[cfg(feature = "test-support")]
  #[inline]
  fn len(&self) -> usize {
    self.slot_tbl.borrow().len()
  }

  #[cfg(feature = "test-support")]
  #[inline]
  fn unlink_visits(&self) -> usize {
    self.unlink_visits.get()
  }

  /// Visits every still-live registered hook via [`WeakHookList::take_live`],
  /// removing any slot for which `visit` returns `false`.
  fn for_each_live(&self, mut visit: impl FnMut(&H) -> bool) -> usize {
    let mut live_li = self.hook_li.borrow_mut().take_live();
    if live_li.is_empty() {
      self.hook_li.borrow_mut().give_back(live_li);
      return 0;
    }
    let depth = self.drain_depth.get();
    self.drain_depth.set(depth + 1);
    let guard = DrainGuard { store: self };
    let mut ran_cnt = 0;
    for slot in &live_li {
      let key = slot.key.get();
      if !self.slot_tbl.borrow().contains(key) {
        continue;
      }
      if !visit(&slot.hook) {
        let dead = self.slot_tbl.borrow_mut().remove(key);
        if dead.is_some() {
          self.live_cnt.set(self.live_cnt.get().saturating_sub(1));
        }
        drop(dead);
        // Deferred until the outermost snapshot release below.
        self.compact_sparse();
        continue;
      }
      ran_cnt += 1;
    }
    // Clear outside all borrows so dropping pruned `Rc` handles cannot
    // re-enter a borrowed table, then release the snapshot buffer.
    live_li.clear();
    self.hook_li.borrow_mut().give_back(live_li);
    drop(guard);
    ran_cnt
  }

  /// Removes every hook and releases `Rc` handles outside table borrows.
  fn clear(&self) {
    let mut drop_li = Vec::new();
    loop {
      {
        let mut slot_tbl = self.slot_tbl.borrow_mut();
        if slot_tbl.is_empty() {
          self.live_cnt.set(0);
          break;
        }
        drop_li.extend(slot_tbl.drain().map(|(_, slot)| slot));
        self.live_cnt.set(0);
      }
      self.hook_li.borrow_mut().clear();
      drop_li.clear();
    }
    self.hook_li.borrow_mut().clear();
  }
}

/// Balances the snapshot depth and flushes a compaction deferred by a removal
/// inside a callback, including when the callback unwinds.
struct DrainGuard<'a, H: ?Sized> {
  store: &'a WeakSlotStore<H>,
}

impl<H: ?Sized> Drop for DrainGuard<'_, H> {
  fn drop(&mut self) {
    let depth = self.store.drain_depth.get() - 1;
    self.store.drain_depth.set(depth);
    if depth == 0 && self.store.compact_pending.replace(false) {
      self.store.compact_sparse();
    }
  }
}

impl WeakSlotStore<dyn ReclaimHook> {
  #[inline]
  fn has_reclaim(&self) -> bool {
    // Short-circuit when no hooks are registered to avoid borrowing and scanning `hook_li`.
    if self.live_cnt.get() == 0 {
      return false;
    }
    self.hook_li.borrow().has_reclaim()
  }
}

/// Handle of one registered post-park wake hook.
///
/// The handle records the owning context id and slot key on this thread, so it
/// is `!Send`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WakeHookId {
  pub(crate) ctx_id: u32,
  pub(crate) key: ReadyKey,
  _marker: PhantomData<*mut ()>,
}

/// Hooks invoked immediately after a blocking reactor wait returns.
///
/// Unlike reclaim hooks, wake hooks never arm timers or wake intervals, so an
/// idle executor continues to park unbounded.
pub(crate) struct WakeHookList {
  ctx_id: u32,
  store: WeakSlotStore<dyn Fn()>,
  _marker: PhantomData<*mut ()>,
}

impl WakeHookList {
  #[inline]
  pub(crate) fn new(ctx_id: u32) -> Self {
    Self {
      ctx_id,
      store: WeakSlotStore::new(),
      _marker: PhantomData,
    }
  }

  pub(crate) fn register(&self, hook: Rc<dyn Fn()>) -> WakeHookId {
    WakeHookId {
      ctx_id: self.ctx_id,
      key: self.store.insert(hook),
      _marker: PhantomData,
    }
  }

  pub(crate) fn unregister(&self, key: ReadyKey) -> bool {
    self.store.remove(key)
  }

  pub(crate) fn fire(&self) -> usize {
    if self.store.is_empty() {
      return 0;
    }
    self.store.for_each_live(|hook| {
      let _ = guard_unwind(hook);
      true
    })
  }

  pub(crate) fn clear(&self) {
    self.store.clear();
  }
}

/// Hooks that run on the 1 Hz reclaim tick of one core.
pub struct ReclaimHookList {
  /// Context that owns every handle this list hands out.
  ctx_id: u32,
  /// Keyed slot storage backed by `hio_slab::WeakHookList`.
  store: WeakSlotStore<dyn ReclaimHook>,
  /// Clock reading of the last reclaim tick.
  last_reclaim_ns: Cell<u64>,
  /// Keeps the list `!Send + !Sync`.
  _marker: PhantomData<*mut ()>,
}

impl ReclaimHookList {
  /// Creates the list of `ctx_id` whose first tick is due one interval after `origin_ns`.
  #[inline]
  pub fn new(origin_ns: u64, ctx_id: u32) -> Self {
    Self {
      ctx_id,
      store: WeakSlotStore::new(),
      last_reclaim_ns: Cell::new(origin_ns),
      _marker: PhantomData,
    }
  }

  /// Registers `hook` and returns its handle.
  pub fn register(&self, hook: Rc<dyn ReclaimHook>, now_ns: u64) -> ReclaimId {
    if self.store.is_empty() {
      self.last_reclaim_ns.set(now_ns);
    }
    ReclaimId {
      ctx_id: self.ctx_id,
      key: self.store.insert(hook),
      _marker: PhantomData,
    }
  }

  /// Removes the hook named by `key`.
  pub(crate) fn unregister(&self, key: ReadyKey) -> bool {
    self.store.remove(key)
  }

  /// Number of hook slots currently held in the registry.
  #[cfg(feature = "test-support")]
  #[inline]
  pub fn len(&self) -> usize {
    self.store.len()
  }

  /// Removes the hook named by `id`, reporting whether one was armed.
  ///
  /// Test-only entry point that unlinks a hook without entering a context.
  ///
  /// # Panics
  ///
  /// Panics when `id` belongs to another list.
  #[cfg(feature = "test-support")]
  #[track_caller]
  pub fn unregister_id(&self, id: ReclaimId) -> bool {
    assert_eq!(
      id.ctx_id, self.ctx_id,
      "reclaim id belongs to another hook list",
    );
    self.unregister(id.key)
  }

  /// Weak entries inspected by the compaction passes so far.
  #[cfg(feature = "test-support")]
  #[inline]
  pub fn unlink_visits(&self) -> usize {
    self.store.unlink_visits()
  }

  /// Whether no reclaim hooks are registered.
  #[cfg(feature = "test-support")]
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.store.is_empty()
  }

  /// Cached-path alias for [`Self::has_active`].
  #[inline]
  pub(crate) fn has_active_cached(&self) -> bool {
    self.has_active()
  }

  /// Whether at least one live registered hook currently reports [`ReclaimHook::has_reclaim`].
  #[inline]
  pub(crate) fn has_active(&self) -> bool {
    self.store.has_reclaim()
  }

  /// Nanosecond deadline of the next reclaim tick for `next_wakeup_ns`.
  #[inline]
  pub(crate) fn next_reclaim_ns_cached(&self) -> Option<u64> {
    self.next_reclaim_ns()
  }

  /// Nanosecond deadline of the next reclaim tick, or `None` when no live
  /// registered hook has reclaimable work or the interval overflows the clock.
  pub fn next_reclaim_ns(&self) -> Option<u64> {
    if !self.has_active() {
      return None;
    }
    self.last_reclaim_ns.get().checked_add(RECLAIM_INTERVAL_NS)
  }

  /// Runs every live hook when a full interval passed since the last tick,
  /// pruning entries whose [`ReclaimHook::is_alive`] now returns `false`.
  ///
  /// A clock at `u64::MAX` has no next interval, so an overflow reports no due
  /// tick instead of firing the hooks on every turn.
  pub fn run_due(&self, now_ns: u64) -> usize {
    let Some(due) = self.last_reclaim_ns.get().checked_add(RECLAIM_INTERVAL_NS) else {
      return 0;
    };
    if now_ns < due {
      return 0;
    }
    self.last_reclaim_ns.set(now_ns);
    self.store.for_each_live(|hook| {
      if !hook.is_alive() {
        return false;
      }
      let _ = guard_unwind(|| hook.on_reclaim(now_ns));
      true
    })
  }

  /// Removes every hook, releasing them after the borrow ended.
  pub fn clear(&self) {
    self.store.clear();
  }
}

/// [`ReclaimHook`] that only keeps its owner alive weakly.
///
/// Downstream pools and caches register this wrapper instead of a strong `Rc`
/// clone, so the executor's 1 Hz tick never extends the lifetime of an owner a
/// caller already dropped. An upgrade per tick is the whole cost; once the owner
/// is gone [`ReclaimHook::is_alive`] and [`ReclaimHook::has_reclaim`] both
/// report `false`, so an otherwise idle loop parks unbounded and the next
/// reclaim sweep unlinks the dead slot automatically.
///
/// The wrapper is `!Send + !Sync` like the hook list it belongs to, because the
/// owner is an `Rc` bound to one core.
pub struct WeakReclaim<T: ?Sized> {
  /// Owner upgraded for every reclaim tick.
  target: Weak<T>,
}

impl<T: ?Sized> WeakReclaim<T> {
  /// Wraps `target` without keeping it alive.
  #[inline]
  pub fn new(target: &Rc<T>) -> Self {
    Self {
      target: Rc::downgrade(target),
    }
  }

  /// Whether the owner is still alive.
  #[inline]
  pub fn is_alive(&self) -> bool {
    self.target.strong_count() > 0
  }
}

impl<T: ReclaimHook + ?Sized> ReclaimHook for WeakReclaim<T> {
  #[inline]
  fn on_reclaim(&self, now_ns: u64) {
    if let Some(target) = self.target.upgrade() {
      target.on_reclaim(now_ns);
    }
  }

  #[inline]
  fn has_reclaim(&self) -> bool {
    self
      .target
      .upgrade()
      .is_some_and(|target| target.has_reclaim())
  }

  #[inline]
  fn is_alive(&self) -> bool {
    WeakReclaim::is_alive(self)
  }
}

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub mod __test_reclaim {
  pub use super::ReclaimHookList;
}
