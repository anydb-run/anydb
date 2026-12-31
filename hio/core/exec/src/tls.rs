//! Core-local state of the scheduler, unified behind one slot interface.
//!
//! The executor keeps every hot value on one thread: the identifier sources,
//! the entry stack of entered contexts, the idle cache of size-class task
//! blocks and the cooperative preemption slice. On the host all of it lives in
//! one `std::thread_local!` value; on a bare target the platform registers a
//! callback that names the running core and hands out that core's static slot,
//! which mirrors the per-core data mechanism of kernels such as ArceOS.
//!
//! When no bare hook is registered, the module falls back to one built-in static
//! slot owned by core `0`, so a single-core firmware and the crate's own tests
//! work without any platform glue.
//!
//! The two accessors are the only way the rest of the crate reaches this state:
//! [`with_state`] borrows it for the duration of a closure and reports `None`
//! once a host thread started tearing its locals down, which is the situation
//! the fallible owner-identifier lookup has always tolerated.

#[cfg(not(feature = "std"))]
use alloc::boxed::Box;
use alloc::vec::Vec;
use core::{
  cell::{Cell, RefCell},
  ptr::NonNull,
};

#[cfg(not(feature = "std"))]
use hio_queue::RetireSlot;
use hio_trait::CoreId;

use crate::{
  portable::abort_on_overflow,
  queue::CoreInner,
  sched::PreemptState,
  slab::LocalPool,
  task::{TaskHdr, next_owner_id},
};

/// One context identifier together with its raw context pointer.
type CtxEntry = (u32, NonNull<CoreInner>);

/// One entry guard together with the context it entered.
type EnterEntry = (u64, NonNull<CoreInner>);

/// Every value the scheduler keeps per core thread.
///
/// A single value keeps the host thread-local registry to one entry and gives a
/// bare platform one static slot to publish per core.
pub(crate) struct ExecTlsState {
  /// Source of the next context identifier on this core.
  next_ctx_id: Cell<u32>,
  /// Source of the next entry guard identifier on this core.
  next_guard_id: Cell<u64>,
  /// Live entry guards in entry order.
  entry_stack: RefCell<Vec<EnterEntry>>,
  /// Fast-path cache of the innermost entered context.
  core_ctx: Cell<Option<NonNull<CoreInner>>>,
  /// Every live context of this core, reachable by identifier.
  core_map: RefCell<Vec<CtxEntry>>,
  /// Owner identifier of this thread, or `0` before the first lookup.
  owner_id: Cell<u64>,
  /// Core identifier registered for this thread, if any.
  core_id: Cell<Option<CoreId>>,
  /// Task whose future is being polled right now on this thread.
  cur_task: Cell<Option<NonNull<TaskHdr>>>,
  /// Free lists of the size-class task blocks owned by this thread.
  local_pool: LocalPool,
  /// Cooperative time-slice preemption state of this thread.
  preempt: PreemptState,
}

impl ExecTlsState {
  /// Creates the state of a fresh core thread.
  #[inline]
  const fn new() -> Self {
    Self {
      next_ctx_id: Cell::new(1),
      next_guard_id: Cell::new(1),
      entry_stack: RefCell::new(Vec::new()),
      core_ctx: Cell::new(None),
      core_map: RefCell::new(Vec::new()),
      owner_id: Cell::new(0),
      core_id: Cell::new(None),
      cur_task: Cell::new(None),
      local_pool: LocalPool::new(),
      preempt: PreemptState::new(),
    }
  }

  /// Returns the identifier of this core thread, allocating it on first use.
  #[inline]
  fn owner_id(&self) -> u64 {
    let id = self.owner_id.get();
    if id != 0 {
      return id;
    }
    let id = next_owner_id();
    self.owner_id.set(id);
    id
  }

  /// Allocates the next context identifier of this thread.
  ///
  /// The counter aborts instead of wrapping: a reused identifier would make a
  /// task of a dead context resolve to the wrong owner and be dropped.
  #[inline]
  pub(crate) fn next_ctx_id(&self) -> u32 {
    let cur = self.next_ctx_id.get();
    let Some(next) = cur.checked_add(1) else {
      abort_on_overflow();
    };
    self.next_ctx_id.set(next);
    cur
  }

  /// Allocates the next entry guard identifier of this thread.
  #[inline]
  pub(crate) fn next_guard_id(&self) -> u64 {
    take_next(&self.next_guard_id)
  }

  /// Borrows the live entry guards of this thread.
  #[inline]
  pub(crate) fn entry_stack(&self) -> &RefCell<Vec<EnterEntry>> {
    &self.entry_stack
  }

  /// Borrows the innermost entered context cache.
  #[inline]
  pub(crate) fn core_ctx(&self) -> &Cell<Option<NonNull<CoreInner>>> {
    &self.core_ctx
  }

  /// Borrows the identifier map of every live context of this thread.
  #[inline]
  pub(crate) fn core_map(&self) -> &RefCell<Vec<CtxEntry>> {
    &self.core_map
  }

  /// Borrows the current polled task slot.
  #[inline]
  pub(crate) fn cur_task(&self) -> &Cell<Option<NonNull<TaskHdr>>> {
    &self.cur_task
  }

  /// Borrows the free lists of size-class task blocks.
  #[inline]
  pub(crate) fn local_pool(&self) -> &LocalPool {
    &self.local_pool
  }

  /// Borrows the cooperative preemption state.
  #[inline]
  pub(crate) fn preempt(&self) -> &PreemptState {
    &self.preempt
  }
}

/// Takes the current value of `cell` and advances it, skipping zero.
#[inline]
fn take_next(cell: &Cell<u64>) -> u64 {
  let cur = cell.get();
  let next = cur.wrapping_add(1);
  cell.set(if next == 0 { 1 } else { next });
  cur
}

/// Bare per-core slot published by the platform.
///
/// The slot is initialized on first access by the core that owns it and never
/// moves, so a firmware can place it in a static array indexed by core id.
#[cfg(any(not(feature = "std"), feature = "test-support"))]
pub struct BareCoreTlsSlot {
  /// State of the owning core, already initialized in static memory.
  state: ExecTlsState,
}

// SAFETY: the platform contract is that only the owning core ever reaches a
// slot, and every field is single-thread state. Publishing the slot in a static
// therefore never lets two cores share one `ExecTlsState`.
#[cfg(any(not(feature = "std"), feature = "test-support"))]
unsafe impl Sync for BareCoreTlsSlot {}

#[cfg(any(not(feature = "std"), feature = "test-support"))]
impl BareCoreTlsSlot {
  /// Creates the initialized state of one core in static memory.
  #[inline]
  pub const fn new() -> Self {
    Self {
      state: ExecTlsState::new(),
    }
  }

  /// Borrows the state of the owning core.
  #[inline]
  fn state(&self) -> &ExecTlsState {
    &self.state
  }
}

#[cfg(any(not(feature = "std"), feature = "test-support"))]
impl Default for BareCoreTlsSlot {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Runs `f` against the core-local state of the calling thread.
///
/// Returns `None` when the host thread already started tearing its locals down,
/// or when a bare platform hook hands out a null slot.
#[inline]
pub(crate) fn with_state<R>(f: impl FnOnce(&ExecTlsState) -> R) -> Option<R> {
  #[cfg(feature = "std")]
  {
    STATE.try_with(f).ok()
  }
  #[cfg(not(feature = "std"))]
  {
    let slot = bare_slot();
    if slot.is_null() {
      return None;
    }
    // SAFETY: `bare_slot` returns a live slot owned by the calling core, either
    // from the registered hook or from the single-core fallback.
    Some(f(unsafe { (*slot).state() }))
  }
}

/// Identifier of the calling thread, unique for the life of the process.
#[inline]
pub(crate) fn current_owner_id() -> u64 {
  with_state(ExecTlsState::owner_id).unwrap_or(0)
}

/// Identifier of the calling thread, or `None` once its locals are gone.
#[inline]
pub(crate) fn try_current_owner_id() -> Option<u64> {
  with_state(ExecTlsState::owner_id)
}

/// Task currently polled on this thread, if any.
#[inline]
pub(crate) fn current_polled_task() -> Option<NonNull<TaskHdr>> {
  with_state(|state| state.cur_task.get()).flatten()
}

/// Records the core identifier running on this thread.
#[inline]
pub fn set_current_core_id(id: Option<CoreId>) {
  let _ = with_state(|state| state.core_id.set(id));
}

/// Returns the core identifier recorded for this thread, if any.
#[inline]
pub fn current_core_id() -> Option<CoreId> {
  with_state(|state| state.core_id.get()).flatten()
}

#[cfg(feature = "std")]
std::thread_local! {
  /// State of one host thread.
  static STATE: ExecTlsState = const { ExecTlsState::new() };
}

/// Callback that names the running bare core and hands out its TLS slot.
#[cfg(any(not(feature = "std"), feature = "test-support"))]
#[derive(Clone, Copy)]
pub(crate) struct BareTlsHook {
  /// Returns the running core identifier.
  cur_core_id: fn() -> usize,
  /// Returns the slot owned by a core identifier.
  slot_of: fn(usize) -> *mut BareCoreTlsSlot,
}

/// Registered bare TLS hook, or empty while the built-in fallback is in use.
#[cfg(not(feature = "std"))]
static BARE_HOOK: RetireSlot<BareTlsHook> = RetireSlot::empty();

/// Built-in slot used when no platform hook was registered.
///
/// The fallback models a single-core bare target, so one static slot is enough
/// and no core identifier is needed.
#[cfg(not(feature = "std"))]
static FALLBACK_SLOT: BareCoreTlsSlot = BareCoreTlsSlot::new();

/// Registers the per-core TLS callbacks of a bare platform.
///
/// `cur_core_id` names the running core and `slot_of` returns that core's slot,
/// which the firmware must keep alive for the whole process. Registering again
/// replaces the previous callbacks.
#[cfg(not(feature = "std"))]
pub fn register_bare_tls_hook(
  cur_core_id: fn() -> usize,
  slot_of: fn(usize) -> *mut BareCoreTlsSlot,
) {
  let _ = BARE_HOOK.replace(Box::new(BareTlsHook {
    cur_core_id,
    slot_of,
  }));
}

/// Resolves the slot of the calling core from a registered hook or a fallback.
#[cfg(any(not(feature = "std"), feature = "test-support"))]
#[inline]
fn resolve_slot(hook: Option<BareTlsHook>, fallback: *mut BareCoreTlsSlot) -> *mut BareCoreTlsSlot {
  match hook {
    Some(hook) => (hook.slot_of)((hook.cur_core_id)()),
    None => fallback,
  }
}

/// Returns the bare TLS slot of the calling core.
#[cfg(not(feature = "std"))]
fn bare_slot() -> *mut BareCoreTlsSlot {
  // The fallback is only reachable without a platform hook, which is the
  // documented single-core configuration, and it is never written through the
  // returned pointer: the slot already holds its const-initialized state.
  let fallback = (&raw const FALLBACK_SLOT).cast_mut();
  let hook = BARE_HOOK.load();
  if hook.is_null() {
    return fallback;
  }
  // SAFETY: `RetireSlot::load` stays valid until the slot is closed or dropped,
  // and this static slot is never closed.
  resolve_slot(Some(unsafe { *hook }), fallback)
}

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub mod __test_tls {
  use super::{
    BareCoreTlsSlot, BareTlsHook, current_owner_id, resolve_slot, try_current_owner_id, with_state,
  };

  pub fn slot_next_ctx_id(slot: &BareCoreTlsSlot) -> u32 {
    slot.state().next_ctx_id()
  }

  pub fn slot_owner_id(slot: &BareCoreTlsSlot) -> u64 {
    slot.state().owner_id()
  }

  pub fn slot_clear_cur_and_owner(slot: &BareCoreTlsSlot) {
    slot.state().cur_task().set(None);
    slot.state().owner_id.set(0);
  }

  pub type HookPair = (fn() -> usize, fn(usize) -> *mut BareCoreTlsSlot);

  pub fn resolve(hook: Option<HookPair>, fallback: *mut BareCoreTlsSlot) -> *mut BareCoreTlsSlot {
    resolve_slot(
      hook.map(|(cur_core_id, slot_of)| BareTlsHook {
        cur_core_id,
        slot_of,
      }),
      fallback,
    )
  }

  pub fn check_with_state() {
    let id = with_state(|state| state.owner_id()).unwrap_or(0);
    assert_ne!(id, 0);
    assert_eq!(id, current_owner_id());
    assert_eq!(try_current_owner_id(), Some(id));
    let ctx = with_state(|state| state.next_ctx_id()).unwrap_or(0);
    let next = with_state(|state| state.core_ctx().get()).flatten();
    assert!(next.is_none());
    assert!(ctx >= 1);
  }
}
