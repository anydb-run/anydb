//! Cold ticket inbox shared with remote producers.
//!
//! Everything that needs a lock, an atomic flag or a shared owner is confined to
//! this module, so the waker hot path above never names a synchronization type.

#![expect(
  clippy::disallowed_types,
  reason = "the ticket inbox, its recycled pool and retired hooks are the only state shared across cores"
)]

use alloc::{boxed::Box, sync::Arc, vec::Vec};
use core::{
  marker::PhantomData,
  mem,
  ptr::NonNull,
  sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

use hio_queue::{Backoff, MpscSeg, RawQueue, RetireSlot, barrier};
use hio_trait::{DropReturn, DropTicket, RemoteWake, WakeSink};

use crate::{cold_mutex::ColdMutex, portable::guard_unwind, tls::current_core_id};

/// Operations of one concrete [`RemoteWake`] type.
struct WakeHookVtable {
  /// Signals the owner loop.
  wake: unsafe fn(NonNull<()>),
  /// Adds one strong reference to the payload.
  clone: unsafe fn(NonNull<()>) -> NonNull<()>,
  /// Releases one strong reference of the payload.
  drop: unsafe fn(NonNull<()>),
}

/// Signals the loop of `W`.
///
/// # Safety
///
/// `data` must be a payload produced by `WakeHook::new::<W>` whose strong
/// reference is still alive.
unsafe fn hook_wake<W: RemoteWake>(data: NonNull<()>) {
  // SAFETY: the payload is a live `W`; the hook owns one strong reference.
  let wake = unsafe { &*data.as_ptr().cast::<W>() };
  let res = match current_core_id() {
    Some(src_core) => wake.wake_from_core(src_core),
    None => wake.wake(),
  };
  debug_assert!(res.is_ok(), "remote wake hook failed: {res:?}");
}

/// Adds one strong reference to the payload of `W`.
///
/// # Safety
///
/// `data` must be a live payload produced by `WakeHook::new::<W>`.
unsafe fn hook_clone<W: RemoteWake>(data: NonNull<()>) -> NonNull<()> {
  // SAFETY: the payload is a live `W` behind an `Arc`, and the new hook takes
  // over the strong reference added here.
  unsafe { Arc::increment_strong_count(data.as_ptr().cast::<W>()) };
  data
}

/// Releases one strong reference of the payload of `W`.
///
/// # Safety
///
/// `data` must be a payload produced by `WakeHook::new::<W>`, and the caller
/// must own exactly one strong reference of it.
unsafe fn hook_drop<W: RemoteWake>(data: NonNull<()>) {
  // SAFETY: the hook owned one strong reference of the payload.
  drop(unsafe { Arc::from_raw(data.as_ptr().cast::<W>()) });
}

/// Monomorphized operation table, one static per `RemoteWake` type.
struct HookTable<W>(PhantomData<fn() -> W>);

impl<W: RemoteWake> HookTable<W> {
  /// Operations of `W`.
  const TABLE: &'static WakeHookVtable = &WakeHookVtable {
    wake: hook_wake::<W>,
    clone: hook_clone::<W>,
    drop: hook_drop::<W>,
  };
}

/// Shared wake source of one owner loop, erased without `dyn`.
///
/// The hook owns one strong reference of the wrapped value, so it can be
/// cloned into every producer and dropped on any thread. Blocking workers
/// keep a copy to signal the loop that a result is ready.
pub(crate) struct WakeHook {
  /// Payload of the concrete `RemoteWake` value.
  data: NonNull<()>,
  /// Operations of that concrete type.
  vtable: &'static WakeHookVtable,
}

impl WakeHook {
  /// Wraps `wake` into a hook usable from any thread.
  pub(crate) fn new<W: RemoteWake>(wake: W) -> Self {
    let raw = Arc::into_raw(Arc::new(wake));
    Self {
      // SAFETY: `Arc::into_raw` never returns a null pointer.
      data: unsafe { NonNull::new_unchecked(raw.cast_mut()).cast::<()>() },
      vtable: HookTable::<W>::TABLE,
    }
  }

  /// Signals the owner loop.
  pub(crate) fn wake(&self) {
    // SAFETY: the hook owns one strong reference of its payload.
    unsafe { (self.vtable.wake)(self.data) };
  }
}

impl Clone for WakeHook {
  fn clone(&self) -> Self {
    Self {
      // SAFETY: the clone owns the strong reference added by the table.
      data: unsafe { (self.vtable.clone)(self.data) },
      vtable: self.vtable,
    }
  }
}

impl Drop for WakeHook {
  fn drop(&mut self) {
    // SAFETY: the hook owns exactly one strong reference of its payload.
    unsafe { (self.vtable.drop)(self.data) };
  }
}

// SAFETY: the payload is an `Arc` of a `RemoteWake`, which is `Send + Sync`,
// and the table is a shared static of function pointers.
unsafe impl Send for WakeHook {}

// SAFETY: every operation reaches the payload through the `Arc` that the
// `RemoteWake` contract makes thread safe.
unsafe impl Sync for WakeHook {}

/// Replaceable wake hook with retire-then-free lifetime management.
///
/// A replaced hook stays boxed until the owner closes the slot, because a
/// remote thread may already hold its pointer. [`Self::wake`] counts itself
/// in `user`, so [`Self::close`] waits for every caller before unboxing the
/// hooks it returns.
pub(crate) struct WakeHookSlot {
  /// Current hook and every replaced one, kept alive for a concurrent caller.
  hook: RetireSlot<WakeHook>,
  /// Set once the slot refuses new hook calls.
  closed: AtomicBool,
  /// Threads currently inside [`Self::wake`].
  user: AtomicUsize,
}

impl WakeHookSlot {
  /// Builds an empty slot that refuses nothing and signals nothing.
  pub(crate) fn empty() -> Self {
    Self {
      hook: RetireSlot::empty(),
      closed: AtomicBool::new(false),
      user: AtomicUsize::new(0),
    }
  }

  /// Builds an open slot owning `hook`.
  pub(crate) fn new(hook: WakeHook) -> Self {
    Self {
      hook: RetireSlot::new(Box::new(hook)),
      closed: AtomicBool::new(false),
      user: AtomicUsize::new(0),
    }
  }

  /// Publishes `hook`, retires the replaced one, and returns the new pointer.
  pub(crate) fn replace(&self, hook: WakeHook) -> *mut WakeHook {
    self.hook.replace(Box::new(hook))
  }

  /// Signals the current hook if this call must wake the loop.
  ///
  /// The user counter keeps the box alive while this call reads its pointer:
  /// the increment precedes the closed check and both use `SeqCst`, so a
  /// close either observes this call and waits for the decrement, or this
  /// call sees the closed flag and never touches the hook. A panicking hook
  /// must not unwind through a raw waker vtable, so it is contained.
  pub(crate) fn wake(&self) {
    self.user.fetch_add(1, Ordering::SeqCst);
    if self.closed.load(Ordering::SeqCst) {
      self.user.fetch_sub(1, Ordering::SeqCst);
      return;
    }
    let hook = self.hook.load();
    if !hook.is_null() {
      // SAFETY: the slot keeps the box alive until every user left.
      let hook = unsafe { &*hook };
      let _ = guard_unwind(|| hook.wake());
    }
    // The closing thread waits with a SeqCst load, so a Release decrement is
    // enough to make this call's hook access visible to the teardown.
    self.user.fetch_sub(1, Ordering::Release);
  }

  /// Signals the current hook when the caller already keeps its box alive.
  ///
  /// The ticket inbox holds a counted sender slot over this call, so the
  /// owner cannot close and free the box until that sender releases. The call
  /// therefore skips the `user` counter and the closed check that
  /// [`Self::wake`] needs for a foreign thread without such a guarantee, and
  /// keeps the producer-side probe a single `Acquire` load.
  ///
  /// # Safety
  ///
  /// The caller must hold a lifetime guarantee that keeps the slot open and
  /// the current hook box allocated for the whole call.
  pub(crate) unsafe fn wake_unguarded(&self) {
    let hook = self.hook.load();
    if !hook.is_null() {
      // SAFETY: forwarded from this function's contract.
      let hook = unsafe { &*hook };
      let _ = guard_unwind(|| hook.wake());
    }
  }

  /// Closes the slot and returns every hook still reachable from a caller.
  ///
  /// The hooks leave their boxes here: the boxes only existed to keep the
  /// addresses stable while a caller could still load them, so this waits for
  /// every caller already inside [`Self::wake`] before unboxing. A caller stuck
  /// in user code keeps its slot counted, so the wait is bounded and the boxes
  /// are leaked instead of unboxed; `None` then reports that teardown must not
  /// recycle the slot.
  pub(crate) fn close(&self) -> Option<Vec<WakeHook>> {
    self.closed.store(true, Ordering::SeqCst);
    let hook_li = self.hook.close();
    if !self.wait_idle() {
      // A caller may still hold one of these box pointers, so leaking keeps it
      // from touching freed memory.
      mem::forget(hook_li);
      return None;
    }
    Some(hook_li.into_iter().map(|hook| *hook).collect())
  }

  /// Closes the slot when no `wake()` caller can still hold a hook pointer.
  ///
  /// The inbox hook is only reached through [`Self::wake_unguarded`], whose
  /// callers are counted by `SENDER_MASK`; the drain queue waits for that count
  /// to reach zero before calling this, so the retired boxes can be unboxed
  /// immediately instead of waiting on the `user` counter that only
  /// [`Self::wake`] raises.
  pub(crate) fn close_retired(&self) -> Vec<WakeHook> {
    self.closed.store(true, Ordering::SeqCst);
    self.hook.close().into_iter().map(|hook| *hook).collect()
  }

  /// Waits a bounded number of steps for every caller inside [`Self::wake`].
  ///
  /// Returns `true` when the counter reached zero. The same finite budget as
  /// the sender wait keeps a stuck user hook from hanging executor teardown.
  fn wait_idle(&self) -> bool {
    let mut backoff = Backoff::new();
    for _ in 0..SENDER_WAIT_STEP {
      if self.user.load(Ordering::SeqCst) == 0 {
        return true;
      }
      backoff.snooze();
    }
    false
  }

  /// Reopens a closed slot for a recycled owner generation.
  pub(crate) fn reuse(&self) {
    self.closed.store(false, Ordering::Release);
  }
}

/// Bit marking that the owner sink has dropped and refuses new tickets.
const CLOSED_BIT: u64 = 1 << 0;

/// Bit marking that at least one remote ticket or wake edge is pending.
const PENDING_BIT: u64 = 1 << 1;

/// Mask of state flag bits inside [`WakeInbox::state`].
const STATE_FLAG_MASK: u64 = CLOSED_BIT | PENDING_BIT;

/// Unit added per active remote producer inside `send_ticket`.
const SENDER_UNIT: u64 = 1 << 2;

/// Shift of the owner generation in [`WakeInbox::state`].
const GEN_SHIFT: u32 = 32;

/// Unit added per owner generation recycle inside `inbox_recycle`.
const GEN_UNIT: u64 = 1 << GEN_SHIFT;

/// Mask of the low word holding the flags and the active-sender count.
const LOW_MASK: u64 = u32::MAX as u64;

/// Mask of the active-sender count bits inside [`WakeInbox::state`].
const SENDER_MASK: u64 = LOW_MASK & !STATE_FLAG_MASK;

/// Snooze steps [`WakeDrainQueue::drop`] grants a straggling producer.
///
/// A producer counts itself in `WakeInbox::state` around the push and the hook
/// call, so teardown normally observes zero on its first probe. Each step spins
/// first and then yields the thread, so the budget only matters for a producer
/// that was descheduled inside a user wake hook; it is finite so that a stuck
/// hook cannot block the teardown of the whole executor.
const SENDER_WAIT_STEP: u32 = 1 << 10;

/// Cold lock-free ticket queue shared by the owner and remote producers.
///
/// An inbox is handed out from [`INBOX_POOL`] and returned there when its
/// context drops, so the allocation is immortal: a task or waker that outlives
/// its context keeps a pointer into memory that stays valid and only finds a
/// newer generation, which makes its ticket come back as an error instead of
/// reaching a recycled owner. This keeps a spawned task free of any reference
/// count while removing the registry lookup from the ticket path.
pub(crate) struct WakeInbox {
  /// Owner generation in the high word, flags and active-sender count in the
  /// low word, so one RMW validates both the generation and the flags.
  state: AtomicU64,
  /// Lock-free MPSC segmented ticket queue drained only on the owner thread.
  ticket_queue: MpscSeg<DropTicket>,
  /// Loop wake hook signalled on empty-to-pending transitions.
  ///
  /// A producer loads it without a lock and never races the owner's
  /// replacement; the slot retires a replaced hook until the inbox closes.
  hook: WakeHookSlot,
}

// SAFETY: every field is either atomic, a lock-free queue or a cold lock, and
// a `&'static WakeInbox` only grants the shared operations those types
// already permit.
unsafe impl Sync for WakeInbox {}

impl WakeInbox {
  /// Builds an empty inbox of generation one.
  fn new() -> Self {
    Self {
      state: AtomicU64::new(GEN_UNIT),
      ticket_queue: MpscSeg::new(),
      hook: WakeHookSlot::empty(),
    }
  }

  /// Sends one ticket on behalf of the owner generation `epoch`.
  pub(crate) fn send_ticket(&self, epoch: u32, ticket: DropTicket) -> Result<(), DropTicket> {
    let prev = self.state.fetch_add(SENDER_UNIT, Ordering::Acquire);
    if (prev & CLOSED_BIT) != 0 || (prev >> GEN_SHIFT) as u32 != epoch {
      self.state.fetch_sub(SENDER_UNIT, Ordering::Release);
      return Err(ticket);
    }
    self.ticket_queue.push(ticket);
    // Publish the pushed ticket with one sequentially consistent RMW. The
    // owner clears `PENDING_BIT` with the matching SeqCst RMW before it pops,
    // so whichever of the two runs second in the SeqCst total order observes
    // the other: either the owner sees this ticket or this call sees the bit
    // clear and fires the wake hook itself. No process-wide barrier and no
    // `SYS_membarrier` IPI is involved, so a cross-core wakeup costs no kernel
    // call at all.
    let prev_state = self.state.fetch_or(PENDING_BIT, Ordering::SeqCst);
    // The sender stays counted until the hook call returned, so the owner
    // never frees the hook box this call is about to invoke.
    if (prev_state & PENDING_BIT) == 0 && (prev_state & CLOSED_BIT) == 0 {
      // SAFETY: this producer stays counted in `state` until the call
      // returns, and the owner closes the slot only after it observed the
      // sender count reach zero.
      unsafe { self.hook.wake_unguarded() };
    }
    self.state.fetch_sub(SENDER_UNIT, Ordering::Release);
    Ok(())
  }
}

/// Free list of recycled inboxes, reachable from a static root.
///
/// The pool never returns an inbox to the allocator, which is what makes a
/// stale task pointer safe to inspect: it either names a live owner generation
/// or a generation that no longer matches. The amount retained is bounded by
/// the peak number of live contexts, not by the number of contexts created.
struct InboxPool {
  /// Inboxes waiting for their next owner.
  free_li: ColdMutex<Vec<&'static WakeInbox>>,
}

impl InboxPool {
  /// Builds an empty pool; tests use a private one to stay hermetic.
  const fn new() -> Self {
    Self {
      free_li: ColdMutex::new(Vec::new()),
    }
  }
}

/// Recycled inboxes of every thread.
static INBOX_POOL: InboxPool = InboxPool::new();

/// Takes one inbox from `pool`, or leaks a fresh one, and returns its
/// generation.
fn inbox_acquire(pool: &InboxPool) -> (&'static WakeInbox, u32) {
  let recycled = pool.free_li.lock().pop();
  let inbox = match recycled {
    Some(inbox) => inbox,
    // SAFETY: the pool owns every inbox for the life of the process, so the
    // static reference never dangles.
    None => Box::leak(Box::new(WakeInbox::new())),
  };
  let epoch = (inbox.state.load(Ordering::Acquire) >> GEN_SHIFT) as u32;
  debug_assert_ne!(epoch, 0, "an inbox generation is never zero");
  (inbox, epoch)
}

/// Retires `inbox` into `pool` and makes room for a new owner generation.
fn inbox_recycle(pool: &InboxPool, inbox: &'static WakeInbox) {
  // A wrapping generation skips zero, which is reserved for "no owner".
  let prev = inbox.state.fetch_add(GEN_UNIT, Ordering::AcqRel);
  if (prev >> GEN_SHIFT) as u32 == u32::MAX {
    inbox.state.fetch_add(GEN_UNIT, Ordering::Release);
  }
  // Clear only this generation's flags. A producer rejected by `CLOSED_BIT`
  // may still be between its `fetch_add` and `fetch_sub` of `SENDER_UNIT`, so
  // its decrement must land on the count it incremented instead of on a zeroed
  // word that would wrap to `usize::MAX`. A count left for the next owner
  // truthfully reads as "a producer is in flight" and returns to zero when the
  // decrement lands, while a zeroed word would wrap and never settle.
  inbox.state.fetch_and(!STATE_FLAG_MASK, Ordering::Release);
  inbox.hook.reuse();
  pool.free_li.lock().push(inbox);
}

/// Producer handle used by a remote thread to return a ticket.
#[derive(Clone, Copy)]
pub struct WakeReturn {
  /// Immortal inbox of the owner generation.
  inbox: &'static WakeInbox,
  /// Generation of that owner.
  epoch: u32,
}

impl DropReturn for WakeReturn {
  #[inline]
  fn send_ticket(&self, ticket: DropTicket) -> Result<(), DropTicket> {
    self.inbox.send_ticket(self.epoch, ticket)
  }
}

/// Owner-side sink that drains the tickets produced by remote threads.
///
/// The sink is `!Send`: it executes remote destructors in the owner thread
/// context, so it must never move to another core.
pub struct WakeDrainQueue {
  /// Immortal inbox of this owner generation.
  inbox: &'static WakeInbox,
  /// Generation that owns this sink.
  epoch: u32,
  /// Keeps the sink `!Send`: draining runs owner-thread destructors.
  _marker: PhantomData<*const ()>,
}

impl WakeDrainQueue {
  /// Creates an empty sink on the calling thread.
  pub fn new() -> Self {
    let (inbox, epoch) = inbox_acquire(&INBOX_POOL);
    Self {
      inbox,
      epoch,
      _marker: PhantomData,
    }
  }

  /// Inbox this sink owns, shared with the schedulers of its tasks.
  #[inline]
  pub(crate) fn inbox(&self) -> &'static WakeInbox {
    self.inbox
  }

  /// Generation of the owner that currently holds the inbox.
  #[inline]
  pub(crate) fn generation(&self) -> u32 {
    self.epoch
  }

  /// Releases cached spare segments held by the lock-free ticket queue.
  pub(crate) fn trim_spare(&self) {
    let _ = self.inbox.ticket_queue.trim_spare();
  }

  /// Installs the hook signalled when a remote ticket becomes pending.
  ///
  /// A ticket that arrived before the hook is installed still wakes the loop,
  /// so the owner never sleeps on work it already queued. The replaced hook is
  /// retired instead of dropped, because a producer may already hold its
  /// pointer; it is released only when the inbox is recycled.
  pub(crate) fn set_wake_hook(&self, hook: WakeHook) {
    self.inbox.hook.replace(hook);
    barrier::heavy_barrier();
    if self.has_pending() || self.inbox.ticket_queue.len() > 0 {
      // SAFETY: only the owner thread replaces or closes this slot, and it is
      // inside this very method, so the fresh box outlives the call.
      unsafe { self.inbox.hook.wake_unguarded() };
    }
  }

  /// Installs `wake` as the hook signalled when a remote ticket is pending.
  pub fn set_remote_wake<W: RemoteWake>(&self, wake: W) {
    self.set_wake_hook(WakeHook::new(wake));
  }

  /// Fast-path check used before the sequential-consistent drain.
  ///
  /// A concurrent producer may publish right after this read, so it can return
  /// a stale false; the sleeping loop re-checks [`WakeSink::has_pending`] with
  /// Acquire after `enter_sleep` (`exec/src/exec.rs`), so the miss only defers
  /// the drain to the next turn instead of losing the wake.
  #[inline]
  fn has_pending_relaxed(&self) -> bool {
    (self.inbox.state.load(Ordering::Relaxed) & PENDING_BIT) != 0
  }

  /// Clears the published flag and executes every queued ticket.
  ///
  /// The drain stays out of line so the fast path of
  /// [`WakeSink::drain_ticket_li`], and with it every drive round of an idle or
  /// busy core, carries no ticket-queue instruction and no lock prefix.
  ///
  /// The clear is the sequential-consistent half of the Dekker pair completed
  /// by `WakeReturn::send_ticket`: both act on the same word with a SeqCst
  /// read-modify-write, so one of them observes the other and neither needs a
  /// process-wide barrier. A ticket pushed before the producer's RMW is
  /// therefore visible to the `try_pop` loop whenever this clear reads the
  /// producer's publication.
  #[cold]
  #[inline(never)]
  fn drain_pending(&self, f: &mut impl FnMut(DropTicket)) -> usize {
    self.inbox.state.fetch_and(!PENDING_BIT, Ordering::SeqCst);
    let mut cnt = 0;
    // SAFETY: the owner core is the single consumer of this inbox.
    while let Some(ticket) = unsafe { self.inbox.ticket_queue.try_pop() } {
      cnt += 1;
      f(ticket);
    }
    cnt
  }
}

impl Default for WakeDrainQueue {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl WakeSink for WakeDrainQueue {
  type Return = WakeReturn;

  #[inline]
  fn drop_return(&self) -> WakeReturn {
    WakeReturn {
      inbox: self.inbox,
      epoch: self.epoch,
    }
  }

  fn drain_ticket_li(&self, mut f: impl FnMut(DropTicket)) -> usize {
    // Fast path: no producer has published a ticket since the last clear, so
    // the queue cannot hold anything and the clearing RMW can be skipped.
    // `WakeReturn::send_ticket` pushes into `ticket_queue`, then sets
    // `PENDING_BIT` with a SeqCst `fetch_or`; only the producer that flips the
    // bit 0 -> 1 wakes the hook. A clear reading here therefore means the
    // producer either has not set the bit yet (it will, and wake us) or was
    // already drained, and a stale false only defers the drain one turn.
    if !self.has_pending_relaxed() {
      return 0;
    }
    self.drain_pending(&mut f)
  }

  #[inline]
  fn has_pending(&self) -> bool {
    (self.inbox.state.load(Ordering::Acquire) & PENDING_BIT) != 0
  }
}

impl Drop for WakeDrainQueue {
  fn drop(&mut self) {
    self.inbox.state.fetch_or(CLOSED_BIT, Ordering::SeqCst);
    // Wait until every producer that observed the open generation finished,
    // including the hook call it was about to make. The zero this reads is a
    // snapshot, not a promise about the future: a producer rejected by the
    // just-set `CLOSED_BIT` may count itself in after the snapshot. It never
    // touches the hook, and `inbox_recycle` preserves its count, so teardown
    // stays sound without waiting for it. The wait yields the thread past the
    // spin budget and is bounded: a producer stuck in user code inside
    // `hook.wake()` must not hang executor teardown forever.
    let mut backoff = Backoff::new();
    let mut settled = false;
    for _ in 0..SENDER_WAIT_STEP {
      if (self.inbox.state.load(Ordering::Acquire) & SENDER_MASK) == 0 {
        settled = true;
        break;
      }
      backoff.snooze();
    }
    if settled {
      self.inbox.state.fetch_and(!PENDING_BIT, Ordering::Release);
      // No sender holds a hook pointer any more, so the hooks drop safely.
      // Each destructor is contained on its own, so one panicking hook cannot
      // leak the rest of the list or unwind through `Executor::drop`.
      for hook in self.inbox.hook.close_retired() {
        let _ = guard_unwind(|| drop(hook));
      }
    }
    // A straggling producer may still be reading a hook box or counting itself
    // in `state`, so the retired hooks are leaked rather than freed and the
    // inbox stays out of the recycle pool in that case. Keeping it closed for
    // this generation is what stops a ticket that arrives later from landing in
    // the queue of a newer owner: the generation check refuses it, and the
    // sender releases what it owns.
    // SAFETY: the owner core is the single consumer of this inbox.
    while let Some(ticket) = unsafe { self.inbox.ticket_queue.try_pop() } {
      // SAFETY: the sink only exists on the owner core thread, and a producer
      // that is still mid-push only appends to the same lock-free queue.
      unsafe { ticket.exec_on_owner() };
    }
    let _ = self.inbox.ticket_queue.trim_spare();
    if settled {
      inbox_recycle(&INBOX_POOL, self.inbox);
    }
  }
}

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub mod __test_waker {
  use core::{ptr, sync::atomic::Ordering};

  use hio_queue::RawQueue;

  use super::{
    CLOSED_BIT, GEN_SHIFT, InboxPool, SENDER_MASK, SENDER_UNIT, WakeHook, WakeHookSlot, WakeInbox,
    inbox_acquire, inbox_recycle,
  };

  pub struct TestInboxPool(InboxPool);

  impl Default for TestInboxPool {
    fn default() -> Self {
      Self::new()
    }
  }

  impl TestInboxPool {
    pub const fn new() -> Self {
      Self(InboxPool::new())
    }

    pub fn free_len(&self) -> usize {
      self.0.free_li.lock().len()
    }
  }

  pub struct TestWakeHook(WakeHook);

  impl TestWakeHook {
    pub fn new<W: hio_trait::RemoteWake>(wake: W) -> Self {
      Self(WakeHook::new(wake))
    }

    pub fn wake(&self) {
      self.0.wake();
    }
  }

  pub struct TestWakeHookSlot(WakeHookSlot);

  impl TestWakeHookSlot {
    pub fn new(hook: TestWakeHook) -> Self {
      Self(WakeHookSlot::new(hook.0))
    }

    pub fn wake(&self) {
      self.0.wake();
    }

    pub fn close(&self) -> bool {
      self.0.close().is_none()
    }
  }

  #[derive(Clone, Copy)]
  pub struct TestWakeInbox(&'static WakeInbox);

  impl TestWakeInbox {
    pub fn ptr_eq(a: Self, b: Self) -> bool {
      ptr::eq(a.0, b.0)
    }
  }

  pub fn acquire(pool: &TestInboxPool) -> (TestWakeInbox, u32) {
    let (inbox, epoch) = inbox_acquire(&pool.0);
    (TestWakeInbox(inbox), epoch)
  }

  pub fn recycle(pool: &TestInboxPool, inbox: TestWakeInbox) {
    inbox_recycle(&pool.0, inbox.0);
  }

  pub fn gen_of(inbox: TestWakeInbox) -> u32 {
    (inbox.0.state.load(Ordering::Acquire) >> GEN_SHIFT) as u32
  }

  pub fn mark_closed(inbox: TestWakeInbox) {
    inbox.0.state.fetch_or(CLOSED_BIT, Ordering::SeqCst);
  }

  pub fn sender_count(inbox: TestWakeInbox) -> u64 {
    inbox.0.state.load(Ordering::Acquire) & SENDER_MASK
  }

  pub fn add_sender(inbox: TestWakeInbox) -> u64 {
    inbox.0.state.fetch_add(SENDER_UNIT, Ordering::Acquire)
  }

  pub fn sub_sender(inbox: TestWakeInbox) {
    inbox.0.state.fetch_sub(SENDER_UNIT, Ordering::Release);
  }

  pub const __CLOSED_BIT: u64 = CLOSED_BIT;

  pub fn send_ticket(
    inbox: TestWakeInbox,
    epoch: u32,
    ticket: hio_trait::DropTicket,
  ) -> Result<(), hio_trait::DropTicket> {
    inbox.0.send_ticket(epoch, ticket)
  }

  /// # Safety
  ///
  /// The caller must be the single consumer of `inbox`.
  pub unsafe fn pop_ticket(inbox: TestWakeInbox) -> Option<hio_trait::DropTicket> {
    // SAFETY: forwarded from this function's contract.
    unsafe { inbox.0.ticket_queue.try_pop() }
  }
}
