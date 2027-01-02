#[cfg(feature = "std")]
use core::time::Duration;

#[cfg(feature = "std")]
pub(super) use super::ctx_wall::{set_wall_clock_us_inner, wall_clock_us_inner};
use super::{sched::fresh_now_ns, spawn::spawn_task_in, *};
#[cfg(feature = "std")]
use crate::clock::sync_off_exec_on_exit;

/// Per-context mutable runtime state, allocated once on the heap.
///
/// The public handle only stores a pointer to this block. Moving the handle
/// therefore never moves the state, so every thread-local registration keeps
/// addressing the same allocation with the same provenance tag.
pub(crate) struct CoreInner {
  /// Identifier unique among the contexts of this thread.
  pub(crate) ctx_id: u32,
  /// Owner thread that allocated every task of this context.
  pub(crate) owner_id: u64,
  /// Set while the context drains its tasks and rejects new queue entries.
  pub(crate) shutting_down: Cell<bool>,
  /// Ready queue driven by Group 0 of this context.
  pub(crate) ready: RefCell<ReadyQueue>,
  /// Bitmask of non-empty auxiliary groups `1..MAX_SCHED_GROUP`.
  pub(crate) non_default_mask: Cell<u8>,
  /// Set once an auxiliary group was configured or used on this context.
  ///
  /// While it stays clear the WFQ table of a single-group core is forever idle,
  /// so the idle reset returns without borrowing the table or clearing its
  /// `vruntime` array.
  pub(crate) multi_group_active: Cell<bool>,
  /// Scheduling group currently executing on this core, if inside WFQ poll.
  pub(crate) running_gid: Cell<Option<u8>>,
  /// WFQ weights and queues for auxiliary groups `1..MAX_SCHED_GROUP`.
  pub(crate) sched_group: RefCell<SchedGroupTable>,
  /// Every live task spawned through this context.
  pub(crate) active_li: RefCell<IntrusiveList<TaskHdr>>,
  /// Inbox of destructor tickets returned by remote threads.
  pub(crate) wake_sink: WakeDrainQueue,
  /// Timing wheel driven by this context, shared with every armed `Sleep`.
  ///
  /// The wheel owns its own next-deadline query, so a sleep holds only this
  /// handle and no second shared cell.
  pub(crate) timer: Rc<RefCell<TimerWheel>>,
  /// Scratch buffer of fired wakers, reused across advances.
  pub(crate) waker_scratch: RefCell<Vec<Waker>>,
  /// 1 Hz idle-memory reclaim hooks of this context.
  pub(crate) reclaim: ReclaimHookList,
  /// Post-park callbacks executed immediately after `submit_wait` unparks.
  pub(crate) park_wake_li: WakeHookList,
  /// Clock reading of the last built-in task-cell reclaim tick.
  pub(crate) slab_reclaim_ns: Cell<u64>,
  /// Cached monotonic reading refreshed on turns, parks and syncs (zero syscall).
  pub(crate) cached_now_ns: Cell<u64>,
  /// Cached Unix epoch microseconds corresponding to `wall_mono_ns`.
  #[cfg(feature = "std")]
  pub(crate) wall_epoch_us: Cell<u64>,
  /// Monotonic reading captured at the last wall-clock synchronization.
  #[cfg(feature = "std")]
  pub(crate) wall_mono_ns: Cell<u64>,
  /// Marked dirty after reactor park so the next explicit read resynchronizes.
  #[cfg(feature = "std")]
  pub(crate) wall_stale: Cell<bool>,
  /// Marked when [`CoreContext::set_wall_clock_us`] pins an explicit override.
  #[cfg(feature = "std")]
  pub(crate) wall_pinned: Cell<bool>,
  /// Anchor that maps an `Instant` deadline onto the wheel timeline.
  #[cfg(feature = "std")]
  pub(crate) clock_anchor: Cell<Option<(Instant, u64)>>,
  /// Cached monotonic instant projected from [`Self::cached_now_ns`] when anchored.
  #[cfg(feature = "std")]
  pub(crate) cached_now_instant: Cell<Option<Instant>>,
  /// Clock of the executor driving this context, once one installed it.
  ///
  /// A relative deadline resolves against the wheel reading, so a turn that
  /// skipped its clock read hands the context the means to refresh that reading
  /// before anything is placed on the wheel. A standalone context keeps `None`
  /// and never marks the reading stale.
  pub(crate) time_src: RefCell<Option<Rc<dyn Clock>>>,
  /// Set while the wheel reading may lag the timeline of [`Self::time_src`].
  pub(crate) time_stale: Cell<bool>,
  /// Configuration applied when the blocking pool is first created.
  #[cfg(feature = "std")]
  pub(crate) blocking_cfg: Cell<BlockingCfg>,
  /// Off-core worker pool, allocated on the first `spawn_blocking`.
  #[cfg(feature = "std")]
  pub(crate) blocking: OnceCell<BlockingPool>,
  /// Loop wake source forwarded to the inbox and to a future pool.
  pub(crate) wake_hook: RefCell<Option<WakeHook>>,
}

/// Refreshes the cached innermost context from the entry stack.
///
/// The stack borrow never spans user code, so a failed borrow would mean the
/// in-memory state is corrupt; borrowing directly makes that a panic instead of
/// a silently wrong cached context.
pub(super) fn sync_top(state: &ExecTlsState) {
  let top = state.entry_stack().borrow().last().map(|&(_, ptr)| ptr);
  state.core_ctx().set(top);
}

/// Pushes one entry guard and caches its context as the current one.
pub(super) fn push_enter(inner: NonNull<CoreInner>) -> u64 {
  let Some(guard_id) = tls::with_state(|state| {
    let guard_id = state.next_guard_id();
    state.entry_stack().borrow_mut().push((guard_id, inner));
    state.core_ctx().set(Some(inner));
    guard_id
  }) else {
    return 0;
  };
  guard_id
}

/// Removes one entry guard from the entry stack and refreshes the cache.
pub(super) fn pop_enter(guard_id: u64) {
  let _ = tls::with_state(|state| {
    let exited_ptr = {
      // The borrow ends before `sync_top` so the two accesses never overlap.
      let mut stack = state.entry_stack().borrow_mut();
      let popped = if stack.last().is_some_and(|&(id, _)| id == guard_id) {
        stack.pop().map(|(_, ptr)| ptr)
      } else {
        stack
          .iter()
          .position(|&(id, _)| id == guard_id)
          .map(|pos| stack.remove(pos).1)
      };
      if stack.is_empty() { popped } else { None }
    };
    #[cfg(feature = "std")]
    if let Some(ptr) = exited_ptr {
      // SAFETY: `ptr` addresses a live `CoreInner` because `CoreGuard` borrows
      // `CoreContext` and `CoreContext::drop` strips its entries first.
      sync_off_exec_on_exit(unsafe { ptr.as_ref() });
    }
    #[cfg(not(feature = "std"))]
    let _ = exited_ptr;
    sync_top(state);
  });
}

/// Owner-core execution state exposed as one handle.
///
/// A context is created on the core thread that drives it and is never shared:
/// the type is `!Send + !Sync`, so every field stays plain single-thread state.
pub struct CoreContext {
  /// Heap block holding every mutable field.
  inner: NonNull<CoreInner>,
  /// Keeps the context `!Send + !Sync`.
  _marker: PhantomData<*mut ()>,
}

impl CoreInner {
  /// Sets the WFQ fair share of `group` and marks the table active.
  #[inline]
  pub(super) fn set_share(&self, group: SchedGroup, share: NonZeroU32) {
    if group != SchedGroup::DEFAULT {
      self.multi_group_active.set(true);
    }
    self.sched_group.borrow_mut().set_share(group, share);
  }

  /// Returns the current WFQ fair share of `group`.
  #[inline]
  pub(super) fn share(&self, group: SchedGroup) -> u32 {
    self.sched_group.borrow().share(group)
  }

  /// Updates the cached monotonic reading and projected instant monotonically.
  #[inline]
  pub(crate) fn set_cached_now_ns(&self, now_ns: u64) {
    let next = self.cached_now_ns.get().max(now_ns);
    self.cached_now_ns.set(next);
    #[cfg(feature = "std")]
    if let Some((anchor_inst, anchor_ns)) = self.clock_anchor.get() {
      self
        .cached_now_instant
        .set(Some(crate::clock::project_instant(
          anchor_inst,
          anchor_ns,
          next,
        )));
    }
  }
}

impl CoreContext {
  /// Creates an empty context on the calling thread and registers it.
  pub fn new() -> Self {
    Self::with_now_ns(0)
  }

  /// Creates a context whose clock already reads `now_ns`.
  ///
  /// The value becomes tick zero, so a deterministic test can start the wheel
  /// at any offset without touching the host clock.
  pub fn with_now_ns(now_ns: u64) -> Self {
    Self::with_now_and_tick_ns(now_ns, NS_PER_TICK_NZ)
  }

  /// Creates a context whose clock already reads `now_ns` with timer-wheel tick length `tick_ns`.
  pub fn with_now_and_tick_ns(now_ns: u64, tick_ns: NonZeroU64) -> Self {
    let ctx_id = tls::with_state(ExecTlsState::next_ctx_id).unwrap_or(0);
    // Degenerate-context contract: identifier 0 names no context and is only
    // produced once the thread-local state is gone; the TLS counter starts at
    // one, so `unlink_active_task` and `lookup_ctx` may treat 0 as a sentinel.
    debug_assert!(
      ctx_id != 0 || tls::with_state(|_| ()).is_none(),
      "context identifier 0 reserved for the torn-down TLS fallback was reused",
    );
    let owner_id = current_owner_id();
    let raw = Box::into_raw(Box::new(CoreInner {
      ctx_id,
      owner_id,
      shutting_down: Cell::new(false),
      ready: RefCell::new(ReadyQueue::new()),
      non_default_mask: Cell::new(0),
      multi_group_active: Cell::new(false),
      running_gid: Cell::new(None),
      sched_group: RefCell::new(SchedGroupTable::new()),
      active_li: RefCell::new(IntrusiveList::new()),
      wake_sink: WakeDrainQueue::new(),
      timer: Rc::new(RefCell::new(TimerWheel::with_tick_ns(now_ns, tick_ns))),
      waker_scratch: RefCell::new(Vec::new()),
      reclaim: ReclaimHookList::new(now_ns, ctx_id),
      park_wake_li: WakeHookList::new(ctx_id),
      slab_reclaim_ns: Cell::new(now_ns),
      cached_now_ns: Cell::new(now_ns),
      #[cfg(feature = "std")]
      wall_epoch_us: Cell::new(0),
      #[cfg(feature = "std")]
      wall_mono_ns: Cell::new(now_ns),
      #[cfg(feature = "std")]
      wall_stale: Cell::new(true),
      #[cfg(feature = "std")]
      wall_pinned: Cell::new(false),
      #[cfg(feature = "std")]
      clock_anchor: Cell::new(None),
      #[cfg(feature = "std")]
      cached_now_instant: Cell::new(None),
      time_src: RefCell::new(None),
      time_stale: Cell::new(false),
      #[cfg(feature = "std")]
      blocking_cfg: Cell::new(BlockingCfg::new()),
      #[cfg(feature = "std")]
      blocking: OnceCell::new(),
      wake_hook: RefCell::new(None),
    }));
    // SAFETY: `Box::into_raw` never returns a null pointer.
    let inner = unsafe { NonNull::new_unchecked(raw) };
    let _ = tls::with_state(|state| state.core_map().borrow_mut().push((ctx_id, inner)));
    Self {
      inner,
      _marker: PhantomData,
    }
  }

  /// Borrows the heap state of this context.
  #[inline]
  pub(super) fn inner(&self) -> &CoreInner {
    // SAFETY: the block is allocated in `new` and freed once in `Drop`, after
    // every method that reaches this borrow has returned.
    unsafe { self.inner.as_ref() }
  }

  /// Raw pointer to the heap state block for teardown and registry cleanup.
  #[inline]
  pub(super) fn inner_ptr(&self) -> NonNull<CoreInner> {
    self.inner
  }

  /// Borrows the active task list of this context.
  #[inline]
  fn active(&self) -> &RefCell<IntrusiveList<TaskHdr>> {
    &self.inner().active_li
  }

  /// Enters this context until the returned guard drops.
  pub fn enter(&self) -> CoreGuard<'_> {
    CoreGuard::new(self.inner)
  }

  /// Whether any group on this context currently holds queued tasks.
  #[inline]
  pub fn has_queued(&self) -> bool {
    let inner = self.inner();
    !inner.ready.borrow().is_empty() || inner.non_default_mask.get() != 0
  }

  /// Arms the per-core preemption slice from the cached anchor and current tick.
  #[inline]
  pub(crate) fn arm_preempt(&self, now_ns: u64) {
    #[cfg(feature = "std")]
    let anchor = self.inner().clock_anchor.get();
    #[cfg(not(feature = "std"))]
    let anchor = ();
    preempt_arm_from_anchor(anchor, now_ns);
  }

  /// Sets the WFQ fair share of `group` on this context.
  #[inline]
  pub fn set_group_share(&self, group: SchedGroup, share: NonZeroU32) {
    self.inner().set_share(group, share);
  }

  /// Returns the current WFQ fair share of `group` on this context.
  #[inline]
  pub fn group_share(&self, group: SchedGroup) -> u32 {
    self.inner().share(group)
  }

  /// Remote ticket inbox of this context.
  #[inline]
  pub fn wake_sink(&self) -> &WakeDrainQueue {
    &self.inner().wake_sink
  }

  /// Current clock reading of this context, in nanoseconds.
  ///
  /// The reading is the wheel timeline, refreshed from the driving clock when a
  /// turn that skipped its clock read left it behind, so a caller never observes
  /// a value older than the last turn that needed time.
  #[inline]
  pub fn now_ns(&self) -> u64 {
    fresh_now_ns(self.inner())
  }

  /// Current monotonic clock reading of this context in milliseconds.
  #[inline]
  pub fn now_ms(&self) -> u64 {
    self.now_ns() / 1_000_000
  }

  /// Updates the cached monotonic clock reading without touching the wheel.
  #[inline]
  pub(crate) fn set_cached_now_ns(&self, now_ns: u64) {
    self.inner().set_cached_now_ns(now_ns);
  }

  /// Reads the cached monotonic clock reading without refreshing from `time_src`.
  #[cfg(feature = "std")]
  #[inline]
  pub(crate) fn cached_now_ns_raw(&self) -> u64 {
    self.inner().cached_now_ns.get()
  }

  /// Wheel reading of this context without refreshing it.
  ///
  /// The turn loop compares this reading with deadlines of the same timeline, so
  /// it needs no clock read of its own.
  #[inline]
  pub(crate) fn wheel_now_ns(&self) -> u64 {
    self.inner().timer.borrow().now_ns()
  }

  /// Installs the clock of the executor that drives this context.
  ///
  /// The context resolves a relative deadline against its wheel reading, so it
  /// needs the driving clock to refresh that reading after a turn that skipped
  /// the clock read. A standalone context keeps no source and never marks the
  /// reading stale.
  #[inline]
  pub(crate) fn set_time_src(&self, clock: Rc<dyn Clock>) {
    *self.inner().time_src.borrow_mut() = Some(clock);
  }

  /// Marks the wheel reading as lagging the timeline of the installed clock.
  ///
  /// The executor calls this after a turn that skipped its clock read while
  /// nothing was armed; the next caller that needs the current time refreshes
  /// the reading through [`Self::set_time_src`]'s clock first.
  #[inline]
  pub(crate) fn mark_time_stale(&self) {
    self.inner().time_stale.set(true);
  }

  /// Anchors `instant` to the current clock reading `now_ns`.
  ///
  /// A deadline expressed as an `Instant` is then resolved on the same
  /// deterministic timeline as every nanosecond deadline.
  #[cfg(feature = "std")]
  pub fn set_clock_anchor(&self, instant: Instant, now_ns: u64) {
    let inner = self.inner();
    inner.clock_anchor.set(Some((instant, now_ns)));
    let cur_ns = inner.cached_now_ns.get();
    inner
      .cached_now_instant
      .set(Some(crate::clock::project_instant(instant, now_ns, cur_ns)));
  }

  /// Absolute nanosecond deadline of the next node the wheel will fire.
  ///
  /// The value is the cache maintained by every arm, cancel and advance, so the
  /// turn loop reads one `Cell` instead of scanning every wheel level.
  #[inline]
  pub fn next_deadline_ns(&self) -> Option<u64> {
    self.inner().timer.borrow().next_deadline_ns()
  }

  /// Nanosecond deadline of the next registered context reclaim tick, or `None`.
  #[inline]
  pub fn next_reclaim_ns(&self) -> Option<u64> {
    self.inner().reclaim.next_reclaim_ns()
  }

  /// Nanosecond deadline of the built-in task-cell reclaim tick, or `None`.
  ///
  /// The tick only exists while the core thread caches free task blocks, so an
  /// idle executor without cached blocks parks unbounded instead of waking once
  /// per second for nothing. A clock at `u64::MAX` has no next interval, so the
  /// overflow turns into `None` instead of a zero-timeout busy loop.
  #[inline]
  pub fn next_slab_reclaim_ns(&self) -> Option<u64> {
    if !TaskSlab::has_cached() {
      return None;
    }
    self
      .inner()
      .slab_reclaim_ns
      .get()
      .checked_add(RECLAIM_INTERVAL_NS)
  }

  /// Whether the context currently holds idle memory worth reclaiming.
  ///
  /// A [`WeakReclaim`](crate::WeakReclaim) whose owner dropped stays registered
  /// but no longer counts, so an otherwise idle loop parks unbounded.
  #[inline]
  pub fn has_dirty_reclaim(&self) -> bool {
    self.inner().reclaim.has_active() || TaskSlab::has_cached()
  }

  /// O(1) cached check of whether the context may hold reclaimable memory.
  #[inline]
  pub(crate) fn has_dirty_reclaim_cached(&self) -> bool {
    self.inner().reclaim.has_active_cached() || TaskSlab::has_cached()
  }

  /// Earliest of the next timer deadline, context reclaim tick and slab tick.
  pub fn next_wakeup_ns(&self) -> Option<u64> {
    let inner = self.inner();
    let mut best = inner.timer.borrow().next_deadline_ns();
    if let Some(reclaim) = inner.reclaim.next_reclaim_ns_cached() {
      best = Some(best.map_or(reclaim, |d| d.min(reclaim)));
    }
    if let Some(slab_due) = inner.slab_reclaim_ns.get().checked_add(RECLAIM_INTERVAL_NS)
      && best.is_none_or(|d| slab_due < d)
      && TaskSlab::has_cached()
    {
      best = Some(slab_due);
    }
    best
  }

  /// Advances the clock to `now_ns`, fires due timers and runs the reclaim tick.
  ///
  /// The wheel borrow is released before any fired waker is woken, so a waker
  /// destructor may re-enter the timer without panicking.
  pub fn advance_time(&self, now_ns: u64) -> TimerStat {
    let _guard = self.enter();
    self.advance_time_entered(now_ns)
  }

  /// Advances the clock to `now_ns` on an already entered context.
  ///
  /// The executor loop enters the context once per turn, so this sibling skips
  /// the thread-local entry push and pop that [`Self::advance_time`] performs.
  pub(crate) fn advance_time_entered(&self, now_ns: u64) -> TimerStat {
    let inner = self.inner();
    let (fired, wheel_now) = advance_inner_time(inner, now_ns);
    let reclaimed = inner.reclaim.run_due(wheel_now);
    self.run_slab_reclaim(wheel_now);
    TimerStat { fired, reclaimed }
  }

  /// Runs the built-in task-cell reclaim tick when one full interval elapsed.
  ///
  /// The tick rides on the same 1 Hz cadence as the registered hooks but is not
  /// part of the user-visible hook list, so it neither inflates the reported
  /// reclamation count of a user hook nor keeps a clean executor from parking.
  fn run_slab_reclaim(&self, now_ns: u64) {
    let inner = self.inner();
    let Some(due) = inner.slab_reclaim_ns.get().checked_add(RECLAIM_INTERVAL_NS) else {
      return;
    };
    if now_ns < due {
      return;
    }
    inner.slab_reclaim_ns.set(now_ns);
    TASK_SLAB_RECLAIM.on_reclaim(now_ns);
  }

  /// Registers a reclaim hook on this context.
  pub fn register_reclaim(&self, hook: Rc<dyn ReclaimHook>) -> ReclaimId {
    let now_ns = self.now_ns();
    self.inner().reclaim.register(hook, now_ns)
  }

  /// Removes a reclaim hook from this context.
  ///
  /// # Panics
  ///
  /// Panics when `id` belongs to another context: every handle carries its
  /// owner, and a foreign one would name a same-key hook of this context.
  #[inline]
  #[track_caller]
  pub fn unregister_reclaim(&self, id: ReclaimId) -> bool {
    let inner = self.inner();
    assert!(
      id.ctx_id == inner.ctx_id,
      "reclaim id belongs to another context",
    );
    inner.reclaim.unregister(id.key)
  }

  /// Registers a post-park callback invoked immediately after a reactor wait returns.
  pub fn register_wake_hook(&self, hook: Rc<dyn Fn()>) -> WakeHookId {
    self.inner().park_wake_li.register(hook)
  }

  /// Removes a previously registered post-park callback from this context.
  ///
  /// # Panics
  ///
  /// Panics when `id` belongs to another context.
  #[inline]
  #[track_caller]
  pub fn unregister_wake_hook(&self, id: WakeHookId) -> bool {
    let inner = self.inner();
    assert!(
      id.ctx_id == inner.ctx_id,
      "wake hook id belongs to another context",
    );
    inner.park_wake_li.unregister(id.key)
  }

  /// Invokes registered post-park wake hooks immediately after `submit_wait` returns.
  #[inline]
  pub(crate) fn fire_wake_hooks(&self) -> usize {
    self.inner().park_wake_li.fire()
  }

  /// Installs the wake source used by remote tickets and job completions.
  ///
  /// The hook is remembered for a blocking pool created later, and forwarded to
  /// the pool when one already exists.
  pub fn set_remote_wake<W: RemoteWake>(&self, wake: W) {
    let hook = WakeHook::new(wake);
    let inner = self.inner();
    // Record the hook before forwarding it, so a completion raised by either
    // setter already finds the new hook.
    let old = inner.wake_hook.borrow_mut().replace(hook.clone());
    inner.wake_sink.set_wake_hook(hook.clone());
    #[cfg(feature = "std")]
    if let Some(pool) = inner.blocking.get() {
      pool.set_wake_hook(hook);
    }
    #[cfg(not(feature = "std"))]
    drop(hook);
    // A replaced hook drops outside the borrow, so its destructor may re-enter.
    drop(old);
  }

  /// Sets the blocking pool configuration.
  ///
  /// Returns `false` once the pool exists, because the worker bound of a live
  /// pool is not rewritten.
  #[cfg(feature = "std")]
  pub fn set_blocking_cfg(&self, cfg: BlockingCfg) -> bool {
    let inner = self.inner();
    if inner.blocking.get().is_some() {
      return false;
    }
    inner.blocking_cfg.set(cfg);
    true
  }

  /// Whether a blocking pool was already created on this context.
  #[cfg(feature = "std")]
  #[inline]
  pub fn has_blocking_pool(&self) -> bool {
    self.inner().blocking.get().is_some()
  }

  /// Number of live blocking workers, zero before the first job.
  #[cfg(feature = "std")]
  pub fn blocking_worker_cnt(&self) -> usize {
    self
      .inner()
      .blocking
      .get()
      .map_or(0, BlockingPool::worker_cnt)
  }

  /// Number of blocking jobs submitted on this context, zero before the first job.
  #[cfg(feature = "std")]
  pub fn blocking_submit_cnt(&self) -> u64 {
    self
      .inner()
      .blocking
      .get()
      .map_or(0, BlockingPool::submit_cnt)
  }

  /// Offloads `f` to the blocking pool, creating it on first use.
  #[cfg(feature = "std")]
  pub fn spawn_blocking<F, R>(&self, f: F) -> BlockingHandle<R>
  where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
  {
    self.inner().spawn_blocking(f)
  }

  /// Offloads cancellable `f` to the blocking pool, creating it on first use.
  #[cfg(feature = "std")]
  pub fn spawn_blocking_cancellable<F, R>(&self, f: F) -> BlockingHandle<R>
  where
    F: FnOnce(BlockingCancel) -> R + Send + 'static,
    R: Send + 'static,
  {
    self.inner().spawn_blocking_cancellable(f)
  }

  /// Whether at least one task spawned here is still alive.
  #[inline]
  pub fn has_active(&self) -> bool {
    !self.active().borrow().is_empty()
  }

  /// Executes every ticket returned by a remote thread and reports how many ran.
  ///
  /// The call stays out of line so the drive round keeps one compact body: the
  /// ticket path, including its out-of-line `drain_pending`, never expands into
  /// the loop that spawn and poll code inlines.
  #[inline(never)]
  pub fn drain_remote(&self) -> usize {
    let _guard = self.enter();
    self.drain_remote_entered()
  }

  /// Executes every remote ticket on an already entered context.
  ///
  /// The executor loop enters the context once per turn, so this sibling skips
  /// the thread-local entry push and pop of [`Self::drain_remote`]. The
  /// out-of-line body also keeps the cold ticket drain out of the spawn and
  /// drive symbols that a zero-atomic audit walks.
  #[inline(never)]
  pub(crate) fn drain_remote_entered(&self) -> usize {
    self.wake_sink().drain_ticket_li(|ticket| {
      // SAFETY: the sink only lives on the thread that created the tasks the
      // tickets release.
      unsafe { ticket.exec_on_owner() };
    })
  }

  /// Harvests remote tickets and polls at most `budget` tasks across active groups.
  ///
  /// The body stays out of line so a hot benchmark symbol only carries the
  /// call, and the cold ticket drain sits one level below the audited graph.
  #[inline(never)]
  pub fn drive_budget(&self, budget: usize) -> DriveStat {
    let _guard = self.enter();
    self.drain_remote_entered();
    self.drive_budget_entered(budget)
  }

  /// Polls at most `budget` ready tasks on an already entered context.
  ///
  /// Remote tickets are left to the caller, which lets the executor loop drain
  /// them exactly once per turn instead of twice.
  pub(crate) fn drive_budget_entered(&self, budget: usize) -> DriveStat {
    self.inner().drive_budget(budget)
  }

  /// Drives the queue until no task and no remote ticket remains.
  pub fn drive_until_idle(&self) -> usize {
    let _guard = self.enter();
    let mut total = 0;
    loop {
      self.drain_remote_entered();
      total += self.drive_budget_entered(COOP_BUDGET as usize).polled;
      if !self.has_queued() && !self.wake_sink().has_pending() {
        return total;
      }
    }
  }
}

impl Default for CoreContext {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl CoreContext {
  /// Allocates one task on this context (in the inherited or default group),
  /// links it into the active list and schedules it.
  ///
  /// The returned handle owns one local reference, so awaiting it yields the
  /// output of `fut` and dropping it detaches the task instead of cancelling it.
  #[inline]
  pub fn spawn<F: Future + 'static>(&self, fut: F) -> JoinHandle<F::Output> {
    self.spawn_in(sched_group(), fut)
  }

  /// Allocates one task in `group` on this context, links it into the active
  /// list and schedules it.
  #[inline]
  pub fn spawn_in<F: Future + 'static>(&self, group: SchedGroup, fut: F) -> JoinHandle<F::Output> {
    spawn_task_in(self.inner, group, fut)
  }
}

/// Advances `inner`'s timer wheel and cached monotonic reading to `now_ns`.
///
/// The wheel borrow is released before any fired waker is woken, so a waker
/// destructor may re-enter the timer without panicking.
pub(crate) fn advance_inner_time(inner: &CoreInner, now_ns: u64) -> (usize, u64) {
  // The scratch buffer is declared before the wheel borrow, so an unwind drops
  // the borrow first and only then the wakers it produced.
  let mut waker_li = take(&mut *inner.waker_scratch.borrow_mut());
  let (fired, wheel_now) = {
    let mut timer = inner.timer.borrow_mut();
    // The wheel now holds this reading, so nothing is left to refresh.
    inner.time_stale.set(false);
    let fired = timer.advance_into(now_ns, &mut waker_li);
    // The wheel reading is the later of the supplied instant and its previous
    // one, so the reclaim cadence never steps backwards.
    let wheel_now = timer.now_ns();
    inner.set_cached_now_ns(wheel_now);
    (fired, wheel_now)
  };
  for waker in waker_li.drain(..) {
    waker.wake();
  }
  *inner.waker_scratch.borrow_mut() = waker_li;
  (fired, wheel_now)
}
