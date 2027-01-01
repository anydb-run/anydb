use super::{
  guard::{current_ctx, lookup_ctx},
  spawn::{spawn_detached_entered_in, spawn_entered_in},
  *,
};

/// Wheel reading of `inner`, refreshed from the installed clock when a previous
/// turn skipped its clock read.
///
/// A relative deadline and an interval tick both start from this reading, so a
/// reading left behind by an idle or timer-free turn would resolve them into the
/// past. The refresh costs one clock read, and only after such a turn.
pub(super) fn fresh_now_ns(inner: &CoreInner) -> u64 {
  // The clock is read outside the wheel borrow, so a source that re-enters the
  // context never meets a borrowed wheel.
  let fresh = if inner.time_stale.replace(false) {
    let src = inner.time_src.borrow().clone();
    src.map(|src| src.now_ns())
  } else {
    None
  };
  let mut timer = inner.timer.borrow_mut();
  if let Some(now_ns) = fresh {
    timer.sync_now(now_ns);
    inner.set_cached_now_ns(timer.now_ns());
  }
  timer.now_ns()
}

/// Resolves `spec` against `now_ns` and `inner`'s anchor.
#[inline]
fn resolve_spec_ns(inner: &CoreInner, spec: SleepSpec, now_ns: u64) -> u64 {
  #[cfg(feature = "std")]
  {
    spec.resolve_ns(now_ns, inner.clock_anchor.get())
  }
  #[cfg(not(feature = "std"))]
  {
    let _ = inner;
    spec.resolve_ns(now_ns)
  }
}

/// Resolves `spec` against the currently entered context clock, if any.
#[cfg(feature = "std")]
pub(crate) fn resolve_current_deadline_ns(spec: SleepSpec) -> Option<u64> {
  let ptr = current_ctx()?;
  // SAFETY: an entered context stays live for the duration of this call.
  let inner = unsafe { ptr.as_ref() };
  let now_ns = fresh_now_ns(inner);
  Some(resolve_spec_ns(inner, spec, now_ns))
}

/// Links `node_ptr` into `inner`'s timer wheel for `deadline_ns`, or fires immediately.
///
/// # Safety
///
/// `node_ptr` must point to an initialized, pinned, unlinked `TimerNode`.
unsafe fn arm_resolved_node(
  inner: &CoreInner,
  node_ptr: NonNull<TimerNode>,
  now_ns: u64,
  deadline_ns: u64,
  waker: &Waker,
) -> Option<SleepWheel> {
  // SAFETY: caller guarantees `node_ptr` is initialized, pinned, and unlinked.
  unsafe { node_deadline_ns_set(node_ptr, deadline_ns) };
  if deadline_ns <= now_ns {
    // SAFETY: caller guarantees `node_ptr` is pinned and unlinked.
    unsafe { node_mark_fired_immediate(node_ptr) };
    // SAFETY: caller guarantees `node_ptr` is live and unlinked.
    drop(unsafe { node_take_waker(node_ptr) });
    return None;
  }
  let cloned_waker = waker.clone();
  let handle = SleepWheel {
    wheel: Rc::downgrade(&inner.timer),
  };
  let (armed, old) = {
    let mut timer = inner.timer.borrow_mut();
    // SAFETY: `node_ptr` is pinned and unlinked while the wheel arms it.
    unsafe { timer.arm(node_ptr, cloned_waker) }
  };
  drop(old);
  armed.then_some(handle)
}

/// Arms an already-initialized pinned `TimerNode` on the currently entered context.
///
/// Returns `Some((wheel, deadline_ns))` when queued in the wheel, or `None` if already due.
///
/// # Safety
///
/// `node_ptr` must point to an initialized, pinned, unlinked `TimerNode`.
pub(crate) unsafe fn arm_current_node(
  node_ptr: NonNull<TimerNode>,
  spec: SleepSpec,
  waker: &Waker,
) -> Option<(SleepWheel, u64)> {
  let Some(ptr) = current_ctx() else {
    panic!("{}", ExecError::NoExecutor);
  };
  // SAFETY: an entered context stays live for the duration of this call.
  let inner = unsafe { ptr.as_ref() };
  let now_ns = fresh_now_ns(inner);
  let deadline_ns = resolve_spec_ns(inner, spec, now_ns);
  // SAFETY: forwarded from this function's contract.
  unsafe { arm_resolved_node(inner, node_ptr, now_ns, deadline_ns, waker) }
    .map(|wheel| (wheel, deadline_ns))
}

/// Resolves and arms the sleep node on the entered context.
///
/// Returns `true` when the node is linked and `false` when the deadline already
/// passed. The phase slot of the owning `Sleep` receives the weak wheel handle
/// once, so the sleep can unlink itself later without reaching the thread-local
/// context map.
///
/// The node slot is empty exactly while the phase is a [`SleepPhase::Spec`], so
/// the first poll materializes it here instead of in the `Sleep` constructor.
pub(crate) fn arm_current_sleep(
  slot: &UnsafeCell<MaybeUninit<TimerNode>>,
  phase: &UnsafeCell<SleepPhase>,
  waker: &Waker,
) -> bool {
  let Some(ptr) = current_ctx() else {
    panic!("{}", ExecError::NoExecutor);
  };
  // SAFETY: an entered context block stays live until its guard or the context
  // itself drops, and both are excluded while this call runs.
  let inner = unsafe { ptr.as_ref() };
  // A relative deadline resolves against this reading, so it is refreshed when
  // the driving turn skipped its clock read.
  let now_ns = fresh_now_ns(inner);
  let node_p = slot.get().cast::<TimerNode>();
  // Resolve the deadline before touching the node: a `Spec` carries it, while
  // an armed phase implies the node was materialized by an earlier poll.
  // SAFETY: only a shared read of the phase slot is taken; the owner thread is
  // the only writer of it.
  let deadline_ns = match unsafe { &*phase.get() } {
    SleepPhase::Spec(spec) => resolve_spec_ns(inner, *spec, now_ns),
    // A node a previous context unlinked keeps its already resolved absolute
    // deadline, so re-arming on another context resumes the same wait.
    // SAFETY: an armed phase implies a materialized node.
    SleepPhase::Armed(_) => unsafe { (*node_p).deadline_ns() },
    SleepPhase::Idle => return false,
  };
  if deadline_ns <= now_ns {
    // SAFETY: `slot` and `phase` belong to the same wait.
    let node_ptr = unsafe { NonNull::new_unchecked(materialize_if_spec(slot, phase)) };
    // SAFETY: `node_ptr` is initialized and unlinked here.
    let _ = unsafe { arm_resolved_node(inner, node_ptr, now_ns, deadline_ns, waker) };
    // SAFETY: the sleep owns `phase` on this thread and replaces it once.
    let old_phase = unsafe { ptr::replace(phase.get(), SleepPhase::Idle) };
    drop(old_phase);
    return false;
  }
  // Clone before materializing `node` to preserve spec if `waker.clone()` unwinds.
  let cloned_waker = waker.clone();
  // SAFETY: `slot` and `phase` belong to the same wait.
  let node_ptr = unsafe { NonNull::new_unchecked(materialize_if_spec(slot, phase)) };
  let handle = SleepWheel {
    wheel: Rc::downgrade(&inner.timer),
  };
  // SAFETY: the sleep owns `phase` on this thread and replaces it once.
  let old_phase = unsafe { ptr::replace(phase.get(), SleepPhase::Armed(handle)) };
  drop(old_phase);
  // SAFETY: `node_ptr` is materialized and unlinked; `deadline_ns > now_ns`.
  unsafe { node_deadline_ns_set(node_ptr, deadline_ns) };
  let (armed, old) = {
    let mut timer = inner.timer.borrow_mut();
    // SAFETY: `node_ptr` is pinned inside `Sleep` and links into no other wheel.
    unsafe { timer.arm(node_ptr, cloned_waker) }
  };
  drop(old);
  armed
}

/// Materializes the node slot of a wait that has not been polled yet.
///
/// # Safety
///
/// `slot` and `phase` must belong to the same [`Sleep`], and a non-`Spec` phase
/// must already have materialized the slot.
unsafe fn materialize_if_spec(
  slot: &UnsafeCell<MaybeUninit<TimerNode>>,
  phase: &UnsafeCell<SleepPhase>,
) -> *mut TimerNode {
  let node = slot.get().cast::<TimerNode>();
  // SAFETY: only a shared read of the phase slot is taken, and the owner thread
  // is the only writer of it.
  if matches!(unsafe { &*phase.get() }, SleepPhase::Spec(_)) {
    // SAFETY: the slot is empty exactly while the phase is a `Spec`, and it is
    // pinned inside the owning `Sleep`.
    unsafe { node.write(TimerNode::new(0)) };
  }
  node
}

/// Registers a reclaim hook on the entered context.
pub(crate) fn register_reclaim_current(hook: Rc<dyn ReclaimHook>) -> Option<ReclaimId> {
  let ptr = current_ctx()?;
  // SAFETY: an entered context block stays live until its guard or the context
  // itself drops.
  let inner = unsafe { ptr.as_ref() };
  let now_ns = fresh_now_ns(inner);
  Some(inner.reclaim.register(hook, now_ns))
}

/// Removes a reclaim hook from the context its handle names.
///
/// The entry stack is irrelevant here: the handle is `!Send`, so this runs on
/// the owner thread, where the identifier resolves to at most one context.
pub(crate) fn unregister_reclaim_owned(id: ReclaimId) -> bool {
  // The owner context may be gone; its `clear` already dropped every hook.
  let Some(ptr) = lookup_ctx(id.ctx_id) else {
    return false;
  };
  // SAFETY: a context in the map stays live until its `Drop` removes it.
  let inner = unsafe { ptr.as_ref() };
  inner.reclaim.unregister(id.key)
}

/// Registers a post-park wake hook on the entered context.
pub(crate) fn register_wake_hook_current(hook: Rc<dyn Fn()>) -> Option<WakeHookId> {
  let ptr = current_ctx()?;
  // SAFETY: an entered context block stays live until its guard or context drops.
  let inner = unsafe { ptr.as_ref() };
  Some(inner.park_wake_li.register(hook))
}

/// Removes a post-park wake hook from the context its handle names.
pub(crate) fn unregister_wake_hook_owned(id: WakeHookId) -> bool {
  let Some(ptr) = lookup_ctx(id.ctx_id) else {
    return false;
  };
  // SAFETY: a context in the map stays live until its `Drop` removes it.
  let inner = unsafe { ptr.as_ref() };
  inner.park_wake_li.unregister(id.key)
}

/// Scheduler stored in tasks spawned through a [`CoreContext`].
///
/// The handle is `Copy + Send + Sync` because a remote thread only ever calls
/// [`TaskSched::send_remote_ticket`]; the queue itself is reached through the
/// entered context on the owning thread, while the ticket path names the
/// immortal inbox directly. A task therefore pays no reference count for
/// either.
#[derive(Clone, Copy)]
pub(crate) struct CoreSched {
  /// Context that owns the ready queue.
  ///
  /// The owner thread is not stored: a task header already carries it, and the
  /// schedule path compares that field against the calling thread, so every
  /// task cell saves eight bytes. The identifier stays 32 bits wide end to end,
  /// which keeps the scheduler at sixteen bytes and makes an overflow abort
  /// instead of silently truncating.
  pub(crate) ctx_id: u32,
  /// Inbox of that context, reached without a registry lookup.
  pub(crate) inbox: &'static WakeInbox,
  /// Generation of the owner that currently holds the inbox.
  pub(crate) epoch: u32,
}

impl TaskSched for CoreSched {
  fn schedule_local(&self, hdr: NonNull<TaskHdr>) {
    // The entered context is the fast path; a wake-up raised while none is
    // entered, or while another context is entered, falls back to the
    // thread-local context map.
    let ctx_id = self.ctx_id;
    let target = current_ctx()
      .filter(|&ptr| {
        // SAFETY: every cached pointer addresses a live context block.
        unsafe { ptr.as_ref() }.ctx_id == ctx_id
      })
      .or_else(|| lookup_ctx(ctx_id));
    let Some(ptr) = target else {
      // The owner context is gone; release the queue reference without leaving
      // the task marked as scheduled.
      release_queue_ref(hdr);
      return;
    };
    // SAFETY: the identifier lookup found a live context on this thread.
    let inner = unsafe { ptr.as_ref() };
    if inner.owner_id != owner_of(hdr) || inner.shutting_down.get() {
      release_queue_ref(hdr);
      return;
    }
    let flag = slot_flag_get(hdr);
    let fifo = flag & FLAG_YIELD_FIFO != 0;
    if fifo {
      slot_flag_set(hdr, flag & !FLAG_YIELD_FIFO);
    }
    let gid = sched_group_get(hdr);
    if gid == 0 {
      let mut ready = inner.ready.borrow_mut();
      if inner.non_default_mask.get() != 0 && ready.is_empty() {
        // A group-0 task being polled right now is runnable even though the
        // queue no longer holds it, so the wake-up floor must count it. The
        // probe only matters when an auxiliary group is active, which the mask
        // already rules out on a plain single-group core. Both `drive_budget`
        // and `drive_wfq_budget` record the active group in `running_gid` for
        // the entire `poll_once` (including `complete_pending`), while the TLS
        // probe handles any direct `poll_once` outside the drive loop.
        // The TLS probe must ignore a task polled by another context on this
        // thread: a cross-context wake would otherwise inherit that task's
        // group and skip the normalization of this context's own group 0.
        let self_requeue = inner.running_gid.get() == Some(gid)
          || current_polled_task()
            .is_some_and(|cur| ctx_id_of(cur) == ctx_id && sched_group_get(cur) == gid);
        if !self_requeue {
          inner.sched_group.borrow_mut().normalize_group0_on_wake();
        }
      }
      // SAFETY: the caller transfers exactly one unqueued local reference, and the
      // task belongs to this thread and to this queue.
      unsafe {
        if fifo {
          ready.push_fifo(hdr);
        } else {
          ready.push_lifo(hdr);
        }
      }
    } else {
      // From this point on the table carries virtual time, so the idle reset
      // must keep clearing it.
      inner.multi_group_active.set(true);
      // Every poll on `drive_budget` or `drive_wfq_budget` records its group in
      // `running_gid` for the full `poll_once`, so `running_gid` already
      // identifies self-requeue across both paths.
      let self_requeue = inner.running_gid.get() == Some(gid);
      // A group-0 task that is being polled right now is runnable even though
      // the ready queue no longer holds it, so counting it in the wake-up floor
      // prevents a newly woken auxiliary group from being pushed behind an
      // already-running group 0 and stalling for a whole extra slice.
      // Both `drive_budget` and `drive_wfq_budget` record `running_gid` for the
      // full `poll_once` call; the TLS probe only runs when `running_gid` is
      // unset (for instance during a direct `poll_once` outside the drive loop).
      // Only a group-0 task of this very context proves its group 0 runnable; a
      // task polled by another context on this thread must not raise the floor
      // to that context's group-0 virtual runtime.
      let group0_active = inner.running_gid.get() == Some(0)
        || !inner.ready.borrow().is_empty()
        || (inner.running_gid.get().is_none()
          && current_polled_task()
            .is_some_and(|cur| ctx_id_of(cur) == ctx_id && sched_group_get(cur) == 0));
      let mut tbl = inner.sched_group.borrow_mut();
      // SAFETY: `gid` is in `1..MAX_SCHED_GROUP` and `hdr` carries one local ref.
      let mask = unsafe { tbl.push_extra(gid, hdr, fifo, group0_active, self_requeue) };
      inner.non_default_mask.set(mask);
    }
  }

  fn send_remote_ticket(&self, ticket: DropTicket) -> Result<(), DropTicket> {
    // The task names its owner inbox directly, so a cross-core ticket never
    // walks the registry or takes a lock to find it. A recycled inbox reports a
    // generation mismatch and hands the ticket back to the caller.
    self.inbox.send_ticket(self.epoch, ticket)
  }

  #[inline]
  fn core_ctx_id(&self) -> u32 {
    self.ctx_id
  }
}

/// Resolves the scheduling group a new task inherits from its spawner.
#[inline]
pub(super) fn inherited_group(cur: Option<NonNull<TaskHdr>>) -> SchedGroup {
  cur
    .and_then(|hdr| SchedGroup::from_raw(sched_group_get(hdr)))
    .unwrap_or(SchedGroup::DEFAULT)
}

/// Returns the [`SchedGroup`] of the currently executing task, or
/// [`SchedGroup::DEFAULT`] outside a scheduled task.
#[inline]
pub fn sched_group() -> SchedGroup {
  inherited_group(current_polled_task())
}

/// Spawns `fut` in `group` on the context entered on this thread.
///
/// Returns [`ExecError::NoExecutor`] when no context is entered.
pub fn try_spawn_local_in<F: Future + 'static>(
  group: SchedGroup,
  fut: F,
) -> Result<JoinHandle<F::Output>, ExecError> {
  match current_ctx() {
    Some(inner) => Ok(spawn_entered_in(inner, group, fut)),
    None => Err(ExecError::NoExecutor),
  }
}

/// Spawns `fut` in `group` on the context entered on this thread.
///
/// # Panics
///
/// Panics when no context is entered.
#[track_caller]
pub fn spawn_local_in<F: Future + 'static>(group: SchedGroup, fut: F) -> JoinHandle<F::Output> {
  match try_spawn_local_in(group, fut) {
    Ok(join) => join,
    Err(err) => panic!("{err}"),
  }
}

/// Sets the fair share of `group` on the context entered on this thread.
pub fn try_set_group_share(group: SchedGroup, share: NonZeroU32) -> Result<(), ExecError> {
  let Some(ptr) = current_ctx() else {
    return Err(ExecError::NoExecutor);
  };
  // SAFETY: an entered context block stays live for the call duration.
  let inner = unsafe { ptr.as_ref() };
  inner.set_share(group, share);
  Ok(())
}

/// Sets the fair share of `group` on the context entered on this thread.
///
/// # Panics
///
/// Panics when no context is entered.
#[track_caller]
pub fn set_group_share(group: SchedGroup, share: NonZeroU32) {
  if let Err(err) = try_set_group_share(group, share) {
    panic!("{err}");
  }
}

/// Reads the fair share of `group` on the context entered on this thread.
pub fn try_group_share(group: SchedGroup) -> Result<u32, ExecError> {
  let Some(ptr) = current_ctx() else {
    return Err(ExecError::NoExecutor);
  };
  // SAFETY: an entered context block stays live for the call duration.
  let inner = unsafe { ptr.as_ref() };
  Ok(inner.share(group))
}

/// Reads the fair share of `group` on the context entered on this thread.
///
/// # Panics
///
/// Panics when no context is entered.
#[track_caller]
pub fn group_share(group: SchedGroup) -> u32 {
  match try_group_share(group) {
    Ok(share) => share,
    Err(err) => panic!("{err}"),
  }
}

/// Spawns `fut` detached on the context entered on this thread, inheriting the
/// current task's scheduling group or [`SchedGroup::DEFAULT`] on the root
/// future, without creating a join reference.
///
/// Returns [`ExecError::NoExecutor`] instead of panicking when no context is
/// entered.
pub fn try_spawn_local_detached<F: Future + 'static>(fut: F) -> Result<(), ExecError> {
  let found = tls::with_state(|state| {
    state.core_ctx().get().map(|ptr| {
      let group = inherited_group(state.cur_task().get());
      (ptr, group)
    })
  })
  .flatten();
  let Some((ptr, group)) = found else {
    return Err(ExecError::NoExecutor);
  };
  spawn_detached_entered_in(ptr, group, fut);
  Ok(())
}

/// Spawns `fut` detached on the context entered on this thread without creating
/// a join reference.
///
/// # Panics
///
/// Panics when no context is entered.
#[track_caller]
pub fn spawn_local_detached<F: Future + 'static>(fut: F) {
  if let Err(err) = try_spawn_local_detached(fut) {
    panic!("{err}");
  }
}

/// Spawns `fut` on the context entered on this thread, inheriting the current
/// task's scheduling group or [`SchedGroup::DEFAULT`] on the root future.
///
/// Returns [`ExecError::NoExecutor`] instead of panicking when no context is
/// entered, so a library can fall back to its own driver.
pub fn try_spawn_local<F: Future + 'static>(fut: F) -> Result<JoinHandle<F::Output>, ExecError> {
  // One thread-local pass resolves both the entered context and the group the
  // calling task inherits, which is the whole spawn path except the allocation.
  let found = tls::with_state(|state| {
    state.core_ctx().get().map(|ptr| {
      let group = inherited_group(state.cur_task().get());
      (ptr, group)
    })
  })
  .flatten();
  let Some((ptr, group)) = found else {
    return Err(ExecError::NoExecutor);
  };
  Ok(spawn_entered_in(ptr, group, fut))
}

/// Spawns `fut` on the context entered on this thread.
///
/// # Panics
///
/// Panics when no context is entered, which is a programming error on the same
/// level as waking with a foreign waker. Use [`try_spawn_local`] to handle the
/// missing executor.
#[track_caller]
pub fn spawn_local<F: Future + 'static>(fut: F) -> JoinHandle<F::Output> {
  match try_spawn_local(fut) {
    Ok(join) => join,
    Err(err) => panic!("{err}"),
  }
}

/// Offloads `f` to the blocking pool of the context entered on this thread.
///
/// Returns [`ExecError::NoExecutor`] when no context is entered and
/// [`ExecError::Closed`] when that context began shutting down, so a library can
/// fall back instead of panicking.
#[cfg(feature = "std")]
pub(crate) fn spawn_blocking_current<F, R>(f: F) -> Result<BlockingHandle<R>, ExecError>
where
  F: FnOnce() -> R + Send + 'static,
  R: Send + 'static,
{
  let Some(ptr) = current_ctx() else {
    return Err(ExecError::NoExecutor);
  };
  // SAFETY: an entered context block stays live until its guard or the context
  // itself drops, and both are excluded while this call runs.
  let inner = unsafe { ptr.as_ref() };
  if inner.shutting_down.get() {
    return Err(ExecError::Closed);
  }
  Ok(inner.spawn_blocking(f))
}

/// Offloads cancellable `f` to the blocking pool of the entered context.
#[cfg(feature = "std")]
pub(crate) fn spawn_blocking_current_cancellable<F, R>(f: F) -> Result<BlockingHandle<R>, ExecError>
where
  F: FnOnce(BlockingCancel) -> R + Send + 'static,
  R: Send + 'static,
{
  let Some(ptr) = current_ctx() else {
    return Err(ExecError::NoExecutor);
  };
  // SAFETY: an entered context block stays live until its guard or the context
  // itself drops, and both are excluded while this call runs.
  let inner = unsafe { ptr.as_ref() };
  if inner.shutting_down.get() {
    return Err(ExecError::Closed);
  }
  Ok(inner.spawn_blocking_cancellable(f))
}

/// Yields the current task back to its core while routing its re-queue to the
/// FIFO end, so siblings get a turn before it runs again.
#[inline]
#[must_use = "a yield future does nothing unless awaited"]
pub fn yield_now() -> YieldNow {
  YieldNow {
    yielded: false,
    _marker: PhantomData,
  }
}
