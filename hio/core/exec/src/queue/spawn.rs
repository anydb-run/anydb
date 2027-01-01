use super::{guard::current_ctx, *};

/// Thread-local cell holding the currently polled task header.
type CurTaskCell = Cell<Option<NonNull<TaskHdr>>>;
/// Borrowed thread-local slot holding the currently polled task header.
type CurTaskSlot<'a> = Option<&'a CurTaskCell>;

/// Attaches `run` to `this`'s active list and schedules it into `group`.
#[inline]
fn enqueue_new_task(this: &CoreInner, group: SchedGroup, run: RawTask) {
  let hdr = run.hdr_ptr();
  if group != SchedGroup::DEFAULT {
    sched_group_set(hdr, group.as_u8());
  }
  this.attach_active(hdr);
  // A fresh task in the default group on a context that runs no auxiliary group
  // is enqueued directly: no state bit is pending, no context lookup is needed
  // and the header already carries group zero. Anything else keeps the generic
  // schedule path, which handles yield hints, group queues and shutdown.
  if group == SchedGroup::DEFAULT && this.non_default_mask.get() == 0 && !this.shutting_down.get() {
    state_or(hdr, STATE_SCHEDULED);
    // SAFETY: `run` transfers its queue reference to the queue entry.
    unsafe { this.ready.borrow_mut().push_lifo(hdr) };
    forget(run);
  } else {
    run.schedule();
  }
}

/// Allocates one task in `group` on `inner`, links it into its active list and
/// schedules it.
pub(super) fn spawn_task_in<F: Future + 'static>(
  inner: NonNull<CoreInner>,
  group: SchedGroup,
  fut: F,
) -> JoinHandle<F::Output> {
  // A context that is already entered needs no new entry guard: the guard only
  // makes `inner` the current context, and the common spawn runs from the body
  // of that very context.
  if current_ctx() == Some(inner) {
    return spawn_entered_in(inner, group, fut);
  }
  let _guard = CoreGuard::new(inner);
  spawn_entered_in(inner, group, fut)
}

/// Allocates one task in `group` on the entered context `inner`.
pub(super) fn spawn_entered_in<F: Future + 'static>(
  inner: NonNull<CoreInner>,
  group: SchedGroup,
  fut: F,
) -> JoinHandle<F::Output> {
  // SAFETY: the block stays live for the whole call, and the caller entered
  // this context (or the fast enqueue path below) before touching its queue.
  let this = unsafe { inner.as_ref() };
  let sched = CoreSched {
    ctx_id: this.ctx_id,
    inbox: this.wake_sink.inbox(),
    epoch: this.wake_sink.generation(),
  };
  let (run, join) = RawTask::new_on(fut, sched, this.owner_id);
  enqueue_new_task(this, group, run);
  JoinHandle::new(join)
}

/// Allocates one detached task in `group` on `inner`, links it into its active
/// list and schedules it without creating a join reference.
pub(super) fn spawn_detached_task_in<F: Future + 'static>(
  inner: NonNull<CoreInner>,
  group: SchedGroup,
  fut: F,
) {
  if current_ctx() == Some(inner) {
    spawn_detached_entered_in(inner, group, fut);
    return;
  }
  let _guard = CoreGuard::new(inner);
  spawn_detached_entered_in(inner, group, fut);
}

/// Allocates one detached task in `group` on the entered context `inner`
/// without creating a join reference.
pub(super) fn spawn_detached_entered_in<F: Future + 'static>(
  inner: NonNull<CoreInner>,
  group: SchedGroup,
  fut: F,
) {
  // SAFETY: the block stays live for the whole call, and the caller entered
  // this context before touching its queue.
  let this = unsafe { inner.as_ref() };
  let sched = CoreSched {
    ctx_id: this.ctx_id,
    inbox: this.wake_sink.inbox(),
    epoch: this.wake_sink.generation(),
  };
  let run = RawTask::new_detached_on(fut, sched, this.owner_id);
  enqueue_new_task(this, group, run);
}

/// Restores `running_gid` when a task poll finishes or unwinds.
struct RunningGidGuard<'a> {
  /// Slot holding the active scheduling group for the current context.
  slot: &'a Cell<Option<u8>>,
  /// Value saved before entering this poll.
  prev: Option<u8>,
}

impl<'a> RunningGidGuard<'a> {
  /// Records `gid` as the active scheduling group for the current poll.
  #[inline]
  fn enter(slot: &'a Cell<Option<u8>>, gid: u8) -> Self {
    let prev = slot.replace(Some(gid));
    Self { slot, prev }
  }
}

impl Drop for RunningGidGuard<'_> {
  #[inline]
  fn drop(&mut self) {
    self.slot.set(self.prev);
  }
}

/// Reads the elapsed nanoseconds since `start` with a single clock sample.
#[cfg(feature = "std")]
#[inline]
fn sample_elapsed(start: &mut Instant) -> u64 {
  let now = Instant::now();
  let raw_ns = now.saturating_duration_since(*start).as_nanos();
  *start = now;
  u64::try_from(raw_ns).unwrap_or(u64::MAX).max(1)
}

impl CoreInner {
  /// Polls up to `budget` ready tasks, staying on the fast Group-0 L1 ring
  /// whenever no auxiliary scheduling group has queued work.
  pub(super) fn drive_budget(&self, budget: usize) -> DriveStat {
    if budget == 0 {
      return self.finish_drive(0, false);
    }
    let (polled, known_idle) = tls::with_state(|state| {
      let preempt = state.preempt();
      preempt.ensure_armed();
      self.drive_budget_with(budget, Some(preempt), Some(state.cur_task()))
    })
    .unwrap_or_else(|| self.drive_budget_with(budget, None, None));
    self.finish_drive(polled, known_idle)
  }

  /// Drives ready tasks using pre-fetched `PreemptState` and `cur_task` cells
  /// to avoid per-poll TLS lookups.
  ///
  /// Returns `(polled, known_idle)` where `known_idle` is `true` only when the
  /// loop observed all queues empty on exit (`pop() == None` or
  /// `pick_wfq() == None`).
  fn drive_budget_with(
    &self,
    budget: usize,
    preempt: Option<&PreemptState>,
    cur_slot: CurTaskSlot<'_>,
  ) -> (usize, bool) {
    // Hoist the `running_gid` guard out of the per-task loop; dropping it on
    // return guarantees `running_gid` is restored before `finish_drive` runs
    // `reset_vruntime_on_idle`.
    let _gid = RunningGidGuard::enter(&self.running_gid, 0);
    let mut polled = 0;
    while polled < budget {
      if self.non_default_mask.get() != 0 {
        return self.drive_wfq_budget(budget, polled, preempt, cur_slot);
      }
      let Some(hdr) = ({ self.ready.borrow_mut().pop() }) else {
        return (polled, true);
      };
      // SAFETY: the queue entry owns one reference and transfers it to the poll.
      unsafe { RawTask::from_raw(hdr) }.poll_once_with_cur(cur_slot);
      polled += 1;
      if preempt.is_some_and(PreemptState::take_trigger) {
        return (polled, false);
      }
    }
    (polled, false)
  }

  /// Polls remaining budget across active scheduling groups by minimum vruntime.
  fn drive_wfq_budget(
    &self,
    budget: usize,
    mut polled: usize,
    preempt: Option<&PreemptState>,
    cur_slot: CurTaskSlot<'_>,
  ) -> (usize, bool) {
    let slice_ns = preempt.map_or(DEFAULT_PREEMPT_SLICE_NS, PreemptState::slice_ns);
    let mut round_elapsed_ns: u64 = 0;
    #[cfg(feature = "std")]
    let mut last_sample: Option<Instant> = None;
    while polled < budget {
      let g0_active = !self.ready.borrow().is_empty();
      let Some(gid) = ({ self.sched_group.borrow().pick_wfq(g0_active) }) else {
        return (polled, true);
      };
      let active_before = self.non_default_mask.get() | u8::from(g0_active);
      let hdr = if gid == 0 {
        // SAFETY: `pick_wfq` only names gid 0 when `g0_active`, which means the
        // ready queue is non-empty.
        unsafe { self.ready.borrow_mut().pop().unwrap_unchecked() }
      } else {
        let mut tbl = self.sched_group.borrow_mut();
        let hdr = tbl.pop_extra(gid);
        self.non_default_mask.set(tbl.non_default_mask());
        hdr
      };
      #[cfg(feature = "std")]
      if active_before.count_ones() > 1 && last_sample.is_none() {
        last_sample = Some(Instant::now());
      }
      self.running_gid.set(Some(gid as u8));
      // SAFETY: the queue entry owns one reference and transfers it to the poll.
      unsafe { RawTask::from_raw(hdr) }.poll_once_with_cur(cur_slot);
      let g0_now = !self.ready.borrow().is_empty();
      let active_mask = self.non_default_mask.get() | u8::from(g0_now);
      let multi_active = (active_before | active_mask).count_ones() > 1;
      if multi_active {
        // A bare target has no monotonic source inside the scheduler kernel, so
        // one poll is charged the minimum unit of virtual time; the poll-count
        // preemption fallback of `sched` still guarantees that a group yields.
        #[cfg(feature = "std")]
        let dt_ns = match last_sample.as_mut() {
          Some(start) => sample_elapsed(start),
          None => {
            last_sample = Some(Instant::now());
            1
          }
        };
        #[cfg(not(feature = "std"))]
        let dt_ns = 1;
        // `round_elapsed_ns` decides when the round ends, so it keeps the raw
        // wall-clock delta including off-CPU time; only the WFQ charge is capped
        // to one slice by `charge` so an OS preemption cannot debit the group.
        round_elapsed_ns = round_elapsed_ns.saturating_add(dt_ns);
        self
          .sched_group
          .borrow_mut()
          .charge(gid, dt_ns, slice_ns, active_mask);
      } else {
        #[cfg(feature = "std")]
        {
          last_sample = None;
        }
      }
      polled += 1;
      if preempt.is_some_and(PreemptState::take_trigger)
        || (multi_active && slice_ns > 0 && round_elapsed_ns >= slice_ns)
      {
        return (polled, false);
      }
    }
    (polled, false)
  }

  /// Closes one drive round: reports what remains and drops idle vruntime debt.
  fn finish_drive(&self, polled: usize, known_idle: bool) -> DriveStat {
    let has_more =
      !known_idle && (!self.ready.borrow().is_empty() || self.non_default_mask.get() != 0);
    if !has_more {
      self.reset_vruntime_on_idle();
    }
    DriveStat { polled, has_more }
  }

  /// Drops the accumulated WFQ debt once the core has nothing runnable.
  ///
  /// An idle core owes no virtual time, so keeping the debt of the previous
  /// active window would make a high-share group pay for time it never consumed
  /// as soon as work returns. A group that is only mid-poll keeps its history,
  /// because it did consume time in this window.
  ///
  /// A core that never configured or ran an auxiliary group owns an untouched
  /// table, so the call returns after one `Cell` read without borrowing the
  /// table, checking the queue or clearing the virtual-runtime array.
  #[inline]
  fn reset_vruntime_on_idle(&self) {
    if !self.multi_group_active.get() {
      return;
    }
    if self.running_gid.get().is_some() {
      return;
    }
    self.sched_group.borrow_mut().reset_vruntime_on_idle();
  }

  /// Pops one task from any scheduling group during teardown.
  pub(super) fn pop_any(&self) -> Option<NonNull<TaskHdr>> {
    if let Some(hdr) = self.ready.borrow_mut().pop() {
      return Some(hdr);
    }
    if self.non_default_mask.get() == 0 {
      return None;
    }
    let mut tbl = self.sched_group.borrow_mut();
    let hdr = tbl.pop_any_extra();
    self.non_default_mask.set(tbl.non_default_mask());
    Some(hdr)
  }

  /// Links `hdr` into the active task list of this context.
  fn attach_active(&self, hdr: NonNull<TaskHdr>) {
    state_or(hdr, STATE_ACTIVE_LINKED);
    // SAFETY: the task cell is boxed and pinned for its whole life, and this
    // context owns the list the node is linked into.
    unsafe { self.active_li.borrow_mut().push_back(hdr) };
  }

  /// Blocking pool of this context, created on first use.
  #[cfg(feature = "std")]
  fn blocking_pool(&self) -> &BlockingPool {
    self.blocking.get_or_init(|| {
      // The wake hook is copied out before the pool exists, so a completion
      // raised after this point always reaches the loop.
      BlockingPool::with_wake_hook(self.blocking_cfg.get(), self.wake_hook.borrow().clone())
    })
  }

  /// Offloads `f`, or returns a closed handle once the context is shutting down.
  #[cfg(feature = "std")]
  pub(super) fn spawn_blocking<F, R>(&self, f: F) -> BlockingHandle<R>
  where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
  {
    if self.shutting_down.get() {
      return BlockingHandle::closed();
    }
    self.blocking_pool().spawn(f)
  }

  /// Offloads cancellable `f`, or returns a closed handle while shutting down.
  #[cfg(feature = "std")]
  pub(super) fn spawn_blocking_cancellable<F, R>(&self, f: F) -> BlockingHandle<R>
  where
    F: FnOnce(BlockingCancel) -> R + Send + 'static,
    R: Send + 'static,
  {
    if self.shutting_down.get() {
      return BlockingHandle::closed();
    }
    self.blocking_pool().spawn_cancellable(f)
  }
}

impl Clock for CoreContext {
  #[inline]
  fn now_ns(&self) -> u64 {
    Self::now_ns(self)
  }
}

impl LocalSpawn for CoreContext {
  fn spawn_boxed(&self, fut: Pin<Box<dyn Future<Output = ()>>>) {
    spawn_detached_task_in(self.inner_ptr(), sched_group(), fut);
  }
}

/// Scoped activation of one [`CoreContext`] on the calling thread.
///
/// The guard only removes its own stack entry, so nested contexts, a forgotten
/// guard and a context dropped before an outer guard all stay safe.
pub struct CoreGuard<'a> {
  /// Identifier of this entry in the thread-local entry stack.
  pub(crate) guard_id: u64,
  /// Ties the guard to the context borrow it came from.
  pub(crate) _marker: PhantomData<&'a CoreContext>,
}
