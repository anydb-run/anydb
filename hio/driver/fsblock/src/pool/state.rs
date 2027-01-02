use super::{job::*, worker::*, *};

/// Lazily started disk pool of one POSIX loop.
///
/// The pool is `!Send + !Sync`: every slot holds payloads that must drop on the
/// core that owns them. Only the ring, the cancel flags and the counters are
/// shared with the worker.
pub struct FsPool {
  /// Worker thread, joined before the core state is released; a worker that
  /// outlives `DROP_JOIN_WAIT` is detached and its parked payloads are leaked.
  pub(super) worker: Option<JoinHandle<()>>,
  /// Core-side slots and staging queue.
  pub(super) state: RefCell<PoolState>,
  /// State shared with the worker.
  pub(super) shared: Arc<PoolShared>,
}

impl FsPool {
  /// Starts the pool and its worker thread.
  ///
  /// `worker_name` names the disk thread so a caller can account for it, and
  /// `wake` interrupts the owning loop once a completion is ready.
  pub fn start(wake: impl RemoteWake + 'static, worker_name: &'static str) -> IoResult<Rc<Self>> {
    let shared = Arc::new(PoolShared {
      sub_ring: SpscRing::new(RING_CAP),
      done_ring: SpscRing::new(RING_CAP),
      cancel_li: [const { AtomicBool::new(false) }; RING_CAP],
      shutdown: AtomicBool::new(false),
      wake_gate: CoalescedWake::new(),
      exit_bell: AtomicU32::new(0),
      doorbell: Doorbell::new(),
      skipped_cancel_cnt: AtomicU64::new(0),
      worker_qos: AtomicU32::new(0),
      wake: Box::new(wake),
    });
    let worker_shared = Arc::clone(&shared);
    let worker = thread::Builder::new()
      .name(worker_name.into())
      .spawn(move || {
        // Publish the exit on every path, including a panic inside the loop, so
        // a bounded teardown wakes instead of waiting out its whole deadline.
        let _exit = WorkerExit(&worker_shared);
        worker_loop(&worker_shared)
      })?;
    Ok(Rc::new(Self {
      worker: Some(worker),
      state: RefCell::new(PoolState::new()),
      shared,
    }))
  }

  /// Takes an idle path buffer, or allocates one when the pool holds none.
  pub(crate) fn take_path_box(&self) -> Box<OpenPath> {
    self
      .state
      .borrow_mut()
      .path_pool_li
      .pop()
      .map_or_else(|| Box::new(OpenPath::empty()), |idle| idle.0)
  }

  /// Returns an inline-opened path buffer to the pool's idle cache.
  pub(crate) fn recycle_path_box(&self, slot: Box<OpenPath>) {
    let mut state = self.state.borrow_mut();
    recycle_box(&mut state, RecycleBox::Path(slot));
  }

  /// Takes an idle segment table, or allocates one when the pool holds none.
  pub(crate) fn take_iov_box(&self) -> Box<IovSet> {
    self
      .state
      .borrow_mut()
      .iov_pool_li
      .pop()
      .map_or_else(|| Box::new(IovSet::empty()), |idle| idle.0)
  }

  /// Whether this pool currently holds reclaimable capacity.
  ///
  /// Live slots and jobs in flight are active work, not idle caches: their
  /// completions wake the loop through the pool itself, so they must not keep
  /// arming the 1 Hz reclaim deadline. Only state an idle pass can release
  /// counts, which is why a pool in steady use reports clean.
  pub fn has_dirty_reclaim(&self) -> bool {
    let state = self.state.borrow();
    state.slab.has_reclaimable()
      || !state.inline_ready_li.is_empty()
      || state.waker_buf.capacity() > IDLE_BUF_CAP
      || state.outcome_li.capacity() > IDLE_BUF_CAP
      || state.staging.node_li.capacity() > IDLE_BUF_CAP
      || state.orphan_li.capacity() > IDLE_BUF_CAP
      || !state.path_pool_li.is_empty()
      || !state.iov_pool_li.is_empty()
  }

  /// Releases idle pages and trims the buffers of a fully idle pool.
  pub fn reclaim_idle(&self, now_ns: u64) {
    let mut state = self.state.borrow_mut();
    state.slab.reclaim_idle(now_ns);
    // Open paths and segment tables are not addressed by slot index: a
    // finished job hands its box back and no live job can reach it again, so
    // these idle buffers are released even while other jobs are in flight. A
    // steady pool therefore stops reporting them instead of holding the 1 Hz
    // deadline until every operation drains.
    state.path_pool_li.clear();
    state.iov_pool_li.clear();
    if state.slab.live_slot_cnt() != 0 {
      return;
    }
    if state.waker_buf.capacity() > IDLE_BUF_CAP {
      state.waker_buf = Vec::new();
    } else {
      state.waker_buf.clear();
    }
    if state.outcome_li.capacity() > IDLE_BUF_CAP {
      state.outcome_li = Vec::new();
      state.slot_ring_li = Vec::new();
    }
    if state.in_flight_cnt == 0 {
      if state.staging.node_li.capacity() > IDLE_BUF_CAP {
        state.staging = StagingQueue::new();
      } else {
        state.staging.clear();
      }
      if state.inline_ready_li.capacity() > IDLE_BUF_CAP {
        state.inline_ready_li = VecDeque::new();
      } else {
        state.inline_ready_li.clear();
      }
    }
    if state.orphan_li.capacity() > IDLE_BUF_CAP {
      state.orphan_li = Vec::new();
    } else {
      state.orphan_li.clear();
    }
  }

  /// Whether fast worker opens have armed core-thread inline opens.
  #[inline]
  pub fn open_inline_now(&self) -> bool {
    let state = self.state.borrow();
    state.open_inline_armed && !state.open_inline_off
  }

  /// Records the elapsed duration of one open call, arming or retiring inline opens.
  ///
  /// Only a successfully measured open may reach this method: a failed or
  /// cancelled open carries no duration, so it can never arm inline opens on a
  /// slow file system where an early `ENOENT` answers from a negative cache.
  pub fn note_open_time(&self, elapsed_ns: u64) {
    let mut state = self.state.borrow_mut();
    if state.open_inline_off {
      return;
    }
    let fast = elapsed_ns <= INLINE_OPEN_FAST_NS;
    if !state.open_inline_armed {
      state.open_inline_armed = fast;
      return;
    }
    if fast {
      state.open_slow_streak = 0;
      return;
    }
    let streak = state.open_slow_streak.saturating_add(1);
    state.open_slow_streak = streak;
    if streak >= SLOW_OPEN_STREAK {
      state.open_inline_off = true;
    }
  }

  /// Stages an inline open completion into the next drain turn without a worker hop.
  pub fn complete_inline<R: 'static>(self: &Rc<Self>, outcome: FsOutcome, owner: R) -> FsFuture<R> {
    let key = {
      let mut state = self.state.borrow_mut();
      let key = state.slab.alloc(KIND_FS, 0);
      let idx = key.idx as usize;
      if state.outcome_li.len() <= idx {
        state.outcome_li.resize_with(idx + 1, || None);
        state.slot_ring_li.resize(idx + 1, None);
      }
      state.outcome_li[idx] = None;
      if let Some(ring) = state.slot_ring_li.get_mut(idx) {
        *ring = None;
      }
      if let Some(entry) = state.orphan_li.get_mut(idx) {
        *entry = None;
      }
      state.in_flight_cnt += 1;
      state.inline_ready_li.push_back((key, outcome));
      key
    };
    FsFuture {
      pool: Rc::clone(self),
      key,
      owner: Some(owner),
      done: false,
    }
  }

  /// Submits one operation and returns the future that yields its outcome.
  pub fn submit<R: 'static>(self: &Rc<Self>, op: FsOp, owner: R) -> FsFuture<R> {
    let (key, pushed) = {
      let mut state = self.state.borrow_mut();
      stage_job(&mut state, &self.shared, op)
    };
    if pushed {
      self.shared.doorbell.ring();
    }
    FsFuture {
      pool: Rc::clone(self),
      key,
      owner: Some(owner),
      done: false,
    }
  }

  /// Submits a burst of operations and returns their futures in order.
  pub fn submit_batch<R: 'static>(
    self: &Rc<Self>,
    job_li: impl IntoIterator<Item = (FsOp, R)>,
  ) -> Vec<FsFuture<R>> {
    // One reservation covers the common case; the iterator may still yield more.
    let job_iter = job_li.into_iter();
    let mut fut_li = Vec::with_capacity(job_iter.size_hint().0);
    let mut pushed = false;
    {
      let mut state = self.state.borrow_mut();
      for (op, owner) in job_iter {
        let (key, ringed) = stage_job(&mut state, &self.shared, op);
        pushed |= ringed;
        fut_li.push(FsFuture {
          pool: Rc::clone(self),
          key,
          owner: Some(owner),
          done: false,
        });
      }
    }
    if pushed {
      self.shared.doorbell.ring();
    }
    fut_li
  }

  /// Number of failed worker wake calls rolled back so far.
  #[inline]
  pub fn wake_err_cnt(&self) -> usize {
    self.shared.wake_gate.err_cnt()
  }

  /// Runs `f` on the disk worker while `owner` keeps its resources alive.
  ///
  /// The result travels through one heap slot per call: `f` writes it on the
  /// worker while the core keeps the box alive, and the completion future hands
  /// it back without an `Arc` or a lock. `owner` travels as the payload of the
  /// submitted job, so a descriptor or buffer it holds stays alive on the core
  /// until the completion is drained or, after cancellation, its orphan drops
  /// following `done_ring` drainage / `worker.join()`. A cancelled caller parks
  /// the `SlotOwner` as well, so the box and any result it holds still drop on
  /// the core that created them.
  ///
  /// When a blocking call is still inside the kernel past `DROP_JOIN_WAIT`,
  /// teardown detaches the worker instead of waiting, and both the parked
  /// `SlotOwner` and `owner` are leaked rather than released: the detached call
  /// keeps writing the slot and reading the buffer or descriptor they own.
  pub async fn run_blocking_with<R: 'static, T: Send + 'static>(
    self: &Rc<Self>,
    owner: R,
    f: impl FnOnce() -> IoResult<T> + Send + 'static,
  ) -> IoResult<T> {
    // SAFETY: `Box::into_raw` never returns null.
    let cell = unsafe {
      NonNull::new_unchecked(Box::into_raw(Box::new(UnsafeCell::new(
        None::<IoResult<T>>,
      ))))
    };
    let slot_ptr = SlotWritePtr(cell);
    let op = FsOp::task(move || {
      let res = f();
      // SAFETY: the worker owns the pointee until it publishes the result, and
      // the core only reads it after the `FsFuture` completes or after its
      // orphan owner is released following `done_ring` drainage / `worker.join()`
      // (a detached teardown leaks that owner, so the pointee stays alive).
      unsafe { slot_ptr.write(res) };
      Ok(0)
    });
    let (outcome, (mut slot_owner, _owner)) = self.submit(op, (SlotOwner(Some(cell)), owner)).await;
    match outcome {
      FsOutcome::Cancelled => Err(cancelled_error()),
      _ => slot_owner
        .take_result()
        .unwrap_or_else(|| Err(io::Error::other(TXT_TASK_ABORTED).into())),
    }
  }

  /// Runs `f` on the disk worker and awaits its result.
  pub async fn run_blocking<T: Send + 'static>(
    self: &Rc<Self>,
    f: impl FnOnce() -> IoResult<T> + Send + 'static,
  ) -> IoResult<T> {
    self.run_blocking_with((), f).await
  }

  /// Runs `f` on the disk worker and reports its byte count.
  ///
  /// The count travels in the job outcome, so only the owned closure is
  /// allocated; the result-slot path of [`Self::run_blocking_with`] is skipped.
  async fn run_blocking_cnt<R: 'static>(
    self: &Rc<Self>,
    owner: R,
    f: impl FnOnce() -> IoResult<usize> + Send + 'static,
  ) -> IoResult<usize> {
    let (outcome, _owner) = self.submit(FsOp::task(f), owner).await;
    outcome.into_cnt()
  }

  /// Runs a unit-result operation on the disk worker, `owner` keeping its
  /// resources alive.
  pub async fn run_blocking_unit_with<R: 'static>(
    self: &Rc<Self>,
    owner: R,
    f: impl FnOnce() -> IoResult<()> + Send + 'static,
  ) -> IoResult<()> {
    self
      .run_blocking_cnt(owner, move || f().map(|()| 0))
      .await
      .map(|_| ())
  }

  /// Runs a unit-result operation on the disk worker.
  pub async fn run_blocking_unit(
    self: &Rc<Self>,
    f: impl FnOnce() -> IoResult<()> + Send + 'static,
  ) -> IoResult<()> {
    self.run_blocking_unit_with((), f).await
  }

  /// Runs a boolean-result operation on the disk worker, `owner` keeping its
  /// resources alive.
  pub async fn run_blocking_bool_with<R: 'static>(
    self: &Rc<Self>,
    owner: R,
    f: impl FnOnce() -> IoResult<bool> + Send + 'static,
  ) -> IoResult<bool> {
    self
      .run_blocking_cnt(owner, move || f().map(usize::from))
      .await
      .map(|n| n != 0)
  }

  /// Slots currently owned by a submitted operation.
  #[inline]
  pub fn live_slot_cnt(&self) -> usize {
    self.state.borrow().slab.live_slot_cnt()
  }

  /// Jobs holding a ring slot.
  #[inline]
  pub fn in_flight_cnt(&self) -> usize {
    self.state.borrow().in_flight_cnt
  }

  /// Jobs short-circuited by their cancel flag.
  #[inline]
  pub fn skipped_cancel_cnt(&self) -> u64 {
    self.shared.skipped_cancel_cnt.load(Ordering::Relaxed)
  }

  /// Quality-of-service class the worker reported, zero before it starts.
  #[inline]
  pub fn worker_qos(&self) -> u32 {
    self.shared.worker_qos.load(Ordering::Relaxed)
  }
}

impl Drop for FsPool {
  fn drop(&mut self) {
    self.shared.shutdown.store(true, Ordering::SeqCst);
    self.shared.doorbell.ring();
    // The worker may still hold a completion in its own stack, so teardown waits
    // for it before the state is released: from then on the core owns the rings
    // alone, and a worker that returned leaves no payload in use, so dropping the
    // state releases every parked one here. A blocking syscall on a stuck device
    // can outlive the loop, so the wait is bounded and the worker is detached
    // past it.
    let joined = match self.worker.take() {
      Some(worker) => join_bounded(&self.shared, worker, DROP_JOIN_WAIT),
      // No worker ever started, so no job can outlive this call.
      None => true,
    };
    if !joined {
      DETACHED_WORKER_CNT.fetch_add(1, Ordering::Relaxed);
      // A detached worker may still be inside `exec_op` for a job whose future
      // was cancelled: it writes that job's `SlotCell` and reads the descriptor,
      // the buffer and the segments of the orphaned owner, which is exactly what
      // the parked payload of the slot owns. Releasing it here would free the slot
      // cell and the buffer under the running call, so the payloads are leaked
      // instead. The leak is the contract of detaching and is only reachable on
      // this abnormal path, where a device call already outlived
      // `DROP_JOIN_WAIT`; every other path releases an orphan when its
      // completion is drained. Nothing else needs this treatment: a staged job
      // never reached the worker, and a completion carries its own ring entry and
      // recycled buffer. The vector itself is dropped, so only the payloads leak.
      for owner in take(&mut self.state.get_mut().orphan_li)
        .into_iter()
        .flatten()
      {
        forget(owner);
      }
    }
    // SAFETY: this state owns the single consumer of its completion ring.
    while unsafe { self.shared.done_ring.try_pop() }.is_some() {}
  }
}

/// Time teardown waits for the disk worker before detaching it.
///
/// The unit tests shorten it, so the detach path stays reachable without
/// stalling the suite for half a second.
const DROP_JOIN_WAIT: Duration = Duration::from_millis(if cfg!(test) { 10 } else { 500 });

/// Disk workers detached because a blocking call outlived the teardown wait.
static DETACHED_WORKER_CNT: AtomicU64 = AtomicU64::new(0);

/// Number of `FsPool` workers detached instead of joined at teardown.
///
/// A non-zero value reports a blocking disk call that outlived its loop past
/// `DROP_JOIN_WAIT`; the worker keeps running until the kernel call returns and
/// then exits on the shutdown flag it already observed. That call keeps the
/// payload of its cancelled job alive, so the descriptor, the buffer and the
/// result slot of that one job are leaked with it.
#[inline]
pub fn detached_worker_cnt() -> u64 {
  DETACHED_WORKER_CNT.load(Ordering::Relaxed)
}

/// Publishes the worker exit epoch when the worker thread returns or unwinds.
struct WorkerExit<'a>(&'a PoolShared);

impl Drop for WorkerExit<'_> {
  fn drop(&mut self) {
    self.0.exit_bell.store(1, Ordering::Release);
    wake_one(&self.0.exit_bell);
  }
}

/// Joins `worker` with a bound, reporting whether it finished in time.
///
/// `JoinHandle::join` has no timeout, so the wait blocks on the worker's exit
/// epoch up to the deadline and detaches past it. Detaching is only sound
/// because the caller leaks every payload the detached worker can still reach;
/// a worker that returned in time leaves no such payload and the core state is
/// released normally.
fn join_bounded(shared: &PoolShared, worker: JoinHandle<()>, wait: Duration) -> bool {
  let deadline = Instant::now() + wait;
  loop {
    if worker.is_finished() {
      let _ = worker.join();
      return true;
    }
    let now = Instant::now();
    if now >= deadline {
      // Dropping the handle detaches the thread instead of blocking the loop on
      // a device call that may never return.
      drop(worker);
      return false;
    }
    // The worker publishes this epoch on every exit path and wakes this wait,
    // so an idle teardown costs one wake instead of a sleep poll.
    if shared.exit_bell.load(Ordering::Acquire) != 0 {
      let _ = worker.join();
      return true;
    }
    let _ = wait_timeout(&shared.exit_bell, 0, deadline - now);
  }
}

/// Delivers a finished operation outcome to its slot or collects its orphaned payload.
fn complete_slot(
  state: &mut PoolState,
  release_li: &mut Vec<Box<dyn Any>>,
  key: SlotKey,
  outcome: FsOutcome,
) {
  let idx = key.idx as usize;
  let orphan = {
    let Some(slot) = state.slab.get_checked_mut(key) else {
      // The slot was already released; drop `outcome` here cleanly.
      return;
    };
    let orphan = matches!(slot.state(), SlotState::Orphan | SlotState::OrphanNotif);
    if !orphan {
      if let Some(slot_out) = state.outcome_li.get_mut(idx) {
        *slot_out = Some(outcome);
      }
      // The slot only records that the result has landed; the actual outcome
      // travels through `outcome_li`.
      if let CompleteAction::Wake(waker) = slot.complete(0, 0, false) {
        state.waker_buf.push(waker);
      }
    }
    orphan
  };
  if orphan {
    // The abandoned payload is parked beside the slot; move it out so it
    // drops on the core that created it, outside the state borrow.
    if let Some(owner) = state.orphan_li.get_mut(idx).and_then(Option::take) {
      release_li.push(owner);
    }
    if let Some(slot) = state.slab.get_checked_mut(key) {
      slot.complete(0, 0, false);
    }
    state.slab.free(key);
  }
}

impl AuxDrain for FsPool {
  fn drain(&self) -> usize {
    // Abandoned payloads are moved out of the state so their destructors run
    // after the `RefCell` borrow is released: a `!Send` owner may call back
    // into the pool, which a live borrow would turn into `BorrowMutError`.
    let mut release_li: Vec<Box<dyn Any>> = Vec::new();
    // One borrow drains the ring, pumps the staging queue and takes the wakers
    // out, so nothing is released or resumed while the state is still borrowed.
    let (drained, pushed, mut waker_buf) = {
      let mut guard = self.state.borrow_mut();
      // One deref of the guard keeps the slot, outcome and waker fields as
      // disjoint borrows of the same state.
      let state: &mut PoolState = &mut guard;
      let mut drained = 0;
      loop {
        // SAFETY: this state owns the single consumer of its completion ring.
        while let Some(done) = unsafe { self.shared.done_ring.try_pop() } {
          drained += 1;
          release_ring(&mut state.ring_free, done.ring_id);
          state.in_flight_cnt -= 1;
          if let Some(boxed) = done.recycle {
            recycle_box(state, boxed);
          }
          let idx = done.key.idx as usize;
          if let Some(ring) = state.slot_ring_li.get_mut(idx) {
            *ring = None;
          }
          complete_slot(state, &mut release_li, done.key, done.outcome);
        }
        // Re-arm after the pop: a later push wakes the loop, while an earlier
        // one that skipped the wake because the flag was still armed is caught
        // by the recheck below. `disarm` pairs `park_fence` with the worker's
        // `SeqCst` swap.
        self.shared.wake_gate.disarm();
        if self.shared.done_ring.is_empty() {
          break;
        }
      }
      while let Some((key, outcome)) = state.inline_ready_li.pop_front() {
        drained += 1;
        state.in_flight_cnt -= 1;
        complete_slot(state, &mut release_li, key, outcome);
      }
      let pushed = pump_staging(state, &self.shared);
      let waker_buf = if state.waker_buf.is_empty() {
        Vec::new()
      } else {
        take(&mut state.waker_buf)
      };
      (drained, pushed, waker_buf)
    };
    if pushed {
      self.shared.doorbell.ring();
    }
    // Destructors of abandoned payloads may re-enter the pool, so they run
    // before any waker is resumed and after the state borrow ended.
    drop(release_li);
    // Wakers run after the borrow ends, so a woken task can enter the pool
    // again; the emptied buffer keeps its allocation for the next burst.
    for waker in waker_buf.drain(..) {
      waker.wake();
    }
    // The buffer goes back only when it still owns capacity; the borrow is
    // taken after every waker ran, so a resumed task never sees a live one.
    if waker_buf.capacity() != 0 {
      let mut state = self.state.borrow_mut();
      if state.waker_buf.is_empty() {
        state.waker_buf = waker_buf;
      }
    }
    drained
  }
}
