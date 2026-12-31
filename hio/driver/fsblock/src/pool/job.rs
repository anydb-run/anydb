use super::*;

/// Path buffer parked in the idle pool of the core.
///
/// The wrapper keeps the idle list a vector of pointers; storing the inline
/// table by value would move 256 bytes through every take and return.
pub(crate) struct IdlePath(pub(super) Box<OpenPath>);

/// Segment table parked in the idle pool of the core.
pub(crate) struct IdleIov(pub(super) Box<IovSet>);

/// Buffer a finished operation hands back to the core for reuse.
pub(super) enum RecycleBox {
  /// Inline path buffer of an open.
  Path(Box<OpenPath>),
  /// Segment table of a scatter/gather transfer.
  Iov(Box<IovSet>),
}

/// One job waiting in the submission ring.
pub(super) struct SubJob {
  /// Slot the completion belongs to.
  pub(super) key: SlotKey,
  /// Ring slot whose cancel flag guards this job.
  pub(super) ring_id: u8,
  /// Operation the worker runs.
  pub(super) op: FsOp,
}

/// One completion waiting in the completion ring.
pub(super) struct DoneJob {
  /// Slot the completion belongs to.
  pub(super) key: SlotKey,
  /// Ring slot to hand back once the core drained this entry.
  pub(super) ring_id: u8,
  /// Result the core stores for the future.
  pub(super) outcome: FsOutcome,
  /// Buffer the worker wants back in the idle pools, `None` when it was
  /// dropped on a cancelled or panicked path.
  pub(super) recycle: Option<RecycleBox>,
}

// Every ring entry must stay inside one cache line: a slot copy at enqueue and
// dequeue is otherwise the dominant cost of a synchronous file burst.
const _: () = assert!(size_of::<FsOp>() <= 48);
const _: () = assert!(size_of::<SubJob>() <= 64);
const _: () = assert!(size_of::<DoneJob>() <= 64);

/// One job that could not get a ring slot and waits for one.
pub(super) struct StagedJob {
  /// Slot allocated when the job was accepted.
  pub(super) key: SlotKey,
  /// Operation the worker will run.
  pub(super) op: FsOp,
}

/// One node of the intrusive staging queue.
pub(super) struct StageNode {
  /// Staged job, `None` while the node is detached.
  job: Option<StagedJob>,
  /// Previous staged slot index.
  prev: Option<u32>,
  /// Next staged slot index.
  next: Option<u32>,
}

impl StageNode {
  /// Detached node ready for reuse.
  const fn vacant() -> Self {
    Self {
      job: None,
      prev: None,
      next: None,
    }
  }
}

/// Intrusive doubly linked queue of jobs waiting for a ring slot.
///
/// Nodes are addressed by slot index, so cancelling a staged future unlinks
/// its node and releases the operation in constant time without walking the
/// queue or leaving a stale key behind.
pub(super) struct StagingQueue {
  /// Nodes indexed by slot index.
  pub(super) node_li: Vec<StageNode>,
  /// Head slot index of the queue.
  head: Option<u32>,
  /// Tail slot index of the queue.
  tail: Option<u32>,
}

impl StagingQueue {
  /// Creates an empty queue.
  pub(super) const fn new() -> Self {
    Self {
      node_li: Vec::new(),
      head: None,
      tail: None,
    }
  }

  /// Grows the node table so `idx` is addressable.
  fn ensure(&mut self, idx: usize) {
    if self.node_li.len() <= idx {
      self.node_li.resize_with(idx + 1, StageNode::vacant);
    }
  }

  /// Links `job` at the head or tail of the queue.
  pub(super) fn push(&mut self, idx: usize, job: StagedJob, front: bool) {
    self.ensure(idx);
    let cur = idx as u32;
    let (prev, next) = if front {
      let head = self.head;
      if let Some(head) = head {
        self.node_li[head as usize].prev = Some(cur);
      } else {
        self.tail = Some(cur);
      }
      self.head = Some(cur);
      (None, head)
    } else {
      let tail = self.tail;
      if let Some(tail) = tail {
        self.node_li[tail as usize].next = Some(cur);
      } else {
        self.head = Some(cur);
      }
      self.tail = Some(cur);
      (tail, None)
    };
    let node = &mut self.node_li[idx];
    debug_assert!(node.job.is_none(), "a slot stages only one job at a time");
    node.job = Some(job);
    node.prev = prev;
    node.next = next;
  }

  /// Removes the head job from the queue.
  pub(super) fn pop_front(&mut self) -> Option<StagedJob> {
    let head = self.head?;
    self.unlink(head as usize)
  }

  /// Unlinks the node of `idx` and returns its staged job, if any.
  pub(super) fn unlink(&mut self, idx: usize) -> Option<StagedJob> {
    let node = self.node_li.get_mut(idx)?;
    let job = node.job.take()?;
    let prev = node.prev.take();
    let next = node.next.take();
    match prev {
      Some(prev) => self.node_li[prev as usize].next = next,
      None => self.head = next,
    }
    match next {
      Some(next) => self.node_li[next as usize].prev = prev,
      None => self.tail = prev,
    }
    Some(job)
  }

  /// Detaches every node, keeping the node table allocation.
  pub(super) fn clear(&mut self) {
    self.node_li.clear();
    self.head = None;
    self.tail = None;
  }
}

/// State shared by the core and the disk worker.
pub(super) struct PoolShared {
  /// Jobs pushed by the core.
  pub(super) sub_ring: SpscRing<SubJob>,
  /// Completions pushed by the worker.
  pub(super) done_ring: SpscRing<DoneJob>,
  /// Cancel flag of each ring slot.
  pub(super) cancel_li: [AtomicBool; RING_CAP],
  /// Set when the pool is being dropped.
  pub(super) shutdown: AtomicBool,
  /// Whether a completion already requested a wake the core has not drained
  /// yet, so later completions of the same batch skip the wake syscall.
  pub(super) wake_armed: AtomicBool,
  /// Set by the worker just before it returns, so teardown blocks on this
  /// epoch instead of polling `JoinHandle::is_finished`.
  pub(super) exit_bell: AtomicU32,
  /// Doorbell the worker parks on and the core rings.
  pub(super) doorbell: Doorbell,
  /// Jobs short-circuited by their cancel flag.
  pub(super) skipped_cancel_cnt: AtomicU64,
  /// Quality-of-service class the worker reported, zero before it starts.
  pub(super) worker_qos: AtomicU32,
  /// Wake handle of the owning loop.
  pub(super) wake: Box<dyn WakeSignal>,
}

/// Main-core state of one pool.
pub(super) struct PoolState {
  /// Slots and pages of the accepted operations.
  pub(super) slab: PagedSlab,
  /// Outcome of each slot index, filled by the completion drain.
  pub(super) outcome_li: Vec<Option<FsOutcome>>,
  /// Ring slot of each slot index, empty while the job is still staged.
  pub(super) slot_ring_li: Vec<Option<u8>>,
  /// Bit set per free ring slot.
  pub(super) ring_free: [u64; RING_WORD_CNT],
  /// Jobs holding a ring slot or staged inline open completion.
  pub(super) in_flight_cnt: usize,
  /// Intrusive queue of jobs waiting for a ring slot.
  pub(super) staging: StagingQueue,
  /// Inline open outcomes staged for the next turn's drain.
  pub(super) inline_ready_li: VecDeque<(SlotKey, FsOutcome)>,
  /// Abandoned payload of each slot index, dropped by the completion drain.
  pub(super) orphan_li: Vec<Option<Box<dyn Any>>>,
  /// Wakers collected by the completion drain.
  pub(super) waker_buf: Vec<Waker>,
  /// Idle path buffers returned by finished opens.
  pub(super) path_pool_li: Vec<IdlePath>,
  /// Idle segment tables returned by finished scatter/gather transfers.
  pub(super) iov_pool_li: Vec<IdleIov>,
  /// Whether fast worker opens armed core-thread inline opens.
  pub(super) open_inline_armed: bool,
  /// Whether consecutive slow inline opens retired the inline path.
  pub(super) open_inline_off: bool,
  /// Consecutive slow inline open count.
  pub(super) open_slow_streak: u8,
}

impl PoolState {
  /// Creates the empty core state.
  pub(super) fn new() -> Self {
    Self {
      slab: PagedSlab::with_min_keep_page(0),
      outcome_li: Vec::new(),
      slot_ring_li: Vec::new(),
      ring_free: [u64::MAX; RING_WORD_CNT],
      in_flight_cnt: 0,
      staging: StagingQueue::new(),
      inline_ready_li: VecDeque::new(),
      orphan_li: Vec::new(),
      waker_buf: Vec::new(),
      path_pool_li: Vec::new(),
      iov_pool_li: Vec::new(),
      open_inline_armed: false,
      open_inline_off: false,
      open_slow_streak: 0,
    }
  }
}
