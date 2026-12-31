use super::*;

/// Consecutive LIFO picks allowed before the FIFO end must run.
pub const LIFO_STREAK_MAX: u8 = 3;
/// Tasks polled per drive round before the loop harvests I/O and timers.
///
/// Tuned empirically: a prime deliberately kept below the 256-entry
/// `L1_RING_CAP`, large enough to amortize the poll overhead over a useful
/// batch, yet small enough that a self-waking root cannot keep I/O and timer
/// harvests waiting for long.
pub const COOP_BUDGET: u8 = 61;

assert_size!([Option<NonNull<TaskHdr>>; L1_RING_CAP], 2048);

/// Hybrid ready queue with no heap allocation at any point.
///
/// Entries are served from the ring in FIFO order while the LIFO slot serves one
/// recently woken task for at most `LIFO_STREAK_MAX` consecutive picks. Once
/// the ring is full, later entries chain through the task header itself, so a
/// burst never grows an array.
///
/// `CAP` is the inline ring capacity: `L1_RING_CAP` for the group-0 queue and
/// `0` for an auxiliary group, whose entries then all travel the intrusive
/// chain. One implementation covers both shapes.
pub struct ReadyQueue<const CAP: usize = L1_RING_CAP> {
  /// Fixed ring of task slots, resident in L1.
  ring: [Option<NonNull<TaskHdr>>; CAP],
  /// Index of the oldest ring entry.
  head: u16,
  /// Index one past the newest ring entry.
  tail: u16,
  /// Consecutive picks taken from [`Self::lifo_slot`].
  lifo_streak: u8,
  /// Task woken last, served before older entries within the streak cap.
  lifo_slot: Option<NonNull<TaskHdr>>,
  /// First task of the intrusive overflow chain.
  overflow_head: Option<NonNull<TaskHdr>>,
  /// Last task of the intrusive overflow chain.
  overflow_tail: Option<NonNull<TaskHdr>>,
  /// Number of tasks currently linked in the overflow chain.
  overflow_len: usize,
  /// Keeps the queue `!Send + !Sync`.
  _marker: PhantomData<*mut ()>,
}

impl<const CAP: usize> ReadyQueue<CAP> {
  /// Index mask of a ring slot; unused when `CAP == 0`.
  const RING_MASK: usize = CAP.wrapping_sub(1);

  /// Creates an empty queue.
  #[inline]
  pub const fn new() -> Self {
    Self {
      ring: [None; CAP],
      head: 0,
      tail: 0,
      lifo_streak: 0,
      lifo_slot: None,
      overflow_head: None,
      overflow_tail: None,
      overflow_len: 0,
      _marker: PhantomData,
    }
  }

  /// Total number of queued tasks, including the LIFO slot.
  #[inline]
  pub fn len(&self) -> usize {
    self.ring_len() + self.overflow_len + usize::from(self.lifo_slot.is_some())
  }

  /// Whether no task is queued.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Number of tasks held in the fixed ring.
  #[inline]
  fn ring_len(&self) -> usize {
    self.tail.wrapping_sub(self.head) as usize
  }

  /// Appends `hdr` at the FIFO end.
  ///
  /// The ring accepts entries only while the overflow chain is empty, so the
  /// order across ring and chain stays strictly FIFO.
  ///
  /// # Safety
  ///
  /// `hdr` must point to a live `TaskCell` owned by the current thread, must
  /// carry one unqueued local reference that the queue takes over, and must not
  /// already be queued.
  pub unsafe fn push_fifo(&mut self, hdr: NonNull<TaskHdr>) {
    if self.overflow_head.is_none() && self.ring_len() < CAP {
      let idx = usize::from(self.tail) & Self::RING_MASK;
      self.ring[idx] = Some(hdr);
      self.tail = self.tail.wrapping_add(1);
      return;
    }
    // SAFETY: forwarded from this method's contract.
    unsafe { chain_push(&mut self.overflow_head, &mut self.overflow_tail, hdr) };
    self.overflow_len += 1;
  }

  /// Stores `hdr` in the LIFO slot, pushing the displaced entry to the FIFO end.
  ///
  /// # Safety
  ///
  /// `hdr` must point to a live `TaskCell` owned by the current thread, must
  /// carry one unqueued local reference that the queue takes over, and must not
  /// already be queued.
  pub unsafe fn push_lifo(&mut self, hdr: NonNull<TaskHdr>) {
    if let Some(prev) = self.lifo_slot.replace(hdr) {
      // SAFETY: the displaced entry is already owned by this queue, so it still
      // fulfils the same invariant as the new argument.
      unsafe { self.push_fifo(prev) };
    }
  }

  /// Removes the oldest task in strict FIFO order.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn pop_fifo(&mut self) -> Option<NonNull<TaskHdr>> {
    pop_ring_fifo(
      &mut self.ring,
      &mut self.head,
      &mut self.tail,
      &mut self.overflow_head,
      &mut self.overflow_tail,
      &mut self.overflow_len,
    )
  }

  /// Removes the next task, preferring the LIFO slot within the streak cap.
  pub fn pop(&mut self) -> Option<NonNull<TaskHdr>> {
    let Self {
      ring,
      head,
      tail,
      lifo_slot,
      lifo_streak,
      overflow_head,
      overflow_tail,
      overflow_len,
      ..
    } = self;
    pop_lifo_first(lifo_slot, lifo_streak, || {
      pop_ring_fifo(ring, head, tail, overflow_head, overflow_tail, overflow_len)
    })
  }

  /// Drops every queued task and releases the queue reference each entry owns.
  pub fn clear(&mut self) {
    while let Some(hdr) = self.pop() {
      release_queue_ref(hdr);
    }
  }
}

/// Appends `hdr` at the tail of one intrusive FIFO chain.
///
/// The intrusive chain is the overflow end of [`ReadyQueue`] and the whole FIFO
/// end of `GroupQueue`, so the link update lives in one place.
///
/// # Safety
///
/// `hdr` must point to a live `TaskCell` owned by the current thread, carry one
/// unqueued local reference the caller transfers to the chain, and not already
/// be linked into any queue.
#[inline]
pub(crate) unsafe fn chain_push(
  head: &mut Option<NonNull<TaskHdr>>,
  tail: &mut Option<NonNull<TaskHdr>>,
  hdr: NonNull<TaskHdr>,
) {
  queue_next_set(hdr, None);
  match *tail {
    Some(t) => queue_next_set(t, Some(hdr)),
    None => *head = Some(hdr),
  }
  *tail = Some(hdr);
}

/// Pops the next task from a LIFO slot under the `LIFO_STREAK_MAX` cap.
///
/// `fifo_pop` reports the FIFO end of the owning queue. The slot is served first
/// while its streak is below the cap, then one FIFO entry, which resets the
/// streak. A slot skipped only by the cap is served last and starts a fresh
/// streak of one, so neither a self-waking task nor an empty slot can starve the
/// FIFO end. Group 0's ring and every auxiliary group share this arbitration.
#[inline]
pub(crate) fn pop_lifo_first(
  lifo_slot: &mut Option<NonNull<TaskHdr>>,
  lifo_streak: &mut u8,
  fifo_pop: impl FnOnce() -> Option<NonNull<TaskHdr>>,
) -> Option<NonNull<TaskHdr>> {
  if *lifo_streak < LIFO_STREAK_MAX
    && let Some(hdr) = lifo_slot.take()
  {
    *lifo_streak += 1;
    return Some(hdr);
  }
  if let Some(hdr) = fifo_pop() {
    *lifo_streak = 0;
    return Some(hdr);
  }
  let hdr = lifo_slot.take()?;
  *lifo_streak = 1;
  Some(hdr)
}

/// Removes the oldest task from the L1 ring, then from its overflow chain.
///
/// The fields are taken one by one so [`pop_lifo_first`] can borrow the LIFO slot
/// and this FIFO end at the same time.
#[inline]
fn pop_ring_fifo<const CAP: usize>(
  ring: &mut [Option<NonNull<TaskHdr>>; CAP],
  head: &mut u16,
  tail: &mut u16,
  overflow_head: &mut Option<NonNull<TaskHdr>>,
  overflow_tail: &mut Option<NonNull<TaskHdr>>,
  overflow_len: &mut usize,
) -> Option<NonNull<TaskHdr>> {
  let ring_len = (*tail).wrapping_sub(*head) as usize;
  if ring_len > 0 {
    let idx = usize::from(*head) & CAP.wrapping_sub(1);
    let hdr = ring[idx].take();
    *head = (*head).wrapping_add(1);
    return hdr;
  }
  let hdr = (*overflow_head)?;
  *overflow_head = queue_next_get(hdr);
  queue_next_set(hdr, None);
  *overflow_len -= 1;
  if *overflow_len == 0 {
    *overflow_tail = None;
  }
  Some(hdr)
}

/// Clears the scheduled marker and releases one queued local reference.
///
/// Every queued entry owns exactly one local reference. The marker is cleared
/// before the release because a destructor may wake the task again; a stale
/// marker would then swallow that wake-up.
pub(crate) fn release_queue_ref(hdr: NonNull<TaskHdr>) {
  let state = state_get(hdr);
  if state & (STATE_COMPLETED | STATE_REMOTE_CLEANUP) == 0 {
    state_and(hdr, !STATE_SCHEDULED);
  }
  // The FIFO hint only describes an entry that is actually queued, so it must
  // not survive a release that never reached the ready queue.
  slot_flag_set(hdr, slot_flag_get(hdr) & !FLAG_YIELD_FIFO);
  // SAFETY: the caller transfers the single local reference owned by the queue
  // entry, and the drop releases exactly that reference.
  drop(unsafe { RawTask::from_raw(hdr) });
}

impl<const CAP: usize> Default for ReadyQueue<CAP> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<const CAP: usize> Drop for ReadyQueue<CAP> {
  fn drop(&mut self) {
    self.clear();
  }
}

/// Outcome of one bounded drive round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DriveStat {
  /// Tasks polled during the round.
  pub polled: usize,
  /// Whether the queue still holds work after the round.
  pub has_more: bool,
}

const _: () = assert!(size_of::<ReadyQueue>() == 2088);
