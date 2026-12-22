//! Tickless scheduling and dirty-debounce primitives.
//!
//! A [`TicklessScheduler`] keeps a min-heap of deadlines and one reusable
//! [`TimerSlot`]. With no pending deadline it arms no timer at all and suspends
//! on a [`Notify`]; with pending deadlines it re-arms that single slot in place
//! to the earliest one, so a wakeup never allocates a `Sleep`.
//!
//! A [`DirtyDebouncer`] suspends completely while clean. The first write marks
//! it dirty and broadcasts one wakeup; the flusher then waits one debounce
//! interval. Later writes inside that interval only advance the version, so the
//! flusher never resets its timer and never loses a write that raced the flush.

use core::{
  cell::{Cell, RefCell},
  cmp::{Ordering, Reverse},
  future::{Future, poll_fn},
  pin::Pin,
  task::{Context, Poll},
  time::Duration,
};
use std::{collections::BinaryHeap, rc::Rc};

use hio::select;
use hio_exec::{TimerSlot, now_ns};
use hio_sync::{Notify, Watch};

/// One queued deadline.
struct SchedEntry<K> {
  deadline_ns: u64,
  seq: u64,
  key: K,
}

impl<K> PartialEq for SchedEntry<K> {
  fn eq(&self, other: &Self) -> bool {
    self.deadline_ns == other.deadline_ns && self.seq == other.seq
  }
}

impl<K> Eq for SchedEntry<K> {}

impl<K> PartialOrd for SchedEntry<K> {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl<K> Ord for SchedEntry<K> {
  fn cmp(&self, other: &Self) -> Ordering {
    self
      .deadline_ns
      .cmp(&other.deadline_ns)
      .then_with(|| self.seq.cmp(&other.seq))
  }
}

/// Shared queue state observed by the driver and every handle.
struct SchedState<K> {
  heap: BinaryHeap<Reverse<SchedEntry<K>>>,
  notify: Rc<Notify>,
  seq: u64,
}

/// Cloneable producer side of one [`TicklessScheduler`].
///
/// A producer never touches the timer slot; it only pushes a deadline and, when
/// that deadline becomes the new earliest, wakes the driver through `Notify`.
pub struct TicklessHandle<K> {
  state: Rc<RefCell<SchedState<K>>>,
}

impl<K> Clone for TicklessHandle<K> {
  fn clone(&self) -> Self {
    Self {
      state: Rc::clone(&self.state),
    }
  }
}

impl<K> TicklessHandle<K> {
  /// Queues `key` to fire at absolute runtime-nanosecond `deadline_ns`.
  pub fn schedule(&self, key: K, deadline_ns: u64) {
    let notify = {
      let mut state = self.state.borrow_mut();
      let earlier = state
        .heap
        .peek()
        .is_none_or(|entry| deadline_ns < entry.0.deadline_ns);
      state.seq = state.seq.wrapping_add(1);
      let seq = state.seq;
      state.heap.push(Reverse(SchedEntry {
        deadline_ns,
        seq,
        key,
      }));
      earlier.then(|| Rc::clone(&state.notify))
    };
    if let Some(notify) = notify {
      notify.notify_one();
    }
  }

  /// Queues `key` to fire after `delay`.
  pub fn schedule_after(&self, key: K, delay: Duration) {
    let deadline_ns = now_ns().saturating_add(u64::try_from(delay.as_nanos()).unwrap_or(u64::MAX));
    self.schedule(key, deadline_ns);
  }

  /// Whether no deadline is queued.
  pub fn is_empty(&self) -> bool {
    self.state.borrow().heap.is_empty()
  }

  /// Number of queued deadlines, including superseded duplicates.
  pub fn pending_len(&self) -> usize {
    self.state.borrow().heap.len()
  }
}

/// Driver side of a tickless min-heap scheduler.
pub struct TicklessScheduler<K> {
  state: Rc<RefCell<SchedState<K>>>,
  timer: Pin<Box<TimerSlot>>,
}

impl<K> Default for TicklessScheduler<K> {
  fn default() -> Self {
    Self::new()
  }
}

impl<K> TicklessScheduler<K> {
  /// Creates an idle scheduler with one reusable timer slot.
  pub fn new() -> Self {
    Self {
      state: Rc::new(RefCell::new(SchedState {
        heap: BinaryHeap::new(),
        notify: Rc::new(Notify::new()),
        seq: 0,
      })),
      timer: Box::pin(TimerSlot::new()),
    }
  }

  /// Creates a producer handle sharing this scheduler's queue.
  pub fn handle(&self) -> TicklessHandle<K> {
    TicklessHandle {
      state: Rc::clone(&self.state),
    }
  }

  /// Whether no deadline is queued.
  pub fn is_idle(&self) -> bool {
    self.state.borrow().heap.is_empty()
  }

  /// Whether the reusable timer slot currently tracks a deadline.
  ///
  /// A fully idle scheduler returns `false`: no timer, hence no wakeup.
  pub fn timer_armed(&self) -> bool {
    self.timer.is_armed()
  }

  /// Awaits the earliest deadline and returns its key.
  ///
  /// While the queue is empty this waits on `Notify` only. While it is non-empty
  /// the single timer slot is re-armed to the earliest deadline; a producer that
  /// inserts an earlier deadline wakes the wait early and the slot is re-armed
  /// again in place.
  pub async fn next(&mut self) -> K {
    loop {
      if let Some(entry) = self.take_due(now_ns()) {
        self.sync_timer();
        return entry.key;
      }
      let Some(deadline_ns) = self.peek_deadline() else {
        self.timer.as_mut().disarm();
        let notify = Rc::clone(&self.state.borrow().notify);
        notify.notified().await;
        continue;
      };
      self.timer.as_mut().rearm(deadline_ns);
      let notify = Rc::clone(&self.state.borrow().notify);
      let wait = SlotWait {
        slot: self.timer.as_mut(),
      };
      let _ = select(notify.notified(), wait).await;
    }
  }

  /// Pops the earliest entry when its deadline is not after `now`.
  fn take_due(&self, now: u64) -> Option<SchedEntry<K>> {
    let mut state = self.state.borrow_mut();
    let due = state
      .heap
      .peek()
      .is_some_and(|entry| entry.0.deadline_ns <= now);
    if due {
      state.heap.pop().map(|Reverse(entry)| entry)
    } else {
      None
    }
  }

  /// Earliest queued deadline.
  fn peek_deadline(&self) -> Option<u64> {
    self
      .state
      .borrow()
      .heap
      .peek()
      .map(|entry| entry.0.deadline_ns)
  }

  /// Re-arms the slot to the new earliest deadline, or disarms it when empty.
  fn sync_timer(&mut self) {
    match self.peek_deadline() {
      Some(deadline_ns) => {
        self.timer.as_mut().rearm(deadline_ns);
      }
      None => {
        self.timer.as_mut().disarm();
      }
    }
  }
}

/// Future adapter polling one borrowed timer slot.
struct SlotWait<'a> {
  slot: Pin<&'a mut TimerSlot>,
}

impl Future for SlotWait<'_> {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    self.get_mut().slot.as_mut().poll_elapsed(cx)
  }
}

/// Shared dirty flag and write counter.
struct DebounceInner {
  dirty: Cell<bool>,
  version: Cell<u64>,
  watch: Watch<u64>,
}

/// Cloneable write side of one [`DirtyDebouncer`].
pub struct DirtySignal {
  inner: Rc<DebounceInner>,
}

impl DirtySignal {
  /// Marks the state dirty and wakes the flusher on the first write.
  ///
  /// Every call advances the version so a flush that races a new write keeps
  /// the state dirty; only the clean-to-dirty transition broadcasts.
  pub fn mark(&self) {
    let version = self.inner.version.get().wrapping_add(1);
    self.inner.version.set(version);
    if !self.inner.dirty.replace(true) {
      let _ = self.inner.watch.send_if_modified(|stored| {
        *stored = version;
        true
      });
    }
  }
}

impl Clone for DirtySignal {
  fn clone(&self) -> Self {
    Self {
      inner: Rc::clone(&self.inner),
    }
  }
}

/// Debounced dirty flag that is completely idle while clean.
pub struct DirtyDebouncer {
  inner: Rc<DebounceInner>,
  timer: Pin<Box<TimerSlot>>,
}

impl Default for DirtyDebouncer {
  fn default() -> Self {
    Self::new()
  }
}

impl DirtyDebouncer {
  /// Creates a clean debouncer.
  pub fn new() -> Self {
    Self {
      inner: Rc::new(DebounceInner {
        dirty: Cell::new(false),
        version: Cell::new(0),
        watch: Watch::new(0),
      }),
      timer: Box::pin(TimerSlot::new()),
    }
  }

  /// Creates a write-side signal sharing this debouncer.
  pub fn signal(&self) -> DirtySignal {
    DirtySignal {
      inner: Rc::clone(&self.inner),
    }
  }

  /// Marks the state dirty through the driver side.
  pub fn mark(&self) {
    self.signal().mark();
  }

  /// Whether a flush is due.
  pub fn is_dirty(&self) -> bool {
    self.inner.dirty.get()
  }

  /// Current write version.
  pub fn version(&self) -> u64 {
    self.inner.version.get()
  }

  /// Awaits the first dirty write, then one debounce interval.
  ///
  /// Returns the version observed before the delay. Pass it to
  /// [`Self::mark_clean`] after flushing so a write that landed during the
  /// flush keeps the state dirty for another round. The debounce reuses one
  /// [`TimerSlot`] instead of allocating a fresh `Sleep` every round.
  pub async fn next(&mut self, debounce: Duration) -> u64 {
    let seen = Cell::new(self.inner.watch.version());
    while !self.inner.dirty.get() {
      let _ = self.inner.watch.changed(&seen).await;
    }
    let version = self.inner.version.get();
    if !debounce.is_zero() {
      self.timer.as_mut().rearm_after(debounce);
      poll_fn(|cx| self.timer.as_mut().poll_elapsed(cx)).await;
    }
    version
  }

  /// Clears the dirty flag when no write landed after `version`.
  ///
  /// Returns `true` when the state became clean, or `false` when a newer write
  /// arrived and another round is required.
  pub fn mark_clean(&self, version: u64) -> bool {
    if self.inner.version.get() != version {
      return false;
    }
    self.inner.dirty.set(false);
    true
  }
}
