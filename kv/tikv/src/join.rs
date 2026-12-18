//! Abort-on-drop fan-out guard and bounded ready-queue scheduler.

use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  pin::Pin,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};
use std::{collections::VecDeque, io, rc::Rc};

use anydb_base::cold_pin;
use hio::{
  Either, JoinHandle, rt::tuning::SchedGroup, select, sync::AbortToken, try_spawn_local_in,
};

/// Shared completion queue notified in O(1) by per-slot task wakers.
struct ReadyState {
  ready_li: VecDeque<usize>,
  waiter: Option<Waker>,
  closed: bool,
}

/// Per-slot waker target pushed into [`ReadyState`] when its task completes.
struct SlotWake {
  idx: usize,
  queued: Cell<bool>,
  state: Rc<RefCell<ReadyState>>,
}

impl SlotWake {
  /// Enqueues this slot once and wakes any task awaiting `join_next`.
  fn notify(&self) {
    let waiter = {
      let mut state = self.state.borrow_mut();
      if state.closed {
        return;
      }
      if !self.queued.replace(true) {
        state.ready_li.push_back(self.idx);
      }
      state.waiter.take()
    };
    if let Some(waker) = waiter {
      waker.wake();
    }
  }
}

const SLOT_WAKE_VTABLE: RawWakerVTable = RawWakerVTable::new(
  clone_slot_wake,
  wake_slot_wake,
  wake_by_ref_slot_wake,
  drop_slot_wake,
);

/// Clones one `Rc<SlotWake>` refcount for the raw waker.
///
/// # Safety
///
/// `ptr` must come from [`Rc::into_raw`] on a live [`SlotWake`].
unsafe fn clone_slot_wake(ptr: *const ()) -> RawWaker {
  // SAFETY: `ptr` carries a live `Rc<SlotWake>` ownership whose refcount is >= 1.
  unsafe { Rc::increment_strong_count(ptr.cast::<SlotWake>()) };
  RawWaker::new(ptr, &SLOT_WAKE_VTABLE)
}

/// Consumes one `Rc<SlotWake>` ownership and signals completion.
///
/// # Safety
///
/// `ptr` must own one `Rc<SlotWake>` refcount created by `Rc::into_raw` or clone.
unsafe fn wake_slot_wake(ptr: *const ()) {
  // SAFETY: `ptr` transfers one owned `Rc<SlotWake>` refcount into this call.
  let wake = unsafe { Rc::from_raw(ptr.cast::<SlotWake>()) };
  wake.notify();
}

/// Signals completion without consuming the `Rc<SlotWake>` refcount.
///
/// # Safety
///
/// `ptr` must point to a live [`SlotWake`] whose refcount remains >= 1 across the call.
unsafe fn wake_by_ref_slot_wake(ptr: *const ()) {
  // SAFETY: `RawWaker` keeps `Rc<SlotWake>` alive until `wake` or `drop`.
  let wake = unsafe { &*ptr.cast::<SlotWake>() };
  wake.notify();
}

/// Drops one `Rc<SlotWake>` refcount owned by the raw waker.
///
/// # Safety
///
/// `ptr` must own one `Rc<SlotWake>` refcount created by `Rc::into_raw` or clone.
unsafe fn drop_slot_wake(ptr: *const ()) {
  // SAFETY: `ptr` transfers one owned `Rc<SlotWake>` refcount to `drop`.
  drop(unsafe { Rc::from_raw(ptr.cast::<SlotWake>()) });
}

/// Builds a [`Waker`] backed by a single-core `Rc<SlotWake>`.
fn into_waker(wake: Rc<SlotWake>) -> Waker {
  let raw = RawWaker::new(Rc::into_raw(wake).cast::<()>(), &SLOT_WAKE_VTABLE);
  // SAFETY: `SLOT_WAKE_VTABLE` implements the `RawWaker` refcount and wake contract for `Rc<SlotWake>`.
  unsafe { Waker::from_raw(raw) }
}

/// Slot holding one resident [`JoinHandle`] and its completion wake handle.
struct JoinSlot<T> {
  handle: JoinHandle<T>,
  wake: Rc<SlotWake>,
}

/// Aborts every task handle that was not consumed when the guard drops.
///
/// Async fan-out paths return early on `AlreadyCommitted`, a failed sibling or
/// a cancelled caller; without the guard the remaining [`JoinHandle`]s are
/// merely detached and their remote RPCs keep running for nobody.
///
/// Each pushed handle registers its own slot waker once, so `join_next` pops
/// ready tasks in O(1) without scanning or re-polling resident handles.
pub(crate) struct JoinGuard<T> {
  slot_li: Vec<Option<JoinSlot<T>>>,
  free_li: Vec<usize>,
  ready_out_li: VecDeque<io::Result<T>>,
  live_cnt: usize,
  state: Rc<RefCell<ReadyState>>,
}

impl<T: 'static> JoinGuard<T> {
  /// Creates an empty guard.
  pub(crate) fn new() -> Self {
    Self {
      slot_li: Vec::new(),
      free_li: Vec::new(),
      ready_out_li: VecDeque::new(),
      live_cnt: 0,
      state: Rc::new(RefCell::new(ReadyState {
        ready_li: VecDeque::new(),
        waiter: None,
        closed: false,
      })),
    }
  }

  /// Number of completed or still-running handles owned by this guard.
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.live_cnt == 0 && self.ready_out_li.is_empty()
  }

  /// Adds one spawned task to the guard and arms its O(1) completion waker.
  pub(crate) fn push(&mut self, mut handle: JoinHandle<T>) {
    let idx = self.free_li.pop().unwrap_or(self.slot_li.len());
    let wake = Rc::new(SlotWake {
      idx,
      queued: Cell::new(false),
      state: Rc::clone(&self.state),
    });
    let waker = into_waker(Rc::clone(&wake));
    let mut cx = Context::from_waker(&waker);
    match Pin::new(&mut handle).poll(&mut cx) {
      Poll::Ready(out) => {
        self.ready_out_li.push_back(out);
        if idx < self.slot_li.len() {
          self.free_li.push(idx);
        }
      }
      Poll::Pending => {
        let entry = JoinSlot { handle, wake };
        if let Some(slot) = self.slot_li.get_mut(idx) {
          *slot = Some(entry);
        } else {
          self.slot_li.push(Some(entry));
        }
        self.live_cnt = self.live_cnt.saturating_add(1);
      }
    }
  }

  /// Awaits the next completed task in any order in O(1) amortized time.
  ///
  /// Removing head-of-line blocking avoids O(R^2) scans when siblings finish
  /// in reverse order, and unconsumed handles stay inside the guard so
  /// dropping it on early return or cancellation aborts every in-flight task.
  pub(crate) async fn join_next(&mut self) -> Option<io::Result<T>> {
    if let Some(out) = self.ready_out_li.pop_front() {
      return Some(out);
    }
    if self.live_cnt == 0 {
      return None;
    }
    poll_fn(|cx| {
      loop {
        let next_idx = self.state.borrow_mut().ready_li.pop_front();
        let Some(idx) = next_idx else {
          if self.live_cnt == 0 {
            return Poll::Ready(None);
          }
          self.state.borrow_mut().waiter = Some(cx.waker().clone());
          return Poll::Pending;
        };
        let Some(slot) = self.slot_li.get_mut(idx).and_then(Option::take) else {
          continue;
        };
        let mut handle = slot.handle;
        let wake = slot.wake;
        match Pin::new(&mut handle).poll(cx) {
          Poll::Ready(out) => {
            self.live_cnt = self.live_cnt.saturating_sub(1);
            self.free_li.push(idx);
            return Poll::Ready(Some(out));
          }
          Poll::Pending => {
            wake.queued.set(false);
            let waker = into_waker(Rc::clone(&wake));
            let mut slot_cx = Context::from_waker(&waker);
            match Pin::new(&mut handle).poll(&mut slot_cx) {
              Poll::Ready(out) => {
                self.live_cnt = self.live_cnt.saturating_sub(1);
                self.free_li.push(idx);
                return Poll::Ready(Some(out));
              }
              Poll::Pending => {
                if let Some(cell) = self.slot_li.get_mut(idx) {
                  *cell = Some(JoinSlot { handle, wake });
                }
              }
            }
          }
        }
      }
    })
    .await
  }
}

impl<T> Drop for JoinGuard<T> {
  fn drop(&mut self) {
    {
      let mut state = self.state.borrow_mut();
      state.closed = true;
      state.waiter = None;
    }
    for entry in self.slot_li.drain(..).flatten() {
      entry.handle.abort();
    }
  }
}

impl<T: 'static> Default for JoinGuard<T> {
  fn default() -> Self {
    Self::new()
  }
}

/// Configuration for bounded multi-region fan-out scheduling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FanoutCfg {
  /// Maximum concurrent in-flight tasks (`W >= 1`).
  pub(crate) max_inflight: usize,
  /// Maximum combined encoded payload bytes allowed in flight before backpressure.
  pub(crate) max_inflight_byte: usize,
  /// Maximum task spawn count permitted per round (`usize::MAX` in production).
  pub(crate) max_spawn: usize,
}

impl FanoutCfg {
  /// Builds a fan-out configuration, clamping concurrency to at least one.
  #[inline]
  pub(crate) const fn new(max_inflight: usize, max_inflight_byte: usize) -> Self {
    Self {
      max_inflight: if max_inflight == 0 { 1 } else { max_inflight },
      max_inflight_byte,
      max_spawn: usize::MAX,
    }
  }

  /// Caps total spawns per round (used by tests to exercise spawn failures).
  #[inline]
  pub(crate) const fn with_max_spawn(mut self, max_spawn: usize) -> Self {
    self.max_spawn = max_spawn;
    self
  }

  /// Returns whether a task of `next_byte` may enter alongside current in-flight work.
  ///
  /// Anti-livelock rule: when zero tasks are currently in flight, one task is
  /// admitted even if its payload alone exceeds `max_inflight_byte`.
  #[inline]
  pub(crate) const fn can_admit(
    self,
    inflight_cnt: usize,
    inflight_byte: usize,
    next_byte: usize,
  ) -> bool {
    if inflight_cnt >= self.max_inflight {
      return false;
    }
    if inflight_cnt == 0 {
      return true;
    }
    inflight_byte.saturating_add(next_byte) <= self.max_inflight_byte
  }
}

/// Control decision returned after processing one completed fan-out task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FanoutStep {
  /// Continue admitting queued tasks and awaiting in-flight tasks.
  Continue,
  /// Stop admitting queued tasks, but drain tasks already in flight.
  StopAdmit,
  /// Stop immediately and abort any remaining in-flight tasks on drop.
  Abort,
}

/// Failure raised by the bounded fan-out scheduler itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FanoutError {
  /// Local executor rejected spawning a task.
  SpawnFailed,
  /// Spawned task exited without producing an output.
  TaskFailed,
  /// Cooperative abort token fired before or during fan-out.
  Aborted,
}

/// Environment inputs for one bounded fan-out run.
#[derive(Clone, Copy)]
pub(crate) struct FanoutCtx<'a> {
  pub(crate) cfg: FanoutCfg,
  pub(crate) group: SchedGroup,
  pub(crate) abort: Option<&'a AbortToken>,
}

impl<'a> FanoutCtx<'a> {
  /// Runs `task_li` under bounded concurrency and in-flight byte budget.
  ///
  /// Tasks enter in original order `0..task_li.len()`. Whenever any in-flight
  /// task finishes, its slot and payload bytes are freed immediately and the
  /// next ready task is admitted. Dropping this future aborts all in-flight
  /// tasks through [`JoinGuard`].
  pub(crate) async fn run<Item, Out, ByteOf, Spawn, Fut, OnDone>(
    self,
    task_li: Vec<Item>,
    byte_of: ByteOf,
    mut spawn_task: Spawn,
    mut on_done: OnDone,
  ) -> Result<(), FanoutError>
  where
    Out: 'static,
    ByteOf: Fn(&Item) -> usize,
    Spawn: FnMut(usize, Item) -> Fut,
    Fut: Future<Output = Out> + 'static,
    OnDone: FnMut(usize, Out) -> FanoutStep,
  {
    if task_li.is_empty() {
      return Ok(());
    }
    let mut iter = task_li.into_iter().enumerate();
    let mut pending = iter.next();
    let mut guard = JoinGuard::<(usize, usize, Out)>::new();
    let mut inflight_cnt = 0_usize;
    let mut inflight_byte = 0_usize;
    let mut spawned_cnt = 0_usize;
    let mut admit_open = true;

    loop {
      if admit_open {
        loop {
          let Some((idx, item)) = pending.take() else {
            break;
          };
          if self.abort.is_some_and(AbortToken::is_aborted) {
            return Err(FanoutError::Aborted);
          }
          let item_byte = byte_of(&item);
          if !self.cfg.can_admit(inflight_cnt, inflight_byte, item_byte) {
            pending = Some((idx, item));
            break;
          }
          if spawned_cnt >= self.cfg.max_spawn {
            return Err(FanoutError::SpawnFailed);
          }
          // Box the per-item future outside this frame so each spawned TaskCell
          // holds only a pointer instead of the full RPC state machine.
          let fut = cold_pin(|| spawn_task(idx, item));
          let Ok(handle) = try_spawn_local_in(self.group, async move {
            let out = fut.await;
            (idx, item_byte, out)
          }) else {
            return Err(FanoutError::SpawnFailed);
          };
          guard.push(handle);
          spawned_cnt = spawned_cnt.saturating_add(1);
          inflight_cnt = inflight_cnt.saturating_add(1);
          inflight_byte = inflight_byte.saturating_add(item_byte);
          pending = iter.next();
        }
      }
      if guard.is_empty() {
        break;
      }
      let joined = match self.abort {
        Some(token) => match select(guard.join_next(), token.aborted()).await {
          Either::Left(joined) => joined,
          Either::Right(()) => return Err(FanoutError::Aborted),
        },
        None => guard.join_next().await,
      };
      let Some(joined) = joined else {
        break;
      };
      let Ok((idx, item_byte, out)) = joined else {
        return Err(FanoutError::TaskFailed);
      };
      inflight_cnt = inflight_cnt.saturating_sub(1);
      inflight_byte = inflight_byte.saturating_sub(item_byte);
      match on_done(idx, out) {
        FanoutStep::Continue => {}
        FanoutStep::StopAdmit => admit_open = false,
        FanoutStep::Abort => return Ok(()),
      }
    }
    Ok(())
  }
}
