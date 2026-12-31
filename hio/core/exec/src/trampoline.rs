//! Single-core `!Send` stackless async recursion trampoline and cooperative replay buffer.
//!
//! Deeply nested async calls that box each frame still nest `Future::poll`
//! synchronously along the OS call stack and overflow fixed worker stacks when
//! recursion reaches thousands of levels. Driving sub-frames through
//! [`Trampoline`] keeps every nested poll and drop at O(1) native stack depth
//! inside a single outer `poll_fn` loop while preserving `Waker` propagation
//! and structured cancellation.
//!
//! Frames live in stable slab slots and each frame owns a wake target that
//! queues only its own frame index into a shared ready ring. A wake therefore
//! costs O(1) in recursion depth and sibling count. A parent frame is never
//! polled while any child frame is suspended, so a parent `select(child,
//! timeout)` cannot observe its timeout branch until the child finishes.
//!
//! [`ReplayBuffer`] captures synchronous-to-async cooperative refill and
//! savepoint-aware replay state shared by embedded host extensions.

use alloc::{
  boxed::Box,
  rc::{Rc, Weak},
  vec::Vec,
};
use core::{
  cell::{Cell, OnceCell, RefCell},
  fmt,
  future::{Future, poll_fn},
  mem::take,
  pin::Pin,
  task::{Context, Poll, Waker},
};
#[cfg(feature = "std")]
use std::thread::LocalKey;

use hio_slab::Slab;

use crate::{
  cold::cold_pin,
  sync_wake::{self, Hub, Slot},
};

type BoxedFut<T> = Pin<Box<dyn Future<Output = T> + 'static>>;

/// Sentinel ready-ring index that wakes the root driver future.
const ROOT_SLOT: usize = usize::MAX;

trait TrampolineTask {
  fn poll_task(&mut self, cx: &mut Context<'_>) -> Poll<()>;
}

struct BoxedTask<T> {
  fut: BoxedFut<T>,
  out: Rc<RefCell<Option<T>>>,
}

impl<T> TrampolineTask for BoxedTask<T> {
  fn poll_task(&mut self, cx: &mut Context<'_>) -> Poll<()> {
    match self.fut.as_mut().poll(cx) {
      Poll::Ready(val) => {
        *self.out.borrow_mut() = Some(val);
        Poll::Ready(())
      }
      Poll::Pending => Poll::Pending,
    }
  }
}

/// One suspended trampoline frame kept in place inside the slab.
///
/// A frame owns the only wake target that identifies it. The target pushes the
/// frame index into the shared ready ring, so only frames that were woken are
/// polled; parent frames stay parked while a child is suspended.
struct FrameSlot {
  /// Boxed frame future while suspended, empty only while being polled.
  task: RefCell<Option<Box<dyn TrampolineTask>>>,
  /// Ready-ring wake target claimed once when the slot is registered.
  target: OnceCell<Slot>,
  /// Waker handed to this frame while polling it.
  waker: OnceCell<Waker>,
  /// Cancellation flag set by the matching `call` future when dropped.
  cancelled: Rc<Cell<bool>>,
  /// Live child frame count used to keep parents parked.
  children: Rc<Cell<usize>>,
  /// Parent child counter decremented when this frame leaves the slab.
  parent_children: Option<Rc<Cell<usize>>>,
  /// Parent wake target notified once the last child finishes.
  parent_wake: Option<Waker>,
  /// Owner trampoline reached when a top-level frame finishes.
  inner: Weak<RefCell<TrampolineInner>>,
  /// Monotonic creation order used to drain frames LIFO on cancellation.
  seq: u64,
}

impl FrameSlot {
  /// Marks the slot wake target dead before the slot leaves the slab.
  fn mark_dead(&self) {
    if let Some(target) = self.target.get() {
      target.mark_dead();
    }
  }

  /// Claims the queued flag of this frame's wake target.
  fn take_queued(&self) -> bool {
    self.target.get().is_some_and(|target| target.take_queued())
  }
}

impl Drop for FrameSlot {
  fn drop(&mut self) {
    self.mark_dead();
    if let Some(parent_children) = &self.parent_children {
      let remaining = parent_children.get().saturating_sub(1);
      parent_children.set(remaining);
      if remaining == 0
        && let Some(parent_wake) = &self.parent_wake
      {
        parent_wake.wake_by_ref();
      }
      return;
    }
    if let Some(inner) = self.inner.upgrade()
      && let Ok(mut inner) = inner.try_borrow_mut()
      && inner.active
    {
      inner.root_ready = true;
    }
  }
}

/// Trampoline state owned by one outer driver loop.
///
/// The slot table keeps every suspended frame at its stable index, while the
/// shared wake hub owns the ready ring of frame indices. A frame waker only
/// enqueues its own slot, so a wake costs O(1) regardless of recursion depth
/// and sibling breadth. A parent frame is never polled while any child frame
/// is suspended: a parent blocked on `select(child, timeout)` cannot observe
/// the timeout branch until its children finish, matching the historical
/// stackless trampoline contract.
struct TrampolineInner {
  /// Stable frame slots recycled through the slab free list.
  slot_tbl: Slab<FrameSlot>,
  /// Shared ready ring and parent wake slot of this core.
  hub: Hub,
  /// Whether an outer driver loop currently owns this trampoline.
  active: bool,
  /// Whether a top-level frame completed and released the root future.
  root_ready: bool,
  /// Frame currently being polled, used to attach nested calls as children.
  polling_idx: Option<u32>,
  /// Next frame creation sequence for LIFO cancellation drains.
  next_seq: u64,
}

impl Default for TrampolineInner {
  fn default() -> Self {
    Self {
      slot_tbl: Slab::new(),
      hub: sync_wake::new_hub(0),
      active: false,
      root_ready: false,
      polling_idx: None,
      next_seq: 0,
    }
  }
}

impl Drop for TrampolineInner {
  fn drop(&mut self) {
    let mut drained = self.slot_tbl.drain_vec();
    for slot in &drained {
      slot.mark_dead();
    }
    self.hub.clear();
    drained.sort_unstable_by_key(|slot| slot.seq);
    while let Some(slot) = drained.pop() {
      drop(slot);
    }
  }
}

/// Marks a per-drive root wake target dead when the driver leaves.
struct SlotDeadGuard<'a> {
  target: &'a Slot,
}

impl Drop for SlotDeadGuard<'_> {
  fn drop(&mut self) {
    self.target.mark_dead();
  }
}

/// Action derived from one ready frame slot before polling outside the borrow.
enum FrameAction {
  /// Cancelled frame that only needs to leave the slab.
  Remove,
  /// Live leaf frame ready for one poll round.
  Poll {
    task: Box<dyn TrampolineTask>,
    waker: Waker,
  },
}

/// Shared per-scope heap stack of boxed futures driven at O(1) native stack depth.
#[derive(Clone, Default)]
pub struct Trampoline {
  inner: Rc<RefCell<TrampolineInner>>,
}

impl fmt::Debug for Trampoline {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let inner = self.inner.borrow();
    f.debug_struct("Trampoline")
      .field("active", &inner.active)
      .field("depth", &inner.slot_tbl.len())
      .finish()
  }
}

impl Trampoline {
  /// Creates an idle trampoline handle.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Whether an outer driver loop is currently executing on this handle.
  #[inline]
  #[must_use]
  pub fn is_active(&self) -> bool {
    self.inner.borrow().active
  }

  /// Number of suspended nested frames currently stored in the heap slab.
  #[inline]
  #[must_use]
  pub fn depth(&self) -> usize {
    self.inner.borrow().slot_tbl.len()
  }

  /// Executes `fut` on this trampoline without growing the native poll stack.
  pub async fn run<F>(&self, fut: F) -> F::Output
  where
    F: Future + 'static,
    F::Output: 'static,
  {
    self.run_boxed(Box::pin(fut)).await
  }

  /// Lazily constructs and boxes `make()` outside the caller's async frame,
  /// then drives it on this trampoline.
  #[inline(never)]
  pub async fn run_lazy<F, Fut>(&self, make: F) -> Fut::Output
  where
    F: FnOnce() -> Fut + 'static,
    Fut: Future + 'static,
    Fut::Output: 'static,
  {
    let boxed: BoxedFut<Fut::Output> = cold_pin(make);
    self.run_boxed(boxed).await
  }

  /// Executes an already boxed future on this trampoline.
  ///
  /// When no driver loop is currently active on this handle, this call owns
  /// the outer `poll_fn` loop until `fut` and every nested frame it schedules
  /// complete. When called from inside an active driver loop, `fut` is pushed
  /// into a slab slot and polled iteratively at O(1) native stack depth by the
  /// outer loop once its own wake target becomes ready.
  pub async fn run_boxed<T: 'static>(&self, fut: Pin<Box<dyn Future<Output = T> + 'static>>) -> T {
    let should_drive = {
      let mut inner = self.inner.borrow_mut();
      if inner.active {
        false
      } else {
        inner.active = true;
        true
      }
    };
    if should_drive {
      self.drive(fut).await
    } else {
      self.call(fut).await
    }
  }

  async fn drive<T: 'static>(&self, fut: BoxedFut<T>) -> T {
    struct ActiveGuard<'a> {
      trampoline: &'a Trampoline,
    }

    impl Drop for ActiveGuard<'_> {
      fn drop(&mut self) {
        let (mut drained, hub) = {
          let mut inner = self.trampoline.inner.borrow_mut();
          inner.active = false;
          inner.root_ready = false;
          inner.polling_idx = None;
          let hub = inner.hub.clone();
          (inner.slot_tbl.drain_vec(), hub)
        };
        for slot in &drained {
          slot.mark_dead();
        }
        hub.clear();
        // Drop newest frames first to mirror stack unwind order without deep
        // recursive drop chains.
        drained.sort_unstable_by_key(|slot| slot.seq);
        while let Some(slot) = drained.pop() {
          drop(slot);
        }
      }
    }

    // Keep the typed root future directly in the driver so its output is
    // returned straight from `poll_fn` without a shared result slot. Declare
    // `_guard` after `root_fut` so cancellation drains child frames LIFO
    // before dropping the root.
    let mut root_fut = fut;
    let _guard = ActiveGuard { trampoline: self };
    let hub = self.inner.borrow().hub.clone();
    let (root_target, root_waker) = sync_wake::new_slot(&hub, ROOT_SLOT);
    let _root_guard = SlotDeadGuard {
      target: &root_target,
    };
    {
      let mut inner = self.inner.borrow_mut();
      inner.root_ready = false;
      inner.polling_idx = None;
    }

    let mut root_ready = true;
    poll_fn(|cx| {
      let mut pending_idx = None;
      loop {
        // Frame wakes while this poll round is running must not re-enter the
        // outer executor; only arm the outer waker right before parking.
        hub.arm_parent(Waker::noop());
        loop {
          let idx = match pending_idx.take() {
            Some(idx) => idx,
            None => match hub.pop_ready() {
              Some(idx) => idx,
              None => break,
            },
          };
          if idx == ROOT_SLOT {
            if root_target.take_queued() {
              root_ready = true;
            }
            continue;
          }
          let Ok(slot_idx) = u32::try_from(idx) else {
            continue;
          };
          let action = {
            let mut inner = self.inner.borrow_mut();
            let Some(slot) = inner.slot_tbl.get_mut(slot_idx) else {
              continue;
            };
            if !slot.take_queued() {
              continue;
            }
            if slot.cancelled.get() {
              FrameAction::Remove
            } else if slot.children.get() > 0 {
              continue;
            } else {
              let Some(task) = slot.task.borrow_mut().take() else {
                continue;
              };
              let Some(waker) = slot.waker.get().cloned() else {
                *slot.task.borrow_mut() = Some(task);
                continue;
              };
              inner.polling_idx = Some(slot_idx);
              FrameAction::Poll { task, waker }
            }
          };

          match action {
            FrameAction::Remove => {
              let removed = {
                let mut inner = self.inner.borrow_mut();
                inner.slot_tbl.remove(slot_idx)
              };
              if let Some(slot) = removed {
                // Cancel nested frames before dropping the slot itself, so
                // cancellation propagates before the parent frame wakes.
                let task = slot.task.borrow_mut().take();
                drop(task);
                drop(slot);
              }
            }
            FrameAction::Poll { mut task, waker } => {
              let mut frame_cx = Context::from_waker(&waker);
              let outcome = task.poll_task(&mut frame_cx);
              self.inner.borrow_mut().polling_idx = None;
              match outcome {
                Poll::Ready(()) => {
                  drop(task);
                  let removed = {
                    let mut inner = self.inner.borrow_mut();
                    inner.slot_tbl.remove(slot_idx)
                  };
                  drop(removed);
                }
                Poll::Pending => {
                  let mut pending_task = Some(task);
                  {
                    let mut inner = self.inner.borrow_mut();
                    if let Some(slot) = inner.slot_tbl.get_mut(slot_idx) {
                      *slot.task.borrow_mut() = pending_task.take();
                    }
                  }
                  drop(pending_task);
                }
              }
            }
          }
        }

        let child_ready = {
          let mut inner = self.inner.borrow_mut();
          let ready = inner.root_ready;
          inner.root_ready = false;
          ready
        };
        root_ready |= child_ready;
        if root_ready {
          root_ready = false;
          let mut root_cx = Context::from_waker(&root_waker);
          match root_fut.as_mut().poll(&mut root_cx) {
            Poll::Ready(out) => return Poll::Ready(out),
            Poll::Pending => continue,
          }
        }

        hub.arm_parent(cx.waker());
        match hub.pop_ready() {
          Some(idx) => pending_idx = Some(idx),
          None => return Poll::Pending,
        }
      }
    })
    .await
  }

  async fn call<T: 'static>(&self, fut: BoxedFut<T>) -> T {
    struct CancelGuard {
      cancelled: Rc<Cell<bool>>,
      waker: Option<Waker>,
      done: bool,
    }

    impl Drop for CancelGuard {
      fn drop(&mut self) {
        if !self.done {
          self.cancelled.set(true);
          if let Some(waker) = self.waker.take() {
            waker.wake_by_ref();
          }
        }
      }
    }

    let result: Rc<RefCell<Option<T>>> = Rc::new(RefCell::new(None));
    let cancelled = Rc::new(Cell::new(false));
    let mut guard = CancelGuard {
      cancelled: Rc::clone(&cancelled),
      waker: None,
      done: false,
    };
    let mut pending_task = Some(Box::new(BoxedTask {
      fut,
      out: Rc::clone(&result),
    }));

    let out = poll_fn(|_cx| {
      if let Some(out) = result.borrow_mut().take() {
        return Poll::Ready(out);
      }
      if let Some(task) = pending_task.take() {
        let (waker, displaced) = {
          let mut inner = self.inner.borrow_mut();
          let (parent_children, parent_wake) = match inner.polling_idx {
            Some(parent_idx) => match inner.slot_tbl.get(parent_idx) {
              Some(parent) => {
                let count = parent.children.get().saturating_add(1);
                parent.children.set(count);
                (
                  Some(Rc::clone(&parent.children)),
                  parent.waker.get().cloned(),
                )
              }
              None => (None, None),
            },
            None => (None, None),
          };
          let seq = inner.next_seq;
          inner.next_seq = seq.wrapping_add(1);
          let slot = FrameSlot {
            task: RefCell::new(Some(task)),
            target: OnceCell::new(),
            waker: OnceCell::new(),
            cancelled: Rc::clone(&cancelled),
            children: Rc::new(Cell::new(0)),
            parent_children,
            parent_wake,
            inner: Rc::downgrade(&self.inner),
            seq,
          };
          let idx = inner.slot_tbl.insert(slot);
          let hub = inner.hub.clone();
          let (target, waker) = sync_wake::new_slot(&hub, idx as usize);
          if let Some(slot) = inner.slot_tbl.get_mut(idx) {
            let _ = slot.target.set(target.clone());
            let _ = slot.waker.set(waker.clone());
          }
          let displaced = if target.try_mark_queued() {
            hub.push_ready(idx as usize)
          } else {
            None
          };
          (waker, displaced)
        };
        if let Some(parent) = displaced {
          parent.wake();
        }
        guard.waker = Some(waker);
      }
      Poll::Pending
    })
    .await;
    guard.done = true;
    out
  }
}

/// Cooperative replay and refill buffer for synchronous callbacks running under
/// an async retry/refill outer loop.
///
/// Nested retry frames push their cursor watermarks onto `eval_base_li`, and
/// savepoints push `reply_li` watermarks onto `savepoint_li` so rollbacks trim
/// uncommitted replies without discarding outer-frame state.
#[derive(Debug, Clone)]
pub struct ReplayBuffer<Op, Reply> {
  eval_base_li: Vec<usize>,
  savepoint_li: Vec<usize>,
  cursor: usize,
  reply_li: Vec<Reply>,
  pending: Vec<Op>,
}

impl<Op, Reply> Default for ReplayBuffer<Op, Reply> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<Op, Reply> ReplayBuffer<Op, Reply> {
  /// Builds an empty replay buffer.
  #[inline]
  #[must_use]
  pub const fn new() -> Self {
    Self {
      eval_base_li: Vec::new(),
      savepoint_li: Vec::new(),
      cursor: 0,
      reply_li: Vec::new(),
      pending: Vec::new(),
    }
  }

  /// Current replay read cursor.
  #[inline]
  #[must_use]
  pub const fn cursor(&self) -> usize {
    self.cursor
  }

  /// Number of recorded replies currently buffered.
  #[inline]
  #[must_use]
  pub const fn reply_len(&self) -> usize {
    self.reply_li.len()
  }

  /// Whether any pending operation is waiting to be refilled.
  #[inline]
  #[must_use]
  pub const fn has_pending(&self) -> bool {
    !self.pending.is_empty()
  }

  /// Whether no evaluation frame, savepoint, reply, or pending op remains.
  #[inline]
  #[must_use]
  pub const fn is_idle(&self) -> bool {
    self.eval_base_li.is_empty()
      && self.savepoint_li.is_empty()
      && self.reply_li.is_empty()
      && self.pending.is_empty()
  }

  /// Pushes a nested retryable evaluation frame at the current cursor.
  #[inline]
  pub fn begin_eval(&mut self) {
    self.eval_base_li.push(self.cursor);
  }

  /// Rewinds the replay cursor back to the start of the active evaluation frame.
  #[inline]
  pub fn reset_eval_cursor(&mut self) {
    self.cursor = self.eval_base_li.last().copied().unwrap_or(0);
  }

  /// Drops replies recorded during the active evaluation frame and rewinds the cursor.
  #[inline]
  pub fn rollback_eval_cursor(&mut self) {
    let base = self.eval_base_li.last().copied().unwrap_or(0);
    self.reply_li.truncate(base);
    self.pending.clear();
    self.cursor = base;
  }

  /// Records the reply watermark at the start of a nested savepoint.
  #[inline]
  pub fn push_savepoint(&mut self) {
    self.savepoint_li.push(self.reply_li.len());
  }

  /// Releases the most recent savepoint while retaining its recorded replies.
  #[inline]
  pub fn release_savepoint(&mut self) {
    self.savepoint_li.pop();
  }

  /// Discards replies recorded after the most recent savepoint so replay re-executes them.
  #[inline]
  pub fn rollback_savepoint(&mut self) {
    let mark = self
      .savepoint_li
      .pop()
      .unwrap_or_else(|| self.eval_base_li.last().copied().unwrap_or(0));
    self.reply_li.truncate(mark);
    self.pending.clear();
    self.cursor = self.cursor.min(mark);
  }

  /// Pops the active evaluation frame and clears buffered state when exiting the outer frame.
  #[inline]
  pub fn finish_eval(&mut self) {
    self.eval_base_li.pop();
    if self.eval_base_li.is_empty() {
      self.cursor = 0;
      self.savepoint_li.clear();
      self.reply_li.clear();
      self.pending.clear();
    }
  }

  /// Advances the replay cursor by one slot.
  #[inline]
  pub const fn advance_cursor(&mut self) {
    self.cursor = self.cursor.saturating_add(1);
  }

  /// Returns and consumes the next buffered reply if already resolved.
  #[inline]
  pub fn replay_next(&mut self) -> Option<&Reply> {
    if self.cursor < self.reply_li.len() {
      let idx = self.cursor;
      self.cursor = self.cursor.saturating_add(1);
      Some(&self.reply_li[idx])
    } else {
      None
    }
  }

  /// Stages `op` as the pending operation at the current cursor, truncating stale tail replies.
  #[inline]
  pub fn stage(&mut self, op: Op) {
    self.reply_li.truncate(self.cursor);
    self.pending.clear();
    self.pending.push(op);
  }

  /// Replays the buffered reply at the current cursor when `extract` matches,
  /// otherwise stages `make_op()` for the next refill round and returns `None`.
  #[inline]
  pub fn replay_or_stage<T>(
    &mut self,
    extract: impl FnOnce(&Reply) -> Option<T>,
    make_op: impl FnOnce() -> Op,
  ) -> Option<T> {
    if let Some(reply) = self.reply_li.get(self.cursor)
      && let Some(out) = extract(reply)
    {
      self.cursor = self.cursor.saturating_add(1);
      return Some(out);
    }
    self.stage(make_op());
    None
  }

  /// Takes all currently staged pending operations for async execution.
  #[inline]
  pub fn take_pending(&mut self) -> Vec<Op> {
    take(&mut self.pending)
  }

  /// Clears any staged pending operations without touching buffered replies.
  #[inline]
  pub fn clear_pending(&mut self) {
    self.pending.clear();
  }

  /// Appends resolved replies produced by an async refill pass.
  #[inline]
  pub fn push_replies<I: IntoIterator<Item = Reply>>(&mut self, replies: I) {
    self.reply_li.extend(replies);
  }
}

/// Future wrapper binding a thread-local `u64` scope key across every poll of `inner`.
#[cfg(feature = "std")]
#[must_use = "futures do nothing unless you `.await` or poll them"]
pub struct ScopedKeyFuture<F> {
  slot: &'static LocalKey<Cell<u64>>,
  key: u64,
  inner: Pin<Box<F>>,
}

#[cfg(feature = "std")]
impl<F: Future> Future for ScopedKeyFuture<F> {
  type Output = F::Output;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    struct RestoreGuard {
      slot: &'static LocalKey<Cell<u64>>,
      previous: u64,
    }

    impl Drop for RestoreGuard {
      fn drop(&mut self) {
        self.slot.with(|cell| cell.set(self.previous));
      }
    }

    let this = self.get_mut();
    let key = this.key;
    let previous = this.slot.with(|cell| {
      let prev = cell.get();
      cell.set(key);
      prev
    });
    let _restore = RestoreGuard {
      slot: this.slot,
      previous,
    };
    this.inner.as_mut().poll(cx)
  }
}

/// Wraps `future` so every poll sets `slot` to `key` and restores the previous key on return.
#[cfg(feature = "std")]
#[inline]
pub fn scoped_key_future<F: Future>(
  slot: &'static LocalKey<Cell<u64>>,
  key: u64,
  future: F,
) -> ScopedKeyFuture<F> {
  ScopedKeyFuture {
    slot,
    key,
    inner: Box::pin(future),
  }
}
