//! Segmented MPSC inbox for external producers.
//!
//! Callers hold an arbitrary `T`, so [`MpscInbox`] stores the values directly in
//! a [`MpscSeg`]: the queue allocates nothing until the first push, then reuses
//! 128-slot blocks and eight spare blocks, so steady-state traffic performs no
//! heap allocation per message.
//!
//! The inbox is intentionally not `Sync`: only the owning core thread may pop,
//! while any producer thread holds a [`MpscPush`] handle that only exposes push.
//! Async consumers obtain the unique borrowed [`MpscRecv`] from
//! [`MpscInbox::split`], so only one wait can be registered at a time.

use core::{
  cell::Cell,
  future::poll_fn,
  hint::spin_loop,
  marker::PhantomData,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering, fence},
  task::Poll,
};
use std::sync::Arc;

use hio_queue::{CachePad, MpscSeg, RawQueue};

use crate::wake_slot::{WakeGuard, WakeSlot};

/// Short pure-CPU pause probes tolerated when a producer just claimed a ticket.
const POP_PROBE_SPIN: u32 = 4;

/// Safe MPSC inbox that owns every queued `T` until it is popped or dropped.
///
/// Producers push through [`MpscPush`] handles; the owning core drains the inbox.
/// [`MpscSeg`] advances its tail index before publishing each slot, so
/// [`Self::has_pending`] reuses that index with zero extra atomic RMW per message.
pub struct MpscInbox<T> {
  mpsc: MpscSeg<T>,
  waker: CachePad<WakeSlot>,
  /// `Cell<T>` keeps the inbox `!Sync` (single consumer) and `Send` only for `T: Send`.
  single_cons: PhantomData<Cell<T>>,
}

impl<T> MpscInbox<T> {
  /// Builds an empty inbox.
  #[inline]
  pub fn new() -> Self {
    Self {
      mpsc: MpscSeg::new(),
      waker: CachePad::new(WakeSlot::new()),
      single_cons: PhantomData,
    }
  }

  /// Creates a producer handle that may be sent to any thread.
  #[inline]
  pub fn producer(&self) -> MpscPush<'_, T> {
    MpscPush { inbox: self }
  }

  /// Splits the inbox into its producer handle and the unique borrowed receiver.
  ///
  /// The receiver exclusively borrows the inbox, so no second receiver or
  /// concurrent wait object can be created while it is alive.
  #[inline]
  pub fn split(&mut self) -> (MpscPush<'_, T>, MpscRecv<'_, T>) {
    let inbox = &*self;
    (MpscPush { inbox }, MpscRecv { inbox })
  }

  /// Pushes one value into the segmented queue and wakes an armed async consumer if any.
  ///
  /// The uncontended case is one lock-free exchange plus a light probe load, and
  /// a new 128-slot block allocates only when the tail crosses a block boundary.
  #[inline]
  pub fn push(&self, val: T) {
    self.mpsc.push(val);
    self.waker.notify();
  }

  /// Pops one value, or `None` when nothing is published right now.
  ///
  /// A failed pop with a nonzero pending count means a producer claimed its
  /// slot but has not published it yet. The consumer performs at most a few
  /// pure-CPU pause probes without yielding the thread and immediately returns
  /// `None` if still unpublished, leaving progress to subsequent event-loop
  /// turns or async wakeups.
  #[inline]
  pub fn try_pop(&self) -> Option<T> {
    if let Some(val) = self.pop_ready() {
      return Some(val);
    }
    if !self.has_pending() {
      return None;
    }
    for _ in 0..POP_PROBE_SPIN {
      spin_loop();
      if let Some(val) = self.pop_ready() {
        return Some(val);
      }
      if !self.has_pending() {
        return None;
      }
    }
    None
  }

  /// Pops one published value from the underlying segmented queue.
  #[inline]
  fn pop_ready(&self) -> Option<T> {
    // SAFETY: the inbox is single-consumer.
    unsafe { self.mpsc.try_pop() }
  }

  /// Pops up to `limit` values, passing each to `on_val`, and returns the count.
  ///
  /// Stops early when the inbox empties, leaving the remaining values queued.
  pub fn drain_batch(&self, limit: usize, mut on_val: impl FnMut(T)) -> usize {
    let mut cnt = 0;
    while cnt < limit {
      let Some(val) = self.try_pop() else {
        break;
      };
      on_val(val);
      cnt += 1;
    }
    cnt
  }

  /// Reports whether at least one value is queued or still being published.
  #[inline]
  pub fn has_pending(&self) -> bool {
    self.mpsc.len() > 0
  }

  /// Releases the cached spare blocks and returns how many were freed.
  #[inline]
  pub fn trim_spare(&self) -> usize {
    self.mpsc.trim_spare()
  }
}

impl<T> Default for MpscInbox<T> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<T> Drop for MpscInbox<T> {
  fn drop(&mut self) {
    // No producer handle can outlive the inbox, so this drain sees a stable queue.
    self.drain_batch(usize::MAX, drop);
  }
}

/// Producer half of an [`MpscInbox`], usable from any thread.
///
/// The handle borrows the inbox, so it cannot outlive it, and it exposes only the
/// lock-free push path.
pub struct MpscPush<'a, T> {
  inbox: &'a MpscInbox<T>,
}

impl<T> Clone for MpscPush<'_, T> {
  #[inline]
  fn clone(&self) -> Self {
    *self
  }
}

impl<T> Copy for MpscPush<'_, T> {}

// SAFETY: the handle exposes only `push`, whose atomic hand-off and pending bump
// are valid from any thread, and the borrowed inbox outlives the handle.
unsafe impl<T: Send> Send for MpscPush<'_, T> {}

// SAFETY: `&MpscPush` only forwards `push(&self, val)` through `&MpscInbox`, whose
// push and inline wakeup state are thread-safe atomic operations.
unsafe impl<T: Send> Sync for MpscPush<'_, T> {}

impl<T> MpscPush<'_, T> {
  /// Pushes one value into the borrowed inbox.
  #[inline]
  pub fn push(&self, val: T) {
    self.inbox.push(val);
  }
}

/// Unique borrowed receiver half of an [`MpscInbox`].
///
/// [`MpscInbox::split`] yields this receiver together with the producer handle.
/// Both async waits exclusive-borrow the receiver, so the shared wake slot can
/// only hold one waiter: two single receives or a single receive and a batch
/// receive cannot coexist at compile time.
///
/// ```compile_fail,E0499
/// use hio_mesh::MpscInbox;
///
/// async fn two_single_receives() {
///   let mut inbox = MpscInbox::<u8>::new();
///   let (_push, mut recv) = inbox.split();
///   let first = recv.recv_async();
///   let second = recv.recv_async();
///   let _ = (first, second);
/// }
/// ```
///
/// ```compile_fail,E0499
/// use hio_mesh::MpscInbox;
///
/// async fn single_and_batch_receive() {
///   let mut inbox = MpscInbox::<u8>::new();
///   let (_push, mut recv) = inbox.split();
///   let single = recv.recv_async();
///   let batch = recv.drain_async(4, |_val| {});
///   let _ = (single, batch);
/// }
/// ```
pub struct MpscRecv<'a, T> {
  inbox: &'a MpscInbox<T>,
}

// SAFETY: moving the exclusive receiver across cores transfers the sole
// consumer capability, while producers stay on the separate push path.
unsafe impl<T: Send> Send for MpscRecv<'_, T> {}

impl<T> MpscRecv<'_, T> {
  /// Waits asynchronously for the next value without allocating heap memory.
  pub async fn recv_async(&mut self) -> T {
    let inbox = self.inbox;
    let mut disarm = WakeGuard::new(&inbox.waker);
    poll_fn(|cx| {
      if let Some(val) = inbox.try_pop() {
        return Poll::Ready(val);
      }
      disarm.arm(cx.waker());
      if let Some(val) = inbox.try_pop() {
        return Poll::Ready(val);
      }
      Poll::Pending
    })
    .await
  }

  /// Waits until at least one item is available and drains up to `limit` items into `on_val`.
  ///
  /// Returns immediately when `limit == 0` with count `0`.
  pub async fn drain_async(&mut self, limit: usize, mut on_val: impl FnMut(T)) -> usize {
    if limit == 0 {
      return 0;
    }
    let inbox = self.inbox;
    let mut disarm = WakeGuard::new(&inbox.waker);
    poll_fn(|cx| {
      let cnt = inbox.drain_batch(limit, &mut on_val);
      if cnt > 0 {
        return Poll::Ready(cnt);
      }
      disarm.arm(cx.waker());
      let cnt = inbox.drain_batch(limit, &mut on_val);
      if cnt > 0 {
        return Poll::Ready(cnt);
      }
      Poll::Pending
    })
    .await
  }
}

/// Shared state behind an owned [`InboxTx`] / [`InboxRx`] channel.
struct InboxChanInner<T> {
  inbox: MpscInbox<T>,
  tx_cnt: CachePad<AtomicUsize>,
  tx_closed: CachePad<AtomicBool>,
  rx_closed: CachePad<AtomicBool>,
}

/// Creates an owned lock-free multi-producer / single-consumer async channel backed by [`MpscInbox`].
pub fn inbox_channel<T>() -> (InboxTx<T>, InboxRx<T>) {
  let inner = Arc::new(InboxChanInner {
    inbox: MpscInbox::new(),
    tx_cnt: CachePad::new(AtomicUsize::new(1)),
    tx_closed: CachePad::new(AtomicBool::new(false)),
    rx_closed: CachePad::new(AtomicBool::new(false)),
  });
  (
    InboxTx {
      inner: Arc::clone(&inner),
    },
    InboxRx { inner },
  )
}

/// Cloneable owned producer handle of [`inbox_channel`].
pub struct InboxTx<T> {
  inner: Arc<InboxChanInner<T>>,
}

impl<T> InboxTx<T> {
  /// Sends `val`, returning `Err(val)` if the receiver has already dropped.
  #[inline]
  pub fn send(&self, val: T) -> Result<(), T> {
    if self.inner.rx_closed.load(Ordering::Acquire) {
      return Err(val);
    }
    self.inner.inbox.push(val);
    Ok(())
  }

  /// Whether the receiver end has been dropped.
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.inner.rx_closed.load(Ordering::Acquire)
  }
}

impl<T> Clone for InboxTx<T> {
  #[inline]
  fn clone(&self) -> Self {
    self.inner.tx_cnt.fetch_add(1, Ordering::Relaxed);
    Self {
      inner: Arc::clone(&self.inner),
    }
  }
}

impl<T> Drop for InboxTx<T> {
  fn drop(&mut self) {
    if self.inner.tx_cnt.fetch_sub(1, Ordering::Release) == 1 {
      fence(Ordering::Acquire);
      self.inner.tx_closed.store(true, Ordering::Release);
      self.inner.inbox.waker.notify();
    }
  }
}

// SAFETY: `InboxTx` only reads `rx_closed` and pushes into thread-safe `MpscInbox`.
unsafe impl<T: Send> Send for InboxTx<T> {}
// SAFETY: `InboxTx` exposes only atomic/thread-safe shared operations.
unsafe impl<T: Send> Sync for InboxTx<T> {}

/// Exclusive consumer handle of [`inbox_channel`] (`Send + !Sync`).
pub struct InboxRx<T> {
  inner: Arc<InboxChanInner<T>>,
}

// SAFETY: moving the exclusive consumer handle across cores transfers the sole consumer capability.
unsafe impl<T: Send> Send for InboxRx<T> {}

impl<T> InboxRx<T> {
  /// Attempts to pop one queued value without waiting.
  #[inline]
  pub fn try_pop(&mut self) -> Option<T> {
    self.inner.inbox.try_pop()
  }

  /// Drains up to `limit` currently queued values without waiting.
  #[inline]
  pub fn drain_batch(&mut self, limit: usize, on_val: impl FnMut(T)) -> usize {
    self.inner.inbox.drain_batch(limit, on_val)
  }

  /// Returns `true` when all [`InboxTx`] handles have dropped and no item remains queued.
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.inner.tx_closed.load(Ordering::Acquire) && !self.inner.inbox.has_pending()
  }

  /// Releases spare cached segments in the underlying inbox.
  #[inline]
  pub fn trim_spare(&mut self) -> usize {
    self.inner.inbox.trim_spare()
  }

  /// Receives the next value, or `None` once all senders have dropped and all items are drained.
  pub async fn recv(&mut self) -> Option<T> {
    let inbox = &self.inner.inbox;
    let mut disarm = WakeGuard::new(&inbox.waker);
    poll_fn(|cx| {
      if let Some(val) = inbox.try_pop() {
        return Poll::Ready(Some(val));
      }
      if self.inner.tx_closed.load(Ordering::Acquire) {
        return Poll::Ready(inbox.try_pop());
      }
      disarm.arm(cx.waker());
      if let Some(val) = inbox.try_pop() {
        return Poll::Ready(Some(val));
      }
      if self.inner.tx_closed.load(Ordering::Acquire) {
        return Poll::Ready(inbox.try_pop());
      }
      Poll::Pending
    })
    .await
  }

  /// Waits until at least one value arrives (or the channel closes) and drains up to `limit` items.
  ///
  /// Returns `0` when closed and empty or when `limit == 0`.
  pub async fn drain_async(&mut self, limit: usize, mut on_val: impl FnMut(T)) -> usize {
    if limit == 0 {
      return 0;
    }
    let inbox = &self.inner.inbox;
    let mut disarm = WakeGuard::new(&inbox.waker);
    poll_fn(|cx| {
      let cnt = inbox.drain_batch(limit, &mut on_val);
      if cnt > 0 {
        return Poll::Ready(cnt);
      }
      if self.inner.tx_closed.load(Ordering::Acquire) {
        return Poll::Ready(inbox.drain_batch(limit, &mut on_val));
      }
      disarm.arm(cx.waker());
      let cnt = inbox.drain_batch(limit, &mut on_val);
      if cnt > 0 {
        return Poll::Ready(cnt);
      }
      if self.inner.tx_closed.load(Ordering::Acquire) {
        return Poll::Ready(inbox.drain_batch(limit, &mut on_val));
      }
      Poll::Pending
    })
    .await
  }
}

impl<T> Drop for InboxRx<T> {
  fn drop(&mut self) {
    self.inner.inbox.waker.disarm();
    self.inner.rx_closed.store(true, Ordering::Release);
    self.inner.inbox.drain_batch(usize::MAX, drop);
  }
}
