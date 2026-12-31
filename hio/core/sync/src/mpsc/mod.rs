//! Bounded single-core multi-producer single-consumer channel with
//! backpressure and an auto-shrinking buffer.
//!
//! [`channel`] returns a cloneable [`Sender`] and one [`Receiver`] that share a
//! single `Rc`-owned inner cell. Counts and flags are plain `Cell` writes, so no
//! operation touches an atomic.
//!
//! The buffer starts completely unallocated and doubles up to the requested
//! capacity. A sustained low occupancy shrinks it back down, so a
//! burst does not pin memory forever. When the buffer is full, [`Sender::send`]
//! links a stack-pinned `WaiterNode` into an intrusive chain, so backpressure
//! never allocates. A receive frees at most as many slots as it drained and
//! wakes the same number of senders in FIFO order.
//!
//! A granted sender owns a reserved slot (the "baton"), which keeps the
//! invariant `buf.len() + reserved <= cap`. If that sender is cancelled before
//! it polls, [`SendFut`] releases the slot back to the next queued sender, so no
//! slot is ever lost and no queued sender is ever stranded.

use alloc::{rc::Rc, vec::Vec};
use core::{
  cell::{Cell, RefCell, UnsafeCell},
  fmt::{Debug, Formatter, Result as FmtResult},
  future::Future,
  pin::Pin,
  ptr::NonNull,
  task::{Context, Poll},
};

use hio_slab::{IntrusiveList, WakerSlot};

use crate::{
  error::{SendError, TryRecvError, TrySendError},
  waiter::{Enqueue, Settle, WaiterNode, WaiterState},
};

mod ring;

use ring::ShrinkRing;

/// Panic message of a channel created with a zero capacity.
const CAP_ZERO_MSG: &str = "an mpsc channel requires a capacity above zero";

/// Debug field name of the requested capacity.
const FLD_CAP: &str = "cap";
/// Debug field name of the buffered item count.
const FLD_LEN: &str = "len";
/// Debug field name of the batch limit.
const FLD_LIMIT: &str = "limit";
/// Debug field name of the receiver-closed flag.
const FLD_RX_CLOSED: &str = "rx_closed";
/// Debug field name of the live sender count.
const FLD_SENDER_CNT: &str = "sender_cnt";
/// Debug field name of a waiter state.
const FLD_STATE: &str = "state";

/// Creates a bounded multi-producer single-consumer channel.
///
/// The buffer allocates nothing until the first push, never allocates more than
/// `cap` slots, and shrinks itself after a sustained low occupancy. Sending
/// waits in FIFO order once every slot is taken; the [`Receiver`] is the only
/// consumer.
///
/// # Panics
///
/// Panics when `cap` is zero, because a channel without a slot could never
/// deliver a value.
#[inline]
#[track_caller]
pub fn channel<T>(cap: usize) -> (Sender<T>, Receiver<T>) {
  assert!(cap > 0, "{CAP_ZERO_MSG}");
  let inner = Rc::new(Inner::new(cap));
  (
    Sender {
      inner: Rc::clone(&inner),
    },
    Receiver { inner },
  )
}

/// State shared by one receiver and every sender clone.
struct Inner<T> {
  /// Requested capacity, the hard upper bound of the buffered slot count.
  cap: usize,
  /// Number of live [`Sender`] handles.
  sender_cnt: Cell<usize>,
  /// `true` once the receiver closed or dropped.
  rx_closed: Cell<bool>,
  /// Slots granted to senders that have not pushed their value yet.
  reserved: Cell<usize>,
  /// Number of senders linked in `send_waiter_li`.
  send_waiter_cnt: Cell<usize>,
  /// Buffered values, allocated lazily and shrunk after idle periods.
  buf: RefCell<ShrinkRing<T>>,
  /// Blocked senders in FIFO order.
  send_waiter_li: RefCell<IntrusiveList<WaiterNode>>,
  /// Waker of the receiving task while it waits for a value.
  rx_waker: WakerSlot,
}

impl<T> Inner<T> {
  /// Creates an open channel with an unallocated buffer.
  #[inline]
  fn new(cap: usize) -> Self {
    Self {
      cap,
      sender_cnt: Cell::new(1),
      rx_closed: Cell::new(false),
      reserved: Cell::new(0),
      send_waiter_cnt: Cell::new(0),
      buf: RefCell::new(ShrinkRing::new(cap)),
      send_waiter_li: RefCell::new(IntrusiveList::new()),
      rx_waker: WakerSlot::new(),
    }
  }

  /// Returns whether one buffer slot is free, ignoring queued senders.
  #[inline]
  fn slot_avail(&self) -> bool {
    self.buf.borrow().len() + self.reserved.get() < self.cap
  }

  /// Returns whether every sender is gone or the receiver stopped accepting.
  #[inline]
  fn is_closed(&self) -> bool {
    self.rx_closed.get() || self.sender_cnt.get() == 0
  }

  /// Wakes the receiving task, if it is waiting.
  ///
  /// The waker is taken before the call, so no borrow is live and a waker
  /// destructor may re-enter the channel.
  #[inline]
  fn wake_rx(&self) {
    if let Some(waker) = self.rx_waker.take() {
      waker.wake();
    }
  }

  /// Pops one value and releases the freed slot to a queued sender.
  ///
  /// The buffer borrow ends before `release_slot`, so a woken sender may push
  /// its value at once.
  #[inline]
  fn pop_one(&self) -> Option<T> {
    let val = self.buf.borrow_mut().pop();
    if val.is_some() {
      self.release_slot(1);
    }
    val
  }

  /// Drains up to `limit` values and releases the freed slots to senders.
  fn drain_into(&self, out: &mut Vec<T>, limit: usize) -> usize {
    let n = self.buf.borrow_mut().drain_into(out, limit);
    if n > 0 {
      self.release_slot(n);
    }
    n
  }

  /// Grants up to `limit` free slots to queued senders in FIFO order.
  ///
  /// Each grant reserves the slot before the waker runs, so the invariant
  /// `buf.len() + reserved <= cap` holds across every re-entrant callback.
  fn release_slot(&self, mut limit: usize) {
    while limit > 0 && !self.rx_closed.get() && self.send_waiter_cnt.get() > 0 {
      if self.buf.borrow().len() + self.reserved.get() >= self.cap {
        break;
      }
      let waker = {
        let mut waiter_li = self.send_waiter_li.borrow_mut();
        let Some(waiter) = waiter_li.pop_front() else {
          break;
        };
        self.send_waiter_cnt.set(self.send_waiter_cnt.get() - 1);
        self.reserved.set(self.reserved.get() + 1);
        // SAFETY: a linked waiter lives in a pinned future until it unlinks or
        // its owning future is dropped, and both remove it from this chain
        // before the future memory is released.
        let waiter = unsafe { waiter.as_ref() };
        waiter.state.set(WaiterState::Granted);
        waiter.waker.take()
      };
      limit -= 1;
      // The chain borrow ended above, so a waker destructor may re-enter.
      if let Some(waker) = waker {
        waker.wake();
      }
    }
  }
}

/// Sends values to the [`Receiver`] of a [`channel`].
///
/// Cloning a sender increments the shared count; the receiver observes the
/// channel as closed once every clone is dropped.
pub struct Sender<T> {
  /// Shared channel state.
  inner: Rc<Inner<T>>,
}

impl<T> Sender<T> {
  /// Tries to enqueue `val` without waiting.
  ///
  /// Returns [`TrySendError::Full`] when a send is already waiting or no slot
  /// is free, and [`TrySendError::Closed`] once the receiver closed.
  pub fn try_send(&self, val: T) -> Result<(), TrySendError<T>> {
    let inner = &self.inner;
    if inner.rx_closed.get() {
      return Err(TrySendError::Closed(val));
    }
    // A queued sender owns the next free slot in FIFO order, so a barging send
    // is refused even when `reserved` alone would leave room.
    if inner.send_waiter_cnt.get() > 0 || !inner.slot_avail() {
      return Err(TrySendError::Full(val));
    }
    inner.buf.borrow_mut().push(val);
    inner.wake_rx();
    Ok(())
  }

  /// Sends `val`, waiting in FIFO order while every slot is taken.
  #[inline]
  pub fn send(&self, val: T) -> SendFut<'_, T> {
    SendFut {
      inner: &self.inner,
      waiter: WaiterNode::new(),
      val: UnsafeCell::new(Some(val)),
    }
  }

  /// Returns whether the receiver has closed or dropped.
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.inner.rx_closed.get()
  }

  /// Returns the number of buffered values.
  #[inline]
  pub fn len(&self) -> usize {
    self.inner.buf.borrow().len()
  }

  /// Returns whether the buffer holds no value.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Returns the currently allocated slot count.
  ///
  /// This starts at zero and grows lazily up to [`Self::max_capacity`].
  #[inline]
  pub fn capacity(&self) -> usize {
    self.inner.buf.borrow().capacity()
  }

  /// Returns the capacity requested when the channel was created.
  #[inline]
  pub fn max_capacity(&self) -> usize {
    self.inner.cap
  }
}

impl<T> Clone for Sender<T> {
  #[inline]
  fn clone(&self) -> Self {
    self.inner.sender_cnt.set(self.inner.sender_cnt.get() + 1);
    Self {
      inner: Rc::clone(&self.inner),
    }
  }
}

impl<T> Debug for Sender<T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    // Only plain cells are read, so no buffer borrow can fail here.
    f.debug_struct("Sender")
      .field(FLD_RX_CLOSED, &self.inner.rx_closed.get())
      .field(FLD_CAP, &self.inner.cap)
      .finish()
  }
}

impl<T> Drop for Sender<T> {
  fn drop(&mut self) {
    let inner = &self.inner;
    let cnt = inner.sender_cnt.get() - 1;
    inner.sender_cnt.set(cnt);
    // Only the last sender closes the receive side, and only while the
    // receiver is still open and possibly waiting.
    if cnt == 0 && !inner.rx_closed.get() {
      inner.wake_rx();
    }
  }
}

/// Future returned by [`Sender::send`].
///
/// The future is `!Unpin` because its wait node may be linked into the shared
/// send chain. The value sits in an `UnsafeCell` so the receiver can grant a
/// slot through a shared borrow while the future stays pinned.
#[must_use = "a send future does nothing unless awaited"]
pub struct SendFut<'a, T> {
  /// Shared channel state.
  inner: &'a Inner<T>,
  /// Stack-pinned wait node.
  waiter: WaiterNode,
  /// Value to send, taken exactly once on the ready path or by the destructor.
  val: UnsafeCell<Option<T>>,
}

impl<T> SendFut<'_, T> {
  /// Moves the pending value out of the slot.
  fn take_val(&self) -> Option<T> {
    // SAFETY: this future owns the slot, and poll and drop take the value at
    // most once. No `&T` to the value is ever handed out.
    unsafe { (*self.val.get()).take() }
  }

  /// Completes a granted send by pushing `val` and waking the receiver.
  fn complete_grant(this: &Self) -> Poll<Result<(), SendError<T>>> {
    let inner = this.inner;
    this.waiter.state.set(WaiterState::Idle);
    inner.reserved.set(inner.reserved.get() - 1);
    let val = this.take_val();
    if inner.rx_closed.get() {
      // The value stays on this stack frame while the waker drops, so a
      // panicking destructor still drops it exactly once.
      let waker = this.waiter.waker.take();
      drop(waker);
      return match val {
        Some(val) => Poll::Ready(Err(SendError(val))),
        None => Poll::Ready(Ok(())),
      };
    }
    match val {
      Some(val) => {
        // The receiver is woken before the redundant sender waker drops, so a
        // panicking waker destructor cannot swallow the wakeup.
        let waker = this.waiter.waker.take();
        inner.buf.borrow_mut().push(val);
        inner.wake_rx();
        drop(waker);
        Poll::Ready(Ok(()))
      }
      None => {
        drop(this.waiter.waker.take());
        Poll::Ready(Ok(()))
      }
    }
  }

  /// Completes a send aborted by [`Receiver::close`].
  fn complete_closed(this: &Self) -> Poll<Result<(), SendError<T>>> {
    this.waiter.state.set(WaiterState::Idle);
    let val = this.take_val();
    let waker = this.waiter.waker.take();
    drop(waker);
    match val {
      Some(val) => Poll::Ready(Err(SendError(val))),
      None => Poll::Ready(Ok(())),
    }
  }

  /// Pushes the value on the idle fast path.
  fn push_ready(this: &Self) -> Poll<Result<(), SendError<T>>> {
    match this.take_val() {
      Some(val) => {
        this.inner.buf.borrow_mut().push(val);
        this.inner.wake_rx();
        Poll::Ready(Ok(()))
      }
      None => Poll::Ready(Ok(())),
    }
  }

  /// Unlinks a still-queued waiter whose receiver closed, and returns the value.
  fn cancel_queued_closed(this: &Self) -> Poll<Result<(), SendError<T>>> {
    let inner = this.inner;
    // SAFETY: the waiter is pinned inside this future while it may be linked.
    let removed = unsafe { this.waiter.unlink(&inner.send_waiter_li) };
    // The count follows the link: a node another drain already took has
    // already been subtracted, so subtracting again would underflow.
    if removed {
      inner.send_waiter_cnt.set(inner.send_waiter_cnt.get() - 1);
    }
    let val = this.take_val();
    let waker = this.waiter.waker.take();
    drop(waker);
    match val {
      Some(val) => Poll::Ready(Err(SendError(val))),
      None => Poll::Ready(Ok(())),
    }
  }

  /// Polls an idle waiter, queueing it when no slot is available.
  fn poll_idle(this: &Self, cx: &mut Context<'_>) -> Poll<Result<(), SendError<T>>> {
    let inner = this.inner;
    // SAFETY: the waiter is pinned inside this future while it may be linked.
    match unsafe {
      this.waiter.enqueue(
        cx,
        || {
          if inner.rx_closed.get() {
            Settle::Ready(None)
          } else if inner.send_waiter_cnt.get() == 0 && inner.slot_avail() {
            Settle::Ready(Some(()))
          } else {
            Settle::Pending
          }
        },
        || {},
        |cloned| {
          // SAFETY: covered by the enclosing `unsafe` block: the waiter is
          // pinned inside this future while it may be linked, and `node` embeds
          // it.
          this.waiter.link(
            NonNull::from(&this.waiter),
            &inner.send_waiter_li,
            Some(cloned),
          );
        },
      )
    } {
      Enqueue::Ready(Some(()), waker) => {
        let out = Self::push_ready(this);
        drop(waker);
        out
      }
      Enqueue::Ready(None, waker) => {
        let out = Self::complete_closed(this);
        drop(waker);
        out
      }
      Enqueue::Queued => {
        inner.send_waiter_cnt.set(inner.send_waiter_cnt.get() + 1);
        Poll::Pending
      }
    }
  }
}

impl<T> Debug for SendFut<'_, T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    // Only the state byte is read; the value slot is never inspected.
    f.debug_struct("SendFut")
      .field(FLD_STATE, &self.waiter.state.get())
      .finish()
  }
}

impl<T> Future for SendFut<'_, T> {
  type Output = Result<(), SendError<T>>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // Only shared access is taken, so no `&mut SendFut` ever aliases the
    // wait-chain write into the pinned node.
    let this = self.as_ref().get_ref();
    match this.waiter.state.get() {
      WaiterState::Granted => Self::complete_grant(this),
      WaiterState::Closed => Self::complete_closed(this),
      WaiterState::Queued => {
        let ready = this
          .waiter
          .poll_queued(cx, || this.waiter.state.get().is_settled());
        if ready {
          return match this.waiter.state.get() {
            WaiterState::Granted => Self::complete_grant(this),
            _ => Self::complete_closed(this),
          };
        }
        if this.inner.rx_closed.get() {
          // A close aborted before reaching this waiter (a panicking waker or a
          // re-entrant callback), so leave the chain now instead of staying
          // pending on a closed channel.
          return Self::cancel_queued_closed(this);
        }
        Poll::Pending
      }
      _ => Self::poll_idle(this, cx),
    }
  }
}

impl<T> Drop for SendFut<'_, T> {
  fn drop(&mut self) {
    // Only shared access is taken, so the pinned node may be unlinked and its
    // `Cell` fields updated while the chain still holds its raw pointer.
    let this = &*self;
    let inner = this.inner;
    match this.waiter.state.get() {
      WaiterState::Queued => {
        // SAFETY: the waiter is pinned inside this future while it may be linked.
        let removed = unsafe { this.waiter.unlink(&inner.send_waiter_li) };
        if removed {
          inner.send_waiter_cnt.set(inner.send_waiter_cnt.get() - 1);
        }
      }
      WaiterState::Granted => {
        // The baton arrived but this future is cancelled, so relay the slot to
        // the next queued sender instead of losing it.
        this.waiter.state.set(WaiterState::Idle);
        inner.reserved.set(inner.reserved.get() - 1);
        if !inner.rx_closed.get() {
          inner.release_slot(1);
        }
      }
      _ => {}
    }
    // Dropping a waker may run a destructor, so it happens after every chain
    // and reservation update. An untaken value then drops with the struct.
    drop(this.waiter.waker.take());
  }
}

/// Receives values from the [`Sender`] clones of a [`channel`].
pub struct Receiver<T> {
  /// Shared channel state.
  inner: Rc<Inner<T>>,
}

impl<T> Receiver<T> {
  /// Pops one buffered value without waiting.
  ///
  /// Returns [`TryRecvError::Closed`] only when the buffer is empty and every
  /// sender is gone or the receiver was closed.
  pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
    let inner = &self.inner;
    if let Some(val) = inner.pop_one() {
      return Ok(val);
    }
    if inner.is_closed() {
      return Err(TryRecvError::Closed);
    }
    Err(TryRecvError::Empty)
  }

  /// Waits for the next value, or resolves to `None` once the channel closed
  /// and drained.
  #[inline]
  pub fn recv(&mut self) -> RecvFut<'_, T> {
    RecvFut { inner: &self.inner }
  }

  /// Waits for and drains up to `limit` values into `out`.
  ///
  /// A non-zero return means at least one value was moved; `0` means either the
  /// channel closed and drained or `limit` was zero. The returned future
  /// appends to `out` without clearing it.
  #[inline]
  pub fn recv_many<'a>(&'a mut self, out: &'a mut Vec<T>, limit: usize) -> RecvManyFut<'a, T> {
    RecvManyFut {
      inner: &self.inner,
      out,
      limit,
    }
  }

  /// Stops accepting new values and wakes every blocked sender with its value.
  ///
  /// Already buffered values stay readable, so a consumer can drain what was
  /// sent before the close. The drain is resumable: a waker that panics leaves
  /// the remaining chain consistent, and a later `close` call finishes it.
  pub fn close(&mut self) {
    let inner = &self.inner;
    inner.rx_closed.set(true);
    // Release a waker left behind by an earlier cancelled receive future now,
    // rather than holding it until `Receiver::drop`.
    drop(inner.rx_waker.take());
    // Wake one sender per iteration so no batch buffer, and therefore no heap
    // allocation, is needed to release the chain borrow before a waker runs.
    loop {
      let waiter = inner.send_waiter_li.borrow_mut().pop_front();
      let Some(waiter) = waiter else {
        break;
      };
      // Count the pop before any user code runs, so a waker callback that drops
      // another still-queued future balances its own decrement.
      inner.send_waiter_cnt.set(inner.send_waiter_cnt.get() - 1);
      // SAFETY: a linked waiter lives in a pinned future until it unlinks or
      // its owning future is dropped, and both remove it from this chain first.
      let waiter = unsafe { waiter.as_ref() };
      waiter.state.set(WaiterState::Closed);
      let waker = waiter.waker.take();
      // The chain borrow ended above, so a waker destructor may re-enter.
      if let Some(waker) = waker {
        waker.wake();
      }
    }
    debug_assert_eq!(
      inner.send_waiter_cnt.get(),
      0,
      "a close left senders counted"
    );
  }

  /// Returns whether the receiver closed or every sender is gone.
  ///
  /// Buffered values may still be readable after this turns `true`.
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.inner.is_closed()
  }

  /// Returns the number of buffered values.
  #[inline]
  pub fn len(&self) -> usize {
    self.inner.buf.borrow().len()
  }

  /// Returns whether the buffer holds no value.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Returns the currently allocated slot count.
  #[inline]
  pub fn capacity(&self) -> usize {
    self.inner.buf.borrow().capacity()
  }

  /// Returns the capacity requested when the channel was created.
  #[inline]
  pub fn max_capacity(&self) -> usize {
    self.inner.cap
  }
}

impl<T> Debug for Receiver<T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    // Take one snapshot under a single borrow so `len` and `cap` always
    // describe the same ring state; the borrow never spans a waker or
    // destructor, so no user code can re-enter between the two reads.
    let (len, cap) = {
      let ring = self.inner.buf.borrow();
      (ring.len(), ring.capacity())
    };
    f.debug_struct("Receiver")
      .field(FLD_LEN, &len)
      .field(FLD_CAP, &cap)
      .field(FLD_RX_CLOSED, &self.inner.rx_closed.get())
      .field(FLD_SENDER_CNT, &self.inner.sender_cnt.get())
      .finish()
  }
}

impl<T> Drop for Receiver<T> {
  fn drop(&mut self) {
    self.close();
    let inner = &self.inner;
    drop(inner.rx_waker.take());
    // Move the buffer out before the borrow ends, so the remaining values drop
    // only after no channel field is borrowed.
    let leftover = inner.buf.borrow_mut().take_all();
    drop(leftover);
  }
}

mod recv_fut;
pub use recv_fut::{RecvFut, RecvManyFut};
