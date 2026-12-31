//! Receiver state machine shared by `hio_queue::OneshotRx` and `hio_chan::oneshot::OneshotRx`.

use core::{
  mem::needs_drop,
  ptr::{NonNull, drop_in_place},
  sync::atomic::Ordering,
  task::{Context, Poll, Waker},
};
use std::{
  alloc::{Layout, dealloc},
  time::Instant,
};

use super::{
  OS_ARMED, OS_ASYNC_WAIT, OS_COLD, OS_EXIST, OS_FUTEX_WAIT, OS_LOCK, OS_TX_EXIT, OS_UI_HOOK,
  OneshotExt, OneshotKernel, OneshotWaker, RecvErr, RecvTimeoutErr, TryRecvErr, WAIT_MASK,
  can_rx_free, exit_rx_or_release,
};
use crate::{Backoff, barrier, park};

/// Marks a terminal protocol snapshot where the sender exited without a value.
struct RxClosed;

/// `Copy` receiver state machine shared by `Cell`-based and `&mut`-based receiver wrappers.
pub enum RxCore<T: Send, W: OneshotWaker = Waker, E: OneshotExt<T, W> = ()> {
  /// Still waiting for the value or the sender's exit.
  Open(NonNull<OneshotKernel<T, W, E>>),
  /// The value was consumed.
  Taken,
  /// The sender or this receiver closed without a value.
  Closed,
}

impl<T: Send, W: OneshotWaker, E: OneshotExt<T, W>> Clone for RxCore<T, W, E> {
  #[inline]
  fn clone(&self) -> Self {
    *self
  }
}

impl<T: Send, W: OneshotWaker, E: OneshotExt<T, W>> Copy for RxCore<T, W, E> {}

// SAFETY: moving `RxCore` across threads moves single-reader ownership.
unsafe impl<T: Send, W: OneshotWaker, E: OneshotExt<T, W>> Send for RxCore<T, W, E> {}
// SAFETY: `&RxCore` only accesses `ext` under `OS_LOCK` or loads atomic state.
unsafe impl<T: Send, W: OneshotWaker, E: OneshotExt<T, W>> Sync for RxCore<T, W, E> {}

impl<T: Send, W: OneshotWaker, E: OneshotExt<T, W>> RxCore<T, W, E> {
  #[inline(always)]
  fn resolve(
    &mut self,
    inner: NonNull<OneshotKernel<T, W, E>>,
    s: u32,
  ) -> Option<Result<T, RxClosed>> {
    if s & OS_EXIST != 0 {
      Some(Ok(self.take_published(inner, s)))
    } else if s & OS_TX_EXIT != 0 {
      self.retire_closed(inner, s);
      Some(Err(RxClosed))
    } else {
      None
    }
  }

  #[inline(always)]
  fn take_published(&mut self, inner: NonNull<OneshotKernel<T, W, E>>, s: u32) -> T {
    *self = Self::Taken;
    let ptr = inner.as_ptr();
    // SAFETY: `OS_EXIST` was observed, and only this receiver reads `val`, at most once.
    let val = unsafe { (*(*ptr).val.get()).assume_init_read() };
    if (!E::HAS_EXT || (s & OS_COLD) == 0) && can_rx_free(s) {
      debug_assert!(
        E::HAS_EXT || !needs_drop::<E>(),
        "OneshotExt contract forbids Drop when HAS_EXT is false"
      );
      // SAFETY: `ptr` owns the `Box::leak` allocation; `val` is moved out,
      // `can_rx_free` guarantees the sender will never touch `ptr` again, and
      // the unsafe `OneshotExt` contract guarantees `ext` needs no `Drop` or
      // `release` when `!E::HAS_EXT` or `(s & OS_COLD) == 0`.
      unsafe {
        drop_in_place((*ptr).waker.get());
        dealloc(ptr.cast::<u8>(), Layout::new::<OneshotKernel<T, W, E>>());
      }
    } else {
      // SAFETY: `ptr` stays alive until `exit_rx_or_release` publishes `OS_RX_EXIT` / releases it.
      unsafe { (*ptr).taken.set(true) };
      if E::HAS_EXT && (s & OS_UI_HOOK) != 0 {
        // SAFETY: `ptr` stays alive until `exit_rx_or_release`.
        let kernel = unsafe { inner.as_ref() };
        let _ = kernel.lock_state();
        kernel.ext.reset_ui();
        kernel.unlock_plain();
      }
      exit_rx_or_release(inner, s);
    }
    val
  }

  #[inline]
  fn retire_closed(&mut self, inner: NonNull<OneshotKernel<T, W, E>>, s: u32) {
    *self = Self::Closed;
    exit_rx_or_release(inner, s);
  }

  /// Non-blocking check consuming the value on arrival with a single `Acquire` load on hit.
  #[inline(always)]
  pub fn try_recv(&mut self) -> Result<T, TryRecvErr> {
    let inner = match *self {
      Self::Open(inner) => inner,
      Self::Taken | Self::Closed => return Err(TryRecvErr::Closed),
    };
    // SAFETY: the receiver did not exit, so the kernel is alive.
    let s = unsafe { inner.as_ref() }.state.load(Ordering::Acquire);
    match self.resolve(inner, s) {
      Some(Ok(val)) => Ok(val),
      Some(Err(RxClosed)) => Err(TryRecvErr::Closed),
      None => Err(TryRecvErr::Empty),
    }
  }

  /// Returns `true` once the sender published or dropped.
  #[inline]
  pub fn is_ready(&self) -> bool {
    match *self {
      Self::Open(inner) => {
        // SAFETY: the receiver did not exit, so the kernel is alive.
        unsafe { inner.as_ref() }.state.load(Ordering::Acquire) & (OS_EXIST | OS_TX_EXIT) != 0
      }
      Self::Taken | Self::Closed => true,
    }
  }

  /// Cancels an open kernel extracted from a `Cell` before calling `cancel`.
  #[inline]
  pub(super) fn cancel_open(inner: NonNull<OneshotKernel<T, W, E>>) {
    OneshotKernel::rx_cancel(inner);
  }

  /// Retires an open kernel on `Drop`.
  #[inline]
  pub fn retire_on_drop(&mut self) {
    if let Self::Open(inner) = *self {
      // SAFETY: the receiver did not exit yet, so the kernel is alive.
      let s = unsafe { (*inner.as_ptr()).state.load(Ordering::Acquire) };
      self.retire_closed(inner, s);
    }
  }

  /// Runs `f` on the extension under `OS_LOCK` and marks the cold UI hook armed if open.
  ///
  /// When a concurrent `tx_exit` closes the channel before `OS_UI_HOOK` can be
  /// armed, fires the installed UI wake adapter after releasing `OS_LOCK` so no
  /// close-window wake is lost.
  #[inline]
  pub fn arm_cold_ui<R>(&self, f: impl FnOnce(&E) -> R) -> Option<R> {
    if let Self::Open(inner) = *self {
      // SAFETY: the receiver did not exit yet, so the kernel is alive.
      let kernel = unsafe { inner.as_ref() };
      let _ = kernel.lock_state();
      let res = f(&kernel.ext);
      let post = kernel.unlock_arm_if_open(OS_UI_HOOK | OS_COLD, 0);
      if E::HAS_EXT && (post & OS_UI_HOOK) == 0 {
        let _ = kernel.lock_state();
        kernel.ext.arm_ui();
        let ui_wake = kernel.ext.take_ui_wake();
        kernel.unlock_plain();
        if let Some(adapter) = ui_wake {
          E::fire_ui_wake(adapter);
        }
      }
      Some(res)
    } else {
      None
    }
  }

  /// Blocks via adaptive backoff + Futex until the value arrives, sender drops, or `deadline` passes.
  pub fn recv_deadline(&mut self, deadline: Option<Instant>) -> Result<T, RecvTimeoutErr> {
    match self.try_recv() {
      Ok(v) => return Ok(v),
      Err(TryRecvErr::Closed) => return Err(RecvTimeoutErr::Closed),
      Err(TryRecvErr::Empty) => {}
    }
    if deadline.is_some_and(|dl| Instant::now() >= dl) {
      return Err(RecvTimeoutErr::Timeout);
    }

    let mut backoff = Backoff::new();
    while !backoff.is_done() {
      backoff.snooze();
      match self.try_recv() {
        Ok(v) => return Ok(v),
        Err(TryRecvErr::Closed) => return Err(RecvTimeoutErr::Closed),
        Err(TryRecvErr::Empty) => {}
      }
      if deadline.is_some_and(|dl| Instant::now() >= dl) {
        return Err(RecvTimeoutErr::Timeout);
      }
    }

    loop {
      if deadline.is_some_and(|dl| Instant::now() >= dl) {
        return Err(RecvTimeoutErr::Timeout);
      }
      let inner = match *self {
        Self::Open(inner) => inner,
        Self::Taken | Self::Closed => return Err(RecvTimeoutErr::Closed),
      };
      // SAFETY: the receiver did not exit yet, so the kernel is alive.
      let kernel = unsafe { inner.as_ref() };
      let ready = kernel.state.load(Ordering::Acquire);
      if let Some(res) = self.resolve(inner, ready) {
        return res.map_err(|RxClosed| RecvTimeoutErr::Closed);
      }
      let prev = kernel.lock_state();
      if prev & (OS_EXIST | OS_TX_EXIT) != 0 {
        kernel.unlock_plain();
        if let Some(res) = self.resolve(inner, prev) {
          return res.map_err(|RxClosed| RecvTimeoutErr::Closed);
        }
      }
      let armed = kernel.unlock_arm_if_open(OS_FUTEX_WAIT, WAIT_MASK);
      if armed & OS_TX_EXIT != 0
        && let Some(res) = self.resolve(inner, armed)
      {
        return res.map_err(|RxClosed| RecvTimeoutErr::Closed);
      }
      barrier::park_fence();

      let s = kernel.state.load(Ordering::Acquire);
      if s & (OS_EXIST | OS_TX_EXIT) != 0 {
        kernel.state.fetch_and(!OS_FUTEX_WAIT, Ordering::AcqRel);
        if let Some(res) = self.resolve(inner, s) {
          return res.map_err(|RxClosed| RecvTimeoutErr::Closed);
        }
      }

      match deadline {
        None => park::wait(&kernel.state, armed),
        Some(dl) => {
          let now = Instant::now();
          if now >= dl {
            kernel.state.fetch_and(!OS_FUTEX_WAIT, Ordering::AcqRel);
            return Err(RecvTimeoutErr::Timeout);
          }
          let _ = park::wait_timeout(&kernel.state, armed, dl - now);
        }
      }
      kernel.state.fetch_and(!OS_FUTEX_WAIT, Ordering::AcqRel);
    }
  }

  /// Polls this receiver asynchronously, installing `cx.waker()` if not yet ready.
  #[inline]
  pub fn poll_async(&mut self, cx: &mut Context<'_>) -> Poll<Result<T, RecvErr>> {
    match self.try_recv() {
      Ok(val) => Poll::Ready(Ok(val)),
      Err(TryRecvErr::Closed) => Poll::Ready(Err(RecvErr::Closed)),
      Err(TryRecvErr::Empty) => self.poll_wait(cx),
    }
  }

  /// Async wait registration path extracted so `poll_async` stays a compact `try_recv` probe.
  #[inline]
  fn poll_wait(&mut self, cx: &mut Context<'_>) -> Poll<Result<T, RecvErr>> {
    let inner = match *self {
      Self::Open(inner) => inner,
      Self::Taken | Self::Closed => return Poll::Ready(Err(RecvErr::Closed)),
    };
    // SAFETY: `Self::Open` keeps the shared kernel alive until the receiver exits.
    let kernel = unsafe { inner.as_ref() };
    let ready = kernel.state.load(Ordering::Acquire);
    if let Some(res) = self.resolve(inner, ready) {
      return Poll::Ready(res.map_err(|RxClosed| RecvErr::Closed));
    }
    let mut wrote_speculative = false;
    if (ready & (OS_LOCK | OS_ASYNC_WAIT | OS_FUTEX_WAIT | OS_UI_HOOK | OS_TX_EXIT | OS_EXIST)) == 0
    {
      // SAFETY: `OS_LOCK`, `WAIT_MASK`, and `OS_UI_HOOK` are clear and `&mut self` owns
      // the unique receiver, so no concurrent access to `kernel.waker` can happen until
      // `compare_exchange` publishes `OS_ASYNC_WAIT`.
      let stale = unsafe { W::replace(&mut *kernel.waker.get(), cx.waker()) };
      drop(stale);
      wrote_speculative = true;
      match kernel.state.compare_exchange(
        ready,
        ready | OS_ASYNC_WAIT | OS_ARMED,
        Ordering::AcqRel,
        Ordering::Acquire,
      ) {
        Ok(_) => return Poll::Pending,
        Err(obs) if (obs & (OS_LOCK | OS_UI_HOOK)) == 0 && (obs & (OS_EXIST | OS_TX_EXIT)) != 0 => {
          // SAFETY: sole access to `waker` still holds because `OS_ASYNC_WAIT` was not published.
          let orphan = unsafe { (*kernel.waker.get()).take() };
          drop(orphan);
          wrote_speculative = false;
          if let Some(res) = self.resolve(inner, obs) {
            return Poll::Ready(res.map_err(|RxClosed| RecvErr::Closed));
          }
        }
        Err(_) => {}
      }
    }
    let prev = kernel.lock_state();
    if prev & (OS_EXIST | OS_TX_EXIT) != 0 {
      let stale = if wrote_speculative {
        // SAFETY: `OS_LOCK` is held and `OS_ASYNC_WAIT` was not set before this poll,
        // so `wake_async_lockless` cannot access `kernel.waker` concurrently.
        unsafe { (*kernel.waker.get()).take() }
      } else {
        None
      };
      kernel.unlock_plain();
      drop(stale);
      if let Some(res) = self.resolve(inner, prev) {
        return Poll::Ready(res.map_err(|RxClosed| RecvErr::Closed));
      }
    }
    // SAFETY: `OS_LOCK` held exclusively.
    let old_waker = unsafe { W::replace(&mut *kernel.waker.get(), cx.waker()) };
    if E::HAS_EXT && (prev & OS_UI_HOOK) != 0 {
      kernel.ext.arm_ui();
    }
    let post = kernel.unlock_arm_if_open(OS_ASYNC_WAIT, WAIT_MASK);
    drop(old_waker);
    if (post & OS_ASYNC_WAIT) == 0 {
      let _ = kernel.lock_state();
      // SAFETY: `OS_LOCK` held exclusively.
      let orphan = unsafe { (*kernel.waker.get()).take() };
      kernel.unlock_plain();
      drop(orphan);
    }
    barrier::park_fence();

    match self.try_recv() {
      Ok(val) => Poll::Ready(Ok(val)),
      Err(TryRecvErr::Closed) => Poll::Ready(Err(RecvErr::Closed)),
      Err(TryRecvErr::Empty) => Poll::Pending,
    }
  }
}
