//! Zero-heap-allocation cancellation-safe async receivers (`AsyncRx`, `MAsyncRx`, `RecvFut`).

#[cfg(feature = "rt")]
use core::time::Duration;
use core::{
  cell::Cell,
  future::Future,
  marker::{PhantomData, PhantomPinned},
  mem::{ManuallyDrop, MaybeUninit},
  pin::Pin,
  ptr,
  task::{Context, Poll},
};
use std::sync::{Arc, Weak};

use hio_queue::RawQueue;

use crate::{
  block_rx::{MRx, Rx, recv_batch_shared, try_recv_shared},
  error::{RecvErr, RecvTimeoutErr, TryRecvErr},
  flavor::{Flavor, FlavorMc},
  shared::{ChanShared, async_spin_try},
  stream::recv_fut_with_timer,
  wait::WaitReg,
};
#[cfg(feature = "rt")]
use crate::{
  rt::{TrimSpare, register_shared_reclaim, wait_wheel},
  ui_wake::{ChanUiGate, UiWakeHook},
};

/// Unlinks a finished receive registration, forwarding a baton it still holds.
///
/// # Safety
///
/// `node` must stay pinned until `cancel_async` returns.
#[inline]
unsafe fn cancel_recv<F: Flavor>(
  shared: &ChanShared<F>,
  node: &<F::RxReg as WaitReg>::AsyncNode,
) -> bool {
  // SAFETY: forwarded from this function's contract.
  let was_woken = unsafe { shared.rx_wait.cancel_async(node) };
  shared.relay_recv_baton(was_woken);
  was_woken
}

/// Stack-pinned cancellation-safe future returned by async recv calls.
#[must_use = "futures do nothing unless polled"]
pub struct RecvFut<'a, F: Flavor> {
  shared: &'a ChanShared<F>,
  node: MaybeUninit<<F::RxReg as WaitReg>::AsyncNode>,
  node_init: bool,
  registered: bool,
  completed: bool,
  _pin: PhantomPinned,
}

// SAFETY: `ChanShared<F>` is `Sync` and `AsyncNode` registration adheres to `WaitReg` invariants.
unsafe impl<F: Flavor> Send for RecvFut<'_, F> {}

impl<'a, F: Flavor> RecvFut<'a, F> {
  #[inline]
  pub(crate) fn new(shared: &'a ChanShared<F>) -> Self {
    Self {
      shared,
      node: MaybeUninit::uninit(),
      node_init: false,
      registered: false,
      completed: false,
      _pin: PhantomPinned,
    }
  }
}

impl<'a, F: Flavor> RecvFut<'a, F> {
  /// Unlinks any active wait registration, relaying an unconsumed wake baton.
  #[inline]
  fn unlink_wait(&mut self) {
    if self.registered {
      // SAFETY: `self.registered` implies `self.node_init` and `self.node` stays pinned.
      let _ = unsafe { cancel_recv(self.shared, self.node.assume_init_ref()) };
      self.registered = false;
    }
  }

  /// Unlinks any registration, resets the UI gate and reports the delivered item.
  #[inline]
  fn deliver(&mut self, val: F::Item) -> Poll<Result<F::Item, RecvErr>> {
    self.unlink_wait();
    #[cfg(feature = "rt")]
    self.shared.rx_wait.reset_ui();
    self.completed = true;
    self.shared.on_recv();
    Poll::Ready(Ok(val))
  }

  /// Unlinks any registration and drains the final item after observing channel close.
  #[cold]
  #[inline(never)]
  fn finish_closed(&mut self) -> Poll<Result<F::Item, RecvErr>> {
    self.unlink_wait();
    // SAFETY: the channel handle owns the consumer endpoint for this flavor.
    if let Some(val) = unsafe { self.shared.inner.queue().try_pop() } {
      return self.deliver(val);
    }
    self.completed = true;
    Poll::Ready(Err(RecvErr::Closed))
  }

  /// Fallback when the initial `try_pop` sees an empty queue.
  #[inline(never)]
  fn poll_slow(&mut self, cx: &mut Context<'_>) -> Poll<Result<F::Item, RecvErr>> {
    // Re-probe across an exponential spin ladder before paying for the
    // registry lock and `heavy_barrier`.
    if let Ok(val) = async_spin_try((), self.shared.async_spin_step(), |()| {
      // SAFETY: the channel handle owns the consumer endpoint for this flavor.
      unsafe { self.shared.inner.queue().try_pop() }.ok_or(())
    }) {
      return self.deliver(val);
    }

    if self.shared.is_rx_closed() {
      return self.finish_closed();
    }

    let node_ref = if self.node_init {
      // SAFETY: `self.node_init` guarantees `self.node` was initialized earlier on this future.
      unsafe { self.node.assume_init_ref() }
    } else {
      self.node_init = true;
      self.node.write(F::RxReg::new_async_node())
    };
    // SAFETY: `node_ref` remains pinned until `cancel_async` in `Drop` or completion.
    if !unsafe { self.shared.rx_wait.reg_async_edge(node_ref, cx.waker()) } {
      self.registered = false;
      return self.finish_closed();
    }
    self.registered = true;

    // SAFETY: the channel handle owns the consumer endpoint for this flavor.
    if let Some(val) = unsafe { self.shared.inner.queue().try_pop_final() } {
      return self.deliver(val);
    }

    if self.shared.is_rx_closed() {
      return self.finish_closed();
    }

    Poll::Pending
  }
}

impl<F: Flavor> Future for RecvFut<'_, F> {
  type Output = Result<F::Item, RecvErr>;

  /// Polls this receive future to completion.
  ///
  /// # Panics
  ///
  /// Panics if polled again after returning [`Poll::Ready`].
  #[inline(always)]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: `node_init`, `registered`, and `completed` are unpinned metadata; initialized `node` stays pinned.
    let this = unsafe { self.get_unchecked_mut() };
    // A completed future must not dequeue a second item: the caller has already
    // taken the first one and would silently drop the extra.
    assert!(!this.completed, "RecvFut polled after completion");

    // SAFETY: the channel handle owns the consumer endpoint for this flavor.
    if let Some(val) = unsafe { this.shared.inner.queue().try_pop() } {
      return this.deliver(val);
    }

    this.poll_slow(cx)
  }
}

impl<F: Flavor> Drop for RecvFut<'_, F> {
  fn drop(&mut self) {
    self.unlink_wait();
    if self.node_init {
      self.node_init = false;
      // SAFETY: `node_init` was true and any link in `rx_wait` was unlinked above.
      unsafe { self.node.assume_init_drop() };
    }
  }
}

/// Exclusive async receiver handle (`Send + !Sync + !Clone`).
pub struct AsyncRx<F: Flavor> {
  pub(crate) shared: Arc<ChanShared<F>>,
  pub(crate) _no_sync: PhantomData<Cell<()>>,
}

// SAFETY: moving exclusive receiver ownership across threads preserves single-consumer safety.
unsafe impl<F: Flavor> Send for AsyncRx<F> {}

/// Inherent methods shared by both async receiver handles.
///
/// `AsyncRx` and `MAsyncRx` differ only in their `Flavor` bound and in the
/// blocking handle they convert into, so every accessor below is written once.
macro_rules! impl_async_rx {
  ($ty:ident, $bound:path, $($mut_:tt)?) => {
    impl<F: $bound> $ty<F> {
      /// Attempts to receive one item without awaiting.
      #[inline]
      pub fn try_recv(&self) -> Result<F::Item, TryRecvErr> {
        try_recv_shared(&self.shared)
      }

      /// Receives one item asynchronously with zero heap allocation.
      ///
      /// Exclusive `AsyncRx` takes `&mut self`: a `SingleWait` registry holds
      /// one waker slot, and an exclusive handle has no reason to hold two
      /// pending receives. Multi-waiter `MAsyncRx` keeps `&self`.
      #[inline]
      pub fn recv(&$($mut_)? self) -> RecvFut<'_, F> {
        RecvFut::new(&self.shared)
      }

      /// Receives one item racing against `timer`.
      #[inline]
      pub fn recv_with_timer<'a, TF>(
        &'a $($mut_)? self,
        timer: TF,
      ) -> impl Future<Output = Result<F::Item, RecvTimeoutErr>> + use<'a, F, TF>
      where
        TF: Future<Output = ()> + 'a,
      {
        recv_fut_with_timer(self.recv(), timer)
      }

      /// Receives one item racing against `hio_exec`'s 4KB timing wheel (`#[cfg(feature = "rt")]`).
      #[cfg(feature = "rt")]
      #[inline]
      pub fn recv_timeout(
        &$($mut_)? self,
        dur: Duration,
      ) -> impl Future<Output = Result<F::Item, RecvTimeoutErr>> + use<'_, F> {
        self.recv_with_timer(wait_wheel(dur))
      }

      /// Binds a coalesced UI wake adapter firing once per frame when items arrive or channel closes.
      #[cfg(feature = "rt")]
      pub fn bind_ui_wake<A: hio_trait::UiWakeAdapter + 'static>(
        &self,
        adapter: A,
      ) -> Arc<ChanUiGate> {
        let (hook, gate) = UiWakeHook::new(adapter);
        self.shared.rx_wait.set_ui_hook(hook);
        gate
      }

      /// Pops up to `max_cnt` available items without blocking into `out_li`; returns count popped.
      #[inline]
      pub fn try_recv_batch(&self, out_li: &mut Vec<F::Item>, max_cnt: usize) -> usize {
        recv_batch_shared(&self.shared, out_li, max_cnt)
      }
    }

    impl_endpoint_accessor!(
      $ty,
      $bound,
      is_rx_closed,
      "Returns `true` once all senders have dropped."
    );
  };
}

impl<F: Flavor> AsyncRx<F> {
  #[inline]
  pub(crate) fn from_shared(shared: Arc<ChanShared<F>>) -> Self {
    Self {
      shared,
      _no_sync: PhantomData,
    }
  }

  /// Zero-copy conversion back to a blocking exclusive receiver.
  #[inline]
  pub fn into_blocking(self) -> Rx<F> {
    let md = ManuallyDrop::new(self);
    // SAFETY: `md` suppresses `Drop`, preserving `rx_cnt`.
    let shared = unsafe { ptr::read(&raw const md.shared) };
    Rx::from_shared(shared)
  }
}

impl_async_rx!(AsyncRx, Flavor, mut);

impl_endpoint_drop!(AsyncRx, Flavor, dec_rx);

impl<F: Flavor> From<Rx<F>> for AsyncRx<F> {
  #[inline]
  fn from(rx: Rx<F>) -> Self {
    rx.into_async()
  }
}

impl<F: Flavor> From<AsyncRx<F>> for Rx<F> {
  #[inline]
  fn from(rx: AsyncRx<F>) -> Self {
    rx.into_blocking()
  }
}

/// Shared cloneable async receiver handle (`Send + Sync + Clone`).
pub struct MAsyncRx<F: FlavorMc> {
  pub(crate) shared: Arc<ChanShared<F>>,
}

// SAFETY: `F: FlavorMc` supports concurrent multi-consumer dequeue and `MultiWait`.
unsafe impl<F: FlavorMc> Send for MAsyncRx<F> {}
// SAFETY: `ChanShared<F>` synchronizes all concurrent receiver operations cleanly.
unsafe impl<F: FlavorMc> Sync for MAsyncRx<F> {}

impl<F: FlavorMc> MAsyncRx<F> {
  #[inline]
  pub(crate) fn from_shared(shared: Arc<ChanShared<F>>) -> Self {
    Self { shared }
  }

  /// Zero-copy conversion back to a shared blocking receiver.
  #[inline]
  pub fn into_blocking(self) -> MRx<F> {
    let md = ManuallyDrop::new(self);
    // SAFETY: `md` suppresses `Drop`, preserving `rx_cnt`.
    let shared = unsafe { ptr::read(&raw const md.shared) };
    MRx::from_shared(shared)
  }

  /// Downgrades to a non-owning weak handle.
  #[inline]
  pub fn downgrade(&self) -> WeakAsyncRx<F> {
    WeakAsyncRx {
      shared: Arc::downgrade(&self.shared),
    }
  }
}

impl_async_rx!(MAsyncRx, FlavorMc,);

impl_endpoint_clone!(MAsyncRx, FlavorMc, inc_rx);
impl_endpoint_drop!(MAsyncRx, FlavorMc, dec_rx);

impl<F: FlavorMc> From<AsyncRx<F>> for MAsyncRx<F> {
  #[inline]
  fn from(rx: AsyncRx<F>) -> Self {
    let md = ManuallyDrop::new(rx);
    // SAFETY: transfers ownership cleanly without changing `rx_cnt`.
    let shared = unsafe { ptr::read(&raw const md.shared) };
    Self { shared }
  }
}

impl<F: FlavorMc> From<MRx<F>> for MAsyncRx<F> {
  #[inline]
  fn from(rx: MRx<F>) -> Self {
    rx.into_async()
  }
}

impl<F: FlavorMc> From<MAsyncRx<F>> for MRx<F> {
  #[inline]
  fn from(rx: MAsyncRx<F>) -> Self {
    rx.into_blocking()
  }
}

/// Weak non-owning handle to a shared async channel receiver.
pub struct WeakAsyncRx<F: FlavorMc> {
  shared: Weak<ChanShared<F>>,
}

impl_weak_handle!(
  WeakAsyncRx,
  MAsyncRx,
  FlavorMc,
  try_inc_rx,
  "Attempts to upgrade into a strong `MAsyncRx` if `rx_cnt > 0`."
);
