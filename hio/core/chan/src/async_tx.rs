//! Zero-heap-allocation cancellation-safe async channel senders (`AsyncTx`, `MAsyncTx`, `SendFut`).

#[cfg(feature = "rt")]
use core::time::Duration;
use core::{
  cell::Cell,
  future::Future,
  hint::spin_loop,
  marker::{PhantomData, PhantomPinned},
  mem::{ManuallyDrop, MaybeUninit},
  pin::Pin,
  ptr,
  task::{Context, Poll},
};
use std::sync::{Arc, Weak};

use hio_queue::RawQueue;

#[cfg(feature = "rt")]
use crate::rt::{TrimSpare, register_shared_reclaim, wait_wheel};
use crate::{
  block_tx::{MTx, Tx, send_batch_iter, try_send_shared},
  error::{SendErr, SendTimeoutErr, TrySendErr},
  flavor::{Flavor, FlavorMp},
  shared::ChanShared,
  stream::send_fut_with_timer,
  wait::WaitReg,
};

/// Unlinks a finished send registration, forwarding a baton it still holds.
///
/// A waker hands the wake token to exactly one blocked sender. If this sender
/// then pushed successfully while capacity remains, the token is passed on
/// instead of being silently consumed.
///
/// # Safety
///
/// `node` must stay pinned until `cancel_async` returns.
#[inline]
unsafe fn cancel_send<F: Flavor>(
  shared: &ChanShared<F>,
  node: &<F::TxReg as WaitReg>::AsyncNode,
) -> bool {
  // SAFETY: forwarded from this function's contract.
  let was_woken = unsafe { shared.tx_wait.cancel_async(node) };
  shared.relay_send_baton(was_woken);
  was_woken
}

/// Zero-grace-spin enqueue: `SendFut` owns its wait budget (a few pauses, then
/// a registered park), so it must not inherit the queue's blocking-side grace
/// ladder. See [`RawQueue::try_push_one`] for the contract.
#[inline]
fn try_push_one<F: Flavor>(shared: &ChanShared<F>, item: F::Item) -> Result<(), F::Item> {
  // SAFETY: the channel handle owns the producer endpoint for this flavor.
  unsafe { shared.inner.queue().try_push_one(item) }
}

/// Progress of one non-blocking poll step on a [`SendWait`].
pub(crate) enum SendStep<T> {
  /// The send completed (`Ok(())` pushed or `Err(SendErr(val))` closed).
  Ready(Result<(), SendErr<T>>),
  /// Capacity was unavailable; ownership of the unsent item returns to the caller.
  Pending(T),
}

/// Stack-pinned registration and retry state shared by [`SendFut`] and [`SendTimeoutFut`](crate::stream::SendTimeoutFut).
pub(crate) struct SendWait<'a, F: Flavor> {
  shared: &'a ChanShared<F>,
  node: MaybeUninit<<F::TxReg as WaitReg>::AsyncNode>,
  node_init: bool,
  registered: bool,
  _pin: PhantomPinned,
}

// SAFETY: `ChanShared<F>` is `Sync` and `AsyncNode` coordination follows `WaitReg`.
unsafe impl<F: Flavor> Send for SendWait<'_, F> {}

impl<'a, F: Flavor> SendWait<'a, F> {
  #[inline]
  pub(crate) fn new(shared: &'a ChanShared<F>) -> Self {
    Self {
      shared,
      node: MaybeUninit::uninit(),
      node_init: false,
      registered: false,
      _pin: PhantomPinned,
    }
  }

  /// Unlinks any active wait registration while relaying unconsumed wake batons.
  #[inline]
  fn unlink_wait(&mut self) {
    if self.registered {
      // SAFETY: `self.registered` implies `self.node_init`, and `self.node` stays pinned until unlinked.
      let _ = unsafe { cancel_send(self.shared, self.node.assume_init_ref()) };
      self.registered = false;
    }
  }

  /// Unlinks any active wait registration (relaying unconsumed wake batons)
  /// and drops the async wait node if initialized.
  #[inline]
  pub(crate) fn finish(&mut self) {
    self.unlink_wait();
    if self.node_init {
      self.node_init = false;
      // SAFETY: `node_init` was true and any link in `tx_wait` was unlinked above.
      unsafe { self.node.assume_init_drop() };
    }
  }

  /// Cold fallback when the channel is already closed before pushing.
  #[cold]
  #[inline(never)]
  fn poll_closed(&mut self, val: F::Item) -> SendStep<F::Item> {
    self.unlink_wait();
    SendStep::Ready(Err(SendErr(val)))
  }

  /// Fallback when the initial `try_push_one` sees a full ring.
  #[inline(never)]
  fn poll_slow(&mut self, cx: &mut Context<'_>, val: F::Item) -> SendStep<F::Item> {
    // A full ring cannot gain space while this task keeps the only thread,
    // and a cross-thread consumer publishes free space through `on_recv`,
    // which wakes a parked sender. Only the narrow window where the
    // consumer already claimed its head but has not published the advance
    // is worth a few pauses; anything longer burns the CPU that the
    // consumer needs to drain the ring.
    let mut v = val;
    for _ in 0..self.shared.send_full_spin_step() {
      if self.shared.is_tx_closed() {
        return self.poll_closed(v);
      }
      spin_loop();
      match try_push_one(self.shared, v) {
        Ok(()) => {
          self.unlink_wait();
          self.shared.on_send_published();
          return SendStep::Ready(Ok(()));
        }
        Err(returned) => v = returned,
      }
    }
    if self.shared.is_tx_closed() {
      return self.poll_closed(v);
    }
    let node_ref = if self.node_init {
      // SAFETY: `self.node_init` guarantees `self.node` was initialized earlier on this wait state.
      unsafe { self.node.assume_init_ref() }
    } else {
      self.node_init = true;
      self.node.write(F::TxReg::new_async_node())
    };
    // SAFETY: `node_ref` stays pinned throughout `SendWait` lifetime until `Drop`/`cancel_async`.
    if !unsafe { self.shared.tx_wait.reg_async_edge(node_ref, cx.waker()) } {
      self.registered = false;
      return SendStep::Ready(Err(SendErr(v)));
    }
    self.registered = true;

    if self.shared.is_tx_closed() {
      return self.poll_closed(v);
    }

    // Post-registration Dekker recheck uses `try_push` so it keeps the bounded
    // grace window for a consumer that is mid-release right before parking.
    // SAFETY: the channel handle owns the producer endpoint for this flavor.
    match unsafe { self.shared.inner.queue().try_push(v) } {
      Ok(()) => {
        self.unlink_wait();
        self.shared.on_send_published();
        SendStep::Ready(Ok(()))
      }
      Err(returned) => {
        if self.shared.is_tx_closed() {
          self.poll_closed(returned)
        } else {
          SendStep::Pending(returned)
        }
      }
    }
  }

  /// Advances one non-blocking send step with ownership of `val`.
  #[inline(always)]
  pub(crate) fn poll_step(
    self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    val: F::Item,
  ) -> SendStep<F::Item> {
    // SAFETY: `node_init` and `registered` are unpinned metadata; initialized `node` stays pinned.
    let this = unsafe { self.get_unchecked_mut() };
    if !this.shared.is_tx_closed() {
      match try_push_one(this.shared, val) {
        Ok(()) => {
          this.unlink_wait();
          this.shared.on_send_published();
          return SendStep::Ready(Ok(()));
        }
        Err(v) => return this.poll_slow(cx, v),
      }
    }
    this.poll_closed(val)
  }
}

impl<F: Flavor> Drop for SendWait<'_, F> {
  fn drop(&mut self) {
    self.finish();
  }
}

/// Stack-pinned cancellation-safe future returned by async send calls.
#[must_use = "futures do nothing unless polled"]
pub struct SendFut<'a, F: Flavor> {
  wait: SendWait<'a, F>,
  item: Option<F::Item>,
}

impl<'a, F: Flavor> SendFut<'a, F> {
  #[inline]
  pub(crate) fn new(shared: &'a ChanShared<F>, item: F::Item) -> Self {
    Self {
      wait: SendWait::new(shared),
      item: Some(item),
    }
  }
}

impl<F: Flavor> Future for SendFut<'_, F> {
  type Output = Result<(), SendErr<F::Item>>;

  /// Polls this send future to completion.
  ///
  /// # Panics
  ///
  /// Panics if polled again after returning [`Poll::Ready`].
  #[inline(always)]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: `wait` stays pinned inside `Self`; `item` is unpinned metadata.
    let this = unsafe { self.get_unchecked_mut() };
    let val = this.item.take().expect("SendFut polled after completion");
    // SAFETY: `this.wait` stays pinned until `Self` drops.
    match unsafe { Pin::new_unchecked(&mut this.wait) }.poll_step(cx, val) {
      SendStep::Ready(res) => Poll::Ready(res),
      SendStep::Pending(returned) => {
        this.item = Some(returned);
        Poll::Pending
      }
    }
  }
}

/// Exclusive async sender handle (`Send + !Sync + !Clone`).
///
/// The single-waiter registry admits one pending send, so [`Self::send`] and
/// its timer variants borrow the handle exclusively:
///
/// ```compile_fail
/// let (mut tx, _rx) = hio_chan::spsc::bounded_async::<u8>(1);
/// tx.try_send(0).expect("full");
/// let a = tx.send(1);
/// let b = tx.send(2);
/// drop((a, b));
/// ```
pub struct AsyncTx<F: Flavor> {
  pub(crate) shared: Arc<ChanShared<F>>,
  pub(crate) _no_sync: PhantomData<Cell<()>>,
}

// SAFETY: moving exclusive sender ownership across threads preserves single-producer exclusivity.
unsafe impl<F: Flavor> Send for AsyncTx<F> {}

/// Inherent methods shared by both async sender handles.
///
/// `AsyncTx` and `MAsyncTx` differ only in their `Flavor` bound and in the
/// blocking handle they convert into, so every accessor below is written once.
macro_rules! impl_async_tx {
  ($ty:ident, $bound:path, $($mut_:tt)?) => {
    impl<F: $bound> $ty<F> {
      /// Attempts to send `item` immediately without awaiting.
      #[inline]
      pub fn try_send(&self, item: F::Item) -> Result<(), TrySendErr<F::Item>> {
        try_send_shared(&self.shared, item)
      }

      /// Sends `item` asynchronously with zero heap allocation.
      ///
      /// Exclusive `AsyncTx` takes `&mut self`: a `SingleWait` registry holds
      /// one waker slot, and an exclusive handle has no reason to hold two
      /// pending sends. Multi-waiter `MAsyncTx` keeps `&self`.
      #[inline]
      pub fn send(&$($mut_)? self, item: F::Item) -> SendFut<'_, F> {
        SendFut::new(&self.shared, item)
      }

      /// Sends `item` racing against `timer`, recovering original `item` atomically on timeout.
      #[inline]
      pub fn send_with_timer<'a, TF>(
        &'a $($mut_)? self,
        item: F::Item,
        timer: TF,
      ) -> impl Future<Output = Result<(), SendTimeoutErr<F::Item>>> + use<'a, F, TF>
      where
        TF: Future<Output = ()> + 'a,
      {
        send_fut_with_timer(&self.shared, item, timer)
      }

      /// Sends `item` racing against `hio_exec`'s 4KB timing wheel (`#[cfg(feature = "rt")]`).
      #[cfg(feature = "rt")]
      #[inline]
      pub fn send_timeout(
        &$($mut_)? self,
        item: F::Item,
        dur: Duration,
      ) -> impl Future<Output = Result<(), SendTimeoutErr<F::Item>>> + use<'_, F> {
        self.send_with_timer(item, wait_wheel(dur))
      }

      /// Attempts to push a batch without blocking; returns count pushed.
      #[inline]
      pub fn try_send_batch<I: IntoIterator<Item = F::Item>>(&self, item_li: I) -> usize {
        send_batch_iter(&self.shared, item_li)
      }
    }

    impl_endpoint_accessor!(
      $ty,
      $bound,
      is_tx_closed,
      "Returns `true` once all receivers have dropped."
    );
  };
}

impl<F: Flavor> AsyncTx<F> {
  #[inline]
  pub(crate) fn from_shared(shared: Arc<ChanShared<F>>) -> Self {
    Self {
      shared,
      _no_sync: PhantomData,
    }
  }

  /// Zero-copy conversion back to a blocking exclusive sender.
  #[inline]
  pub fn into_blocking(self) -> Tx<F> {
    let md = ManuallyDrop::new(self);
    // SAFETY: `md` suppresses `Drop`, preserving `tx_cnt`.
    let shared = unsafe { ptr::read(&raw const md.shared) };
    Tx::from_shared(shared)
  }
}

impl_async_tx!(AsyncTx, Flavor, mut);

impl_endpoint_drop!(AsyncTx, Flavor, dec_tx);

impl<F: Flavor> From<Tx<F>> for AsyncTx<F> {
  #[inline]
  fn from(tx: Tx<F>) -> Self {
    tx.into_async()
  }
}

impl<F: Flavor> From<AsyncTx<F>> for Tx<F> {
  #[inline]
  fn from(tx: AsyncTx<F>) -> Self {
    tx.into_blocking()
  }
}

/// Shared cloneable async sender handle (`Send + Sync + Clone`).
pub struct MAsyncTx<F: FlavorMp> {
  pub(crate) shared: Arc<ChanShared<F>>,
}

// SAFETY: `F: FlavorMp` supports concurrent multi-producer enqueue and `MultiWait`.
unsafe impl<F: FlavorMp> Send for MAsyncTx<F> {}
// SAFETY: `ChanShared<F>` synchronizes all concurrent sender operations cleanly.
unsafe impl<F: FlavorMp> Sync for MAsyncTx<F> {}

impl<F: FlavorMp> MAsyncTx<F> {
  #[inline]
  pub(crate) fn from_shared(shared: Arc<ChanShared<F>>) -> Self {
    Self { shared }
  }

  /// Zero-copy conversion back to a shared blocking sender.
  #[inline]
  pub fn into_blocking(self) -> MTx<F> {
    let md = ManuallyDrop::new(self);
    // SAFETY: `md` suppresses `Drop`, preserving `tx_cnt`.
    let shared = unsafe { ptr::read(&raw const md.shared) };
    MTx::from_shared(shared)
  }

  /// Downgrades to a non-owning weak handle.
  #[inline]
  pub fn downgrade(&self) -> WeakAsyncTx<F> {
    WeakAsyncTx {
      shared: Arc::downgrade(&self.shared),
    }
  }
}

impl_async_tx!(MAsyncTx, FlavorMp,);

impl_endpoint_clone!(MAsyncTx, FlavorMp, inc_tx);
impl_endpoint_drop!(MAsyncTx, FlavorMp, dec_tx);

impl<F: FlavorMp> From<AsyncTx<F>> for MAsyncTx<F> {
  #[inline]
  fn from(tx: AsyncTx<F>) -> Self {
    let md = ManuallyDrop::new(tx);
    // SAFETY: transfers ownership cleanly without changing `tx_cnt`.
    let shared = unsafe { ptr::read(&raw const md.shared) };
    Self { shared }
  }
}

impl<F: FlavorMp> From<MTx<F>> for MAsyncTx<F> {
  #[inline]
  fn from(tx: MTx<F>) -> Self {
    tx.into_async()
  }
}

impl<F: FlavorMp> From<MAsyncTx<F>> for MTx<F> {
  #[inline]
  fn from(tx: MAsyncTx<F>) -> Self {
    tx.into_blocking()
  }
}

/// Weak non-owning handle to a shared async channel sender.
pub struct WeakAsyncTx<F: FlavorMp> {
  shared: Weak<ChanShared<F>>,
}

impl_weak_handle!(
  WeakAsyncTx,
  MAsyncTx,
  FlavorMp,
  try_inc_tx,
  "Attempts to upgrade into a strong `MAsyncTx` if `tx_cnt > 0`."
);
