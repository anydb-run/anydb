//! Same-thread (`!Send`) channel endpoints that skip every cross-core wake fence.
//!
//! Both ends of a local channel are pinned to the thread that built them, so
//! program order already orders an item publish against the peer's wait-state
//! probe and a registration against its queue recheck. No cross-core Dekker
//! edge can exist, which lets the kernel drop the `sc_fence` of the SC protocol
//! and the `heavy_barrier` of the asymmetric protocol entirely.
//!
//! The safety premise is enforced by the type system: the handles carry
//! `PhantomData<Rc<()>>` and the futures returned by [`LocalTx::send`] / [`LocalRx::recv`]
//! carry the same marker, so neither an endpoint nor a future created from it
//! can be moved to another thread.

use core::{
  future::Future,
  marker::PhantomData,
  pin::Pin,
  task::{Context, Poll},
};
use std::{rc::Rc, sync::Arc};

use crate::{
  async_rx::{AsyncRx, RecvFut},
  async_tx::{AsyncTx, SendFut},
  error::{RecvErr, SendErr, TryRecvErr, TrySendErr},
  flavor::{Flavor, FlavorMp},
  shared::ChanShared,
};

/// Constructs a same-thread sender/receiver pair from `flavor`.
#[inline]
pub(crate) fn build<F: Flavor>(flavor: F) -> (LocalTx<F>, LocalRx<F>) {
  let shared = ChanShared::new_local(flavor);
  (
    LocalTx::from_shared(Arc::clone(&shared)),
    LocalRx::from_shared(shared),
  )
}

/// Exclusive same-thread async sender (`!Send + !Sync`).
///
/// Built by the `*_local_async` constructors. The `!Send` marker keeps the
/// handle, and every future it creates, on the constructing thread, so the
/// channel runs with no cross-core fence.
///
/// ```
/// let (tx, _rx) = hio_chan::spsc::bounded_local_async::<u8>(4);
/// tx.try_send(1).expect("room for one item");
/// ```
///
/// Moving the handle to another thread is rejected:
///
/// ```compile_fail
/// let (tx, _rx) = hio_chan::spsc::bounded_local_async::<u8>(4);
/// std::thread::spawn(move || drop(tx));
/// ```
pub struct LocalTx<F: Flavor> {
  inner: AsyncTx<F>,
  _local: PhantomData<Rc<()>>,
}

impl<F: Flavor> LocalTx<F> {
  #[inline]
  fn from_shared(shared: Arc<ChanShared<F>>) -> Self {
    Self {
      inner: AsyncTx::from_shared(shared),
      _local: PhantomData,
    }
  }

  /// Attempts to enqueue `item` without awaiting.
  #[inline]
  pub fn try_send(&self, item: F::Item) -> Result<(), TrySendErr<F::Item>> {
    self.inner.try_send(item)
  }

  /// Returns a cancellation-safe future that enqueues `item` on this thread.
  ///
  /// Exclusive borrow keeps at most one pending send future on the single-waiter
  /// registry.
  #[inline]
  pub fn send(&mut self, item: F::Item) -> LocalSendFut<'_, F> {
    LocalSendFut {
      inner: self.inner.send(item),
      _local: PhantomData,
    }
  }

  /// Attempts to push a batch without blocking; returns count pushed.
  #[inline]
  pub fn try_send_batch<I: IntoIterator<Item = F::Item>>(&self, item_li: I) -> usize {
    self.inner.try_send_batch(item_li)
  }
}

impl_local_accessor!(LocalTx, "Returns `true` once every receiver dropped.");

/// Clones a same-thread multi-producer sender onto the same thread.
///
/// Only MPSC/MPMC flavors qualify: their producer queue and wait registry are
/// multi-writer, so sharing one thread between several handles stays sound.
impl<F: FlavorMp> Clone for LocalTx<F> {
  #[inline]
  fn clone(&self) -> Self {
    self.inner.shared.inc_tx();
    Self {
      inner: AsyncTx::from_shared(Arc::clone(&self.inner.shared)),
      _local: PhantomData,
    }
  }
}

/// Stack-pinned cancellation-safe local send future (`!Send`).
#[must_use = "futures do nothing unless polled"]
pub struct LocalSendFut<'a, F: Flavor> {
  inner: SendFut<'a, F>,
  _local: PhantomData<Rc<()>>,
}

impl<F: Flavor> Future for LocalSendFut<'_, F> {
  type Output = Result<(), SendErr<F::Item>>;

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: `inner` is structurally pinned; it is only reached through this
    // projection while the wrapper stays pinned, and the marker is zero-sized.
    unsafe { self.map_unchecked_mut(|this| &mut this.inner) }.poll(cx)
  }
}

/// Exclusive same-thread async receiver (`!Send + !Sync`).
///
/// Built by the `*_local_async` constructors, paired with [`LocalTx`].
pub struct LocalRx<F: Flavor> {
  inner: AsyncRx<F>,
  _local: PhantomData<Rc<()>>,
}

impl<F: Flavor> LocalRx<F> {
  #[inline]
  fn from_shared(shared: Arc<ChanShared<F>>) -> Self {
    Self {
      inner: AsyncRx::from_shared(shared),
      _local: PhantomData,
    }
  }

  /// Attempts to dequeue one item without awaiting.
  #[inline]
  pub fn try_recv(&self) -> Result<F::Item, TryRecvErr> {
    self.inner.try_recv()
  }

  /// Returns a cancellation-safe future that dequeues one item on this thread.
  ///
  /// Exclusive borrow keeps at most one pending receive future on the
  /// single-waiter registry.
  #[inline]
  pub fn recv(&mut self) -> LocalRecvFut<'_, F> {
    LocalRecvFut {
      inner: self.inner.recv(),
      _local: PhantomData,
    }
  }

  /// Pops up to `max_cnt` available items into `out_li`; returns count popped.
  #[inline]
  pub fn try_recv_batch(&self, out_li: &mut Vec<F::Item>, max_cnt: usize) -> usize {
    self.inner.try_recv_batch(out_li, max_cnt)
  }
}

impl_local_accessor!(LocalRx, "Returns `true` once every sender dropped.");

/// Stack-pinned cancellation-safe local receive future (`!Send`).
#[must_use = "futures do nothing unless polled"]
pub struct LocalRecvFut<'a, F: Flavor> {
  inner: RecvFut<'a, F>,
  _local: PhantomData<Rc<()>>,
}

impl<F: Flavor> Future for LocalRecvFut<'_, F> {
  type Output = Result<F::Item, RecvErr>;

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: `inner` is structurally pinned; it is only reached through this
    // projection while the wrapper stays pinned, and the marker is zero-sized.
    unsafe { self.map_unchecked_mut(|this| &mut this.inner) }.poll(cx)
  }
}
