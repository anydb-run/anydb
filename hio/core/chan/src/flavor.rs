//! Static zero-overhead channel flavors encoding queue type and concurrency cardinality.

use core::marker::PhantomData;

use hio_queue::{MultiConsumer, MultiProducer, RawQueue, RawSelectQueue};

use crate::wait::WaitReg;

/// Zero-sized marker denoting single-producer or single-consumer exclusivity (`!Sync`, `!Clone`).
pub struct Single;

/// Zero-sized marker denoting multi-producer or multi-consumer sharing (`Sync`, `Clone`).
pub struct Multi;

/// Static dispatch contract unifying ring, capacity-1, unbounded, and null queues.
pub trait Flavor: Send + Sync {
  /// Message item payload carried by this channel flavor.
  type Item: Send;
  /// Underlying lock-free queue primitive.
  type Queue: RawQueue<Item = Self::Item> + Send + Sync;
  /// Wait registry for blocked or async senders.
  type TxReg: WaitReg;
  /// Wait registry for blocked or async receivers.
  type RxReg: WaitReg;

  /// Borrows the underlying lock-free queue.
  fn queue(&self) -> &Self::Queue;
}

/// Marker trait permitting cloneable `Sync` sender handles (`MPSC` / `MPMC`).
pub trait FlavorMp: Flavor {}

/// Marker trait permitting cloneable `Sync` receiver handles (`MPMC`).
pub trait FlavorMc: Flavor {}

/// Trait for flavors supporting zero-argument default construction or bounded capacity construction.
pub trait FlavorNew: Flavor + Sized {
  /// Constructs a bounded queue with capacity `cap` (ignoring `cap` for unbounded/one-slot flavors).
  fn new(cap: usize) -> Self;
}

/// Trait enabling `Select` and `Multiplex` readiness polling without popping.
pub trait FlavorSelect: Flavor {
  /// Queue handle implementing [`RawSelectQueue`].
  type SelQ: RawSelectQueue<Item = Self::Item> + Send + Sync;

  /// Borrows the selectable queue interface.
  fn sel_queue(&self) -> &Self::SelQ;
}

/// Concrete zero-overhead flavor combining queue `Q`, wait registries `(TxR, RxR)`, and roles `(P, C)`.
pub struct FlavorWrap<Q, TxR, RxR, P, C> {
  queue: Q,
  _marker: PhantomData<(TxR, RxR, P, C)>,
}

impl<Q, TxR, RxR, P, C> FlavorWrap<Q, TxR, RxR, P, C> {
  /// Wraps an already-constructed queue `Q`.
  #[inline]
  pub const fn from_queue(queue: Q) -> Self {
    Self {
      queue,
      _marker: PhantomData,
    }
  }
}

// SAFETY: `Q` and `WaitReg` bounds enforce `Send + Sync`; marker types `P`/`C` hold no data.
unsafe impl<Q: Send, TxR, RxR, P, C> Send for FlavorWrap<Q, TxR, RxR, P, C> {}
// SAFETY: `Q` is `Sync`; `TxR`/`RxR`/`P`/`C` impose zero shared unsync state.
unsafe impl<Q: Sync, TxR, RxR, P, C> Sync for FlavorWrap<Q, TxR, RxR, P, C> {}

impl<Q, TxR, RxR, P, C> Flavor for FlavorWrap<Q, TxR, RxR, P, C>
where
  Q: RawQueue + Send + Sync,
  Q::Item: Send,
  TxR: WaitReg,
  RxR: WaitReg,
{
  type Item = Q::Item;
  type Queue = Q;
  type TxReg = TxR;
  type RxReg = RxR;

  #[inline]
  fn queue(&self) -> &Self::Queue {
    &self.queue
  }
}

impl<Q, TxR, RxR, P, C> FlavorSelect for FlavorWrap<Q, TxR, RxR, P, C>
where
  Q: RawSelectQueue + Send + Sync,
  Q::Item: Send,
  TxR: WaitReg,
  RxR: WaitReg,
{
  type SelQ = Q;

  #[inline]
  fn sel_queue(&self) -> &Self::SelQ {
    &self.queue
  }
}

impl<Q, TxR, RxR, C> FlavorMp for FlavorWrap<Q, TxR, RxR, Multi, C>
where
  Q: RawQueue + MultiProducer + Send + Sync,
  Q::Item: Send,
  TxR: WaitReg,
  RxR: WaitReg,
{
}

impl<Q, TxR, RxR, P> FlavorMc for FlavorWrap<Q, TxR, RxR, P, Multi>
where
  Q: RawQueue + MultiConsumer + Send + Sync,
  Q::Item: Send,
  TxR: WaitReg,
  RxR: WaitReg,
{
}

/// Helper trait bridging queue constructors (`new(cap)` vs `new()`) for `FlavorNew`.
pub trait QueueConstruct: Sized {
  /// Constructs this queue with logical capacity hint `cap`.
  fn build(cap: usize) -> Self;
}

impl<Q, TxR, RxR, P, C> FlavorNew for FlavorWrap<Q, TxR, RxR, P, C>
where
  Q: RawQueue + QueueConstruct + Send + Sync,
  Q::Item: Send,
  TxR: WaitReg,
  RxR: WaitReg,
{
  #[inline]
  fn new(cap: usize) -> Self {
    Self::from_queue(Q::build(cap))
  }
}

impl_queue_construct_cap!(
  hio_queue::SpscRing<T>,
  hio_queue::LazySpscRing<T>,
  hio_queue::MpscRing<T>,
  hio_queue::MpmcRing<T>,
);

impl_queue_construct_unit!(
  hio_queue::OneSpsc<T>,
  hio_queue::OneMpsc<T>,
  hio_queue::OneMpmc<T>,
  hio_queue::SpscSeg<T>,
  hio_queue::MpscSeg<T>,
  hio_queue::MpscShardSeg<T>,
  hio_queue::MpmcSeg<T>,
  hio_queue::MpmcShardSeg<T>,
);
