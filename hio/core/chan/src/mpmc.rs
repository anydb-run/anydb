//! Multi-producer, multi-consumer (MPMC) channel constructors and static flavor aliases.

use hio_queue::{MpmcRing, MpmcSeg, MpmcShardSeg, OneMpmc};

use crate::{
  async_rx::MAsyncRx,
  async_tx::MAsyncTx,
  block_rx::MRx,
  block_tx::MTx,
  flavor::{FlavorMc, FlavorMp, FlavorNew, FlavorWrap, Multi},
  null::{CloseHandle, NullQueue},
  shared::{ChanShared, async_sc, async_sc_bounded},
  wait::{DummyWait, MultiWait},
};

/// Bounded lock-free MPMC ring flavor with exact capacity.
pub type Ring<T> = FlavorWrap<MpmcRing<T>, MultiWait, MultiWait, Multi, Multi>;

/// Capacity-1 MPMC handoff flavor.
pub type One<T> = FlavorWrap<OneMpmc<T>, MultiWait, MultiWait, Multi, Multi>;

/// Unbounded lock-free segmented MPMC flavor: one private lane per producer thread.
///
/// Ordering: sends from one producer thread stay FIFO; different producers are
/// unordered. The lane is selected by thread, so moving one sender handle to
/// another thread may reorder that handle's own messages; keep a handle on one
/// thread (or synchronize sends) when per-handle FIFO matters.
pub type Seg<T> = FlavorWrap<MpmcShardSeg<T>, DummyWait, MultiWait, Multi, Multi>;

/// Unbounded lock-free segmented MPMC flavor with a single ticket-ordered chain.
///
/// Every message gets one global ticket, so consumers observe a strict order
/// across all senders and across a sender handle that moves between threads.
/// This is the historical [`Seg`] behavior the sharded default replaced. The
/// cost is that all producers claim one `tail` line and all consumers one
/// `head` line, so it does not scale with thread count.
///
/// Choose this variant when a receiver depends on global send order or when one
/// handle is moved between threads; choose [`Seg`] for throughput.
pub type SegFifo<T> = FlavorWrap<MpmcSeg<T>, DummyWait, MultiWait, Multi, Multi>;

/// Zero-buffer multi-producer shutdown broadcast signal flavor.
pub type Null = FlavorWrap<NullQueue, DummyWait, MultiWait, Multi, Multi>;

/// Blocking sender and receiver pair of flavor `F`.
pub type BlockPair<F> = (MTx<F>, MRx<F>);

/// Async sender and receiver pair of flavor `F`.
pub type AsyncPair<F> = (MAsyncTx<F>, MAsyncRx<F>);

/// Blocking sender paired with an async receiver.
pub type BlockAsyncPair<F> = (MTx<F>, MAsyncRx<F>);

/// Async sender paired with a blocking receiver.
pub type AsyncBlockPair<F> = (MAsyncTx<F>, MRx<F>);

/// Constructs a generic MPMC channel from `flavor` into compatible endpoint pair `(S, R)`.
#[inline]
pub fn build<F, S, R>(flavor: F) -> (S, R)
where
  F: FlavorMp + FlavorMc,
  S: From<MTx<F>>,
  R: From<MRx<F>>,
{
  let shared = ChanShared::new(flavor);
  (
    MTx::from_shared(shared.clone()).into(),
    MRx::from_shared(shared).into(),
  )
}

/// Constructs a generic channel with explicit per-end SC wake-protocol modes.
#[inline]
pub fn build_sc<F, S, R>(flavor: F, rx_sc: bool, tx_sc: bool) -> (S, R)
where
  F: FlavorMp + FlavorMc,
  S: From<MTx<F>>,
  R: From<MRx<F>>,
{
  let shared = ChanShared::new_sc(flavor, rx_sc, tx_sc);
  (
    MTx::from_shared(shared.clone()).into(),
    MRx::from_shared(shared).into(),
  )
}

/// Constructs a generic MPMC channel for any `FlavorNew + FlavorMp + FlavorMc`.
#[inline]
pub fn new<F, S, R>() -> (S, R)
where
  F: FlavorNew + FlavorMp + FlavorMc,
  S: From<MTx<F>>,
  R: From<MRx<F>>,
{
  build(F::new(1))
}

/// Bounded blocking MPMC ring channel (`MTx`, `MRx`).
#[inline]
pub fn bounded_block<T: Send>(cap: usize) -> BlockPair<Ring<T>> {
  let sc = async_sc_bounded(cap);
  build_sc(Ring::new(cap), sc, sc)
}

/// Bounded async MPMC ring channel (`MAsyncTx`, `MAsyncRx`).
#[inline]
pub fn bounded_async<T: Send>(cap: usize) -> AsyncPair<Ring<T>> {
  let sc = async_sc_bounded(cap);
  build_sc(Ring::new(cap), sc, sc)
}

/// Bounded hybrid MPMC channel (blocking `MTx`, async `MAsyncRx`).
#[inline]
pub fn bounded_block_async<T: Send>(cap: usize) -> BlockAsyncPair<Ring<T>> {
  build_sc(Ring::new(cap), async_sc_bounded(cap), false)
}

/// Bounded hybrid MPMC channel (async `MAsyncTx`, blocking `MRx`).
#[inline]
pub fn bounded_async_block<T: Send>(cap: usize) -> AsyncBlockPair<Ring<T>> {
  build_sc(Ring::new(cap), false, async_sc_bounded(cap))
}

/// Capacity-1 blocking MPMC channel (`MTx`, `MRx`).
#[inline]
pub fn one_block<T: Send>() -> BlockPair<One<T>> {
  let sc = async_sc_bounded(1);
  build_sc(One::new(1), sc, sc)
}

/// Capacity-1 async MPMC channel (`MAsyncTx`, `MAsyncRx`).
///
/// A capacity-1 handoff parks on nearly every message, so both ends stay on the
/// SC protocol there: a process-wide flush per park costs more than a fence per
/// message.
#[inline]
pub fn one_async<T: Send>() -> AsyncPair<One<T>> {
  let sc = async_sc_bounded(1);
  build_sc(One::new(1), sc, sc)
}

/// Unbounded blocking MPMC segmented channel (`MTx`, `MRx`).
///
/// The `Seg` sender is a `DummyWait` end that never parks, so the only wake
/// decision is the receiver's, and it follows the shared default like every
/// other unbounded blocking constructor.
#[inline]
pub fn unbounded_block<T: Send>() -> BlockPair<Seg<T>> {
  build(Seg::new(0))
}

/// Unbounded async MPMC segmented channel (`MAsyncTx`, `MAsyncRx`).
#[inline]
pub fn unbounded_async<T: Send>() -> AsyncPair<Seg<T>> {
  let sc = async_sc();
  build_sc(Seg::new(0), sc, sc)
}

/// Unbounded hybrid MPMC channel (blocking `MTx`, async `MAsyncRx`).
#[inline]
pub fn unbounded_block_async<T: Send>() -> BlockAsyncPair<Seg<T>> {
  build_sc(Seg::new(0), async_sc(), false)
}

/// Unbounded hybrid MPMC channel (async `MAsyncTx`, blocking `MRx`).
#[inline]
pub fn unbounded_async_block<T: Send>() -> AsyncBlockPair<Seg<T>> {
  build_sc(Seg::new(0), false, async_sc())
}

/// Unbounded blocking MPMC channel with global ticket-order FIFO (`MTx`, `MRx`).
///
/// Use it when receivers need one global send order, or when a sender handle
/// moves between threads; [`unbounded_block`] is faster when per-thread order is
/// enough. See [`SegFifo`].
#[inline]
pub fn unbounded_block_fifo<T: Send>() -> BlockPair<SegFifo<T>> {
  build(SegFifo::new(0))
}

/// Unbounded async MPMC channel with global ticket-order FIFO (`MAsyncTx`, `MAsyncRx`).
///
/// See [`SegFifo`] for when the single-chain order is worth the shared claim
/// lines.
#[inline]
pub fn unbounded_async_fifo<T: Send>() -> AsyncPair<SegFifo<T>> {
  let sc = async_sc();
  build_sc(SegFifo::new(0), sc, sc)
}

/// Blocking zero-buffer shutdown broadcast channel (`CloseHandle`, `MRx`).
#[inline]
pub fn null_block() -> (CloseHandle<Null>, MRx<Null>) {
  let shared = ChanShared::new_null(Null::from_queue(NullQueue));
  (
    CloseHandle::from_shared(shared.clone()),
    MRx::from_shared(shared),
  )
}

/// Async zero-buffer shutdown broadcast channel (`CloseHandle`, `MAsyncRx`).
#[inline]
pub fn null_async() -> (CloseHandle<Null>, MAsyncRx<Null>) {
  let shared = ChanShared::new_null(Null::from_queue(NullQueue));
  (
    CloseHandle::from_shared(shared.clone()),
    MAsyncRx::from_shared(shared),
  )
}
