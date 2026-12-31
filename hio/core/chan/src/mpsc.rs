//! Multi-producer, single-consumer (MPSC) channel constructors and static flavor aliases.

use hio_queue::{MpscRing, MpscSeg, MpscShardSeg, OneMpsc};

use crate::{
  async_rx::AsyncRx,
  async_tx::MAsyncTx,
  block_rx::Rx,
  block_tx::MTx,
  flavor::{FlavorMp, FlavorNew, FlavorWrap, Multi, Single},
  local::{self, LocalRx, LocalTx},
  null::{CloseHandle, NullQueue},
  shared::{ChanShared, async_sc, async_sc_bounded},
  wait::{DummyWait, MultiWait, SingleWait},
};

/// Bounded lock-free MPSC ring flavor (zero consumer CAS).
pub type Ring<T> = FlavorWrap<MpscRing<T>, MultiWait, SingleWait, Multi, Single>;

/// Capacity-1 MPSC handoff flavor.
pub type One<T> = FlavorWrap<OneMpsc<T>, MultiWait, SingleWait, Multi, Single>;

/// Unbounded lock-free segmented MPSC flavor: one private lane per producer thread.
///
/// Ordering: sends from one producer thread stay FIFO; different producers are
/// unordered. The lane is selected by thread, so moving one sender handle to
/// another thread may reorder that handle's own messages; keep a handle on one
/// thread (or synchronize sends) when per-handle FIFO matters.
pub type Seg<T> = FlavorWrap<MpscShardSeg<T>, DummyWait, SingleWait, Multi, Single>;

/// Unbounded lock-free segmented MPSC flavor with a single ticket-ordered chain.
///
/// Every message gets one global ticket, so the receiver sees a strict FIFO
/// order across *all* senders and across a sender handle that moves between
/// threads. This is the historical [`Seg`] behavior the sharded default replaced.
/// The cost is that all producers claim the same `tail` cache line with one
/// `fetch_add` per message, so it does not scale with producer count.
///
/// Choose this variant when receivers depend on global send order or when one
/// handle is moved between threads; choose [`Seg`] for producer throughput when
/// only per-thread order matters.
pub type SegFifo<T> = FlavorWrap<MpscSeg<T>, DummyWait, SingleWait, Multi, Single>;

/// Zero-buffer multi-producer shutdown signal flavor.
pub type Null = FlavorWrap<NullQueue, DummyWait, SingleWait, Multi, Single>;

/// Blocking sender and receiver pair of flavor `F`.
pub type BlockPair<F> = (MTx<F>, Rx<F>);

/// Async sender and receiver pair of flavor `F`.
pub type AsyncPair<F> = (MAsyncTx<F>, AsyncRx<F>);

/// Blocking sender paired with an async receiver.
pub type BlockAsyncPair<F> = (MTx<F>, AsyncRx<F>);

/// Async sender paired with a blocking receiver.
pub type AsyncBlockPair<F> = (MAsyncTx<F>, Rx<F>);

/// Same-thread async sender and receiver pair of flavor `F`.
pub type LocalPair<F> = (LocalTx<F>, LocalRx<F>);

/// Constructs a generic MPSC channel from `flavor` into compatible endpoint pair `(S, R)`.
#[inline]
pub fn build<F, S, R>(flavor: F) -> (S, R)
where
  F: FlavorMp,
  S: From<MTx<F>>,
  R: From<Rx<F>>,
{
  let shared = ChanShared::new(flavor);
  (
    MTx::from_shared(shared.clone()).into(),
    Rx::from_shared(shared).into(),
  )
}

/// Constructs a generic channel with explicit per-end SC wake-protocol modes.
#[inline]
pub fn build_sc<F, S, R>(flavor: F, rx_sc: bool, tx_sc: bool) -> (S, R)
where
  F: FlavorMp,
  S: From<MTx<F>>,
  R: From<Rx<F>>,
{
  let shared = ChanShared::new_sc(flavor, rx_sc, tx_sc);
  (
    MTx::from_shared(shared.clone()).into(),
    Rx::from_shared(shared).into(),
  )
}

/// Constructs a generic MPSC channel for any `FlavorNew + FlavorMp`.
#[inline]
pub fn new<F, S, R>() -> (S, R)
where
  F: FlavorNew + FlavorMp,
  S: From<MTx<F>>,
  R: From<Rx<F>>,
{
  build(F::new(1))
}

/// Bounded blocking MPSC ring channel (`MTx`, `Rx`).
#[inline]
pub fn bounded_block<T: Send>(cap: usize) -> BlockPair<Ring<T>> {
  let sc = async_sc_bounded(cap);
  build_sc(Ring::new(cap), sc, sc)
}

/// Bounded async MPSC ring channel (`MAsyncTx`, `AsyncRx`).
#[inline]
pub fn bounded_async<T: Send>(cap: usize) -> AsyncPair<Ring<T>> {
  let sc = async_sc_bounded(cap);
  build_sc(Ring::new(cap), sc, sc)
}

/// Bounded hybrid MPSC channel (blocking `MTx`, async `AsyncRx`).
#[inline]
pub fn bounded_block_async<T: Send>(cap: usize) -> BlockAsyncPair<Ring<T>> {
  build_sc(Ring::new(cap), async_sc_bounded(cap), false)
}

/// Bounded hybrid MPSC channel (async `MAsyncTx`, blocking `Rx`).
#[inline]
pub fn bounded_async_block<T: Send>(cap: usize) -> AsyncBlockPair<Ring<T>> {
  build_sc(Ring::new(cap), false, async_sc_bounded(cap))
}

/// Bounded same-thread async MPSC ring channel (`LocalTx`, `LocalRx`).
///
/// Both ends are `!Send`, so the compiler keeps them on the constructing thread
/// and the kernel drops every cross-core wake fence: the hot send and receive
/// paths pay no `sc_fence`. The sender stays exclusive but may be [`Clone`]d
/// within that thread, since the underlying ring and wait registry are
/// multi-writer.
#[inline]
pub fn bounded_local_async<T: Send>(cap: usize) -> LocalPair<Ring<T>> {
  local::build(Ring::new(cap))
}

/// Capacity-1 blocking MPSC channel (`MTx`, `Rx`).
#[inline]
pub fn one_block<T: Send>() -> BlockPair<One<T>> {
  let sc = async_sc_bounded(1);
  build_sc(One::new(1), sc, sc)
}

/// Capacity-1 async MPSC channel (`MAsyncTx`, `AsyncRx`).
#[inline]
pub fn one_async<T: Send>() -> AsyncPair<One<T>> {
  let sc = async_sc_bounded(1);
  build_sc(One::new(1), sc, sc)
}

/// Capacity-1 same-thread async MPSC channel (`LocalTx`, `LocalRx`).
#[inline]
pub fn one_local_async<T: Send>() -> LocalPair<One<T>> {
  local::build(One::new(1))
}

/// Unbounded blocking MPSC segmented channel (`MTx`, `Rx`).
///
/// Ordering is per producer thread: a thread's sends stay FIFO, different
/// producers are unordered, and a handle moved across threads may reorder its
/// own messages (see [`Seg`]).
#[inline]
pub fn unbounded_block<T: Send>() -> BlockPair<Seg<T>> {
  build(Seg::new(0))
}

/// Unbounded async MPSC segmented channel (`MAsyncTx`, `AsyncRx`).
///
/// Same per-thread ordering contract as [`unbounded_block`].
#[inline]
pub fn unbounded_async<T: Send>() -> AsyncPair<Seg<T>> {
  let sc = async_sc();
  build_sc(Seg::new(0), sc, sc)
}

/// Unbounded hybrid MPSC channel (blocking `MTx`, async `AsyncRx`).
///
/// Same per-thread ordering contract as [`unbounded_block`].
#[inline]
pub fn unbounded_block_async<T: Send>() -> BlockAsyncPair<Seg<T>> {
  build_sc(Seg::new(0), async_sc(), false)
}

/// Unbounded hybrid MPSC channel (async `MAsyncTx`, blocking `Rx`).
///
/// Same per-thread ordering contract as [`unbounded_block`].
#[inline]
pub fn unbounded_async_block<T: Send>() -> AsyncBlockPair<Seg<T>> {
  build_sc(Seg::new(0), false, async_sc())
}

/// Unbounded same-thread async MPSC segmented channel (`LocalTx`, `LocalRx`).
///
/// Both ends are `!Send`, so one thread owns both and per-thread FIFO is the
/// full ordering contract.
#[inline]
pub fn unbounded_local_async<T: Send>() -> LocalPair<Seg<T>> {
  local::build(Seg::new(0))
}

/// Unbounded blocking MPSC channel with global ticket-order FIFO (`MTx`, `Rx`).
///
/// Use it when the receiver needs one global send order, or when a sender handle
/// moves between threads; [`unbounded_block`] is faster when per-thread order is
/// enough. See [`SegFifo`].
#[inline]
pub fn unbounded_block_fifo<T: Send>() -> BlockPair<SegFifo<T>> {
  build(SegFifo::new(0))
}

/// Unbounded async MPSC channel with global ticket-order FIFO (`MAsyncTx`, `AsyncRx`).
///
/// Async counterpart of [`unbounded_block_fifo`]; see [`SegFifo`] for the trade-off.
#[inline]
pub fn unbounded_async_fifo<T: Send>() -> AsyncPair<SegFifo<T>> {
  let sc = async_sc();
  build_sc(SegFifo::new(0), sc, sc)
}

/// Blocking zero-buffer shutdown signal channel (`CloseHandle`, `Rx`).
#[inline]
pub fn null_block() -> (CloseHandle<Null>, Rx<Null>) {
  let shared = ChanShared::new_null(Null::from_queue(NullQueue));
  (
    CloseHandle::from_shared(shared.clone()),
    Rx::from_shared(shared),
  )
}

/// Async zero-buffer shutdown signal channel (`CloseHandle`, `AsyncRx`).
#[inline]
pub fn null_async() -> (CloseHandle<Null>, AsyncRx<Null>) {
  let shared = ChanShared::new_null(Null::from_queue(NullQueue));
  (
    CloseHandle::from_shared(shared.clone()),
    AsyncRx::from_shared(shared),
  )
}
