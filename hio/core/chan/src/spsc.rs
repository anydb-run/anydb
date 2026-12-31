//! Single-producer, single-consumer (SPSC) channel constructors and static flavor aliases.

use hio_queue::{OneSpsc, SpscRing, SpscSeg};

use crate::{
  async_rx::AsyncRx,
  async_tx::AsyncTx,
  block_rx::Rx,
  block_tx::Tx,
  flavor::{Flavor, FlavorNew, FlavorWrap, Single},
  local::{self, LocalRx, LocalTx},
  shared::{ChanShared, async_sc, async_sc_bounded},
  wait::{DummyWait, SingleWait},
};

/// Bounded lock-free SPSC ring flavor.
pub type Ring<T> = FlavorWrap<SpscRing<T>, SingleWait, SingleWait, Single, Single>;

/// Zero-heap-allocation capacity-1 SPSC handoff flavor.
pub type One<T> = FlavorWrap<OneSpsc<T>, SingleWait, SingleWait, Single, Single>;

/// Unbounded lock-free segmented SPSC flavor with 1-chunk spare pool.
pub type Seg<T> = FlavorWrap<SpscSeg<T>, DummyWait, SingleWait, Single, Single>;

/// Blocking sender and receiver pair of flavor `F`.
pub type BlockPair<F> = (Tx<F>, Rx<F>);

/// Async sender and receiver pair of flavor `F`.
pub type AsyncPair<F> = (AsyncTx<F>, AsyncRx<F>);

/// Blocking sender paired with an async receiver.
pub type BlockAsyncPair<F> = (Tx<F>, AsyncRx<F>);

/// Async sender paired with a blocking receiver.
pub type AsyncBlockPair<F> = (AsyncTx<F>, Rx<F>);

/// Same-thread async sender and receiver pair of flavor `F`.
pub type LocalPair<F> = (LocalTx<F>, LocalRx<F>);

/// Constructs a generic SPSC channel from `flavor` into compatible endpoint pair `(S, R)`.
#[inline]
pub fn build<F, S, R>(flavor: F) -> (S, R)
where
  F: Flavor,
  S: From<Tx<F>>,
  R: From<Rx<F>>,
{
  let shared = ChanShared::new(flavor);
  (
    Tx::from_shared(shared.clone()).into(),
    Rx::from_shared(shared).into(),
  )
}

/// Constructs a generic channel with explicit per-end SC wake-protocol modes.
#[inline]
pub fn build_sc<F, S, R>(flavor: F, rx_sc: bool, tx_sc: bool) -> (S, R)
where
  F: Flavor,
  S: From<Tx<F>>,
  R: From<Rx<F>>,
{
  let shared = ChanShared::new_sc(flavor, rx_sc, tx_sc);
  (
    Tx::from_shared(shared.clone()).into(),
    Rx::from_shared(shared).into(),
  )
}

/// Constructs a generic SPSC channel for any `FlavorNew` type (zero-capacity hint for One/Seg).
#[inline]
pub fn new<F, S, R>() -> (S, R)
where
  F: FlavorNew,
  S: From<Tx<F>>,
  R: From<Rx<F>>,
{
  build(F::new(1))
}

/// Bounded blocking SPSC ring channel (`Tx`, `Rx`).
#[inline]
pub fn bounded_block<T: Send>(cap: usize) -> BlockPair<Ring<T>> {
  let sc = async_sc_bounded(cap);
  build_sc(Ring::new(cap), sc, sc)
}

/// Bounded async SPSC ring channel (`AsyncTx`, `AsyncRx`).
#[inline]
pub fn bounded_async<T: Send>(cap: usize) -> AsyncPair<Ring<T>> {
  let sc = async_sc_bounded(cap);
  build_sc(Ring::new(cap), sc, sc)
}

/// Bounded hybrid SPSC channel (blocking `Tx`, async `AsyncRx`).
#[inline]
pub fn bounded_block_async<T: Send>(cap: usize) -> BlockAsyncPair<Ring<T>> {
  build_sc(Ring::new(cap), async_sc_bounded(cap), false)
}

/// Bounded hybrid SPSC channel (async `AsyncTx`, blocking `Rx`).
#[inline]
pub fn bounded_async_block<T: Send>(cap: usize) -> AsyncBlockPair<Ring<T>> {
  build_sc(Ring::new(cap), false, async_sc_bounded(cap))
}

/// Bounded same-thread async SPSC ring channel (`LocalTx`, `LocalRx`).
///
/// Both ends are `!Send`, so the compiler keeps them on the constructing thread
/// and the kernel drops every cross-core wake fence: the hot send and receive
/// paths pay no `sc_fence`.
#[inline]
pub fn bounded_local_async<T: Send>(cap: usize) -> LocalPair<Ring<T>> {
  local::build(Ring::new(cap))
}

/// Capacity-1 blocking SPSC channel (`Tx`, `Rx`) with zero branching overhead.
#[inline]
pub fn one_block<T: Send>() -> BlockPair<One<T>> {
  let sc = async_sc_bounded(1);
  build_sc(One::new(1), sc, sc)
}

/// Capacity-1 async SPSC channel (`AsyncTx`, `AsyncRx`).
///
/// A capacity-1 handoff parks on nearly every message, so both ends stay on the
/// SC protocol there: a process-wide flush per park costs more than a fence per
/// message.
#[inline]
pub fn one_async<T: Send>() -> AsyncPair<One<T>> {
  let sc = async_sc_bounded(1);
  build_sc(One::new(1), sc, sc)
}

/// Capacity-1 same-thread async SPSC channel (`LocalTx`, `LocalRx`).
#[inline]
pub fn one_local_async<T: Send>() -> LocalPair<One<T>> {
  local::build(One::new(1))
}

/// Unbounded blocking SPSC segmented channel (`Tx`, `Rx`).
#[inline]
pub fn unbounded_block<T: Send>() -> BlockPair<Seg<T>> {
  build(Seg::new(0))
}

/// Unbounded async SPSC segmented channel (`AsyncTx`, `AsyncRx`).
#[inline]
pub fn unbounded_async<T: Send>() -> AsyncPair<Seg<T>> {
  let sc = async_sc();
  build_sc(Seg::new(0), sc, sc)
}

/// Unbounded same-thread async SPSC segmented channel (`LocalTx`, `LocalRx`).
#[inline]
pub fn unbounded_local_async<T: Send>() -> LocalPair<Seg<T>> {
  local::build(Seg::new(0))
}
