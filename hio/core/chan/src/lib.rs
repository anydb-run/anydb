//! Hybrid blocking and async lock-free channels for `hio`.
//!
//! Features zero-heap-allocation stack-pinned wait nodes (`MultiWait` / `SingleWait`),
//! static monomorphized flavors (`spsc`, `mpsc`, `mpmc`), single-RMW Futex `oneshot`,
//! close-broadcast `null`, packed Futex `WaitGroup`, and O(1) bitmap `Select` / `Multiplex`.

#![deny(unsafe_op_in_unsafe_fn)]
#![deny(clippy::undocumented_unsafe_blocks)]
#![deny(clippy::disallowed_types)]

use core::{future::Future, time::Duration};

#[macro_use]
mod macro_impl;

mod async_rx;
mod async_tx;
mod bit_lock;
mod block_rx;
mod block_tx;
mod budget;
pub mod error;
mod flavor;
mod local;
pub mod mpmc;
pub mod mpsc;
pub mod mux;
pub mod null;
pub mod oneshot;
#[cfg(feature = "rt")]
pub(crate) mod rt;
pub mod sel_state;
pub mod select;
pub mod shared;
#[cfg(feature = "spin-stats")]
pub mod spin_stat;
pub mod spsc;
pub mod stream;
mod typed;
#[cfg(feature = "rt")]
pub mod ui_wake;
pub mod wait;
mod wait_multi;
pub mod wg;

pub use async_rx::{AsyncRx, MAsyncRx, RecvFut, WeakAsyncRx};
pub use async_tx::{AsyncTx, MAsyncTx, SendFut, WeakAsyncTx};
pub use block_rx::{MRx, MRxIter, Rx, RxIter, WeakRx};
pub use block_tx::{MTx, Tx, WeakTx};
pub use budget::ByteBudget;
pub use error::{
  RecvErr, RecvTimeoutErr, SelectError, SendErr, SendTimeoutErr, SinkErr, TryRecvErr, TrySendErr,
};
pub use flavor::{Flavor, FlavorMc, FlavorMp, FlavorNew, FlavorSelect, FlavorWrap, Multi, Single};
pub use local::{LocalRecvFut, LocalRx, LocalSendFut, LocalTx};
pub use mux::{DEFAULT_WEIGHT, Multiplex, Mux};
pub use null::{CloseHandle, NullQueue};
#[cfg(feature = "rt")]
pub use rt::TrimSpare;
pub use select::{Select, SelectMode, SelectRx, SelectToken};
pub use stream::{AsyncSink, AsyncStream};
pub use typed::{TypedSelect, TypedToken};
#[cfg(feature = "rt")]
pub use ui_wake::{ChanUiGate, UI_ARMED, UI_IDLE, UI_SIGNALED};
pub use wg::{InlineWaitGroup, WaitGroup, WaitGuard};

/// Unified blocking sender abstraction enabling generic throughput benchmarks and helpers.
pub trait BlockTx<T: Send> {
  /// Non-blocking enqueue returning `Err(TrySendErr::Full | Closed)` without parking.
  fn try_send(&self, item: T) -> Result<(), TrySendErr<T>>;
  /// Blocking enqueue returning `Err(SendErr)` only once all receivers close.
  fn send(&self, item: T) -> Result<(), SendErr<T>>;
  /// Deadline-bounded blocking enqueue recovering `T` cleanly on timeout.
  fn send_timeout(&self, item: T, dur: Duration) -> Result<(), SendTimeoutErr<T>>;
}

/// Unified blocking receiver abstraction enabling generic throughput benchmarks and helpers.
pub trait BlockRx<T: Send> {
  /// Non-blocking dequeue returning `Err(TryRecvErr::Empty | Closed)`.
  fn try_recv(&self) -> Result<T, TryRecvErr>;
  /// Blocking dequeue returning `Err(RecvErr::Closed)` once all senders drop and queue drains.
  fn recv(&self) -> Result<T, RecvErr>;
  /// Deadline-bounded blocking dequeue.
  fn recv_timeout(&self, dur: Duration) -> Result<T, RecvTimeoutErr>;
}

/// Unified zero-box async sender trait using Rust 2024 native RPITIT futures.
pub trait AsyncTxOp<T: Send> {
  /// Non-blocking enqueue attempt.
  fn try_send(&self, item: T) -> Result<(), TrySendErr<T>>;
  /// Zero-heap-allocation async enqueue future.
  ///
  /// Exclusive borrow: an exclusive single-waiter endpoint must not hold two
  /// pending futures whose wakers would overwrite each other. Both handle
  /// families implement this method; multi-waiter handles also expose an
  /// inherent `&self` send.
  fn send(&mut self, item: T) -> impl Future<Output = Result<(), SendErr<T>>> + use<'_, Self, T>;
}

/// Unified zero-box async receiver trait using Rust 2024 native RPITIT futures.
pub trait AsyncRxOp<T: Send> {
  /// Non-blocking dequeue attempt.
  fn try_recv(&self) -> Result<T, TryRecvErr>;
  /// Zero-heap-allocation async dequeue future.
  ///
  /// Exclusive borrow: an exclusive single-waiter endpoint must not hold two
  /// pending futures whose wakers would overwrite each other. Both handle
  /// families implement this method; multi-waiter handles also expose an
  /// inherent `&self` recv.
  fn recv(&mut self) -> impl Future<Output = Result<T, RecvErr>> + use<'_, Self, T>;
}

impl_block_tx_trait!(Tx, Flavor);
impl_block_tx_trait!(MTx, FlavorMp);
impl_block_rx_trait!(Rx, Flavor);
impl_block_rx_trait!(MRx, FlavorMc);
impl_async_tx_trait!(AsyncTx, Flavor);
impl_async_tx_trait!(MAsyncTx, FlavorMp);
impl_async_rx_trait!(AsyncRx, Flavor);
impl_async_rx_trait!(MAsyncRx, FlavorMc);
