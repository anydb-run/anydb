#![no_std]
//! Single-core zero-allocation synchronization primitives for hio.
//!
//! The runtime is thread-per-core, so every primitive here is a plain
//! non-atomic cell operation instead of a cross-core atomic: a free [`Mutex`]
//! costs one `Cell<bool>` read and write, and a contended waiter links a
//! stack-pinned node into an intrusive chain, so waiting never allocates.
//!
//! The crate provides ten primitives:
//!
//! - [`Mutex`]: mutual exclusion with a one-cell fast path and FIFO handoff.
//! - [`RwLock`]: a writer-preferring reader/writer lock that grants the
//!   contiguous run of leading readers at once.
//! - [`Semaphore`]: counting permits handed out in FIFO order, partially when a
//!   release is too small for the front waiter, with a runtime-adjustable limit,
//!   a timed acquire, and a paired two-dimension acquire that never holds one
//!   semaphore while waiting on the other.
//! - [`Notify`]: one-shot and broadcast wakeups, including a permit stored
//!   before the first poll.
//! - [`mpsc`]: a bounded multi-producer/single-consumer channel whose buffer
//!   grows lazily, shrinks after a sustained low occupancy, and never allocates
//!   on backpressure.
//! - [`Gate`]: an in-flight work counter that closes to new entries and drains
//!   every active guard before reporting completion.
//! - [`AbortSource`]: a cooperative cancellation broadcast with cloneable
//!   [`AbortToken`] listeners and [`AbortToken::child`] subtrees.
//! - [`Barrier`]: a single-core async barrier that completes one round per
//!   `total` arrivals without allocating on the wait path.
//! - [`OnceCell`]: a single-core once-initialized cell that needs no atomic
//!   instruction.
//! - [`watch`]: single-core latest-value broadcast channel with version tracking
//!   and stack-pinned notification waiters.
//!
//! Wakeups use baton passing: releasing the mutex wakes exactly one front
//! waiter, while releasing the reader/writer lock grants the contiguous run of
//! leading readers or one writer. The released resource stays owned, so no
//! thundering herd and no lost wakeup can happen. Every future that queues
//! takes its wait node from the caller stack and stays `!Unpin` while it may be
//! linked.

#![deny(clippy::disallowed_types)]
#![deny(unsafe_op_in_unsafe_fn)]
#![deny(clippy::undocumented_unsafe_blocks)]

extern crate alloc;

mod abort;
mod barrier;
mod cell;
mod error;
mod gate;
mod key_gate;
pub mod mpsc;
mod mutex;
mod notify;
mod rwlock;
mod sem;
mod waiter;
pub mod watch;

pub use abort::{AbortFut, AbortGuard, AbortHook, AbortSource, AbortToken};
pub use barrier::{Barrier, BarrierFut};
pub use cell::OnceCell;
#[cfg(feature = "hio_exec")]
pub use error::AcquireTimeoutError;
pub use error::{
  AbortedError, ClosedError, GateClosed, SendError, TryAcquireError, TryLockError, TryRecvError,
  TrySendError, WatchClosed,
};
pub use gate::{Gate, GateCloseFut, GateGuard, GateGuardOwned};
pub use key_gate::{KeyGate, KeySlotGuard};
pub use mutex::{Mutex, MutexGuard, MutexLockFut};
pub use notify::{Notified, Notify};
pub use rwlock::{RwLock, RwLockReadFut, RwLockReadGuard, RwLockWriteFut, RwLockWriteGuard};
#[cfg(feature = "hio_exec")]
pub use sem::acquire_pair_timeout;
pub use sem::{
  AcquireFut, MAX_PERMIT, OwnedSemaphorePermit, Semaphore, SemaphorePermit, acquire_pair,
  try_acquire_pair,
};
pub use watch::{Watch, WatchChangedFut, WatchRef, WatchRx, WatchTx};

/// Debug message for an idle waiter that still holds a waker.
pub(crate) const IDLE_WAKER_MSG: &str = "an idle waiter kept a waker";
