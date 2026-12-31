//! Cross-core mesh transport for hio.
//!
//! A mesh keeps one cache-padded SPSC ring per directed core pair, a segmented
//! MPSC inbox per core for external producers, and a sleep-edge gate per core.
//! Ring slot arrays are allocated on first push, so an idle pair costs
//! no slot memory. The matrix header itself is O(core_cnt²) padded ring headers
//! and the wake matrix is O(core_cnt); both are fixed at construction.
//!
//! On top of those primitives the crate ships two subsystems:
//!
//! - [`SockDispatcher`] moves linear unbound sockets from an acceptor to per-core
//!   workers with a zero-lock load table and a configurable [`SelectPolicy`].
//! - [`SpawnClient`] and [`SpawnHub`] run `!Send` futures on a chosen core through
//!   a type-erased job inbox and return their output through a lock-free
//!   [`RemoteJoinHandle`].

#![deny(unsafe_op_in_unsafe_fn)]
#![deny(clippy::undocumented_unsafe_blocks)]
#![deny(clippy::disallowed_types)]

mod dispatch;
mod error;
mod mpsc;
mod sharded;
mod spawn;
mod spsc;
mod wake;
mod wake_slot;

/// Largest core count the mesh grid can address: a cross-core slot index is a
/// [`hio_trait::CoreId`], which carries a `u16`. Every constructor rejects a
/// bigger count up front, so a later `as u16` cast is exact.
pub(crate) const CORE_GRID_MAX: usize = u16::MAX as usize;

pub use dispatch::{
  AdoptedSock, CoreLoadTable, CoreSelector, OwnedConnGuard, SelectPolicy, SockCorePort,
  SockDispatchSplit, SockDispatcher, SockEnvelope,
};
pub use error::{MeshError, Result};
pub use mpsc::{InboxRx, InboxTx, MpscInbox, MpscPush, MpscRecv, inbox_channel};
pub use sharded::Sharded;
pub use spawn::{QueuedJob, RemoteJoinHandle, SpawnClient, SpawnHub, SpawnWorker};
pub use spsc::{CoreEndpoint, MeshSpscMatrix};
pub use wake::{CoreWakeGate, WakeMatrix};
