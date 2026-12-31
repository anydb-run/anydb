#![cfg(all(target_os = "linux", feature = "net"))]

//! Linux socket handles, sparse fixed-descriptor table and managed buffers.
//!
//! Every socket adopted by a loop can own an index in one sparse
//! `IORING_REGISTER_FILES2` table, which removes the per-operation descriptor
//! reference counting from the kernel hot path. A table that the kernel cannot
//! register, or that is already full, degrades to plain descriptors without
//! rejecting the connection.
//!
//! The managed pool wraps [`BufPool`] and registers itself as an idle-memory
//! hook of the owning loop, so a quiet loop shrinks mapped arenas without a
//! timer of its own.

use std::{
  cell::{Cell, RefCell},
  os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd},
  rc::Weak,
};

use hio_posix::net::is_dual_stack_v6;
#[cfg(feature = "udp")]
use hio_posix::udp::UdpAux;
// These types are used by every socket handle in this `net` module, so the
// import must not depend on `tcp` or `ktls`: enabling both would otherwise
// remove it while the uses below stay compiled.
use hio_trait::{Domain, IoError, SockType};

use crate::uring::DriverInner;

/// Shared descriptor and fixed-table index an asynchronous socket operation addresses.
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
type SockTarget = (SharedFd, Option<u32>);

/// Descriptor slot, cached raw descriptor, and fixed-table index resolved without borrowing the driver.
type SockSlotTarget = (u32, RawFd, Option<u32>);

/// Slot value of a handle that owns no descriptor.
pub(crate) const NO_FD_SLOT: u32 = u32::MAX;

/// Largest block the shared [`BufPool`] serves; longer requests use the heap.
const POOL_BUF_MAX: usize = 65_536;

/// Configured socket that no loop owns yet.
///
/// The handle carries linear ownership and is `Send`, so it moves by value to
/// the core that adopts it. Dropping it only closes the descriptor.
pub struct UringUnboundSock {
  /// Descriptor opened and configured by [`NetDriver::sock_open`].
  fd: OwnedFd,
  /// Address family the descriptor was opened with.
  domain: Domain,
  /// Transport kind the descriptor was opened with.
  ty: SockType,
  /// Whether this is an `AF_INET6` socket operating in dual-stack mode.
  dual_stack_v6: bool,
}

impl UringUnboundSock {
  /// Wraps a raw descriptor before any loop adopts it.
  #[inline]
  pub fn from_raw(fd: OwnedFd, domain: Domain, ty: SockType) -> Self {
    let dual_stack_v6 = is_dual_stack_v6(fd.as_raw_fd(), domain);
    Self {
      fd,
      domain,
      ty,
      dual_stack_v6,
    }
  }

  /// Wraps a descriptor whose dual-stack IPv6 state is already known.
  #[inline]
  pub(crate) fn from_fd(fd: OwnedFd, domain: Domain, ty: SockType, dual_stack_v6: bool) -> Self {
    Self {
      fd,
      domain,
      ty,
      dual_stack_v6,
    }
  }

  /// Address family of this socket.
  #[inline]
  pub fn domain(&self) -> Domain {
    self.domain
  }

  /// Transport kind of this socket.
  #[inline]
  pub fn sock_type(&self) -> SockType {
    self.ty
  }

  /// Whether this socket is dual-stack IPv6 (`IPV6_V6ONLY == 0`).
  #[inline]
  pub fn is_dual_stack_v6(&self) -> bool {
    self.dual_stack_v6
  }
}

impl AsRawFd for UringUnboundSock {
  #[inline]
  fn as_raw_fd(&self) -> RawFd {
    self.fd.as_raw_fd()
  }
}

impl AsFd for UringUnboundSock {
  #[inline]
  fn as_fd(&self) -> BorrowedFd<'_> {
    self.fd.as_fd()
  }
}

/// Counted reference to a socket descriptor owned by the driver's slot table.
///
/// The handle carries no allocation of its own: it names the slot plus a
/// reference count the driver tracks, so an in-flight operation keeps the
/// descriptor open without an `Rc<OwnedFd>` box per socket. The weak loop
/// reference lets a handle that outlives the driver observe that case without
/// touching released state.
pub(crate) struct SharedFd {
  /// Loop that owns the slot table.
  driver: Weak<RefCell<DriverInner>>,
  /// Slot of the descriptor entry.
  slot: u32,
  /// Number the entry owns, cached so a submission never resolves it.
  raw: RawFd,
}

/// Socket handle adopted by one loop.
///
/// The value is `!Send` because it holds a weak reference to the loop state
/// that owns its fixed slot; it lives and dies on that loop's thread.
///
/// Fields are ordered widest first to keep the handle within its 32-byte
/// bound.
pub struct UringSock {
  /// Loop that owns this handle.
  driver: Weak<RefCell<DriverInner>>,
  /// Cached multishot entry identifier of this handle, or zero when it owns
  /// none. The key carries a generation, so a recycled slot never resolves.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  multi_slot: Cell<u64>,
  /// Descriptor number the driver's slot table keeps open.
  fd_raw: RawFd,
  /// Slot of the descriptor entry, or [`NO_FD_SLOT`] once a close detached it.
  fd_slot: u32,
  /// Index in the fixed-descriptor table, or [`NO_FIXED_IDX`] when none was
  /// assigned.
  fixed_idx: u32,
  /// Address family the socket was opened with.
  domain: Domain,
  /// Transport kind the socket was opened with.
  ty: SockType,
  /// Cached segmentation-offload probe state, shared with the readiness engine.
  #[cfg(feature = "udp")]
  gso_aux: UdpAux,
  /// Operations this handle resolved, or [`FIXED_SLOT_READY`] once its
  /// reserved index reached the kernel table.
  fixed_state: Cell<u8>,
}

mod driver;
mod fd;
pub(crate) mod msg;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
mod op;
mod pool;
mod sock;

pub(crate) use fd::drain_pending_fd_release;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
pub(crate) use op::RecvOp;
#[cfg(any(feature = "tcp", feature = "udp", feature = "uds"))]
pub(crate) use op::SendOp;
#[cfg(any(feature = "tcp", feature = "uds"))]
pub(crate) use op::{ShutdownOp, shutdown_how};
#[cfg(feature = "tcp")]
pub(crate) use pool::{PlainBufStore, UringBufPoolInner};
pub use pool::{UringBufPool, UringManagedBuf};
