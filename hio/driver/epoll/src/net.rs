#![cfg(all(target_os = "linux", feature = "net"))]

//! Linux socket handles on top of the shared readiness engine.
//!
//! A socket registers both directions edge-triggered when it is adopted. The
//! read mask (`EPOLLIN | EPOLLET | EPOLLRDHUP`) is armed with the registration;
//! the writable interest (`EPOLLOUT | EPOLLET`) joins it the first time a
//! writer parks and then stays registered, so a connection that keeps hitting
//! `EAGAIN` pays no further interest change. `EPOLLET` applies per registered
//! item rather than per event bit, so both directions share the one edge
//! registration. The shared engine owns the cached readiness, the slot table
//! and every stream, datagram and Unix-domain operation; this module supplies
//! the `epoll` registration calls, the public handle types and the read-side
//! cache gating.
//!
//! ## Edge-triggered read invariant
//!
//! An edge is reported once per readiness transition, so a consumer must
//! either drain the socket to `EAGAIN` or carry the "may still hold data"
//! knowledge back to the next wait:
//!
//! - a plain single read that returns fewer bytes than its capacity proved the
//!   queue empty, so it clears the cached read bits and the next receive may
//!   park;
//! - a read that filled the whole capacity may leave bytes queued and keeps
//!   the cached bits, so the next receive reuses them and never waits for an
//!   edge the kernel will not repeat;
//! - a zero-byte read is end of stream, whose cached bits keep answering.
//!
//! `EPOLL_CTL_MOD` runs only when the registered interest mode changes, and a
//! rejected change clears the cached ready bits and is reported to the next
//! wait instead of being treated as readiness.

use std::{
  cell::RefCell,
  mem::size_of,
  os::fd::{OwnedFd, RawFd},
  ptr::NonNull,
  rc::{Rc, Weak},
};

use hio_buf::{ManagedBuf, ManagedBufPool};
use hio_linux_sys::topo::current_cpu;
use hio_posix::net::set_sock_opt_int;
#[cfg(any(feature = "tcp", feature = "uds"))]
use hio_reactor::READ_SPEC;
use hio_reactor::{
  RD_ASSUMED, RD_ERR, RD_READY, ReactorHost, ReadyEvent, Sock as ReactorSock, SockReady,
  UnboundSock as ReactorUnbound, WR_READY,
};
use hio_slab::ReadyKey;
use hio_trait::{ErrorKind, IoError, IoResult, ReclaimHook, TXT_FOREIGN_SOCK};
use libc::{
  EPOLLERR, EPOLLET, EPOLLHUP, EPOLLIN, EPOLLOUT, EPOLLRDHUP, MSG_CMSG_CLOEXEC, MSG_NOSIGNAL, c_int,
};

use crate::epoll::{DriverInner, EpollDriver, defer_release, defer_write_interest};

/// Interest every adopted socket registers.
///
/// Errors and hang-ups are always reported, so only the two data directions and
/// the peer half-close are requested. Edge triggering is part of the item, not
/// of one event bit, so it covers both directions of this registration.
pub(super) const SOCK_INTEREST: u32 = EPOLLIN as u32 | EPOLLRDHUP as u32 | EPOLLET as u32;

/// Write interest, joined on the first park and kept registered afterwards.
///
/// `EPOLLOUT` is true for almost every socket, which only matters for a
/// level-triggered registration: an edge registration reports the transition
/// once, so keeping it registered costs one wakeup per write that previously
/// hit `EAGAIN`, not one wakeup per loop turn.
pub(super) const WRITE_INTEREST: u32 = EPOLLOUT as u32;

/// Largest size of the `EpollSock` handle body.
///
/// The 128-byte budget of one parked stream is shared between this 24-byte
/// handle, its readiness slot and the parked waiter state; the constant only
/// pins the handle's own share of that budget.
const SOCK_BYTE_MAX: usize = 24;

/// `SO_BUSY_POLL`: microseconds the network stack may poll before sleeping.
///
/// The `libc` crate omits this Linux option, so it carries the value from
/// `<asm-generic/socket.h>`, except on sparc whose socket options use its own
/// numbering.
#[cfg(not(target_arch = "sparc64"))]
const SO_BUSY_POLL: c_int = 46;
/// `SO_BUSY_POLL` on sparc, from `<asm/socket.h>`.
#[cfg(target_arch = "sparc64")]
const SO_BUSY_POLL: c_int = 0x30;

/// `SO_INCOMING_CPU`: CPU the socket expects its incoming packets on.
///
/// Declared here for the same reason as [`SO_BUSY_POLL`].
#[cfg(not(target_arch = "sparc64"))]
const SO_INCOMING_CPU: c_int = 49;
/// `SO_INCOMING_CPU` on sparc, from `<asm/socket.h>`.
#[cfg(target_arch = "sparc64")]
const SO_INCOMING_CPU: c_int = 0x33;

/// Applies the loop's socket busy-poll budget and expected CPU to `fd`.
///
/// Both settings are best effort: an unsupported option or a socket the kernel
/// refuses simply keeps the default interrupt path, and adoption still
/// succeeds. The expected CPU follows the CPU this thread currently runs on,
/// which the runtime has already pinned when placement is in force.
fn tune_adopted_sock(fd: RawFd, busy_poll_us: u32) {
  if busy_poll_us == 0 {
    return;
  }
  let budget = busy_poll_us.min(c_int::MAX as u32) as c_int;
  // Best effort: an unsupported option keeps the default interrupt path.
  let _ = set_sock_opt_int(fd, libc::SOL_SOCKET, SO_BUSY_POLL, budget);
  if let Some(cpu) = current_cpu() {
    // `getcpu(2)` reports a CPU index far below `i32::MAX`.
    let _ = set_sock_opt_int(fd, libc::SOL_SOCKET, SO_INCOMING_CPU, cpu as c_int);
  }
}

/// Configured socket that no loop owns yet.
///
/// The handle carries linear ownership and is `Send`, so it moves by value to
/// the core that adopts it. Dropping it only closes the descriptor.
pub struct UnboundSock(pub(crate) ReactorUnbound);

/// Socket handle adopted by one loop.
///
/// The value is `!Send` because it holds the single-core readiness state of its
/// socket; it lives and dies on that loop's thread.
pub struct EpollSock(pub(crate) ReactorSock<EpollDriver>);

impl EpollSock {
  /// Decomposes this handle into erased non-null raw pointers without dropping it.
  #[inline]
  pub fn into_raw_parts(self) -> (NonNull<()>, *const ()) {
    let (ready, owner) = self.0.into_raw_parts();
    // SAFETY: `Rc::into_raw` always yields a non-null pointer.
    let ready = unsafe { NonNull::new_unchecked(ready.cast_mut().cast::<()>()) };
    (ready, owner.cast::<()>())
  }

  /// Reconstructs an [`EpollSock`] from pointers produced by [`EpollSock::into_raw_parts`].
  ///
  /// # Safety
  ///
  /// `ready` and `owner` must originate from one unconsumed [`EpollSock::into_raw_parts`] call.
  #[inline]
  pub unsafe fn from_raw_parts(ready: NonNull<()>, owner: *const ()) -> Self {
    // SAFETY: forwarded from this function's contract.
    Self(unsafe { ReactorSock::from_raw_parts(ready.as_ptr().cast(), owner.cast()) })
  }

  /// Reads the underlying file descriptor directly from a valid raw `ready` pointer.
  ///
  /// # Safety
  ///
  /// `ready` must originate from an active [`EpollSock::into_raw_parts`] not yet reconstructed or dropped.
  #[inline]
  pub unsafe fn raw_fd_from_raw(ready: NonNull<()>) -> RawFd {
    // SAFETY: `SockReady` remains live while its `Rc` count is held by the caller's raw parts.
    unsafe { (&*ready.as_ptr().cast::<SockReady>()).raw_fd() }
  }
}

const _: () = assert!(size_of::<EpollSock>() <= SOCK_BYTE_MAX);

/// Handle to one managed buffer pool owned by a loop.
pub type EpollBufPool = ManagedBufPool;

/// Buffer borrowed from a [`EpollBufPool`] and returned on drop.
pub type EpollManagedBuf = ManagedBuf;

hio_reactor::net_driver_impl!(
  EpollDriver,
  EpollSock,
  UnboundSock,
  EpollBufPool,
  EpollManagedBuf
);

hio_linux_sys::ktls_fd_impl!(EpollSock, raw_fd, sock_type);

/// Clears the speculative read bits only when a completed read drained the
/// socket.
///
/// A read shorter than the whole capacity proves the kernel had nothing more
/// queued, so the next receive parks. A full window may leave bytes queued and
/// an edge-triggered socket that stays readable never reports another edge:
/// keeping the cached bit is what lets the next receive reach the kernel
/// directly instead of waiting forever. A zero-byte result is the peer
/// half-close, whose cached bits already answer every later read.
#[cfg(any(feature = "tcp", feature = "uds"))]
#[inline]
pub(crate) fn note_stream_read(ready: &SockReady, read: usize, cap: usize) {
  if read != 0 && read < cap {
    ready.clear(READ_SPEC);
  }
}

/// Builds the readiness report of one Linux `epoll` event.
///
/// The report carries no byte hint: `EPOLLIN` announces no count under either
/// edge or level triggering, and probing the socket with `FIONREAD` would cost
/// one syscall per event. The managed receive instead sizes its block from the
/// socket's adaptive `SizeClass`; under `EPOLLET` it also relies on the cached
/// read bits to learn whether the socket may still hold data.
pub(crate) fn ready_event(event_mask: u32) -> ReadyEvent {
  ReadyEvent {
    readable: event_mask & EPOLLIN as u32 != 0,
    writable: event_mask & EPOLLOUT as u32 != 0,
    eof: event_mask & EPOLLRDHUP as u32 != 0,
    err: event_mask & (EPOLLERR | EPOLLHUP) as u32 != 0,
    hint: None,
  }
}

impl ReactorHost for EpollDriver {
  type Inner = DriverInner;

  fn inner_rc(&self) -> &Rc<RefCell<DriverInner>> {
    self.inner()
  }

  fn register_sock(
    inner: &mut DriverInner,
    fd: RawFd,
    ready: &Rc<SockReady>,
  ) -> IoResult<ReadyKey> {
    inner.register_sock(fd, ready)
  }

  fn unregister_sock(inner: &mut DriverInner, key: ReadyKey, fd: Option<RawFd>, registered: bool) {
    if !registered {
      inner.reactor.ready.unregister(key);
      return;
    }
    if let Some(fd) = fd {
      inner.unregister_sock(key, fd);
    }
  }

  fn defer_unregister(owner: &Weak<RefCell<DriverInner>>, key: ReadyKey, fd: OwnedFd) {
    defer_release(owner, key, fd);
  }

  fn set_write_interest(inner: &mut DriverInner, key: ReadyKey, fd: RawFd) -> IoResult<()> {
    inner.set_write_interest(key, fd)
  }

  fn defer_write_interest(owner: &Weak<RefCell<DriverInner>>, key: ReadyKey) {
    defer_write_interest(owner, key);
  }

  fn add_reclaim(inner: &mut DriverInner, hook: Weak<dyn ReclaimHook>) {
    inner.add_reclaim(hook);
  }

  #[inline]
  fn tune_adopted(driver: &Self, fd: RawFd) {
    tune_adopted_sock(fd, driver.cfg().net_busy_poll_us);
  }

  const WRITE_MASK: u8 = WR_READY | RD_ERR;
  const CLEAR_READ: u8 = RD_READY | RD_ASSUMED | RD_ERR;
  const CLEAR_READ_KERNEL: u8 = Self::CLEAR_READ;
  const CLEAR_WRITE: u8 = WR_READY | RD_ERR;
  const SEND_FLAG: c_int = MSG_NOSIGNAL;
  const RECV_FLAG: c_int = MSG_CMSG_CLOEXEC;

  #[cfg(any(feature = "tcp", feature = "uds"))]
  #[inline]
  fn note_stream_read(ready: &SockReady, read: usize, cap: usize) {
    note_stream_read(ready, read, cap);
  }
}

impl EpollDriver {
  /// Removes `sock` from this loop's kernel poller while keeping its handle and
  /// readiness slot alive.
  ///
  /// The idle batch watch parks connections outside the main loop. Keeping the
  /// handle alive lets [`Self::resume_sock`] re-arm the very same slot, so a
  /// park/unpark cycle neither rebuilds the readiness state nor allocates.
  ///
  /// # Errors
  ///
  /// Returns the untouched handle when it belongs to another loop, is already
  /// closed, or the loop state is borrowed right now.
  pub fn suspend_sock(&self, sock: EpollSock) -> Result<EpollSock, (EpollSock, IoError)> {
    if !sock.0.belongs_to(self.inner()) {
      return Err((sock, IoError::invalid_input(TXT_FOREIGN_SOCK)));
    }
    let fd = sock.raw_fd();
    if fd < 0 {
      return Err((sock, IoError::closed()));
    }
    let Ok(mut inner) = self.inner().try_borrow_mut() else {
      return Err((sock, IoError::new(ErrorKind::WouldBlock)));
    };
    let ready = sock.0.ready();
    if ready.registered() {
      inner.unregister_fd(fd);
      ready.set_registered(false);
    }
    ready.mark_write_disarmed();
    Ok(sock)
  }

  /// Restores the kernel readiness of a handle parked by [`Self::suspend_sock`].
  ///
  /// The readiness slot survived the park, so the same key is armed again and
  /// no state is rebuilt.
  ///
  /// # Errors
  ///
  /// Reports a handle owned by another loop, or one whose descriptor was
  /// already taken by a close.
  pub fn resume_sock(&self, sock: EpollSock) -> IoResult<EpollSock> {
    if !sock.0.belongs_to(self.inner()) {
      return Err(IoError::invalid_input(TXT_FOREIGN_SOCK));
    }
    let fd = sock.raw_fd();
    if fd < 0 {
      return Err(IoError::closed());
    }
    let ready = sock.0.ready();
    if !ready.registered() {
      self.inner().borrow_mut().resume_sock(fd, ready)?;
      ready.set_registered(true);
    }
    Ok(sock)
  }
}
