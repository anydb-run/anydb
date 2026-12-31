//! Socket handles, adoption, readiness waits and managed buffers.
//!
//! A socket registers its interest when it is adopted, and every wait parks on
//! the handle itself: the kernel delivers a readiness report only while the
//! loop runs its wait call, so the waker lives beside the cached bits and the
//! wait never borrows the driver. [`configure_fd`] puts a fresh socket in
//! non-blocking close-on-exec mode, and every send carries the loop's
//! `SEND_FLAG` so a peer reset surfaces as an error instead of a signal where
//! the platform reports it that way.

#[cfg(any(feature = "tcp", feature = "uds"))]
use std::future::Future;
#[cfg(any(feature = "tcp", feature = "uds"))]
use std::io;
use std::{
  cell::RefCell,
  future::poll_fn,
  marker::PhantomData,
  mem::ManuallyDrop,
  net::{SocketAddr, TcpListener as StdTcpListener, TcpStream, UdpSocket},
  os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd},
  ptr::{self, eq},
  rc::{Rc, Weak},
  task::Poll,
};

use hio_buf::{BufPool, ManagedBufPool};
#[cfg(any(feature = "tcp", feature = "uds"))]
use hio_posix::err::{retry_eintr_io, would_block};
#[cfg(feature = "udp")]
use hio_posix::net::enable_dgram_ecn;
#[cfg(any(feature = "tcp", feature = "uds"))]
use hio_posix::net::take_sock_error;
use hio_posix::{
  err::last_os_err,
  net::{
    apply_sock_cfg, apply_sock_cfg_best_effort, configure_fd, is_dual_stack_v6, opt_int,
    sock_cfg_dual_stack_v6, sock_domain,
  },
  net_ext::sock_peer,
};
#[cfg(any(feature = "tcp", feature = "uds"))]
use hio_trait::{BufResult, IoBuf, IoBufMut, Shutdown};
use hio_trait::{
  Domain, ErrorKind, IoError, IoResult, SockCfg, SockType, TXT_FOREIGN_SOCK, TXT_POOL_CFG,
};
use libc::{AF_INET, AF_INET6, SOCK_DGRAM, SOCK_STREAM, socket};
#[cfg(any(feature = "tcp", feature = "uds"))]
use libc::{SHUT_RD, SHUT_RDWR, SHUT_WR, c_int, listen, recv, send, shutdown};

#[cfg(any(feature = "tcp", feature = "uds"))]
use crate::op::{Attempt, Side, ready_op};
use crate::{
  host::ReactorHost,
  ready::{READ_MASK, SockReady},
};

/// Configured socket that no loop owns yet.
///
/// The handle carries linear ownership and is `Send`, so it moves by value to
/// the core that adopts it. Dropping it only closes the descriptor.
pub struct UnboundSock {
  /// Descriptor opened and configured by [`sock_open`].
  fd: OwnedFd,
  /// Address family the descriptor was opened with.
  domain: Domain,
  /// Transport kind the descriptor was opened with.
  sock_type: SockType,
  /// Whether this is an `AF_INET6` socket operating in dual-stack mode.
  dual_stack_v6: bool,
}

impl UnboundSock {
  /// Wraps a descriptor an accept or the idle batch watch opened, before any
  /// loop owns it.
  #[inline]
  pub fn from_raw(fd: OwnedFd, domain: Domain, sock_type: SockType) -> Self {
    let dual_stack_v6 = is_dual_stack_v6(fd.as_raw_fd(), domain);
    Self {
      fd,
      domain,
      sock_type,
      dual_stack_v6,
    }
  }

  /// Wraps a descriptor whose dual-stack IPv6 state is already known.
  #[cfg(feature = "tcp")]
  #[inline]
  pub(crate) fn from_raw_with(
    fd: OwnedFd,
    domain: Domain,
    sock_type: SockType,
    dual_stack_v6: bool,
  ) -> Self {
    Self {
      fd,
      domain,
      sock_type,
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
    self.sock_type
  }

  /// Whether this socket is dual-stack IPv6 (`IPV6_V6ONLY == 0`).
  #[inline]
  pub fn is_dual_stack_v6(&self) -> bool {
    self.dual_stack_v6
  }
}

impl AsRawFd for UnboundSock {
  #[inline]
  fn as_raw_fd(&self) -> RawFd {
    self.fd.as_raw_fd()
  }
}

impl AsFd for UnboundSock {
  #[inline]
  fn as_fd(&self) -> BorrowedFd<'_> {
    self.fd.as_fd()
  }
}

/// Socket handle adopted by one loop.
///
/// The value is `!Send` because it holds the single-core readiness state of its
/// socket and a weak reference to the loop that owns its slot; it lives and
/// dies on that loop's thread.
pub struct Sock<H: ReactorHost> {
  /// Readiness state and owning descriptor the hot paths touch directly.
  pub(crate) ready: Rc<SockReady>,
  /// Loop that owns this handle.
  pub(crate) owner: Weak<RefCell<H::Inner>>,
  /// Marks the value as neither `Send` nor `Sync`.
  _not_send: PhantomData<*mut ()>,
}

impl<H: ReactorHost> Sock<H> {
  /// Raw descriptor, or `-1` once a close took ownership.
  #[inline]
  pub fn raw_fd(&self) -> RawFd {
    self.ready.raw_fd()
  }

  /// Address family of this socket.
  #[inline]
  pub fn domain(&self) -> Domain {
    self.ready.domain()
  }

  /// Transport kind of this socket.
  #[inline]
  pub fn sock_type(&self) -> SockType {
    self.ready.sock_type()
  }

  /// Whether this socket is dual-stack IPv6 (`IPV6_V6ONLY == 0`).
  #[inline]
  pub fn is_dual_stack_v6(&self) -> bool {
    self.ready.is_dual_stack_v6()
  }

  /// Readiness state shared by both sides of this socket.
  #[inline]
  pub fn ready(&self) -> &SockReady {
    &self.ready
  }

  /// Decomposes this handle into non-null raw pointers without running `Drop`.
  #[inline]
  pub fn into_raw_parts(self) -> (*const SockReady, *const RefCell<H::Inner>) {
    let this = ManuallyDrop::new(self);
    // SAFETY: `this` stays suppressed by `ManuallyDrop`, so reading both owned
    // smart-pointer handles transfers their counts cleanly.
    let ready = unsafe { ptr::read(&raw const this.ready) };
    // SAFETY: see above.
    let owner = unsafe { ptr::read(&raw const this.owner) };
    (Rc::into_raw(ready), Weak::into_raw(owner))
  }

  /// Reconstructs a [`Sock`] from pointers produced by [`Sock::into_raw_parts`].
  ///
  /// # Safety
  ///
  /// `ready` and `owner` must come from a single unconsumed call to [`Sock::into_raw_parts`].
  #[inline]
  pub unsafe fn from_raw_parts(ready: *const SockReady, owner: *const RefCell<H::Inner>) -> Self {
    Self {
      // SAFETY: forwarded from this function's contract.
      ready: unsafe { Rc::from_raw(ready) },
      // SAFETY: forwarded from this function's contract.
      owner: unsafe { Weak::from_raw(owner) },
      _not_send: PhantomData,
    }
  }

  /// Clears cached read readiness and reports whether any read bit was set.
  #[inline]
  pub fn clear_read_ready(&self) -> bool {
    let prev = self.ready.mask.get();
    if prev & READ_MASK == 0 {
      return false;
    }
    self.ready.mask.set(prev & !READ_MASK);
    true
  }

  /// Releases this handle's loop registration and returns its descriptor.
  ///
  /// The kernel interest and the readiness slot are dropped without closing the
  /// descriptor, so another owner may register it again. The handle is consumed
  /// either way; on failure the unchanged handle comes back when already closed.
  pub(crate) fn detach_fd(self) -> Result<OwnedFd, Self> {
    let owner = self.owner.upgrade();
    let borrowed = if let Some(owner) = owner.as_ref() {
      match owner.try_borrow_mut() {
        Ok(inner) => Some(inner),
        Err(_) => return Err(self),
      }
    } else {
      None
    };
    let Some(owned) = self.ready.take_fd() else {
      return Err(self);
    };
    let raw_fd = owned.as_raw_fd();
    self.ready.closed.set(true);
    let key = self.ready.key();
    let registered = self.ready.registered();
    if let Some(mut inner) = borrowed {
      H::detach_sock(&mut inner, key, raw_fd, registered);
    }
    let mut waker_li = Vec::new();
    self.ready.take_waker(&mut waker_li);
    for waker in waker_li {
      waker.wake();
    }
    Ok(owned)
  }

  /// Whether this handle was adopted by `inner`.
  #[inline]
  pub fn belongs_to(&self, inner: &Rc<RefCell<H::Inner>>) -> bool {
    eq(self.owner.as_ptr(), Rc::as_ptr(inner))
  }

  /// Peer cached for a connected datagram socket.
  ///
  /// The cache lives in the shared readiness state so the handle stays inside
  /// the small-size contract every backend asserts. `None` means the socket was
  /// unconnected at adoption and no successful connect was recorded since.
  #[inline]
  pub(crate) fn cached_peer(&self) -> Option<SocketAddr> {
    self.ready.cached_peer()
  }

  /// Records the peer a datagram socket is fixed to, or clears it.
  #[cfg(feature = "udp")]
  #[inline]
  pub(crate) fn set_cached_peer(&self, peer: Option<SocketAddr>) {
    self.ready.set_cached_peer(peer);
  }

  /// Whether the loop that owns this handle is still alive.
  ///
  /// A residual handle may outlive its loop, for example when a task keeps it
  /// after the driver dropped. Every wait entry checks this first: nothing can
  /// arm or deliver kernel readiness for a released loop, so the handle is
  /// marked closed and its waiters complete with `EBADF` instead of parking
  /// forever on an owner that will never wake them.
  fn owner_alive(&self) -> bool {
    if self.owner.strong_count() != 0 {
      return true;
    }
    let mut waker_li = Vec::new();
    self.ready.mark_closed(&mut waker_li);
    for waker in waker_li {
      waker.wake();
    }
    false
  }

  /// Registers the writable interest before a writer parks.
  ///
  /// The interest is edge-triggered and stays registered for the life of the
  /// handle, so a connection that keeps hitting `EAGAIN` pays one interest
  /// change in total instead of one per park. The per-socket mode gates the
  /// change: a repeat arm never reaches the kernel.
  fn arm_write(&self) {
    if self.ready.wr_armed.replace(true) {
      return;
    }
    let Some(owner) = self.owner.upgrade() else {
      // The owning loop is gone, so no interest can ever be armed: both sides
      // are released with `EBADF` instead of parking on a dead handle.
      self.owner_alive();
      return;
    };
    let Ok(mut inner) = owner.try_borrow_mut() else {
      // The loop is mid-turn on this thread; the next turn of the owning loop
      // applies the change before it sleeps, so the parked writer still sees
      // the edge.
      H::defer_write_interest(&self.owner, self.ready.key());
      return;
    };
    let res = H::set_write_interest(&mut inner, self.ready.key(), self.ready.raw_fd());
    // The loop state borrow ends before any waker runs, so a resumed task may
    // enter the driver again without meeting a live `RefMut`.
    drop(inner);
    match res {
      Ok(()) => self.ready.mark_write_armed(),
      Err(err) => {
        // The interest did not take effect, so no cached bit may look ready:
        // the next poll reports the failure instead of parking forever on a
        // descriptor the kernel never armed.
        self.ready.mark_write_disarmed();
        let mut waker_li = Vec::new();
        self
          .ready
          .note_interest_error(err.raw_os_error().unwrap_or(libc::EIO), &mut waker_li);
        // Both parked sides are woken after the readiness borrow ended: a
        // rejected change must not leave either waiter asleep on a socket the
        // kernel never armed, and a waker destructor may re-enter this handle.
        for waker in waker_li {
          waker.wake();
        }
      }
    }
  }

  /// Releases the kernel registration, the slot and the descriptor.
  ///
  /// A change still staged for this key never reached the kernel, so it is
  /// removed before the slot is recycled and the descriptor is closed: a later
  /// adoption must never inherit a stale interest on a reused descriptor
  /// number. Both parked wakers are taken and woken so a cancelled waiter never
  /// stays parked on a dead handle.
  ///
  /// The descriptor is taken first, so a second call after `sock_close` and the
  /// `Drop` both ran returns immediately instead of repeating the release.
  fn release(&mut self) {
    let Some(fd) = self.ready.take_fd() else {
      return;
    };
    self.ready.closed.set(true);
    let key = self.ready.key();
    let registered = self.ready.registered();
    if let Some(owner) = self.owner.upgrade() {
      match owner.try_borrow_mut() {
        Ok(mut inner) => H::unregister_sock(&mut inner, key, Some(fd.as_raw_fd()), registered),
        // A handle dropped from inside a loop callback retires its slot and
        // interest on the next turn instead of leaking them. The descriptor
        // moves into the queue so it stays open until the kernel registration
        // is gone.
        Err(_) => H::defer_unregister(&self.owner, key, fd),
      }
    }
    let mut waker_li = Vec::new();
    self.ready.take_waker(&mut waker_li);
    for waker in waker_li {
      waker.wake();
    }
  }
}

impl<H: ReactorHost> AsRawFd for Sock<H> {
  #[inline]
  fn as_raw_fd(&self) -> RawFd {
    self.raw_fd()
  }
}

impl<H: ReactorHost> Drop for Sock<H> {
  fn drop(&mut self) {
    self.release();
  }
}

/// Opens and configures a socket that no loop owns yet.
pub fn sock_open(domain: Domain, ty: SockType, cfg: &SockCfg) -> IoResult<UnboundSock> {
  let family = match domain {
    Domain::V4 => AF_INET,
    Domain::V6 => AF_INET6,
  };
  let kind = match ty {
    SockType::Stream => SOCK_STREAM,
    SockType::Dgram => SOCK_DGRAM,
  };
  // The kernel applies both flags while allocating the descriptor, saving the
  // `F_SETFD` and `FIONBIO` round trips.
  #[cfg(target_os = "linux")]
  let kind = kind | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC;
  // Reject an out-of-range buffer option before the kernel allocates a
  // descriptor, so the failure costs nothing to undo.
  let _ = opt_int(cfg.snd_buf)?;
  let _ = opt_int(cfg.rcv_buf)?;
  // SAFETY: the three arguments are plain integers, and a successful call
  // returns a fresh descriptor that no other owner holds.
  let raw_fd = unsafe { socket(family, kind, 0) };
  if raw_fd < 0 {
    return Err(last_os_err());
  }
  // SAFETY: `raw_fd` is fresh and this value is its only owner.
  let fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };
  // A rejected option closes the descriptor through `fd` on return. Linux
  // already created it non-blocking and close-on-exec.
  #[cfg(not(target_os = "linux"))]
  configure_fd(fd.as_raw_fd())?;
  apply_sock_cfg(fd.as_raw_fd(), domain, ty, cfg)?;
  #[cfg(feature = "udp")]
  if ty == SockType::Dgram {
    enable_dgram_ecn(fd.as_raw_fd(), domain);
  }
  let dual_stack_v6 = sock_cfg_dual_stack_v6(fd.as_raw_fd(), domain, cfg);
  Ok(UnboundSock {
    fd,
    domain,
    sock_type: ty,
    dual_stack_v6,
  })
}

/// Adopts an unbound socket into `driver`.
pub fn sock_adopt<H: ReactorHost>(driver: &H, unbound: UnboundSock) -> IoResult<Sock<H>> {
  let UnboundSock {
    fd,
    domain,
    sock_type,
    dual_stack_v6,
  } = unbound;
  let ready = Rc::new(SockReady::new(fd, domain, sock_type));
  ready.set_dual_stack_v6(dual_stack_v6);
  let raw_fd = ready.raw_fd();
  // A datagram socket adopted from another owner may already be connected, so
  // the peer is read once here instead of on every send.
  if sock_type == SockType::Dgram {
    ready.set_cached_peer(sock_peer(raw_fd).ok().flatten());
  }
  let key = H::register_sock(&mut driver.inner_rc().borrow_mut(), raw_fd, &ready)?;
  ready.set_key(key);
  Ok(Sock {
    ready,
    owner: Rc::downgrade(driver.inner_rc()),
    _not_send: PhantomData,
  })
}

/// Creates a managed buffer pool owned by `driver`.
pub fn buf_pool_new<H: ReactorHost>(
  driver: &H,
  buf_cap: u16,
  buf_len: u32,
) -> IoResult<ManagedBufPool> {
  let pool = BufPool::new();
  // The hook points at the pool's shared state, which the managed pool keeps
  // alive, so the driver needs no second `Rc<BufPool>` handle for the `Weak`.
  let hook = pool.reclaim_weak();
  let managed = ManagedBufPool::try_new(pool, buf_cap, buf_len)
    .map_err(|_| IoError::invalid_input(TXT_POOL_CFG))?;
  H::add_reclaim(&mut driver.inner_rc().borrow_mut(), hook);
  Ok(managed)
}

/// Closes `sock` synchronously on the thread of its loop.
pub fn sock_close<H: ReactorHost>(driver: &H, mut sock: Sock<H>) -> IoResult<()> {
  if !sock.belongs_to(driver.inner_rc()) {
    return Err(IoError::invalid_input(TXT_FOREIGN_SOCK));
  }
  sock.release();
  Ok(())
}

/// Adopts a descriptor taken from a standard library socket into `driver`.
///
/// Shared by the two public standard-socket adopters below; it is not an entry
/// point of its own.
fn adopt_std_fd<H: ReactorHost>(driver: &H, fd: OwnedFd, sock_type: SockType) -> IoResult<Sock<H>> {
  let domain = sock_domain(fd.as_raw_fd())?;
  configure_fd(fd.as_raw_fd())?;
  // A datagram socket adopted from the standard library bypasses
  // `apply_sock_cfg`, so the ancillary traffic-class reception is enabled here
  // as well.
  #[cfg(feature = "udp")]
  if sock_type == SockType::Dgram {
    enable_dgram_ecn(fd.as_raw_fd(), domain);
  }
  sock_adopt(driver, UnboundSock::from_raw(fd, domain, sock_type))
}

/// Adopts a standard TCP stream into `driver`.
pub fn sock_from_std_tcp<H: ReactorHost>(driver: &H, sock: TcpStream) -> IoResult<Sock<H>> {
  adopt_std_fd(driver, sock.into(), SockType::Stream)
}

/// Adopts a standard listening TCP socket into `driver`.
pub fn sock_from_std_tcp_listener<H: ReactorHost>(
  driver: &H,
  sock: StdTcpListener,
) -> IoResult<Sock<H>> {
  adopt_std_fd(driver, sock.into(), SockType::Stream)
}

/// Adopts a standard UDP socket into `driver`.
pub fn sock_from_std_udp<H: ReactorHost>(driver: &H, sock: UdpSocket) -> IoResult<Sock<H>> {
  adopt_std_fd(driver, sock.into(), SockType::Dgram)
}

/// Adopts a standard UDP socket into `driver` and applies best-effort [`SockCfg`] options.
pub fn sock_from_std_udp_with_cfg<H: ReactorHost>(
  driver: &H,
  sock: UdpSocket,
  cfg: &SockCfg,
) -> IoResult<Sock<H>> {
  let fd: OwnedFd = sock.into();
  let raw_fd = fd.as_raw_fd();
  let domain = sock_domain(raw_fd)?;
  configure_fd(raw_fd)?;
  apply_sock_cfg_best_effort(raw_fd, domain, SockType::Dgram, cfg);
  sock_adopt(driver, UnboundSock::from_raw(fd, domain, SockType::Dgram))
}

/// Resolves the descriptor a socket operation addresses.
///
/// The handle must belong to this loop and still own a usable descriptor; an
/// operation issued after a close took the descriptor away, or after the loop
/// marked the handle closed, is rejected instead of touching a stale number.
pub fn sock_target<H: ReactorHost>(driver: &H, sock: &Sock<H>) -> IoResult<RawFd> {
  if !sock.belongs_to(driver.inner_rc()) {
    return Err(IoError::invalid_input(TXT_FOREIGN_SOCK));
  }
  // A close takes the descriptor first, but the owner-destroyed path only sets
  // the flag, so both states must fail here.
  let fd = sock.raw_fd();
  if fd < 0 || sock.ready().closed.get() {
    return Err(IoError::closed());
  }
  Ok(fd)
}

/// Result of detaching a socket's OS descriptor from its event loop.
pub type DetachResult<S> = Result<(OwnedFd, Domain), (S, IoError)>;

/// Releases `sock`'s loop registration and yields its descriptor and family.
///
/// Leaves `sock` intact if it belongs to another loop, if the loop state is
/// mutably borrowed right now, or if the handle is already closed.
pub fn try_detach_sock<H: ReactorHost>(host: &H, sock: Sock<H>) -> DetachResult<Sock<H>> {
  if !sock.belongs_to(host.inner_rc()) {
    return Err((sock, IoError::invalid_input(TXT_FOREIGN_SOCK)));
  }
  if host.inner_rc().try_borrow_mut().is_err() {
    return Err((sock, IoError::new(ErrorKind::WouldBlock)));
  }
  if sock.raw_fd() < 0 {
    return Err((sock, IoError::closed()));
  }
  let domain = sock.domain();
  match sock.detach_fd() {
    Ok(fd) => Ok((fd, domain)),
    Err(back) => Err((back, IoError::closed())),
  }
}

/// Parks until the socket cached one of the `mask` bits.
///
/// The kernel delivers a readiness report only while the loop runs its wait
/// call, so the waker is registered on the handle itself and the wait never
/// borrows the driver. A closed handle, or one whose loop was already destroyed,
/// reports `EBADF` instead of hanging.
pub async fn wait_read<H: ReactorHost>(sock: &Sock<H>, mask: u8) -> IoResult<u8> {
  let mut wait = sock.ready().read_wait();
  poll_fn(|cx| {
    if !sock.owner_alive() {
      return Poll::Ready(Err(IoError::closed()));
    }
    wait.poll_read(cx, mask)
  })
  .await
}

/// Parks until the socket cached write readiness or an error.
///
/// A handle whose loop was already destroyed completes with `EBADF` instead of
/// waiting for an interest that can never be armed.
pub async fn wait_write<H: ReactorHost>(sock: &Sock<H>) -> IoResult<u8> {
  let mut wait = sock.ready().write_wait();
  poll_fn(|cx| {
    if !sock.owner_alive() {
      return Poll::Ready(Err(IoError::closed()));
    }
    let first = wait.poll_write(cx, H::WRITE_MASK);
    if first.is_ready() {
      return first;
    }
    // Arm before the second probe: an edge that lands in between is then
    // delivered by the kernel instead of being lost between park and arm.
    sock.arm_write();
    wait.poll_write(cx, H::WRITE_MASK)
  })
  .await
}

/// Completes a handshake the kernel already started.
///
/// The write side fires when the handshake ends, and `SO_ERROR` is the only
/// signal that separates a finished connection from a refused or failed one.
///
/// The caller must run this in the same poll as the `connect` that started the
/// handshake: it clears the cached write bits before waiting, so a driver turn
/// in between could reap the completion edge first and leave the wait parked.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub async fn finish_pending_connect<H: ReactorHost>(sock: &Sock<H>, fd: RawFd) -> IoResult<()> {
  sock.ready().clear(H::CLEAR_WRITE);
  wait_write(sock).await?;
  match take_sock_error(fd)? {
    Some(code) => Err(IoError::from(io::Error::from_raw_os_error(code))),
    None => Ok(()),
  }
}

/// Translates a caller shutdown direction to the kernel constant.
#[cfg(any(feature = "tcp", feature = "uds"))]
#[inline]
fn shutdown_how(how: Shutdown) -> c_int {
  match how {
    Shutdown::Read => SHUT_RD,
    Shutdown::Write => SHUT_WR,
    Shutdown::Both => SHUT_RDWR,
  }
}

/// Starts listening on a stream socket the loop owns.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub fn stream_listen<H: ReactorHost>(driver: &H, sock: &Sock<H>, backlog: i32) -> IoResult<()> {
  let fd = sock_target(driver, sock)?;
  // SAFETY: `fd` is a live socket descriptor this loop owns.
  let res = unsafe { listen(fd, backlog) };
  if res < 0 { Err(last_os_err()) } else { Ok(()) }
}

/// Accepts one stream connection, parking while the backlog is empty.
///
/// `try_accept` makes the non-blocking `accept` call and returns its result
/// beside whatever the caller wants decoded out of the peer address. The
/// accepted descriptor is configured and owned here in every case, so the
/// caller only builds the handle it wraps.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub async fn stream_accept_fd<H: ReactorHost, T>(
  driver: &H,
  listener: &Sock<H>,
  mut try_accept: impl FnMut(RawFd) -> (c_int, T),
) -> IoResult<(OwnedFd, T)> {
  let fd = sock_target(driver, listener)?;
  let ready = listener.ready();
  loop {
    let (res, extra) = match retry_eintr_io(|| {
      let (res, extra) = try_accept(fd);
      if res >= 0 {
        Ok((res, extra))
      } else {
        Err(last_os_err())
      }
    }) {
      Ok(pair) => pair,
      Err(err) if would_block(&err) => {
        ready.note_eagain(H::CLEAR_READ);
        wait_read(listener, READ_MASK).await?;
        continue;
      }
      Err(err) => return Err(err),
    };
    // SAFETY: the successful accept returned a fresh descriptor that no other
    // owner holds.
    let client_fd = unsafe { OwnedFd::from_raw_fd(res) };
    // Linux `accept4` already created it non-blocking and close-on-exec.
    #[cfg(not(target_os = "linux"))]
    configure_fd(client_fd.as_raw_fd())?;
    return Ok((client_fd, extra));
  }
}

/// Receives into `buf`, parking while the stream holds no byte.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub fn stream_recv<'a, H: ReactorHost, B: IoBufMut>(
  driver: &'a H,
  sock: &'a Sock<H>,
  mut buf: B,
) -> impl Future<Output = BufResult<usize, B>> + use<'a, H, B> {
  let target = sock_target(driver, sock);
  async move {
    let fd = match target {
      Ok(fd) => fd,
      Err(err) => return (Err(err), buf),
    };
    let cap = buf.buf_cap();
    if cap == 0 {
      return (Ok(0), buf);
    }
    // The optimistic adoption bit lets the first read skip a wait; a
    // `WouldBlock` clears it and parks on the handle itself. An interrupted
    // call consumed nothing, so the cached bit stays set across the retry.
    let res = ready_op(sock, Side::Read, || {
      // SAFETY: the kernel writes at most `cap` bytes into the storage
      // `buf.buf_mut_ptr` names, which `buf` owns for the whole call.
      let rc = unsafe { recv(fd, buf.buf_mut_ptr().cast(), cap, 0) };
      Attempt::raw(rc)
    })
    .await;
    match res {
      Ok(read) => {
        // SAFETY: the kernel initialized exactly `read` bytes of the buffer it
        // was offered, and `read` cannot exceed its capacity.
        unsafe { buf.set_len(read) };
        H::note_stream_read(sock.ready(), read, cap);
        (Ok(read), buf)
      }
      Err(err) => (Err(err), buf),
    }
  }
}

/// Sends `buf`, parking while the stream buffer is full.
///
/// `skip_empty` lets a datagram-style caller complete a zero-length payload
/// without a system call, which TCP answers as a zero-byte transfer anyway.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub fn stream_send<'a, H: ReactorHost, B: IoBuf>(
  driver: &'a H,
  sock: &'a Sock<H>,
  buf: B,
  skip_empty: bool,
) -> impl Future<Output = BufResult<usize, B>> + use<'a, H, B> {
  let target = sock_target(driver, sock);
  async move {
    let fd = match target {
      Ok(fd) => fd,
      Err(err) => return (Err(err), buf),
    };
    if skip_empty && buf.buf_len() == 0 {
      return (Ok(0), buf);
    }
    // A fresh socket assumes write readiness, so the first send reaches the
    // kernel directly; only a `WouldBlock` clears the bit and parks.
    let res = ready_op(sock, Side::Write, || {
      // SAFETY: `buf.buf_ptr` names `buf.buf_len` readable bytes owned by
      // `buf`, and `fd` is a live socket.
      let rc = unsafe { send(fd, buf.buf_ptr().cast(), buf.buf_len(), H::SEND_FLAG) };
      Attempt::raw(rc)
    })
    .await;
    (res, buf)
  }
}

/// Shuts down one direction of a stream socket the loop owns.
#[cfg(any(feature = "tcp", feature = "uds"))]
pub fn stream_shutdown<'a, H: ReactorHost>(
  driver: &'a H,
  sock: &'a Sock<H>,
  how: Shutdown,
) -> impl Future<Output = IoResult<()>> + use<'a, H> {
  let target = sock_target(driver, sock);
  let how = shutdown_how(how);
  async move {
    let fd = target?;
    // SAFETY: `fd` is a live socket descriptor this loop owns.
    let res = unsafe { shutdown(fd, how) };
    if res < 0 { Err(last_os_err()) } else { Ok(()) }
  }
}
