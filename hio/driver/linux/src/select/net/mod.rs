//! Portable socket and managed-buffer handles over the two Linux backends.
//!
//! Every type here is an enum over the backends compiled into this build, and
//! the `NetDriver` family forwards to the loop that actually owns the handle.

mod buf;
mod parked;

use std::{
  future::Future,
  mem::size_of,
  net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener, TcpStream, UdpSocket},
  os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd},
  time::Duration,
};

#[cfg(feature = "poll")]
use hio_epoll::{EpollBufPool, EpollManagedBuf, EpollSock, UnboundSock as EpollUnboundSock};
use hio_trait::{
  BufResult, Domain, IoBufMut, IoError, IoResult, IoVecBuf, IoVecBufMut, NetDriver, NetExtDriver,
  NetStdDriver, SockCfg, SockKeepAlive, SockType,
};
#[cfg(all(feature = "uring", feature = "poll"))]
use hio_trait::{TXT_FOREIGN_HANDLE, foreign_handle};
#[cfg(feature = "uring")]
use hio_uring::{UringBufPool, UringManagedBuf, UringSock, UringUnboundSock};
pub use parked::LinuxParked;
#[cfg(all(feature = "uring", feature = "poll"))]
use parked::LinuxParkedKind;

use super::LinuxDriver;

/// Configured socket that no loop owns yet.
pub enum UnboundSock {
  /// Socket opened by the `io_uring` backend.
  #[cfg(feature = "uring")]
  Uring(UringUnboundSock),
  /// Socket opened by the `epoll` backend.
  #[cfg(feature = "poll")]
  Poll(EpollUnboundSock),
}

/// Socket handle adopted by one loop.
pub enum LinuxSock {
  /// Socket driven by an `io_uring` loop.
  #[cfg(feature = "uring")]
  Uring(UringSock),
  /// Socket driven by an `epoll` loop.
  #[cfg(feature = "poll")]
  Poll(EpollSock),
}

/// Handle to one managed buffer pool owned by a loop.
pub enum LinuxBufPool {
  /// Pool of the `io_uring` backend.
  #[cfg(feature = "uring")]
  Uring(UringBufPool),
  /// Pool of the `epoll` backend.
  #[cfg(feature = "poll")]
  Poll(EpollBufPool),
}

/// Buffer rented from a [`LinuxBufPool`] and returned on drop.
pub enum LinuxManagedBuf {
  /// Buffer of the `io_uring` pool.
  #[cfg(feature = "uring")]
  Uring(UringManagedBuf),
  /// Buffer of the `epoll` pool.
  #[cfg(feature = "poll")]
  Poll(EpollManagedBuf),
}

/// A handle stays within 32 bytes and a rented buffer within 48, so an idle
/// `hio_tcp::TcpStream<LinuxDriver>` stays below the 128-byte budget.
const _: () = assert!(size_of::<LinuxSock>() <= 32);
const _: () = assert!(size_of::<LinuxManagedBuf>() <= 48);

/// Owner token of one [`LinuxManagedBuf`] handed to the kernel.
pub enum LinuxManagedBufRaw {
  /// Token of an `io_uring` buffer.
  #[cfg(feature = "uring")]
  Uring(<UringManagedBuf as hio_trait::IoBuf>::Raw),
  /// Token of an `epoll` buffer.
  #[cfg(feature = "poll")]
  Poll(<EpollManagedBuf as hio_trait::IoBuf>::Raw),
}

impl UnboundSock {
  /// Address family of this socket.
  #[inline]
  pub fn domain(&self) -> Domain {
    forward_enum!(self, UnboundSock, |sock| sock.domain())
  }

  /// Transport kind of this socket.
  #[inline]
  pub fn sock_type(&self) -> SockType {
    forward_enum!(self, UnboundSock, |sock| sock.sock_type())
  }
}

impl AsRawFd for UnboundSock {
  #[inline]
  fn as_raw_fd(&self) -> RawFd {
    forward_enum!(self, UnboundSock, |sock| sock.as_raw_fd())
  }
}

impl AsFd for UnboundSock {
  #[inline]
  fn as_fd(&self) -> BorrowedFd<'_> {
    forward_enum!(self, UnboundSock, |sock| sock.as_fd())
  }
}

impl LinuxSock {
  /// Raw descriptor, or `-1` once a close took ownership.
  #[inline]
  pub fn raw_fd(&self) -> RawFd {
    forward_enum!(self, LinuxSock, |sock| sock.raw_fd())
  }

  /// Address family of this socket.
  #[inline]
  pub fn domain(&self) -> Domain {
    forward_enum!(self, LinuxSock, |sock| sock.domain())
  }

  /// Transport kind of this socket.
  #[inline]
  pub fn sock_type(&self) -> SockType {
    forward_enum!(self, LinuxSock, |sock| sock.sock_type())
  }

  /// Index in the fixed-descriptor table, when the backend keeps one.
  ///
  /// A completion backend reserves the index at adoption and registers it in
  /// the kernel only once the handle proved long-lived, so the value may name
  /// a slot the kernel does not know yet; it is informational, not a token a
  /// caller may submit.
  #[inline]
  pub fn fixed_idx(&self) -> Option<u32> {
    match self {
      #[cfg(feature = "uring")]
      Self::Uring(sock) => sock.fixed_idx(),
      #[cfg(feature = "poll")]
      Self::Poll(_) => None,
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => match *self {},
    }
  }

  /// Detaches the descriptor, leaving this handle closed.
  ///
  /// Only the completion backend can hand the descriptor to another owner
  /// without closing it; the readiness backend keeps its registration and so
  /// reports that no descriptor was detached.
  pub fn detach_fd(&mut self) -> Option<OwnedFd> {
    match self {
      #[cfg(feature = "uring")]
      Self::Uring(sock) => sock.detach_fd(),
      #[cfg(feature = "poll")]
      Self::Poll(_) => None,
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => match *self {},
    }
  }

  /// Clears cached read readiness on readiness-driven handles and reports
  /// whether any cached bit was dropped.
  #[inline]
  pub fn clear_read_ready(&self) -> bool {
    match self {
      #[cfg(feature = "uring")]
      Self::Uring(_) => false,
      #[cfg(feature = "poll")]
      Self::Poll(sock) => sock.clear_read_ready(),
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => match *self {},
    }
  }
}

impl AsRawFd for LinuxSock {
  #[inline]
  fn as_raw_fd(&self) -> RawFd {
    self.raw_fd()
  }
}

hio_linux_sys::ktls_fd_impl!(LinuxSock, raw_fd, sock_type);

impl LinuxBufPool {
  /// Buffers the pool may hand out at once.
  #[inline]
  pub fn buf_cap(&self) -> u16 {
    forward_enum!(self, LinuxBufPool, |pool| pool.buf_cap())
  }

  /// Requested visible length of every buffer.
  #[inline]
  pub fn buf_len(&self) -> u32 {
    forward_enum!(self, LinuxBufPool, |pool| pool.buf_len())
  }

  /// Buffers currently rented.
  #[inline]
  pub fn live_buf_cnt(&self) -> usize {
    forward_enum!(self, LinuxBufPool, |pool| pool.live_buf_cnt())
  }

  /// Arenas currently mapped by the backing pool.
  #[inline]
  pub fn live_arena_cnt(&self) -> usize {
    match self {
      #[cfg(feature = "uring")]
      Self::Uring(pool) => pool.live_arena_cnt(),
      #[cfg(feature = "poll")]
      Self::Poll(pool) => pool.total_arena_cnt(),
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => match *self {},
    }
  }

  /// Bytes currently mapped by the backing pool.
  #[inline]
  pub fn mapped_byte_cnt(&self) -> usize {
    forward_enum!(self, LinuxBufPool, |pool| pool.mapped_byte_cnt())
  }

  /// Rents one buffer.
  ///
  /// Both backends rent from the shared managed pool, so this matches the
  /// driver-level `buf_acquire` path instead of hiding the readiness pool.
  ///
  /// # Errors
  ///
  /// Returns [`hio_trait::ErrorKind::InvalidInput`] for a pool whose length has no size
  /// class and [`hio_trait::ErrorKind::WouldBlock`] once every block is rented.
  pub fn alloc(&self) -> IoResult<LinuxManagedBuf> {
    match self {
      #[cfg(feature = "uring")]
      Self::Uring(pool) => pool.acquire().map(LinuxManagedBuf::Uring),
      #[cfg(feature = "poll")]
      Self::Poll(pool) => pool.acquire().map(LinuxManagedBuf::Poll),
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => match *self {},
    }
  }

  /// Whether a provided buffer ring is active for this pool.
  ///
  /// `None` means the backend has no provided buffer ring.
  #[cfg(feature = "tcp")]
  #[inline]
  pub fn pbuf_active(&self) -> Option<bool> {
    forward_enum_or!(self, LinuxBufPool, |pool| Some(pool.pbuf_active()), None)
  }

  /// Whether the ring lets the kernel consume blocks incrementally.
  ///
  /// `None` means the backend has no provided buffer ring.
  #[cfg(feature = "tcp")]
  #[inline]
  pub fn pbuf_inc(&self) -> Option<bool> {
    forward_enum_or!(self, LinuxBufPool, |pool| Some(pool.pbuf_inc()), None)
  }

  /// Bursts the kernel rejected with `-ENOBUFS` that the ring tried to absorb.
  ///
  /// `None` means the backend has no provided buffer ring.
  #[cfg(feature = "tcp")]
  #[inline]
  pub fn enobuf_cnt(&self) -> Option<u64> {
    forward_enum_or!(self, LinuxBufPool, |pool| Some(pool.enobuf_cnt()), None)
  }
}

/// Result of detaching a socket's descriptor from [`LinuxDriver`].
pub type LinuxDetachResult = Result<(OwnedFd, Domain), (LinuxSock, IoError)>;

impl LinuxDriver {
  /// Adopts a previously detached stream descriptor onto this loop.
  #[inline]
  pub fn adopt_raw_fd(&self, fd: OwnedFd, domain: Domain) -> IoResult<LinuxSock> {
    match self {
      #[cfg(feature = "uring")]
      Self::Uring(driver) => driver
        .sock_adopt(UringUnboundSock::from_raw(fd, domain, SockType::Stream))
        .map(LinuxSock::Uring),
      #[cfg(feature = "poll")]
      Self::Poll(driver) => driver
        .sock_adopt(EpollUnboundSock::from_raw(fd, domain, SockType::Stream))
        .map(LinuxSock::Poll),
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => {
        let _ = (fd, domain);
        match *self {}
      }
    }
  }

  /// Parks `sock` outside this loop without closing it.
  #[inline]
  pub fn park_sock(&self, sock: LinuxSock) -> Result<LinuxParked, (LinuxSock, IoError)> {
    match (self, sock) {
      #[cfg(feature = "uring")]
      (Self::Uring(driver), LinuxSock::Uring(sock)) => driver
        .try_detach_sock(sock)
        .map(|(fd, domain)| LinuxParked::from_uring(fd, domain))
        .map_err(|(sock, err)| (LinuxSock::Uring(sock), err)),
      #[cfg(feature = "poll")]
      (Self::Poll(driver), LinuxSock::Poll(sock)) => driver
        .suspend_sock(sock)
        .map(LinuxParked::from_poll)
        .map_err(|(sock, err)| (LinuxSock::Poll(sock), err)),
      #[cfg(all(feature = "uring", feature = "poll"))]
      (_, sock) => Err((sock, foreign_handle(TXT_FOREIGN_HANDLE))),
    }
  }

  /// Waits for cancelled in-flight `io_uring` operations on `sock` before parking it.
  pub async fn park_sock_settled(
    &self,
    sock: LinuxSock,
  ) -> Result<LinuxParked, (LinuxSock, IoError)> {
    match (self, sock) {
      #[cfg(feature = "uring")]
      (Self::Uring(driver), LinuxSock::Uring(sock)) => driver
        .sock_settle_detach(sock)
        .await
        .map(|(fd, domain)| LinuxParked::from_uring(fd, domain))
        .map_err(|(sock, err)| (LinuxSock::Uring(sock), err)),
      #[cfg(feature = "poll")]
      (Self::Poll(driver), LinuxSock::Poll(sock)) => driver
        .suspend_sock(sock)
        .map(LinuxParked::from_poll)
        .map_err(|(sock, err)| (LinuxSock::Poll(sock), err)),
      #[cfg(all(feature = "uring", feature = "poll"))]
      (_, sock) => Err((sock, foreign_handle(TXT_FOREIGN_HANDLE))),
    }
  }

  /// Resumes a connection parked by [`Self::park_sock`].
  #[inline]
  pub fn unpark_sock(&self, parked: LinuxParked) -> IoResult<LinuxSock> {
    #[cfg(all(feature = "uring", feature = "poll"))]
    let parked = parked.into_kind();
    #[cfg(all(feature = "uring", feature = "poll"))]
    type Variant = LinuxParkedKind;
    #[cfg(all(
      any(feature = "uring", feature = "poll"),
      not(all(feature = "uring", feature = "poll"))
    ))]
    type Variant = LinuxParked;

    match parked {
      #[cfg(feature = "uring")]
      Variant::Uring { fd, domain } => match self {
        Self::Uring(driver) => driver
          .sock_adopt(UringUnboundSock::from_raw(fd, domain, SockType::Stream))
          .map(LinuxSock::Uring),
        #[cfg(feature = "poll")]
        Self::Poll(_) => Err(foreign_handle(TXT_FOREIGN_HANDLE)),
      },
      #[cfg(feature = "poll")]
      Variant::Poll(sock) => match self {
        Self::Poll(driver) => driver.resume_sock(sock).map(LinuxSock::Poll),
        #[cfg(feature = "uring")]
        Self::Uring(_) => Err(foreign_handle(TXT_FOREIGN_HANDLE)),
      },
    }
  }

  /// Releases `sock`'s loop registration and yields its descriptor and family
  /// without closing it.
  #[inline]
  pub fn try_detach_sock(&self, sock: LinuxSock) -> LinuxDetachResult {
    match (self, sock) {
      #[cfg(feature = "uring")]
      (Self::Uring(driver), LinuxSock::Uring(sock)) => driver
        .try_detach_sock(sock)
        .map_err(|(sock, err)| (LinuxSock::Uring(sock), err)),
      #[cfg(feature = "poll")]
      (Self::Poll(driver), LinuxSock::Poll(sock)) => driver
        .try_detach_sock(sock)
        .map_err(|(sock, err)| (LinuxSock::Poll(sock), err)),
      #[cfg(all(feature = "uring", feature = "poll"))]
      (_, sock) => Err((sock, foreign_handle(TXT_FOREIGN_HANDLE))),
    }
  }
}

impl NetDriver for LinuxDriver {
  type UnboundSock = UnboundSock;
  type Sock = LinuxSock;
  type BufPool = LinuxBufPool;
  type ManagedBuf = LinuxManagedBuf;

  fn sock_open(&self, domain: Domain, ty: SockType, cfg: &SockCfg) -> IoResult<Self::UnboundSock> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (domain, ty, cfg);
    forward_map!(self, UnboundSock, |driver| driver
      .sock_open(domain, ty, cfg))
  }

  fn sock_adopt(&self, unbound: Self::UnboundSock) -> IoResult<Self::Sock> {
    forward_pair_map!(self, unbound, UnboundSock, LinuxSock, |driver, sock| driver
      .sock_adopt(sock))
  }

  fn buf_pool_new(&self, buf_cap: u16, buf_len: u32) -> IoResult<Self::BufPool> {
    match self {
      #[cfg(feature = "uring")]
      Self::Uring(driver) => driver
        .buf_pool_new(buf_cap, buf_len)
        .map(LinuxBufPool::Uring),
      #[cfg(feature = "poll")]
      Self::Poll(driver) => driver
        .buf_pool_new(buf_cap, buf_len)
        .map(LinuxBufPool::Poll),
      #[cfg(not(any(feature = "uring", feature = "poll")))]
      _ => {
        let _ = (buf_cap, buf_len);
        match *self {}
      }
    }
  }

  fn buf_acquire(&self, pool: &LinuxBufPool) -> IoResult<LinuxManagedBuf> {
    forward_pair_map!(
      self,
      pool,
      LinuxBufPool,
      LinuxManagedBuf,
      |_driver, pool| pool.acquire()
    )
  }

  fn sock_close<'a>(&'a self, sock: Self::Sock) -> impl Future<Output = IoResult<()>> + use<'a> {
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.sock_close(sock),
      Err(foreign_handle(TXT_FOREIGN_HANDLE))
    )
  }
}

impl NetStdDriver for LinuxDriver {
  fn sock_from_std_tcp(&self, sock: TcpStream) -> IoResult<Self::Sock> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = sock;
    forward_map!(self, LinuxSock, |driver| driver.sock_from_std_tcp(sock))
  }

  fn sock_from_std_tcp_listener(&self, sock: StdTcpListener) -> IoResult<Self::Sock> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = sock;
    forward_map!(self, LinuxSock, |driver| driver
      .sock_from_std_tcp_listener(sock))
  }

  fn sock_from_std_udp(&self, sock: UdpSocket) -> IoResult<Self::Sock> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = sock;
    forward_map!(self, LinuxSock, |driver| driver.sock_from_std_udp(sock))
  }

  fn sock_from_std_udp_with_cfg(&self, sock: UdpSocket, cfg: &SockCfg) -> IoResult<Self::Sock> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (sock, cfg);
    forward_map!(self, LinuxSock, |driver| driver
      .sock_from_std_udp_with_cfg(sock, cfg))
  }
}

impl NetExtDriver for LinuxDriver {
  fn sock_keepalive(&self, sock: &Self::Sock) -> IoResult<SockKeepAlive> {
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .sock_keepalive(sock))
  }

  fn set_keepalive(&self, sock: &Self::Sock, cfg: SockKeepAlive) -> IoResult<()> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = cfg;
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .set_keepalive(sock, cfg))
  }

  fn sock_linger(&self, sock: &Self::Sock) -> IoResult<Option<Duration>> {
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .sock_linger(sock))
  }

  fn set_linger(&self, sock: &Self::Sock, dur: Option<Duration>) -> IoResult<()> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = dur;
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .set_linger(sock, dur))
  }

  fn sock_broadcast(&self, sock: &Self::Sock) -> IoResult<bool> {
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .sock_broadcast(sock))
  }

  fn set_broadcast(&self, sock: &Self::Sock, enabled: bool) -> IoResult<()> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = enabled;
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .set_broadcast(sock, enabled))
  }

  fn sock_ip_ttl(&self, sock: &Self::Sock) -> IoResult<u32> {
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .sock_ip_ttl(sock))
  }

  fn set_ip_ttl(&self, sock: &Self::Sock, ttl: u32) -> IoResult<()> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = ttl;
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .set_ip_ttl(sock, ttl))
  }

  fn sock_join_multicast_v4(
    &self,
    sock: &Self::Sock,
    group: Ipv4Addr,
    iface: Ipv4Addr,
  ) -> IoResult<()> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (group, iface);
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .sock_join_multicast_v4(sock, group, iface))
  }

  fn sock_leave_multicast_v4(
    &self,
    sock: &Self::Sock,
    group: Ipv4Addr,
    iface: Ipv4Addr,
  ) -> IoResult<()> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (group, iface);
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .sock_leave_multicast_v4(sock, group, iface))
  }

  fn sock_fionread(&self, sock: &Self::Sock) -> IoResult<usize> {
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .sock_fionread(sock))
  }

  fn sock_recv_peek<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &buf;
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.sock_recv_peek(sock, buf),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn udp_recv_vec_from<'a, B: IoVecBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<(usize, SocketAddr), B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = &buf;
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.udp_recv_vec_from(sock, buf),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn udp_send_vec_to<'a, B: IoVecBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    addr: SocketAddr,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = (&buf, addr);
    forward_async_pair!(
      self,
      sock,
      LinuxSock,
      |driver, sock| driver.udp_send_vec_to(sock, buf, addr),
      (Err(foreign_handle(TXT_FOREIGN_HANDLE)), buf)
    )
  }

  fn set_tcp_user_timeout(&self, sock: &Self::Sock, dur: Duration) -> IoResult<()> {
    #[cfg(not(any(feature = "uring", feature = "poll")))]
    let _ = dur;
    forward_pair!(self, sock, LinuxSock, |driver, sock| driver
      .set_tcp_user_timeout(sock, dur))
  }
}
