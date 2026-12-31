//! Portable socket vocabulary and the network driver contract.
//!
//! This module names only what every backend agrees on: the address family, the
//! transport kind and the options a caller may request before a socket is
//! bound. No protocol behaviour lives here, so a stream stack, a datagram stack
//! and a reliable transport all share these types without sharing code.
//!
//! [`NetDriver`] stays a thin layer over [`IoDriver`]. It exists so that the
//! socket handle, the unbound handle and the managed buffer pool are named once,
//! in the contract, instead of being redeclared by each protocol package. The
//! standard-library socket bridge lives in [`NetStdDriver`] behind the `std`
//! feature, so a bare-metal build never sees a `std::net` type.

use core::{
  future::Future,
  net::{Ipv4Addr, SocketAddr},
  time::Duration,
};
#[cfg(feature = "std")]
use std::net::{Shutdown as StdShutdown, TcpListener as StdTcpListener, TcpStream, UdpSocket};

use crate::{
  BufResult, ErrorKind, IoBuf, IoBufMut, IoDriver, IoError, IoResult, IoVecBuf, IoVecBufMut,
};

/// Address family of a socket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Domain {
  /// IPv4.
  V4,
  /// IPv6.
  V6,
}

impl Domain {
  /// Family of `addr`.
  #[inline]
  pub const fn from_addr(addr: SocketAddr) -> Self {
    match addr {
      SocketAddr::V4(_) => Self::V4,
      SocketAddr::V6(_) => Self::V6,
    }
  }
}

/// Transport kind of a socket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SockType {
  /// Byte stream with ordered, reliable delivery.
  Stream,
  /// Datagram with message boundaries preserved.
  Dgram,
}

/// Which direction of a connected stream a half-close shuts down.
///
/// The enum exists so the contract does not depend on `StdShutdown`; a
/// host build converts to and from it through the `std` feature.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Shutdown {
  /// Shut down the receive direction.
  Read,
  /// Shut down the send direction.
  Write,
  /// Shut down both directions.
  Both,
}

#[cfg(feature = "std")]
impl From<StdShutdown> for Shutdown {
  #[inline]
  fn from(how: StdShutdown) -> Self {
    match how {
      StdShutdown::Read => Self::Read,
      StdShutdown::Write => Self::Write,
      StdShutdown::Both => Self::Both,
    }
  }
}

#[cfg(feature = "std")]
impl From<Shutdown> for StdShutdown {
  #[inline]
  fn from(how: Shutdown) -> Self {
    match how {
      Shutdown::Read => Self::Read,
      Shutdown::Write => Self::Write,
      Shutdown::Both => Self::Both,
    }
  }
}

/// Options applied while a socket is opened, before it is bound.
///
/// Every field is optional or false by default, which leaves the choice to the
/// operating system; a caller sets only what its protocol needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SockCfg {
  /// Allow rebinding an address that is still in the timeout state.
  pub reuse_addr: bool,
  /// Allow several sockets to share one address and port.
  pub reuse_port: bool,
  /// Disable Nagle's algorithm on a stream socket.
  pub nodelay: bool,
  /// Send buffer size to request, in bytes.
  pub snd_buf: Option<usize>,
  /// Receive buffer size to request, in bytes.
  pub rcv_buf: Option<usize>,
  /// `IPV6_V6ONLY` setting; `None` keeps the operating system default.
  pub v6_only: Option<bool>,
  /// Ask the kernel to report oversized datagrams instead of fragmenting them.
  ///
  /// The setting is best effort: a backend that cannot express it keeps the
  /// operating-system default, which is plain fragmentation.
  pub dont_frag: bool,
  /// `TCP_DEFER_ACCEPT` timeout in seconds, or `None` for the kernel default.
  ///
  /// A listener that defers accept lets the kernel wait for the first payload
  /// before it wakes the loop, which removes one wake-up per idle connection.
  /// A backend that cannot express the option keeps the default behaviour.
  pub tcp_defer_accept: Option<u32>,
  /// Allow binding a non-local source IP before the address is assigned (`IP_FREEBIND` / `IPV6_FREEBIND`).
  ///
  /// A backend that cannot express the option ignores the flag.
  pub freebind: bool,
  /// Defer ephemeral port selection until connect (`IP_BIND_ADDRESS_NO_PORT`).
  ///
  /// Applies to stream sockets on backends that support the option.
  pub bind_address_no_port: bool,
}

impl SockCfg {
  /// Defaults: no address or port reuse, Nagle enabled, operating-system sized
  /// buffer, default `IPV6_V6ONLY`, fragmentation allowed, and local bind only.
  #[inline]
  pub const fn new() -> Self {
    Self {
      reuse_addr: false,
      reuse_port: false,
      nodelay: false,
      snd_buf: None,
      rcv_buf: None,
      v6_only: None,
      dont_frag: false,
      tcp_defer_accept: None,
      freebind: false,
      bind_address_no_port: false,
    }
  }

  /// Selects address reuse.
  #[inline]
  pub const fn with_reuse_addr(mut self, enabled: bool) -> Self {
    self.reuse_addr = enabled;
    self
  }

  /// Selects port reuse.
  #[inline]
  pub const fn with_reuse_port(mut self, enabled: bool) -> Self {
    self.reuse_port = enabled;
    self
  }

  /// Enables address and port reuse together, the usual choice for a listener
  /// that must restart without waiting for the previous socket to time out.
  #[inline]
  pub const fn with_reuse_addr_port(mut self) -> Self {
    self.reuse_addr = true;
    self.reuse_port = true;
    self
  }

  /// Selects whether Nagle's algorithm is disabled.
  #[inline]
  pub const fn with_nodelay(mut self, enabled: bool) -> Self {
    self.nodelay = enabled;
    self
  }

  /// Sets the requested send buffer size.
  #[inline]
  pub const fn with_snd_buf(mut self, size: Option<usize>) -> Self {
    self.snd_buf = size;
    self
  }

  /// Sets the requested receive buffer size.
  #[inline]
  pub const fn with_rcv_buf(mut self, size: Option<usize>) -> Self {
    self.rcv_buf = size;
    self
  }

  /// Sets the requested send and receive buffer sizes together.
  #[inline]
  pub const fn with_buf_size(mut self, snd: usize, rcv: usize) -> Self {
    self.snd_buf = Some(snd);
    self.rcv_buf = Some(rcv);
    self
  }

  /// Sets the `IPV6_V6ONLY` setting.
  #[inline]
  pub const fn with_v6_only(mut self, enabled: Option<bool>) -> Self {
    self.v6_only = enabled;
    self
  }

  /// Selects whether the kernel may fragment an oversized datagram.
  ///
  /// `true` asks for path-MTU discovery to reject an oversized datagram with an
  /// error instead of fragmenting it, so a caller can react to the reported MTU.
  #[inline]
  pub const fn with_dont_frag(mut self, enabled: bool) -> Self {
    self.dont_frag = enabled;
    self
  }

  /// Sets the `TCP_DEFER_ACCEPT` timeout in seconds.
  #[inline]
  pub const fn with_tcp_defer_accept(mut self, sec: Option<u32>) -> Self {
    self.tcp_defer_accept = sec;
    self
  }

  /// Selects whether binding a non-local source address is permitted.
  #[inline]
  pub const fn with_freebind(mut self, enabled: bool) -> Self {
    self.freebind = enabled;
    self
  }

  /// Selects whether ephemeral port allocation is deferred until connect.
  #[inline]
  pub const fn with_bind_address_no_port(mut self, enabled: bool) -> Self {
    self.bind_address_no_port = enabled;
    self
  }
}

/// Socket and buffer pool operations on top of an event loop.
///
/// The contract stops at lifetime and ownership, which is all a protocol layer
/// needs from its backend: how a descriptor is opened, how ownership of a
/// configured but still unowned socket moves between cores, and how a close
/// completion is awaited. Binding an address is left to the protocol layer,
/// which is why no address parameter appears here.
pub trait NetDriver: IoDriver + Sized {
  /// An opened and configured socket handle (or a newly accepted connection)
  /// that no core loop has registered yet.
  ///
  /// It is `Send`, so it moves by plain value across threads before being
  /// adopted on the owning core via [`NetDriver::sock_adopt`]. It carries
  /// linear ownership: dropping it closes and releases the descriptor without
  /// touching any loop state.
  type UnboundSock: Send + 'static;

  /// Socket handle owned by the driver.
  type Sock: 'static;

  /// Managed buffer pool owned by the driver.
  type BufPool: 'static;

  /// Buffer handed out by the pool.
  type ManagedBuf: IoBuf;

  /// Opens and configures an unbound socket handle not yet registered on any
  /// loop.
  ///
  /// The caller later adopts it on the target core via
  /// [`NetDriver::sock_adopt`] and performs protocol binding (`tcp_bind`,
  /// `udp_bind`, etc.) there.
  fn sock_open(&self, domain: Domain, ty: SockType, cfg: &SockCfg) -> IoResult<Self::UnboundSock>;

  /// Takes ownership of an [`NetDriver::UnboundSock`] produced by
  /// [`NetDriver::sock_open`] or by an unbound accept.
  ///
  /// It must be called on the thread of the loop that will drive the socket
  /// and exactly once per handle.
  fn sock_adopt(&self, unbound: Self::UnboundSock) -> IoResult<Self::Sock>;

  /// Creates a pool of `buf_cap` buffers of `buf_len` bytes each.
  fn buf_pool_new(&self, buf_cap: u16, buf_len: u32) -> IoResult<Self::BufPool>;

  /// Acquires one managed buffer from `pool`.
  ///
  /// The default reports [`ErrorKind::Unsupported`] so a backend that has not
  /// opted in keeps compiling and its callers fall back to a caller-owned
  /// buffer. A backend that owns its pool overrides this without allocating in
  /// the steady state.
  #[inline]
  fn buf_acquire(&self, _pool: &Self::BufPool) -> IoResult<Self::ManagedBuf> {
    Err(IoError::new(ErrorKind::Unsupported))
  }

  /// Closes `sock`, completing once the kernel released its descriptor.
  ///
  /// The future captures `&'a Self` and `Self::Sock`; the explicit `impl Future`
  /// with `use<'a, Self>` spells that set out and deliberately adds no `Send`
  /// bound, so a `!Send` driver can own its close completion on the core thread.
  fn sock_close<'a>(
    &'a self,
    sock: Self::Sock,
  ) -> impl Future<Output = IoResult<()>> + use<'a, Self>;

  /// Releases `sock` synchronously when a wrapper is dropped without calling
  /// [`Self::sock_close`].
  ///
  /// The default drops the handle, which is all a backend needs when its handle
  /// closes on `Drop`. A backend that keeps loop registration state overrides
  /// this to release it on the calling thread, so a tight close loop never has
  /// to schedule an async close on the loop.
  #[inline]
  fn sock_drop(&self, sock: Self::Sock) {
    drop(sock);
  }
}

/// Adoption of standard-library sockets, available only on a hosted build.
///
/// Keeping the bridge in its own trait leaves [`NetDriver`] free of any
/// `std::net` type, which is what lets the contract compile for a bare-metal
/// target.
#[cfg(feature = "std")]
pub trait NetStdDriver: NetDriver {
  /// Takes over an already connected standard TCP stream.
  ///
  /// The descriptor is adopted as is, never reopened, so a connection set up by
  /// plain std networking, such as a finished hole punch, keeps its addresses
  /// and kernel state. The handle arrives in blocking mode: a backend whose
  /// loop polls readiness switches it to non-blocking mode itself, inside this
  /// call.
  fn sock_from_std_tcp(&self, sock: TcpStream) -> IoResult<Self::Sock>;

  /// Takes over an already bound and listening standard TCP listener.
  ///
  /// The descriptor keeps its bound address, ``SO_REUSEPORT`` set and pending
  /// accept queue, so a restarted instance can serve the connections the
  /// previous instance had not accepted yet. A backend that cannot adopt a
  /// listening descriptor reports [`ErrorKind::Unsupported`] instead of
  /// reopening the socket.
  fn sock_from_std_tcp_listener(&self, sock: StdTcpListener) -> IoResult<Self::Sock> {
    let _ = sock;
    Err(IoError::new(ErrorKind::Unsupported))
  }

  /// Takes over an already bound standard UDP socket.
  ///
  /// Same descriptor adoption as [`NetStdDriver::sock_from_std_tcp`], for a
  /// datagram socket whose address was chosen outside the runtime.
  fn sock_from_std_udp(&self, sock: UdpSocket) -> IoResult<Self::Sock>;

  /// Takes over an already bound standard UDP socket and applies best-effort [`SockCfg`] tuning.
  fn sock_from_std_udp_with_cfg(&self, sock: UdpSocket, _cfg: &SockCfg) -> IoResult<Self::Sock> {
    self.sock_from_std_udp(sock)
  }
}

/// TCP keep-alive probe schedule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub struct SockKeepAlive {
  /// Whether keep-alive probes are enabled.
  pub enabled: bool,
  /// Idle duration before the first probe, in seconds.
  pub idle_sec: u32,
  /// Interval between consecutive unanswered probes, in seconds.
  pub interval_sec: u32,
  /// Probes sent before the kernel declares the peer dead, or `None` for the
  /// kernel default (`TCP_KEEPCNT`).
  pub probe_cnt: Option<u32>,
}

impl SockKeepAlive {
  /// Sets the number of unanswered probes before the kernel drops the peer.
  #[inline]
  pub const fn with_probe_cnt(mut self, cnt: Option<u32>) -> Self {
    self.probe_cnt = cnt;
    self
  }
}

/// Extended socket options, peek/fionread inspection and scatter-gather UDP transfers.
pub trait NetExtDriver: NetDriver {
  /// Reads keep-alive configuration on `sock`.
  fn sock_keepalive(&self, sock: &Self::Sock) -> IoResult<SockKeepAlive>;

  /// Updates keep-alive configuration on `sock`.
  fn set_keepalive(&self, sock: &Self::Sock, cfg: SockKeepAlive) -> IoResult<()>;

  /// Reads `SO_LINGER` timeout on `sock`.
  fn sock_linger(&self, sock: &Self::Sock) -> IoResult<Option<Duration>>;

  /// Updates `SO_LINGER` timeout on `sock`.
  fn set_linger(&self, sock: &Self::Sock, dur: Option<Duration>) -> IoResult<()>;

  /// Reads whether `SO_BROADCAST` is enabled on `sock`.
  fn sock_broadcast(&self, sock: &Self::Sock) -> IoResult<bool>;

  /// Sets `SO_BROADCAST` on `sock`.
  fn set_broadcast(&self, sock: &Self::Sock, enabled: bool) -> IoResult<()>;

  /// Reads `IP_TTL` hop limit on `sock`.
  fn sock_ip_ttl(&self, sock: &Self::Sock) -> IoResult<u32>;

  /// Sets `IP_TTL` hop limit on `sock`.
  fn set_ip_ttl(&self, sock: &Self::Sock, ttl: u32) -> IoResult<()>;

  /// Joins IPv4 multicast `group` via local `iface`.
  fn sock_join_multicast_v4(
    &self,
    sock: &Self::Sock,
    group: Ipv4Addr,
    iface: Ipv4Addr,
  ) -> IoResult<()>;

  /// Leaves IPv4 multicast `group` on local `iface`.
  fn sock_leave_multicast_v4(
    &self,
    sock: &Self::Sock,
    group: Ipv4Addr,
    iface: Ipv4Addr,
  ) -> IoResult<()>;

  /// Returns readable byte count queued in the receive buffer (`FIONREAD`).
  fn sock_fionread(&self, sock: &Self::Sock) -> IoResult<usize>;

  /// Peeks incoming data into `buf` without advancing the receive cursor (`MSG_PEEK`).
  fn sock_recv_peek<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;

  /// Scatter-gather datagram receive returning `(bytes_received, peer_addr)`.
  ///
  /// A table with no writable capacity (no entries or only zero-length entries)
  /// is rejected with [`ErrorKind::InvalidInput`] instead of being passed to
  /// the kernel, which would consume one datagram without delivering a byte.
  fn udp_recv_vec_from<'a, B: IoVecBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<(usize, SocketAddr), B>> + use<'a, Self, B>;

  /// Scatter-gather datagram send to `addr`.
  fn udp_send_vec_to<'a, B: IoVecBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    addr: SocketAddr,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;

  /// Sets the `TCP_USER_TIMEOUT` value of `sock`.
  ///
  /// The timeout bounds how long transmitted data may stay unacknowledged
  /// before the kernel closes the connection, which detects a silently dead peer
  /// without waiting for the keep-alive schedule. A backend that cannot express
  /// the option reports [`ErrorKind::Unsupported`].
  #[inline]
  fn set_tcp_user_timeout(&self, _sock: &Self::Sock, _dur: Duration) -> IoResult<()> {
    Err(IoError::new(ErrorKind::Unsupported))
  }
}
