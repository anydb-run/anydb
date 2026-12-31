//! Shared fixtures for the mock driver contract tests.

#[cfg(not(miri))]
use std::net::TcpListener;
use std::{
  future::Future,
  net::{Ipv4Addr, SocketAddr, TcpStream, UdpSocket},
  pin::pin,
  task::Poll,
};

use hio_mock::{MockDriver, MockSock};
use hio_trait::{Domain, IoResult, NetDriver, SockCfg, SockType, TcpDriver, UdpDriver};

use super::poll_once;

/// Nanoseconds in one simulated millisecond.
pub(super) const NS_PER_MS: u64 = 1_000_000;

/// Port requested from the in-memory fabric when the caller lets it choose.
pub(super) const PORT_ANY: u16 = 0;

/// Length reported by a poll that must already be ready.
pub(super) fn ready_len<B>(poll: Poll<(IoResult<usize>, B)>) -> usize {
  match poll {
    Poll::Ready((res, _buf)) => res.expect("operation result"),
    Poll::Pending => unreachable!("buffered future completed before the poll"),
  }
}

/// Loopback address at `port`.
pub(super) fn loopback(port: u16) -> SocketAddr {
  SocketAddr::from((Ipv4Addr::LOCALHOST, port))
}

/// Genuine loopback stream whose adoption the mock must reject.
///
/// The mock refuses every standard stream before touching it, so the stub only
/// has to be a live socket that can be closed safely.
#[cfg(not(miri))]
pub(super) fn std_tcp_stub() -> TcpStream {
  let listener = TcpListener::bind(loopback(PORT_ANY)).expect("bind stub listener");
  let addr = listener.local_addr().expect("stub listener address");
  TcpStream::connect(addr).expect("connect stub stream")
}

/// Stream cloned from standard input, used when the host cannot open a socket.
///
/// Miri refuses the socket syscall, so the stub hands over a duplicated
/// descriptor instead; the mock still rejects it before touching anything.
#[cfg(miri)]
pub(super) fn std_tcp_stub() -> TcpStream {
  use std::{io::stdin, os::fd::AsFd};
  let owned = stdin()
    .as_fd()
    .try_clone_to_owned()
    .expect("duplicate standard input");
  TcpStream::from(owned)
}

/// Genuine loopback datagram socket whose adoption the mock must reject.
#[cfg(not(miri))]
pub(super) fn std_udp_stub() -> UdpSocket {
  UdpSocket::bind(loopback(PORT_ANY)).expect("bind stub datagram socket")
}

/// Datagram socket cloned from standard input, used when the host cannot open
/// a socket.
#[cfg(miri)]
pub(super) fn std_udp_stub() -> UdpSocket {
  use std::{io::stdin, os::fd::AsFd};
  let owned = stdin()
    .as_fd()
    .try_clone_to_owned()
    .expect("duplicate standard input");
  UdpSocket::from(owned)
}

/// Opens one unbound handle and adopts it on `driver`.
pub(super) fn open_sock(driver: &MockDriver, ty: SockType) -> MockSock {
  let unbound = driver
    .sock_open(Domain::V4, ty, &SockCfg::new())
    .expect("open unbound socket");
  driver.sock_adopt(unbound).expect("adopt socket")
}

/// Builds a bound and listening TCP endpoint on a kernel-chosen port.
pub(super) fn tcp_listener(driver: &MockDriver) -> (MockSock, SocketAddr) {
  let sock = open_sock(driver, SockType::Stream);
  driver
    .tcp_bind(&sock, loopback(PORT_ANY))
    .expect("bind listener");
  driver.tcp_listen(&sock, 16).expect("listen");
  let addr = driver.tcp_local_addr(&sock).expect("listener address");
  (sock, addr)
}

/// Builds a bound datagram endpoint on a kernel-chosen port.
pub(super) fn udp_endpoint(driver: &MockDriver) -> (MockSock, SocketAddr) {
  let sock = open_sock(driver, SockType::Dgram);
  driver
    .udp_bind(&sock, loopback(PORT_ANY))
    .expect("bind datagram socket");
  let addr = driver.udp_local_addr(&sock).expect("datagram address");
  (sock, addr)
}

/// Complete one operation without letting its owner take the result.
pub(super) fn abandon_completed(driver: &MockDriver, fut: impl Future) {
  let mut fut = pin!(fut);
  assert!(poll_once(fut.as_mut()).is_pending());
  assert_eq!(driver.tick(), 1);
}
