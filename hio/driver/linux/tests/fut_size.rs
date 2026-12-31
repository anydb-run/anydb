#![cfg(all(
  target_os = "linux",
  feature = "tcp",
  feature = "udp",
  feature = "uring",
  feature = "poll"
))]

//! The portable selector must not wrap a backend future in a second coroutine.

use std::mem::size_of_val;

use hio_linux::{LinuxBackend, LinuxBufPool, LinuxDriver, LinuxSock};
use hio_trait::{Domain, DriverCfg, NetDriver, SockCfg, SockType, TcpDriver, UdpDriver};

/// Byte sizes of every forwarded future shape measured by this test.
#[derive(Clone, Copy)]
struct Sizes {
  /// Future of `tcp_readable`.
  readable: usize,
  /// Future of a plain `tcp_recv` returning the caller buffer.
  recv: usize,
  /// Future of `tcp_recv_managed` returning a pooled buffer.
  managed: usize,
  /// Future of `udp_send_to` returning the caller buffer.
  send: usize,
}

/// Every forwarded future stays within one tag of the widest backend future.
#[test]
fn selector_future_adds_only_a_tag() {
  let Some((outer, uring)) = measure(LinuxBackend::IoUring) else {
    return;
  };
  let poll = measure(LinuxBackend::Epoll).map_or(uring, |(_, inner)| inner);
  let widest = Sizes {
    readable: uring.readable.max(poll.readable),
    recv: uring.recv.max(poll.recv),
    managed: uring.managed.max(poll.managed),
    send: uring.send.max(poll.send),
  };
  for (name, outer, inner) in [
    ("tcp_readable", outer.readable, widest.readable),
    ("tcp_recv", outer.recv, widest.recv),
    ("tcp_recv_managed", outer.managed, widest.managed),
    ("udp_send_to", outer.send, widest.send),
  ] {
    assert!(
      outer <= inner + 16,
      "{name}: wrapper {outer} exceeds the widest backend future {inner} by more than a tag"
    );
  }
}

/// Builds one socket of `backend` and reports the forwarded and backend future
/// sizes, or `None` when the host cannot run that loop.
fn measure(backend: LinuxBackend) -> Option<(Sizes, Sizes)> {
  let (driver, _wake) = LinuxDriver::with_backend(&DriverCfg::new(), backend).ok()?;
  let pool = driver.buf_pool_new(4, 4096).ok()?;
  let tcp = adopt(&driver, SockType::Stream)?;
  let udp = adopt(&driver, SockType::Dgram)?;
  let addr = "127.0.0.1:9".parse().ok()?;
  let outer = Sizes {
    readable: size_of_val(&driver.tcp_readable(&tcp)),
    recv: size_of_val(&driver.tcp_recv(&tcp, vec![0u8; 64])),
    managed: size_of_val(&driver.tcp_recv_managed(&tcp, &pool)),
    send: size_of_val(&driver.udp_send_to(&udp, Vec::new(), addr)),
  };
  let inner = match (&tcp, &udp, &pool) {
    (LinuxSock::Uring(tcp), LinuxSock::Uring(udp), LinuxBufPool::Uring(pool)) => {
      let driver = driver.as_uring()?;
      Sizes {
        readable: size_of_val(&driver.tcp_readable(tcp)),
        recv: size_of_val(&driver.tcp_recv(tcp, vec![0u8; 64])),
        managed: size_of_val(&driver.tcp_recv_managed(tcp, pool)),
        send: size_of_val(&driver.udp_send_to(udp, Vec::new(), addr)),
      }
    }
    (LinuxSock::Poll(tcp), LinuxSock::Poll(udp), LinuxBufPool::Poll(pool)) => {
      let driver = driver.as_epoll()?;
      Sizes {
        readable: size_of_val(&driver.tcp_readable(tcp)),
        recv: size_of_val(&driver.tcp_recv(tcp, vec![0u8; 64])),
        managed: size_of_val(&driver.tcp_recv_managed(tcp, pool)),
        send: size_of_val(&driver.udp_send_to(udp, Vec::new(), addr)),
      }
    }
    _ => return None,
  };
  Some((outer, inner))
}

/// Opens and adopts one unbound socket of `ty`.
fn adopt(driver: &LinuxDriver, ty: SockType) -> Option<LinuxSock> {
  let unbound = driver.sock_open(Domain::V4, ty, &SockCfg::new()).ok()?;
  driver.sock_adopt(unbound).ok()
}
