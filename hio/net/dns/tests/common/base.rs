//! Core mock driver and UDP server helpers shared across DNS integration suites.

use std::{
  cell::Cell,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};

use hio_buf::{LocalBuf, LocalBufMut};
use hio_dns::{AddrList, MAX_PKT_LEN};
use hio_exec::{Executor, JoinHandle};
use hio_mock::{MockDriver, MockSock};
use hio_net::NetCore;
use hio_trait::{Domain, DriverCfg, SockCfg, SockType, UdpDriver};

pub type MockExec = Executor<MockDriver, Rc<MockDriver>>;

pub const TEST_ADDR: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 10);

#[inline]
pub fn addr_list(addr_li: &[IpAddr]) -> AddrList {
  addr_li.iter().copied().collect()
}

pub fn setup() -> (Rc<MockDriver>, MockExec, NetCore<MockDriver>) {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let core = NetCore::new(Rc::clone(&driver));
  (driver, exec, core)
}

pub fn open_sock(core: &NetCore<MockDriver>, ty: SockType) -> MockSock {
  let unbound = core
    .open_unbound(Domain::V4, ty, &SockCfg::new())
    .expect("open unbound socket");
  unbound.adopt(core.driver()).expect("adopt socket")
}

pub fn bind_udp(core: &NetCore<MockDriver>, addr: SocketAddr) -> (MockSock, SocketAddr) {
  let sock = open_sock(core, SockType::Dgram);
  core.driver().udp_bind(&sock, addr).expect("bind datagram");
  let local = core.driver().udp_local_addr(&sock).expect("local address");
  (sock, local)
}

pub fn spawn_udp_server<F>(
  exec: &MockExec,
  driver: Rc<MockDriver>,
  sock: MockSock,
  cnt: Rc<Cell<usize>>,
  answer: F,
) -> JoinHandle<()>
where
  F: Fn(&[u8]) -> Option<Vec<u8>> + 'static,
{
  exec.spawn(async move {
    loop {
      let (res, buf) = driver
        .udp_recv_from(&sock, LocalBufMut::with_cap(MAX_PKT_LEN))
        .await;
      let Ok((n, src)) = res else {
        continue;
      };
      cnt.set(cnt.get() + 1);
      if let Some(pkt) = answer(&buf.as_slice()[..n]) {
        let _ = driver
          .udp_send_to(&sock, LocalBuf::copy_from_slice(&pkt), src)
          .await;
      }
    }
  })
}
