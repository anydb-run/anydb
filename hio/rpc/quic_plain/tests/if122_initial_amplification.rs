//! IF122 regression tests: cancelled `Initial` handshakes must never trigger
//! ping-pong connection amplification on either client-only or server-capable endpoints.

use std::{
  cell::{Cell, RefCell},
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use hio_exec::{Either, Executor, select, sleep};
#[cfg(target_os = "linux")]
use hio_linux::LinuxDriver as PlatDriver;
#[cfg(target_os = "macos")]
use hio_mac::MacDriver as PlatDriver;
use hio_net::NetCore;
use hio_quic_core::{
  dcid::DCID_LEN,
  packet::{EncodeCfg, MIN_PAYLOAD, PacketKind, SAMPLE_LEN, encode_with, header_len},
};
use hio_quic_dcid::DcidRoute;
use hio_quic_plain::{PlainCfg, PlainEndpoint, PlainMode, PlainProtect};
use hio_trait::{
  BufResult, Cap, Domain, DriverCfg, ErrorKind, IoBuf, IoBufMut, IoDriver, IoError, IoResult,
  NetDriver, SockCfg, SockType, UdpBatch, UdpBatchMut, UdpDriver, UdpPktMeta,
};
use hio_udp::UdpSock;
#[cfg(target_os = "windows")]
use hio_win::WinDriver as PlatDriver;

const HELLO_MAGIC: u8 = 0x50;
const HELLO_VER_REMOVED_PARAMS: u8 = 1;
const HELLO_VER_CLIENT: u8 = 2;
const HELLO_VER_SERVER: u8 = 3;

/// Driver wrapper holding outbound datagrams from `hold_src` with `WouldBlock`
/// until disarmed, ensuring `cli_ep.connect` is cancelled before `srv_ep`'s
/// `Initial` reply is delivered on the wire.
struct HoldReplyDriver {
  inner: Rc<PlatDriver>,
  hold_src: Cell<Option<SocketAddr>>,
  armed: Cell<bool>,
}

impl HoldReplyDriver {
  fn new(inner: Rc<PlatDriver>) -> Self {
    Self {
      inner,
      hold_src: Cell::new(None),
      armed: Cell::new(false),
    }
  }

  fn arm_hold(&self, src: SocketAddr) {
    self.hold_src.set(Some(src));
    self.armed.set(true);
  }

  fn disarm_hold(&self) {
    self.armed.set(false);
  }

  fn should_hold(&self, sock: &<PlatDriver as NetDriver>::Sock) -> bool {
    self.armed.get()
      && self
        .hold_src
        .get()
        .is_some_and(|src| self.inner.udp_local_addr(sock).ok() == Some(src))
  }
}

impl IoDriver for HoldReplyDriver {
  type Wake = <PlatDriver as IoDriver>::Wake;
  const CAP: Cap = <PlatDriver as IoDriver>::CAP;

  fn cap(&self) -> Cap {
    self.inner.cap()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.inner.submit_wait(timeout)
  }

  fn reclaim_idle(&self) {
    self.inner.reclaim_idle();
  }

  fn has_dirty_reclaim(&self) -> bool {
    self.inner.has_dirty_reclaim()
  }

  fn raw_poll_handle(&self) -> Option<usize> {
    self.inner.raw_poll_handle()
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

impl NetDriver for HoldReplyDriver {
  type UnboundSock = <PlatDriver as NetDriver>::UnboundSock;
  type Sock = <PlatDriver as NetDriver>::Sock;
  type BufPool = <PlatDriver as NetDriver>::BufPool;
  type ManagedBuf = <PlatDriver as NetDriver>::ManagedBuf;

  fn sock_open(&self, domain: Domain, ty: SockType, cfg: &SockCfg) -> IoResult<Self::UnboundSock> {
    self.inner.sock_open(domain, ty, cfg)
  }

  fn sock_adopt(&self, unbound: Self::UnboundSock) -> IoResult<Self::Sock> {
    self.inner.sock_adopt(unbound)
  }

  fn buf_pool_new(&self, buf_cap: u16, buf_len: u32) -> IoResult<Self::BufPool> {
    self.inner.buf_pool_new(buf_cap, buf_len)
  }

  fn buf_acquire(&self, pool: &Self::BufPool) -> IoResult<Self::ManagedBuf> {
    self.inner.buf_acquire(pool)
  }

  fn sock_close<'a>(&'a self, sock: Self::Sock) -> impl Future<Output = IoResult<()>> + use<'a> {
    self.inner.sock_close(sock)
  }

  fn sock_drop(&self, sock: Self::Sock) {
    self.inner.sock_drop(sock);
  }
}

impl UdpDriver for HoldReplyDriver {
  fn udp_bind(&self, sock: &Self::Sock, addr: SocketAddr) -> IoResult<()> {
    self.inner.udp_bind(sock, addr)
  }

  fn udp_connect(&self, sock: &Self::Sock, addr: SocketAddr) -> IoResult<()> {
    self.inner.udp_connect(sock, addr)
  }

  fn udp_local_addr(&self, sock: &Self::Sock) -> IoResult<SocketAddr> {
    self.inner.udp_local_addr(sock)
  }

  fn set_gro(&self, sock: &Self::Sock, enabled: bool) -> IoResult<()> {
    self.inner.set_gro(sock, enabled)
  }

  fn gso_max_seg(&self, sock: &Self::Sock) -> u16 {
    self.inner.gso_max_seg(sock)
  }

  fn set_tos_ecn(&self, sock: &Self::Sock, tos: u8) -> IoResult<()> {
    self.inner.set_tos_ecn(sock, tos)
  }

  fn udp_recv_from<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<(usize, SocketAddr), B>> + use<'a, B> {
    self.inner.udp_recv_from(sock, buf)
  }

  fn udp_recv_connected<'a, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.udp_recv_connected(sock, buf)
  }

  fn udp_send_to<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    addr: SocketAddr,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let hold = self.should_hold(sock);
    async move {
      if hold {
        return (Err(IoError::new(ErrorKind::WouldBlock)), buf);
      }
      self.inner.udp_send_to(sock, buf, addr).await
    }
  }

  fn udp_recv_batch<'a, B: UdpBatchMut>(
    &'a self,
    sock: &'a Self::Sock,
    batch: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.udp_recv_batch(sock, batch)
  }

  fn udp_send_batch<'a, B: UdpBatch>(
    &'a self,
    sock: &'a Self::Sock,
    batch: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let hold = self.should_hold(sock);
    async move {
      if hold {
        return (Err(IoError::new(ErrorKind::WouldBlock)), batch);
      }
      self.inner.udp_send_batch(sock, batch).await
    }
  }

  fn udp_send_gso<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    addr: SocketAddr,
    seg_size: u16,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let hold = self.should_hold(sock);
    async move {
      if hold {
        return (Err(IoError::new(ErrorKind::WouldBlock)), buf);
      }
      self.inner.udp_send_gso(sock, buf, addr, seg_size).await
    }
  }

  fn try_recv_from(
    &self,
    sock: &Self::Sock,
    buf: &mut [u8],
  ) -> Option<IoResult<(usize, SocketAddr)>> {
    self.inner.try_recv_from(sock, buf)
  }

  fn try_recv_connected(&self, sock: &Self::Sock, buf: &mut [u8]) -> Option<IoResult<usize>> {
    self.inner.try_recv_connected(sock, buf)
  }

  fn try_send_to(
    &self,
    sock: &Self::Sock,
    buf: &[u8],
    addr: SocketAddr,
  ) -> Option<IoResult<usize>> {
    if self.should_hold(sock) {
      return Some(Err(IoError::new(ErrorKind::WouldBlock)));
    }
    self.inner.try_send_to(sock, buf, addr)
  }

  fn try_recv_batch(
    &self,
    sock: &Self::Sock,
    buf_li: &mut [&mut [u8]],
    meta_li: &mut [UdpPktMeta],
  ) -> Option<IoResult<usize>> {
    self.inner.try_recv_batch(sock, buf_li, meta_li)
  }

  fn try_send_batch(
    &self,
    sock: &Self::Sock,
    pkt_li: &[&[u8]],
    addr_li: &[SocketAddr],
  ) -> Option<IoResult<usize>> {
    if self.should_hold(sock) {
      return Some(Err(IoError::new(ErrorKind::WouldBlock)));
    }
    self.inner.try_send_batch(sock, pkt_li, addr_li)
  }

  fn try_send_gso(
    &self,
    sock: &Self::Sock,
    seg_li: &[&[u8]],
    addr: SocketAddr,
    seg_size: u16,
  ) -> Option<IoResult<usize>> {
    if self.should_hold(sock) {
      return Some(Err(IoError::new(ErrorKind::WouldBlock)));
    }
    self.inner.try_send_gso(sock, seg_li, addr, seg_size)
  }
}

thread_local! {
  static CURRENT_NET: RefCell<Option<NetCore<PlatDriver>>> = const { RefCell::new(None) };
}

struct NetGuard(Option<NetCore<PlatDriver>>);

impl Drop for NetGuard {
  fn drop(&mut self) {
    let prev = self.0.take();
    CURRENT_NET.with(|slot| {
      *slot.borrow_mut() = prev;
    });
  }
}

fn run<F: Future>(fut: F) -> F::Output {
  let (driver, _wake) = PlatDriver::new(&DriverCfg::new()).expect("native driver");
  let core = NetCore::new(Rc::clone(&driver));
  let prev = CURRENT_NET.with(|slot| slot.borrow_mut().replace(core));
  let _guard = NetGuard(prev);
  Executor::new(driver).block_on(fut)
}

fn run_with_hold<F, Fut>(f: F) -> Fut::Output
where
  F: FnOnce(Rc<HoldReplyDriver>, NetCore<HoldReplyDriver>) -> Fut,
  Fut: Future,
{
  let (raw, _wake) = PlatDriver::new(&DriverCfg::new()).expect("native driver");
  let drv = Rc::new(HoldReplyDriver::new(raw));
  let core = NetCore::new(Rc::clone(&drv));
  Executor::new(Rc::clone(&drv)).block_on(f(drv, core))
}

fn current_net_core() -> NetCore<PlatDriver> {
  CURRENT_NET.with(|slot| {
    slot
      .borrow()
      .as_ref()
      .expect("current_net_core called outside run")
      .clone()
  })
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn encode_initial(ver: u8, tag: u8) -> Vec<u8> {
  let protect = PlainProtect::new(PlainMode::Crc32c);
  let dcid = [tag; DCID_LEN];
  let scid = [tag ^ 0xa5; DCID_LEN];
  let hello = [HELLO_MAGIC, ver, 0, 0];
  let mut cfg = EncodeCfg {
    kind: PacketKind::Initial,
    dcid: &dcid,
    scid: &scid,
    token: &[],
    pn: 1,
    pn_len: 1,
    pad_to: 0,
  };
  let hlen = header_len(&cfg);
  cfg.pad_to = hlen + 4 + SAMPLE_LEN;
  let mut pkt = Vec::with_capacity(cfg.pad_to.max(hlen + MIN_PAYLOAD) + 8);
  encode_with(&protect, &protect, false, &cfg, &hello, &mut pkt).unwrap();
  pkt
}

async fn assert_cancel_connect_no_amplification(
  drv: Rc<HoldReplyDriver>,
  core: NetCore<HoldReplyDriver>,
  cli_accept_enabled: bool,
) {
  let srv_ep = PlainEndpoint::bind(
    core.clone(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let cli_ep = PlainEndpoint::bind(
    core,
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2))
      .with_mode(PlainMode::Crc32c)
      .with_accept_enabled(cli_accept_enabled),
  )
  .unwrap();
  let srv_addr = srv_ep.local_addr().unwrap();
  drv.arm_hold(srv_addr);

  // Cancel `cli_ep.connect(srv_addr)` the instant `srv_ep` accepts the client
  // `Initial` and queues its server `Initial` reply, before `cli_ep` receives
  // any reply datagram.
  let _srv_conn = match select(srv_ep.accept(), cli_ep.connect(srv_addr)).await {
    Either::Left(res) => res.expect("server accept should succeed"),
    Either::Right(Ok(_)) => {
      panic!("expected server accept to cancel in-flight client connect")
    }
    Either::Right(Err(err)) => {
      panic!("unexpected client connect error before server accept: {err}")
    }
  };
  assert_eq!(cli_ep.tracked_conn_cnt(), 0);
  assert_eq!(cli_ep.stats().rx_datagrams, 0);

  // Release the held server `Initial` reply and drive both event loops for 50ms.
  drv.disarm_hold();
  sleep(Duration::from_millis(50)).await;

  assert!(
    cli_ep.stats().rx_datagrams >= 1,
    "client endpoint must have received server Initial reply"
  );
  assert!(
    srv_ep.tracked_conn_cnt() <= 1,
    "unexpected server amplification: tracked_conn_cnt={}",
    srv_ep.tracked_conn_cnt()
  );
  assert_eq!(cli_ep.tracked_conn_cnt(), 0);
  assert_eq!(srv_ep.stats().rx_conn_rejected, 0);
  assert_eq!(cli_ep.stats().rx_conn_rejected, 0);
}

#[test]
fn if122_cancel_connect_no_amplification_client_only() {
  run_with_hold(|drv, core| assert_cancel_connect_no_amplification(drv, core, false));
}

#[test]
fn if122_cancel_connect_no_amplification_server_capable() {
  run_with_hold(|drv, core| assert_cancel_connect_no_amplification(drv, core, true));
}

#[test]
fn if122_unsolicited_initial_role_and_accept_guards() {
  let default_cfg = PlainCfg::new(DcidRoute::new(0, 0));
  assert!(default_cfg.accept_enabled);
  assert!(!default_cfg.with_accept_enabled(false).accept_enabled);

  run(async {
    let core = current_net_core();
    let srv_ep = PlainEndpoint::bind(
      core.clone(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let cli_ep = PlainEndpoint::bind(
      core.clone(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 2))
        .with_mode(PlainMode::Crc32c)
        .with_accept_enabled(false),
    )
    .unwrap();
    let sock = UdpSock::bind(core, loopback()).unwrap();

    // Server-capable endpoint must ignore unsolicited server-role and removed v1 Initials.
    let _ = sock
      .send_to(
        encode_initial(HELLO_VER_SERVER, 0x33),
        srv_ep.local_addr().unwrap(),
      )
      .await;
    let _ = sock
      .send_to(
        encode_initial(HELLO_VER_REMOVED_PARAMS, 0x34),
        srv_ep.local_addr().unwrap(),
      )
      .await;
    // Client-only endpoint must ignore inbound client or removed v1 Initials.
    let cli_addr = cli_ep.local_addr().unwrap();
    let _ = sock
      .send_to(encode_initial(HELLO_VER_CLIENT, 0x44), cli_addr)
      .await;
    let _ = sock
      .send_to(encode_initial(HELLO_VER_REMOVED_PARAMS, 0x55), cli_addr)
      .await;

    sleep(Duration::from_millis(30)).await;
    assert_eq!(srv_ep.tracked_conn_cnt(), 0);
    assert_eq!(srv_ep.stats().rx_conn_rejected, 0);
    assert_eq!(cli_ep.tracked_conn_cnt(), 0);
    assert_eq!(cli_ep.stats().rx_conn_rejected, 0);
  });
}
