//! Regression tests for `GV6_68`:
//! A single peer whose path MTU falls below `MIN_MAX_UDP` (triggering `EMSGSIZE`)
//! must abort only that peer's connections without cascading shutdown to healthy
//! peers, `Endpoint::run`, or `QuicEndpointSet`.

#![cfg(not(miri))]

use std::{
  cell::{Cell, RefCell},
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use hio_exec::{Executor, sleep, spawn_local, timeout};
#[cfg(target_os = "linux")]
use hio_linux::LinuxDriver as PlatDriver;
#[cfg(target_os = "macos")]
use hio_mac::MacDriver as PlatDriver;
use hio_net::NetCore;
use hio_quic::{ClientCfg, Endpoint, EndpointCfg, QuicEndpointSet, ServerCfg};
use hio_signal::ShutdownFlag;
use hio_trait::{
  BufResult, Cap, Domain, DriverCfg, ErrorKind, IoBuf, IoBufMut, IoDriver, IoError, IoResult,
  NetDriver, SockCfg, SockType, UdpBatch, UdpBatchMut, UdpDriver, UdpPktMeta,
};
use hio_udp::UdpSock;
#[cfg(target_os = "windows")]
use hio_win::WinDriver as PlatDriver;
use rustls::{
  RootCertStore,
  pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
};

const ALPN: &[u8] = b"anydb-rpc";

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn build_cfgs(ep_cfg: EndpointCfg) -> (ClientCfg, ServerCfg) {
  let cert = CertificateDer::from(hio_fixture::LOCALHOST_CERT_DER);
  let key = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(hio_fixture::KEY_DER));
  let mut roots = RootCertStore::empty();
  roots.add(cert.clone()).expect("trust anchor");
  let client = ClientCfg::tls(ep_cfg.clone(), roots, &[ALPN]).expect("client cfg");
  let server = ServerCfg::tls(ep_cfg, vec![cert], key, &[ALPN]).expect("server cfg");
  (client, server)
}

struct PeerEmsgsizeDriver {
  inner: Rc<PlatDriver>,
  bad_peer: RefCell<Option<SocketAddr>>,
  injected: Cell<u32>,
}

impl PeerEmsgsizeDriver {
  fn new(inner: Rc<PlatDriver>) -> Self {
    Self {
      inner,
      bad_peer: RefCell::new(None),
      injected: Cell::new(0),
    }
  }

  fn fault_peer(&self, addr: SocketAddr) {
    *self.bad_peer.borrow_mut() = Some(addr);
  }

  fn is_faulty_peer(&self, addr: SocketAddr) -> bool {
    let hit = *self.bad_peer.borrow() == Some(addr);
    if hit {
      self.injected.set(self.injected.get() + 1);
    }
    hit
  }
}

impl IoDriver for PeerEmsgsizeDriver {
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

impl NetDriver for PeerEmsgsizeDriver {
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

impl UdpDriver for PeerEmsgsizeDriver {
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
    let fault = self.is_faulty_peer(addr);
    async move {
      if fault {
        return (Err(IoError::new(ErrorKind::MessageTooLong)), buf);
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
    let fault = batch
      .pkt_meta_li()
      .first()
      .is_some_and(|meta| self.is_faulty_peer(meta.addr));
    async move {
      if fault {
        return (Err(IoError::new(ErrorKind::MessageTooLong)), batch);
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
    let fault = self.is_faulty_peer(addr);
    async move {
      if fault {
        return (Err(IoError::new(ErrorKind::MessageTooLong)), buf);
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
    if self.is_faulty_peer(addr) {
      return Some(Err(IoError::new(ErrorKind::MessageTooLong)));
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
    pkt_li: &[(&[u8], SocketAddr)],
  ) -> Option<IoResult<usize>> {
    if pkt_li
      .first()
      .is_some_and(|(_, addr)| self.is_faulty_peer(*addr))
    {
      return Some(Err(IoError::new(ErrorKind::MessageTooLong)));
    }
    self.inner.try_send_batch(sock, pkt_li)
  }

  fn try_send_gso(
    &self,
    sock: &Self::Sock,
    buf: &[u8],
    addr: SocketAddr,
    seg_size: u16,
  ) -> Option<IoResult<usize>> {
    if self.is_faulty_peer(addr) {
      return Some(Err(IoError::new(ErrorKind::MessageTooLong)));
    }
    self.inner.try_send_gso(sock, buf, addr, seg_size)
  }
}

#[test]
fn peer_emsgsize_below_min_udp_aborts_only_faulty_peer_without_stopping_set() {
  let (raw_drv, _wake) = PlatDriver::new(&DriverCfg::new()).expect("native driver");
  let drv = Rc::new(PeerEmsgsizeDriver::new(raw_drv));
  let core = NetCore::new(Rc::clone(&drv));
  let ep_cfg = EndpointCfg::default().with_drain_ms(50);
  let (cli_cfg, srv_cfg) = build_cfgs(ep_cfg);

  Executor::new(Rc::clone(&drv)).block_on(async {
    let sock_a = UdpSock::bind(core.clone(), loopback()).expect("sock_a");
    let sock_b = UdpSock::bind(core.clone(), loopback()).expect("sock_b");
    let srv_set = Rc::new(QuicEndpointSet::from_socks(vec![sock_a, sock_b], srv_cfg).expect("set"));
    let srv_addrs = srv_set.local_addr_li().expect("addrs");

    let cli_ep_a = Rc::new(
      Endpoint::client(
        UdpSock::bind(core.clone(), loopback()).expect("cli_a"),
        cli_cfg.clone(),
      )
      .expect("cli_ep_a"),
    );
    let cli_ep_b = Rc::new(
      Endpoint::client(
        UdpSock::bind(core.clone(), loopback()).expect("cli_b"),
        cli_cfg,
      )
      .expect("cli_ep_b"),
    );
    let cli_b_addr = cli_ep_b.local_addr().expect("cli_b_addr");

    let stop = Rc::new(ShutdownFlag::new());
    let cli_a_task = {
      let cli_ep_a = Rc::clone(&cli_ep_a);
      let stop = Rc::clone(&stop);
      spawn_local(async move { cli_ep_a.run(&stop).await })
    };
    let cli_b_task = {
      let cli_ep_b = Rc::clone(&cli_ep_b);
      let stop = Rc::clone(&stop);
      spawn_local(async move { cli_ep_b.run(&stop).await })
    };

    // Establish healthy connection A and doomed connection B.
    let conn_a = timeout(
      Duration::from_secs(3),
      cli_ep_a.connect(srv_addrs[0], "localhost"),
    )
    .await
    .expect("connect A timeout")
    .expect("connect A");
    let srv_a = timeout(Duration::from_secs(3), srv_set.accept())
      .await
      .expect("accept A timeout")
      .expect("accept A");

    let conn_b = timeout(
      Duration::from_secs(3),
      cli_ep_b.connect(srv_addrs[1], "localhost"),
    )
    .await
    .expect("connect B timeout")
    .expect("connect B");
    let srv_b = timeout(Duration::from_secs(3), srv_set.accept())
      .await
      .expect("accept B timeout")
      .expect("accept B");

    // Inject EMSGSIZE on all sends to peer B so `shrink_peer` reaches MIN_MAX_UDP and aborts B.
    drv.fault_peer(cli_b_addr);
    let b_stream = srv_b.open_bidi().await.expect("open B stream");
    b_stream.send(b"drop-me").await.expect("queue send to B");
    sleep(Duration::from_millis(80)).await;

    assert!(
      drv.injected.get() >= 1,
      "EMSGSIZE must have fired for peer B"
    );
    assert!(
      !srv_set.is_draining(),
      "single-peer EMSGSIZE must not drain QuicEndpointSet"
    );
    assert!(
      srv_b.is_closed(),
      "faulty peer B connection must be aborted"
    );

    // Healthy peer A must keep exchanging stream data uninterrupted.
    let a_cli_stream = conn_a.open_bidi().await.expect("open A stream");
    a_cli_stream.send(b"still-healthy").await.expect("send A");
    let a_srv_stream = timeout(Duration::from_secs(2), srv_a.accept_bidi())
      .await
      .expect("accept A stream timeout")
      .expect("accept A stream");
    let mut buf = [0_u8; 32];
    let n = timeout(Duration::from_secs(2), a_srv_stream.recv(&mut buf))
      .await
      .expect("recv A timeout")
      .expect("recv A");
    assert_eq!(&buf[..n], b"still-healthy");

    drop((conn_b, b_stream));
    stop.set();
    srv_set.close_now();
    let _ = timeout(Duration::from_secs(2), cli_a_task).await;
    let _ = timeout(Duration::from_secs(2), cli_b_task).await;
  });
}
