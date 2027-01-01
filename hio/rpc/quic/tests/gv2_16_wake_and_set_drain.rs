//! Regression tests for `GV2_16`:
//! 1. `poll_transmit` errors that abort an open connection wake waiters within
//!    a single event-loop turn instead of stalling for `drain_ms`.
//! 2. A fatal socket error on any member of `QuicEndpointSet` cascades drain
//!    state across all remaining addresses in the set.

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
use hio_quic::{ClientCfg, Endpoint, EndpointCfg, Error, QuicEndpointSet, ServerCfg};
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

struct FaultSetDriver {
  inner: Rc<PlatDriver>,
  target_addr: RefCell<Option<SocketAddr>>,
  inject_left: Cell<u32>,
}

impl FaultSetDriver {
  fn new(inner: Rc<PlatDriver>) -> Self {
    Self {
      inner,
      target_addr: RefCell::new(None),
      inject_left: Cell::new(0),
    }
  }

  fn arm(&self, addr: SocketAddr, cnt: u32) {
    *self.target_addr.borrow_mut() = Some(addr);
    self.inject_left.set(cnt);
  }

  fn should_inject(&self, sock: &<PlatDriver as NetDriver>::Sock) -> bool {
    let left = self.inject_left.get();
    if left == 0 {
      return false;
    }
    let Some(target) = *self.target_addr.borrow() else {
      return false;
    };
    if self.inner.udp_local_addr(sock).ok() != Some(target) {
      return false;
    }
    self.inject_left.set(left - 1);
    true
  }
}

impl IoDriver for FaultSetDriver {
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

impl NetDriver for FaultSetDriver {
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

impl UdpDriver for FaultSetDriver {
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
    self.inner.udp_send_to(sock, buf, addr)
  }

  fn udp_recv_batch<'a, B: UdpBatchMut>(
    &'a self,
    sock: &'a Self::Sock,
    batch: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let inject = self.should_inject(sock);
    async move {
      if inject {
        return (Err(IoError::new(ErrorKind::BrokenPipe)), batch);
      }
      self.inner.udp_recv_batch(sock, batch).await
    }
  }

  fn udp_send_batch<'a, B: UdpBatch>(
    &'a self,
    sock: &'a Self::Sock,
    batch: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.udp_send_batch(sock, batch)
  }

  fn udp_send_gso<'a, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    addr: SocketAddr,
    seg_size: u16,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    self.inner.udp_send_gso(sock, buf, addr, seg_size)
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
    self.inner.try_send_to(sock, buf, addr)
  }

  fn try_recv_batch(
    &self,
    sock: &Self::Sock,
    buf_li: &mut [&mut [u8]],
    meta_li: &mut [UdpPktMeta],
  ) -> Option<IoResult<usize>> {
    if self.should_inject(sock) {
      return Some(Err(IoError::new(ErrorKind::BrokenPipe)));
    }
    self.inner.try_recv_batch(sock, buf_li, meta_li)
  }

  fn try_send_batch(
    &self,
    sock: &Self::Sock,
    pkt_li: &[&[u8]],
    addr_li: &[SocketAddr],
  ) -> Option<IoResult<usize>> {
    self.inner.try_send_batch(sock, pkt_li, addr_li)
  }

  fn try_send_gso(
    &self,
    sock: &Self::Sock,
    seg_li: &[&[u8]],
    addr: SocketAddr,
    seg_size: u16,
  ) -> Option<IoResult<usize>> {
    self.inner.try_send_gso(sock, seg_li, addr, seg_size)
  }
}

#[test]
fn gv2_16_quic_endpoint_set_cascades_drain_on_single_socket_fatal_err() {
  let (driver, _wake) = PlatDriver::new(&DriverCfg::new()).expect("native driver");
  let fault = Rc::new(FaultSetDriver::new(Rc::clone(&driver)));
  let fault_core = NetCore::new(Rc::clone(&fault));
  let plain_core = NetCore::new(Rc::clone(&driver));

  Executor::new(driver).block_on(Box::pin(async move {
    let (_client_cfg, server_cfg) = build_cfgs(EndpointCfg::default().with_drain_ms(50));
    let sock0 = UdpSock::bind(fault_core.clone(), loopback()).expect("bind sock0");
    let sock1 = UdpSock::bind(fault_core, loopback()).expect("bind sock1");
    let addr0 = sock0.local_addr().expect("addr0");
    let addr1 = sock1.local_addr().expect("addr1");

    // Inject consecutive recv errors on the first socket only so its `run` task exits fatally.
    fault.arm(addr0, 24);
    let set =
      QuicEndpointSet::from_socks(vec![sock0, sock1], server_cfg, 16).expect("QuicEndpointSet");
    assert!(!set.is_draining());

    let accept_res = timeout(Duration::from_secs(2), set.accept())
      .await
      .expect("set.accept must wake promptly on fatal socket error");
    // `QuicConn` does not implement `Debug`, so assert on the error value only.
    let Err(err) = accept_res else {
      panic!("expected fatal Io error from set.accept, got Ok");
    };
    assert!(
      matches!(err, Error::Io(_)),
      "expected fatal Io error from set.accept, got {err:?}"
    );
    assert!(
      set.is_draining(),
      "fatal error on sock0 must cascade draining state across the entire QuicEndpointSet"
    );

    // Yield one tick so sibling endpoint loop reacts to ShutdownFlag and drains `addr1`.
    sleep(Duration::from_millis(10)).await;
    let (cli_cfg, _) = build_cfgs(
      EndpointCfg::default()
        .with_handshake_timeout(Duration::from_millis(150))
        .with_drain_ms(20),
    );
    let client =
      Rc::new(Endpoint::bind_client(plain_core, loopback(), cli_cfg).expect("bind client"));
    let stop = ShutdownFlag::new();
    let cli_task = spawn_local({
      let ep = Rc::clone(&client);
      let flag = stop.clone();
      async move { ep.run(&flag).await }
    });
    let dial = timeout(Duration::from_secs(1), client.connect(addr1, "localhost"))
      .await
      .expect("dial timeout");
    assert!(
      dial.is_err(),
      "surviving address must reject new handshakes once cascade drain begins"
    );
    stop.set();
    let _ = timeout(Duration::from_secs(1), cli_task).await;
  }));
}

#[cfg(feature = "test-support")]
mod poll_transmit_wake {
  use std::{
    rc::Rc,
    time::{Duration, Instant},
  };

  use hio_exec::{Executor, spawn_local, timeout, yield_now};
  #[cfg(target_os = "linux")]
  use hio_linux::LinuxDriver as PlatDriver;
  #[cfg(target_os = "macos")]
  use hio_mac::MacDriver as PlatDriver;
  use hio_quic::{
    ClientCfg, EndpointCfg,
    conn::{Conn, State},
    crypto::{Side, initial_key_set},
    endpoint::{inner::Inner, wake::ConnEntry},
    packet::SPACE_DATA,
    stream::Stream,
  };
  use hio_trait::DriverCfg;
  #[cfg(target_os = "windows")]
  use hio_win::WinDriver as PlatDriver;
  use rustls::{
    Error as RustlsError, RootCertStore,
    pki_types::CertificateDer,
    quic::{PacketKey, Tag},
  };

  use super::{ALPN, loopback};

  struct FailingPacketKey;

  impl PacketKey for FailingPacketKey {
    fn encrypt_in_place(
      &self,
      _packet_number: u64,
      _header: &[u8],
      _payload: &mut [u8],
    ) -> Result<Tag, RustlsError> {
      Err(RustlsError::EncryptError)
    }

    fn decrypt_in_place<'a>(
      &self,
      _packet_number: u64,
      _header: &[u8],
      _payload: &'a mut [u8],
    ) -> Result<&'a [u8], RustlsError> {
      Err(RustlsError::DecryptError)
    }

    fn tag_len(&self) -> usize {
      16
    }

    fn confidentiality_limit(&self) -> u64 {
      u64::MAX
    }

    fn integrity_limit(&self) -> u64 {
      u64::MAX
    }
  }

  #[test]
  fn gv2_16_poll_transmit_error_wakes_waiter_in_one_cycle() {
    let (driver, _wake) = PlatDriver::new(&DriverCfg::new()).expect("native driver");
    Executor::new(driver).block_on(Box::pin(async move {
      let cert = CertificateDer::from(hio_fixture::LOCALHOST_CERT_DER);
      let mut roots = RootCertStore::empty();
      roots.add(cert).expect("trust anchor");
      let ep_cfg = EndpointCfg::default().with_drain_ms(5_000);
      let client_cfg = ClientCfg::tls(ep_cfg.clone(), roots, &[ALPN]).expect("client cfg");

      let inner = Inner::new(ep_cfg, None, None).expect("inner");
      let now = Instant::now();
      let mut conn =
        Conn::new_client(&client_cfg, loopback(), "localhost", now).expect("client conn");
      let cid = conn.local_cid.clone();
      let mut ks = initial_key_set(&cid, Side::Client).expect("initial key set");
      ks.local_pkt = Box::new(FailingPacketKey);
      conn.key_li[SPACE_DATA] = Some(ks);
      conn.established = true;
      conn.state = State::Established;
      conn.handshake_confirmed = true;
      conn.send_max_data = u64::MAX;
      conn.stream.insert(0, Stream::send_only(0, u64::MAX));
      conn.write_stream(0, b"boom").expect("write stream");

      let entry = ConnEntry::new(conn);
      let notify = Rc::clone(&entry.notify);
      let before_gen = notify.generation();
      inner.borrow_mut().conn.insert(1, entry);

      let waiter = spawn_local({
        let n = Rc::clone(&notify);
        async move {
          n.wait().await;
        }
      });
      yield_now().await;

      let mut out = Vec::new();
      {
        let mut st = inner.borrow_mut();
        st.schedule(1, now);
        st.poll(now, &mut out);
      }

      // Waiter must wake in a single turn (< 20ms), well before the 5s drain_ms.
      timeout(Duration::from_millis(20), waiter)
        .await
        .expect("poll_transmit Err waiter wake timed out")
        .expect("waiter task join");
      assert_ne!(notify.generation(), before_gen);
      let st = inner.borrow();
      let entry = st.conn.get(&1).expect("entry retained while closing");
      assert_eq!(entry.conn.state, State::Closing);
    }));
  }
}
