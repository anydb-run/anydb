//! Regression tests for `GV2_16`:
//! 1. `PeerRpcSetServer::shutdown()` symmetrically closes both plaintext and
//!    mTLS listener sets without waiting for long drain windows.
//! 2. `MtlsRpcSetServer::serve` triggers `begin_drain()` when any socket in the
//!    underlying `QuicEndpointSet` suffers a fatal error.

#![cfg(all(feature = "quic-plain", feature = "quic-mtls"))]

use std::{
  cell::{Cell, RefCell},
  fmt,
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
use hio_quic::{ClientCfg, Endpoint, EndpointCfg, QuicEndpointSet, QuicStream, ServerCfg};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainEndpointSet, PlainMode};
use hio_rpc::{
  CallCtx, ConnRpcClient, MsgKind, MtlsRpcSetServer, PeerRpcSetServer, PeerRpcStream, RpcErr,
  RpcFrame, RpcResult, StreamRpcHandler, write_rpc_frame,
};
use hio_signal::ShutdownFlag;
use hio_trait::{
  BufResult, Cap, Domain, DriverCfg, ErrorKind, IoBuf, IoBufMut, IoDriver, IoError, IoResult,
  NetDriver, SockCfg, SockType, UdpBatch, UdpBatchMut, UdpDriver, UdpPktMeta,
};
use hio_udp::UdpSock;
#[cfg(target_os = "windows")]
use hio_win::WinDriver as PlatDriver;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

const ALPN_RPC: &[&[u8]] = &[b"anydb-rpc"];
const SVC_ECHO: u32 = 92;
const M_ECHO: u32 = 1;

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
struct EchoReq {
  seq: u32,
  data: Vec<u8>,
}

#[derive(Clone)]
struct PeerEchoHandler;

impl StreamRpcHandler<PeerRpcStream<PlatDriver>> for PeerEchoHandler {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PeerRpcStream<PlatDriver>,
  ) -> RpcResult<()> {
    write_rpc_frame(
      &mut stream,
      &RpcFrame::new(
        MsgKind::RespOk,
        first.service_id,
        first.method_id,
        first.payload,
      ),
      true,
    )
    .await
  }
}

#[derive(Clone)]
struct MtlsEchoHandler;

impl StreamRpcHandler<QuicStream> for MtlsEchoHandler {
  async fn handle(&self, _ctx: CallCtx, first: RpcFrame, mut stream: QuicStream) -> RpcResult<()> {
    write_rpc_frame(
      &mut stream,
      &RpcFrame::new(
        MsgKind::RespOk,
        first.service_id,
        first.method_id,
        first.payload,
      ),
      true,
    )
    .await
  }
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn dial_status<T, E: fmt::Debug, F: fmt::Display>(res: &Result<Result<T, E>, F>) -> String {
  match res {
    Ok(Ok(_)) => "Ok(Ok(connected))".to_owned(),
    Ok(Err(err)) => format!("Ok(Err({err:?}))"),
    Err(err) => format!("Err({err})"),
  }
}

fn key_der() -> PrivateKeyDer<'static> {
  PrivateKeyDer::from(PrivatePkcs8KeyDer::from(hio_fixture::KEY_DER))
}

fn trusted_cert() -> CertificateDer<'static> {
  CertificateDer::from(hio_fixture::LOCALHOST_CERT_DER)
}

fn mtls_server_cfg(route: DcidRoute, drain_ms: u64) -> ServerCfg {
  let roots = ClientCfg::root_store([trusted_cert()]).expect("client CA roots");
  ServerCfg::mtls(
    EndpointCfg::default()
      .with_identity(route)
      .with_drain_ms(drain_ms),
    roots,
    vec![trusted_cert()],
    key_der(),
    ALPN_RPC,
  )
  .expect("mtls server cfg")
}

fn mtls_client_cfg(route: DcidRoute, handshake_timeout: Duration) -> ClientCfg {
  let roots = ClientCfg::root_store([trusted_cert()]).expect("server CA roots");
  ClientCfg::mtls(
    EndpointCfg::default()
      .with_identity(route)
      .with_handshake_timeout(handshake_timeout)
      .with_drain_ms(50),
    roots,
    vec![trusted_cert()],
    key_der(),
    ALPN_RPC,
  )
  .expect("mtls client cfg")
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
fn gv2_16_peer_rpc_set_server_shutdown_closes_both_plain_and_mtls() {
  let (driver, _wake) = PlatDriver::new(&DriverCfg::new()).expect("native driver");
  let net = NetCore::new(Rc::clone(&driver));
  Executor::new(driver).block_on(Box::pin(async move {
    let plain_set = PlainEndpointSet::bind_all(
      net.clone(),
      &[loopback()],
      PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
    )
    .expect("bind plain set");
    let mtls_set = QuicEndpointSet::bind_all(
      net.clone(),
      &[loopback()],
      mtls_server_cfg(DcidRoute::new(0, 0), 5_000),
    )
    .expect("bind mtls set");

    let srv = Rc::new(PeerRpcSetServer::new(Some(plain_set), Some(mtls_set)));
    let plain_addr = srv.plain_addr_li().expect("plain addrs")[0];
    let mtls_addr = srv.mtls_addr_li().expect("mtls addrs")[0];

    let srv_run = Rc::clone(&srv);
    let srv_task = spawn_local(async move { srv_run.serve(PeerEchoHandler).await });

    let plain_ep = PlainEndpoint::bind(
      net.clone(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
    )
    .expect("bind plain client");
    let plain_conn = timeout(Duration::from_secs(2), plain_ep.connect(plain_addr))
      .await
      .expect("plain connect timeout")
      .expect("plain connect");

    let mtls_cli_ep = Rc::new(
      Endpoint::bind_client(
        net.clone(),
        loopback(),
        mtls_client_cfg(DcidRoute::new(0, 2), Duration::from_secs(2)),
      )
      .expect("bind mtls client"),
    );
    let mtls_flag = ShutdownFlag::new();
    let mtls_cli_task = spawn_local({
      let ep = Rc::clone(&mtls_cli_ep);
      let flag = mtls_flag.clone();
      async move { ep.run(&flag).await }
    });
    let mtls_conn = timeout(
      Duration::from_secs(2),
      mtls_cli_ep.connect(mtls_addr, "localhost"),
    )
    .await
    .expect("mtls connect timeout")
    .expect("mtls connect");

    let req = EchoReq {
      seq: 1,
      data: b"alive".to_vec(),
    };
    let plain_resp: EchoReq = ConnRpcClient::new(plain_conn.clone())
      .unary(SVC_ECHO, M_ECHO, &req, Some(Duration::from_secs(1)))
      .await
      .expect("plain rpc before shutdown");
    assert_eq!(plain_resp, req);

    let mtls_resp: EchoReq = ConnRpcClient::new(mtls_conn.clone())
      .unary(SVC_ECHO, M_ECHO, &req, Some(Duration::from_secs(1)))
      .await
      .expect("mtls rpc before shutdown");
    assert_eq!(mtls_resp, req);

    srv.shutdown().await;
    assert!(srv.is_draining());
    let serve_res = timeout(Duration::from_secs(1), srv_task)
      .await
      .expect("serve exit after shutdown")
      .expect("serve task join");
    assert_eq!(serve_res, Ok(()));

    // Existing plain and mTLS clients must both reject new RPCs once closed by shutdown.
    let plain_after = ConnRpcClient::new(plain_conn)
      .unary::<EchoReq, EchoReq>(SVC_ECHO, M_ECHO, &req, Some(Duration::from_millis(200)))
      .await;
    assert!(plain_after.is_err());

    let mtls_after = ConnRpcClient::new(mtls_conn)
      .unary::<EchoReq, EchoReq>(SVC_ECHO, M_ECHO, &req, Some(Duration::from_millis(200)))
      .await;
    assert!(mtls_after.is_err());

    // Subsequent dials to both plain and mTLS listener sockets must fail.
    let new_plain = timeout(Duration::from_millis(150), plain_ep.connect(plain_addr)).await;
    assert!(
      !matches!(new_plain, Ok(Ok(_))),
      "plain listener must stay closed after shutdown: {}",
      dial_status(&new_plain)
    );

    let mtls_dial_ep = Rc::new(
      Endpoint::bind_client(
        net,
        loopback(),
        mtls_client_cfg(DcidRoute::new(0, 3), Duration::from_millis(120)),
      )
      .expect("bind second mtls client"),
    );
    let dial_flag = ShutdownFlag::new();
    let dial_task = spawn_local({
      let ep = Rc::clone(&mtls_dial_ep);
      let flag = dial_flag.clone();
      async move { ep.run(&flag).await }
    });
    let new_mtls = timeout(
      Duration::from_millis(300),
      mtls_dial_ep.connect(mtls_addr, "localhost"),
    )
    .await;
    assert!(
      !matches!(new_mtls, Ok(Ok(_))),
      "mTLS listener must stay closed after shutdown: {}",
      dial_status(&new_mtls)
    );

    mtls_flag.set();
    dial_flag.set();
    let _ = timeout(Duration::from_secs(1), mtls_cli_task).await;
    let _ = timeout(Duration::from_secs(1), dial_task).await;
  }));
}

#[test]
fn gv2_16_mtls_rpc_set_server_serve_fatal_err_triggers_begin_drain() {
  let (driver, _wake) = PlatDriver::new(&DriverCfg::new()).expect("native driver");
  let fault = Rc::new(FaultSetDriver::new(Rc::clone(&driver)));
  let fault_core = NetCore::new(Rc::clone(&fault));
  let plain_core = NetCore::new(Rc::clone(&driver));

  Executor::new(driver).block_on(Box::pin(async move {
    let sock0 = UdpSock::bind(fault_core.clone(), loopback()).expect("bind sock0");
    let sock1 = UdpSock::bind(fault_core, loopback()).expect("bind sock1");
    let addr0 = sock0.local_addr().expect("addr0");
    let addr1 = sock1.local_addr().expect("addr1");

    fault.arm(addr0, 24);
    let set = QuicEndpointSet::from_socks(
      vec![sock0, sock1],
      mtls_server_cfg(DcidRoute::new(0, 0), 50),
      16,
    )
    .expect("QuicEndpointSet");
    let srv = Rc::new(MtlsRpcSetServer::new(set));
    assert!(!srv.is_draining());

    let serve_res = timeout(Duration::from_secs(2), srv.serve(MtlsEchoHandler))
      .await
      .expect("MtlsRpcSetServer::serve must wake on fatal socket error");
    assert!(
      matches!(serve_res, Err(RpcErr::Transport(_))),
      "expected transport error from serve, got {serve_res:?}"
    );
    assert!(
      srv.is_draining(),
      "MtlsRpcSetServer::serve must cascade begin_drain on fatal accept error"
    );

    sleep(Duration::from_millis(10)).await;
    let cli_ep = Rc::new(
      Endpoint::bind_client(
        plain_core,
        loopback(),
        mtls_client_cfg(DcidRoute::new(0, 4), Duration::from_millis(120)),
      )
      .expect("bind client"),
    );
    let stop = ShutdownFlag::new();
    let cli_task = spawn_local({
      let ep = Rc::clone(&cli_ep);
      let flag = stop.clone();
      async move { ep.run(&flag).await }
    });
    let dial = timeout(
      Duration::from_millis(300),
      cli_ep.connect(addr1, "localhost"),
    )
    .await;
    assert!(
      !matches!(dial, Ok(Ok(_))),
      "remaining address must be draining after fatal error on sibling socket: {}",
      dial_status(&dial)
    );
    stop.set();
    let _ = timeout(Duration::from_secs(1), cli_task).await;
  }));
}
