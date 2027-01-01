//! Integration tests for unified `PeerRpcConn::Plain` + `PeerRpcConn::Mtls`
//! multi-path scheduling, mTLS mutual certificate authentication, invalid
//! certificate rejection, `QuicConn::is_peer_draining`, and `QuicStream::reset_watch`.

use std::{
  cell::{Cell, RefCell},
  fmt,
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use hio_exec::{Executor, JoinHandle, sleep, spawn_local, timeout};
#[cfg(target_os = "linux")]
use hio_linux::LinuxDriver as PlatDriver;
#[cfg(target_os = "macos")]
use hio_mac::MacDriver as PlatDriver;
use hio_net::NetCore;
use hio_quic::{
  ClientCfg, Endpoint, EndpointCfg, QuicConn, QuicEndpointSet, QuicStream, ServerCfg,
};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainEndpointSet, PlainMode};
use hio_rpc::{
  AbortSource, CallCtx, CallOpts, CallPlan, ConnRpcClient, EcfBlestPathSelector, MsgKind,
  MtlsRpcSetServer, MultiPathCfg, MultiPathRpcClient, NetClass, PathMeta, PeerRpcConn,
  PeerRpcSetServer, PeerRpcStream, Plane, PlaneMask, RpcErr, RpcFrame, RpcResult, SchedMode,
  ServerLimits, StreamRpcHandler, write_rpc_frame,
};
use hio_signal::ShutdownFlag;
use hio_trait::DriverCfg;
use hio_udp::UdpSock;
#[cfg(target_os = "windows")]
use hio_win::WinDriver as PlatDriver;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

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
  Executor::new(driver).block_on(Box::pin(fut))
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

fn dial_status<T, E: fmt::Debug, F: fmt::Display>(res: &Result<Result<T, E>, F>) -> String {
  match res {
    Ok(Ok(_)) => "Ok(Ok(connected))".to_owned(),
    Ok(Err(err)) => format!("Ok(Err({err:?}))"),
    Err(err) => format!("Err({err})"),
  }
}

const ALPN_RPC: &[&[u8]] = &[b"anydb-rpc"];
const SVC_PEER: u32 = 42;
const M_ECHO: u32 = 1;
const M_SLOW_WAIT_CANCEL: u32 = 2;

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
struct EchoReq {
  seq: u32,
  data: Vec<u8>,
}

#[derive(Clone)]
struct UnifiedEchoHandler {
  plain_hits: Rc<Cell<u32>>,
  mtls_hits: Rc<Cell<u32>>,
  canceled_hits: Rc<Cell<u32>>,
}

impl UnifiedEchoHandler {
  fn new() -> Self {
    Self {
      plain_hits: Rc::new(Cell::new(0)),
      mtls_hits: Rc::new(Cell::new(0)),
      canceled_hits: Rc::new(Cell::new(0)),
    }
  }
}

impl StreamRpcHandler<PeerRpcStream<PlatDriver>> for UnifiedEchoHandler {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: PeerRpcStream<PlatDriver>,
  ) -> RpcResult<()> {
    if stream.is_plain() {
      self.plain_hits.set(self.plain_hits.get() + 1);
    } else {
      self.mtls_hits.set(self.mtls_hits.get() + 1);
    }
    match (first.service_id, first.method_id) {
      (SVC_PEER, M_ECHO) => {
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
      (SVC_PEER, M_SLOW_WAIT_CANCEL) => {
        ctx.cancelled().await;
        self.canceled_hits.set(self.canceled_hits.get() + 1);
        Ok(())
      }
      _ => Ok(()),
    }
  }
}

#[derive(Clone)]
struct MtlsOnlyHandler;

impl StreamRpcHandler<QuicStream> for MtlsOnlyHandler {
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

struct BlackholeProxy {
  front_addr: SocketAddr,
  active: Rc<Cell<bool>>,
  tasks: Vec<JoinHandle<()>>,
}

impl Drop for BlackholeProxy {
  fn drop(&mut self) {
    for t in self.tasks.drain(..) {
      t.abort();
    }
  }
}

fn spawn_blackhole_proxy(target: SocketAddr) -> BlackholeProxy {
  let front = Rc::new(UdpSock::bind(current_net_core(), loopback()).expect("bind front"));
  let front_addr = front.local_addr().expect("front addr");
  let back = Rc::new(UdpSock::bind(current_net_core(), loopback()).expect("bind back"));
  let active = Rc::new(Cell::new(true));
  let client_addr = Rc::new(Cell::new(None::<SocketAddr>));

  let f1 = Rc::clone(&front);
  let b1 = Rc::clone(&back);
  let a1 = Rc::clone(&active);
  let ca1 = Rc::clone(&client_addr);
  let t1 = spawn_local(async move {
    let mut buf = vec![0_u8; 4096];
    loop {
      let Ok((res, ret)) = timeout(Duration::from_millis(20), f1.recv_from(buf)).await else {
        buf = vec![0_u8; 4096];
        continue;
      };
      buf = ret;
      let Ok((n, from)) = res else {
        break;
      };
      ca1.set(Some(from));
      if a1.get() {
        let _ = b1.send_to(buf[..n].to_vec(), target).await;
      }
    }
  });

  let f2 = Rc::clone(&front);
  let b2 = Rc::clone(&back);
  let a2 = Rc::clone(&active);
  let ca2 = Rc::clone(&client_addr);
  let t2 = spawn_local(async move {
    let mut buf = vec![0_u8; 4096];
    loop {
      let Ok((res, ret)) = timeout(Duration::from_millis(20), b2.recv_from(buf)).await else {
        buf = vec![0_u8; 4096];
        continue;
      };
      buf = ret;
      let Ok((n, _)) = res else {
        break;
      };
      if a2.get()
        && let Some(c) = ca2.get()
      {
        let _ = f2.send_to(buf[..n].to_vec(), c).await;
      }
    }
  });

  BlackholeProxy {
    front_addr,
    active,
    tasks: vec![t1, t2],
  }
}

fn key_der() -> PrivateKeyDer<'static> {
  PrivateKeyDer::from(PrivatePkcs8KeyDer::from(hio_fixture::KEY_DER))
}

fn trusted_cert() -> CertificateDer<'static> {
  CertificateDer::from(hio_fixture::LOCALHOST_CERT_DER)
}

fn untrusted_key_der() -> PrivateKeyDer<'static> {
  PrivateKeyDer::from(PrivatePkcs8KeyDer::from(hio_fixture::UNTRUSTED_KEY_DER))
}

fn untrusted_cert() -> CertificateDer<'static> {
  CertificateDer::from(hio_fixture::UNTRUSTED_CERT_DER)
}

fn mtls_server_cfg(route: DcidRoute) -> ServerCfg {
  let roots = ClientCfg::root_store([trusted_cert()]).expect("server client CA roots");
  ServerCfg::mtls(
    EndpointCfg::default()
      .with_identity(route)
      .with_drain_ms(50),
    roots,
    vec![trusted_cert()],
    key_der(),
    ALPN_RPC,
  )
  .expect("mtls server cfg")
}

fn mtls_client_cfg(route: DcidRoute) -> ClientCfg {
  let roots = ClientCfg::root_store([trusted_cert()]).expect("client server CA roots");
  ClientCfg::mtls(
    EndpointCfg::default()
      .with_identity(route)
      .with_drain_ms(50),
    roots,
    vec![trusted_cert()],
    key_der(),
    ALPN_RPC,
  )
  .expect("mtls client cfg")
}

#[test]
fn mtls_mutual_auth_and_invalid_cert_rejection() {
  run(async {
    let quic_set = QuicEndpointSet::bind_all(
      current_net_core(),
      &[loopback(), loopback()],
      mtls_server_cfg(DcidRoute::new(0, 0)),
    )
    .expect("bind QuicEndpointSet");
    let srv_addrs = quic_set.local_addr_li().expect("local addrs");
    assert_eq!(srv_addrs.len(), 2);

    let srv = Rc::new(MtlsRpcSetServer::new(quic_set));
    let srv_run = Rc::clone(&srv);
    let _srv_task = spawn_local(async move {
      let _ = srv_run.serve(MtlsOnlyHandler).await;
    });

    // 1. Valid mTLS client succeeds on both bound listener addresses.
    let valid_sock = UdpSock::bind(current_net_core(), loopback()).expect("valid client sock");
    let valid_ep = Rc::new(
      Endpoint::client(valid_sock, mtls_client_cfg(DcidRoute::new(0, 1)))
        .expect("valid mTLS endpoint"),
    );
    let valid_flag = ShutdownFlag::new();
    let valid_task = spawn_local({
      let ep = Rc::clone(&valid_ep);
      let flag = valid_flag.clone();
      async move { ep.run(&flag).await }
    });
    let conn = timeout(
      Duration::from_secs(5),
      valid_ep.connect(srv_addrs[1], "localhost"),
    )
    .await
    .expect("mTLS connect timeout")
    .expect("valid mTLS handshake must succeed");
    let client = ConnRpcClient::new(conn.clone());
    let resp: EchoReq = client
      .unary(
        SVC_PEER,
        M_ECHO,
        &EchoReq {
          seq: 7,
          data: b"mtls-ok".to_vec(),
        },
        Some(Duration::from_secs(2)),
      )
      .await
      .expect("mTLS unary RPC");
    assert_eq!(resp.seq, 7);
    assert_eq!(resp.data, b"mtls-ok");

    // 2. Client presenting an untrusted certificate is rejected by server CA verifier.
    let bad_cert_cfg = ClientCfg::mtls(
      EndpointCfg::default().with_drain_ms(50),
      ClientCfg::root_store([trusted_cert()]).expect("roots"),
      vec![untrusted_cert()],
      untrusted_key_der(),
      ALPN_RPC,
    )
    .expect("bad client cfg");
    let bad_sock = UdpSock::bind(current_net_core(), loopback()).expect("bad client sock");
    let bad_ep = Rc::new(Endpoint::client(bad_sock, bad_cert_cfg).expect("bad client ep"));
    let bad_flag = ShutdownFlag::new();
    let bad_task = spawn_local({
      let ep = Rc::clone(&bad_ep);
      let flag = bad_flag.clone();
      async move { ep.run(&flag).await }
    });
    let bad_res = timeout(
      Duration::from_secs(3),
      bad_ep.connect(srv_addrs[0], "localhost"),
    )
    .await;
    assert!(
      matches!(bad_res, Ok(Err(_))),
      "untrusted client certificate must be rejected during mTLS handshake: {}",
      dial_status(&bad_res)
    );
    bad_flag.set();
    let _ = bad_task.await;

    // 3. Client presenting no certificate is rejected by server mTLS policy.
    let anon_cfg = ClientCfg::tls(
      EndpointCfg::default().with_drain_ms(50),
      ClientCfg::root_store([trusted_cert()]).expect("roots"),
      ALPN_RPC,
    )
    .expect("anon cfg");
    let anon_sock = UdpSock::bind(current_net_core(), loopback()).expect("anon sock");
    let anon_ep = Rc::new(Endpoint::client(anon_sock, anon_cfg).expect("anon ep"));
    let anon_flag = ShutdownFlag::new();
    let anon_task = spawn_local({
      let ep = Rc::clone(&anon_ep);
      let flag = anon_flag.clone();
      async move { ep.run(&flag).await }
    });
    let anon_res = timeout(
      Duration::from_secs(3),
      anon_ep.connect(srv_addrs[0], "localhost"),
    )
    .await;
    assert!(
      matches!(anon_res, Ok(Err(_))),
      "client without certificate must be rejected by mTLS server: {}",
      dial_status(&anon_res)
    );
    anon_flag.set();
    let _ = anon_task.await;

    // 4. Client with mismatched server CA store rejects server certificate.
    let wrong_ca_cfg = ClientCfg::mtls(
      EndpointCfg::default().with_drain_ms(50),
      ClientCfg::root_store([untrusted_cert()]).expect("wrong CA"),
      vec![trusted_cert()],
      key_der(),
      ALPN_RPC,
    )
    .expect("wrong ca cfg");
    let wrong_sock = UdpSock::bind(current_net_core(), loopback()).expect("wrong ca sock");
    let wrong_ep = Rc::new(Endpoint::client(wrong_sock, wrong_ca_cfg).expect("wrong ca ep"));
    let wrong_flag = ShutdownFlag::new();
    let wrong_task = spawn_local({
      let ep = Rc::clone(&wrong_ep);
      let flag = wrong_flag.clone();
      async move { ep.run(&flag).await }
    });
    let wrong_res = timeout(
      Duration::from_secs(3),
      wrong_ep.connect(srv_addrs[0], "localhost"),
    )
    .await;
    assert!(
      matches!(wrong_res, Ok(Err(_))),
      "untrusted server certificate must be rejected by client CA verifier: {}",
      dial_status(&wrong_res)
    );
    wrong_flag.set();
    let _ = wrong_task.await;

    let _ = conn.close(0, b"done");
    valid_flag.set();
    let _ = valid_task.await;
    srv.shutdown().await;
  });
}

#[test]
fn mixed_plain_and_mtls_multipath_failover_and_peer_drain() {
  run(async {
    // 1. Unified server listening concurrently on PlainEndpointSet + QuicEndpointSet.
    let plain_set = PlainEndpointSet::bind_all(
      current_net_core(),
      &[loopback()],
      PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
    )
    .expect("bind PlainEndpointSet");
    let mtls_set = QuicEndpointSet::bind_all(
      current_net_core(),
      &[loopback()],
      mtls_server_cfg(DcidRoute::new(0, 0)),
    )
    .expect("bind QuicEndpointSet");

    let srv = Rc::new(PeerRpcSetServer::with_limits(
      Some(plain_set),
      Some(mtls_set),
      ServerLimits::default(),
    ));
    let plain_addr = srv.plain_addr_li().expect("plain addrs")[0];
    let mtls_addr = srv.mtls_addr_li().expect("mtls addrs")[0];

    let handler = UnifiedEchoHandler::new();
    let srv_run = Rc::clone(&srv);
    let srv_handler = handler.clone();
    let _srv_task = spawn_local(async move {
      let _ = srv_run.serve(srv_handler).await;
    });

    // 2. Dial both Plain (through blackhole proxy) and mTLS connections.
    let plain_proxy = spawn_blackhole_proxy(plain_addr);
    let plain_cli_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
    )
    .expect("plain client ep");
    let plain_conn = timeout(
      Duration::from_secs(5),
      plain_cli_ep.connect(plain_proxy.front_addr),
    )
    .await
    .expect("plain connect timeout")
    .expect("plain connect");

    let mtls_cli_sock = UdpSock::bind(current_net_core(), loopback()).expect("mtls client sock");
    let mtls_cli_ep = Rc::new(
      Endpoint::client(mtls_cli_sock, mtls_client_cfg(DcidRoute::new(0, 2)))
        .expect("mtls client ep"),
    );
    let mtls_cli_flag = ShutdownFlag::new();
    let mtls_cli_task = spawn_local({
      let ep = Rc::clone(&mtls_cli_ep);
      let flag = mtls_cli_flag.clone();
      async move { ep.run(&flag).await }
    });
    let mtls_conn: QuicConn = timeout(
      Duration::from_secs(5),
      mtls_cli_ep.connect(mtls_addr, "localhost"),
    )
    .await
    .expect("mtls connect timeout")
    .expect("mtls connect");

    // 3. Register both PeerRpcConn::Plain and PeerRpcConn::Mtls into one MultiPathRpcClient.
    let mp_cfg = MultiPathCfg {
      fail_threshold: 1,
      circuit_base_backoff: Duration::from_millis(80),
      ..MultiPathCfg::default()
    };
    let mp = MultiPathRpcClient::new(mp_cfg, EcfBlestPathSelector::new());
    mp.add_path(
      PathMeta::new(plain_proxy.front_addr)
        .with_net_class(NetClass::Private)
        .with_planes(PlaneMask::ALL)
        .with_nic_group(1)
        .with_weight(10),
      PeerRpcConn::Plain(plain_conn.clone()),
    )
    .expect("add plain path");
    mp.add_path(
      PathMeta::new(mtls_addr)
        .with_net_class(NetClass::Public)
        .with_planes(PlaneMask::ALL)
        .with_nic_group(2)
        .with_weight(10),
      PeerRpcConn::Mtls(mtls_conn.clone()),
    )
    .expect("add mtls path");

    // Probe both slots directly via single-slot clients and verify mixed handler execution.
    let direct_plain: EchoReq = ConnRpcClient::new(PeerRpcConn::Plain(plain_conn.clone()))
      .unary(
        SVC_PEER,
        M_ECHO,
        &EchoReq {
          seq: 1,
          data: b"via-plain".to_vec(),
        },
        Some(Duration::from_secs(2)),
      )
      .await
      .expect("direct plain RPC");
    assert_eq!(direct_plain.data, b"via-plain");

    let direct_mtls: EchoReq =
      ConnRpcClient::new(PeerRpcConn::<PlatDriver>::Mtls(mtls_conn.clone()))
        .unary(
          SVC_PEER,
          M_ECHO,
          &EchoReq {
            seq: 2,
            data: b"via-mtls".to_vec(),
          },
          Some(Duration::from_secs(2)),
        )
        .await
        .expect("direct mtls RPC");
    assert_eq!(direct_mtls.data, b"via-mtls");
    assert!(handler.plain_hits.get() >= 1);
    assert!(handler.mtls_hits.get() >= 1);

    // 4. Blackhole the Plain path -> MultiPathRpcClient must fail over to PeerRpcConn::Mtls!
    plain_proxy.active.set(false);
    let mtls_before = handler.mtls_hits.get();
    let failover_resp: EchoReq = mp
      .unary_with_plan(
        CallPlan::new(Plane::Data).with_mode(SchedMode::LowestRtt),
        SVC_PEER,
        M_ECHO,
        &EchoReq {
          seq: 3,
          data: b"failover-to-mtls".to_vec(),
        },
        CallOpts::default()
          .with_timeout(Duration::from_millis(500))
          .with_idem_key(3),
      )
      .await
      .expect("multipath failover from Plain to mTLS");
    assert_eq!(failover_resp.seq, 3);
    assert_eq!(failover_resp.data, b"failover-to-mtls");
    assert!(handler.mtls_hits.get() > mtls_before);

    // 5. Verify QuicStream::reset_watch cancels slow server handler when client aborts.
    let abort = AbortSource::new();
    let tok = abort.token();
    let slow_cli = ConnRpcClient::new(PeerRpcConn::<PlatDriver>::Mtls(mtls_conn.clone()));
    let slow_task = spawn_local(async move {
      slow_cli
        .unary_with_opts::<EchoReq, EchoReq>(
          SVC_PEER,
          M_SLOW_WAIT_CANCEL,
          &EchoReq {
            seq: 4,
            data: Vec::new(),
          },
          CallOpts::default()
            .with_timeout(Duration::from_secs(5))
            .with_cancel(tok),
        )
        .await
    });
    sleep(Duration::from_millis(40)).await;
    abort.abort();
    let slow_res = timeout(Duration::from_secs(2), slow_task)
      .await
      .expect("slow cancel join")
      .expect("slow task");
    assert_eq!(slow_res, Err(RpcErr::Canceled));
    sleep(Duration::from_millis(60)).await;
    assert_eq!(handler.canceled_hits.get(), 1);

    // 6. Verify QuicConn::is_peer_draining propagates on remote close.
    assert!(!mtls_conn.is_peer_draining());
    let plain_end = plain_conn.close();
    plain_end.await;
    srv.begin_drain();
    // Wait briefly for drain deadline (50ms) to send CONNECTION_CLOSE to mtls_conn.
    sleep(Duration::from_millis(120)).await;
    assert!(mtls_conn.is_peer_draining());
    assert!(mtls_conn.is_closed());

    mtls_cli_flag.set();
    let _ = mtls_cli_task.await;
    srv.shutdown().await;
  });
}
