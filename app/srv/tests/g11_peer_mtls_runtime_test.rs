//! Runtime integration tests for G11 inter-node PEM loading, Private/Public
//! split, `PeerRpcSetServer`, `MultiPathRpcClient<PeerRpcConn>`, and mutual TLS rejection.

#![cfg(feature = "quic-mtls")]

#[cfg(feature = "role-obj")]
use core::error::Error as StdError;
use std::{
  cell::Cell,
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

#[cfg(feature = "role-obj")]
use anydb_net::Shutdown;
#[cfg(feature = "role-obj")]
use anydb_obj_server::{ObjPeerConn, PeerObjClient, RemoteOnly};
use anydb_runtime_meta::{NodeDirCfg, ResolvedPeerMtlsCfg};
use anydb_spi_type::NetClass;
#[cfg(feature = "role-obj")]
use anydb_srv::{
  config::{build_cfg_from_dir, configure_cmd},
  role::{CompiledRoleMask, validate_node_roles},
  server::{node::boot_node_obj, peer_mtls::PeerClientDialer},
};
use anydb_srv::{
  error::Error as SrvError,
  server::peer_mtls::{
    DEFAULT_PEER_ALPN, PeerClientEndpoint, PeerListenSplit, PeerTransportCfg, PeerWireMode,
  },
};
#[cfg(feature = "role-obj")]
use clap_args::clap::Command;
use hio::{
  JoinHandle, PlatDriver, Runtime, current_net_core, spawn_local, time::timeout, udp::UdpSock,
};
use hio_quic::EndpointCfg;
use hio_rpc::{
  CallCtx, CallOpts, CallPlan, EcfBlestPathSelector, MsgKind, MultiPathCfg, MultiPathRpcClient,
  NetClass as RpcNetClass, PathMeta, PathSelector, PathSlotView, PathState, PeerRpcConn,
  PeerRpcStream, Plane, PlaneMask, RpcFrame, RpcResult, SchedMode, ServerLimits, StreamRpcHandler,
  write_rpc_frame,
};

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> Self {
    let seq = DIR_SEQ.with(|c| {
      let next = c.get() + 1;
      c.set(next);
      next
    });
    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let path = env::temp_dir().join(format!(
      "anydb-g11-mtls-{tag}-{}-{seq}-{nonce}",
      process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).expect("create temp dir");
    Self(path)
  }

  fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn free_udp_addr() -> SocketAddr {
  let sock = UdpSocket::bind("127.0.0.1:0").expect("bind ephemeral udp");
  sock.local_addr().expect("local addr")
}

fn cli_pem_path(name: &str) -> PathBuf {
  PathBuf::from(env!("CARGO_MANIFEST_DIR"))
    .join("../cli/tests/data")
    .join(name)
}

const SVC_G11: u32 = 77;
const M_ECHO: u32 = 1;

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
struct PeerEcho {
  seq: u32,
  tag: String,
}

#[derive(Clone)]
struct MixedPeerHandler {
  plain_hits: Rc<Cell<u32>>,
  mtls_hits: Rc<Cell<u32>>,
}

impl MixedPeerHandler {
  fn new() -> Self {
    Self {
      plain_hits: Rc::new(Cell::new(0)),
      mtls_hits: Rc::new(Cell::new(0)),
    }
  }
}

impl StreamRpcHandler<PeerRpcStream<PlatDriver>> for MixedPeerHandler {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PeerRpcStream<PlatDriver>,
  ) -> RpcResult<()> {
    if stream.is_plain() {
      self.plain_hits.set(self.plain_hits.get() + 1);
    } else {
      self.mtls_hits.set(self.mtls_hits.get() + 1);
    }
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
  let loopback = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
  let front = Rc::new(UdpSock::bind(current_net_core(), loopback).expect("bind front"));
  let front_addr = front.local_addr().expect("front addr");
  let back = Rc::new(UdpSock::bind(current_net_core(), loopback).expect("bind back"));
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

struct PrivateFirstSelector(EcfBlestPathSelector);

impl PathSelector for PrivateFirstSelector {
  fn select(
    &mut self,
    candidates: &[PathSlotView],
    mode: SchedMode,
    payload_bytes: usize,
    ordered_bulk: bool,
  ) -> Option<usize> {
    let private_cands: Vec<PathSlotView> = candidates
      .iter()
      .copied()
      .filter(|c| c.meta.net_class == RpcNetClass::Private)
      .collect();
    if !private_cands.is_empty() {
      return self
        .0
        .select(&private_cands, mode, payload_bytes, ordered_bulk);
    }
    self.0.select(candidates, mode, payload_bytes, ordered_bulk)
  }

  fn select_hedge(&mut self, primary: usize, candidates: &[PathSlotView]) -> Option<usize> {
    self.0.select_hedge(primary, candidates)
  }
}

#[test]
fn pem_load_split_and_strict_public_validation() {
  let tmp = TempDir::new("pem-cfg");
  let ca_path = tmp.path().join("ca.pem");
  let cert_path = tmp.path().join("node.pem");
  let key_path = tmp.path().join("node.key");
  fs::write(&ca_path, hio_fixture::LOCALHOST_CERT_PEM).expect("write ca pem");
  fs::write(&cert_path, hio_fixture::LOCALHOST_CERT_PEM).expect("write cert pem");
  fs::write(&key_path, hio_fixture::KEY_PEM).expect("write key pem");

  let private_addr = free_udp_addr();
  let public_addr = free_udp_addr();
  let nt = format!(
    concat!(
      "node_id: 1\n",
      "peer_listen_li:\n",
      "  - {priv}\n",
      "  - {pub}\n",
      "advertise_endpoint_li:\n",
      "  - addr: {priv}\n",
      "    net_class: private\n",
      "  - addr: {pub}\n",
      "    net_class: public\n",
      "tls:\n",
      "  peer_ca_cert: {ca}\n",
      "  peer_cert: {cert}\n",
      "  peer_key: {key}\n",
    ),
    priv = private_addr,
    pub = public_addr,
    ca = ca_path.display(),
    cert = cert_path.display(),
    key = key_path.display(),
  );
  let node: NodeDirCfg = serde_nt::from_str(&nt).expect("parse node.nt");
  let (_, listen_li, ep_set) = node.resolve_peer_endpoints().expect("resolve endpoints");
  let resolved_mtls = node
    .resolve_peer_mtls(true)
    .expect("resolve peer mtls")
    .expect("some resolved mtls");

  let cfg = PeerTransportCfg::from_resolved(0, Some(&resolved_mtls), DEFAULT_PEER_ALPN)
    .expect("load PEM credentials");
  assert!(cfg.has_mtls());
  assert_eq!(
    cfg.wire_mode_for(NetClass::Private, true).expect("private"),
    PeerWireMode::PlainCrc32c
  );
  assert_eq!(
    cfg.wire_mode_for(NetClass::Public, true).expect("public"),
    PeerWireMode::MtlsAead
  );

  let split = cfg
    .split_listen_addrs(&listen_li, ep_set.as_ref(), true)
    .expect("split listen addrs");
  assert_eq!(split.plain_addrs, vec![private_addr]);
  assert_eq!(split.mtls_addrs, vec![public_addr]);

  // Without mTLS credentials, strict_public rejects NetClass::Public while non-strict keeps compat.
  let plain_only = PeerTransportCfg::from_resolved(0, None, DEFAULT_PEER_ALPN).expect("no mtls");
  assert!(!plain_only.has_mtls());
  assert!(matches!(
    plain_only.split_listen_addrs(&listen_li, ep_set.as_ref(), true),
    Err(SrvError::Invalid(_))
  ));
  let compat_split = plain_only
    .split_listen_addrs(&listen_li, ep_set.as_ref(), false)
    .expect("compat split");
  assert_eq!(compat_split.plain_addrs, vec![private_addr, public_addr]);
  assert!(compat_split.mtls_addrs.is_empty());

  // Corrupt PEM file is rejected with Error::Invalid.
  let bad_cert_path = tmp.path().join("bad.pem");
  fs::write(&bad_cert_path, "not a pem certificate").expect("write bad pem");
  let mut bad_creds = resolved_mtls.clone();
  bad_creds.peer_cert = bad_cert_path;
  assert!(matches!(
    PeerTransportCfg::from_resolved(0, Some(&bad_creds), DEFAULT_PEER_ALPN),
    Err(SrvError::Invalid(_))
  ));
}

#[test]
fn runtime_mixed_plain_mtls_multipath_and_cert_rejection() {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(Box::pin(async {
    let tmp = TempDir::new("runtime");
    let ca_path = tmp.path().join("ca.pem");
    let cert_path = tmp.path().join("node.pem");
    let key_path = tmp.path().join("node.key");
    fs::write(&ca_path, hio_fixture::LOCALHOST_CERT_PEM).expect("write ca pem");
    fs::write(&cert_path, hio_fixture::LOCALHOST_CERT_PEM).expect("write cert pem");
    fs::write(&key_path, hio_fixture::KEY_PEM).expect("write key pem");

    let node: NodeDirCfg = serde_nt::from_str(&format!(
      concat!(
        "node_id: 2\n",
        "tls:\n",
        "  peer_ca_cert: {ca}\n",
        "  peer_cert: {cert}\n",
        "  peer_key: {key}\n",
      ),
      ca = ca_path.display(),
      cert = cert_path.display(),
      key = key_path.display(),
    ))
    .expect("parse node cfg");
    let creds = node
      .resolve_peer_mtls(false)
      .expect("resolve mtls")
      .expect("mtls creds");

    let transport = PeerTransportCfg::from_resolved(0, Some(&creds), DEFAULT_PEER_ALPN)
      .expect("load transport cfg")
      .with_endpoint_cfg(EndpointCfg::default().with_drain_ms(50));

    let loopback = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let split = PeerListenSplit {
      plain_addrs: vec![loopback],
      mtls_addrs: vec![loopback],
    };
    let srv = Rc::new(
      transport
        .bind_peer_server(current_net_core(), &split, ServerLimits::default())
        .expect("bind PeerRpcSetServer"),
    );
    let plain_srv_addr = srv.plain_addr_li().expect("plain addrs")[0];
    let mtls_srv_addr = srv.mtls_addr_li().expect("mtls addrs")[0];

    let handler = MixedPeerHandler::new();
    let srv_run = Rc::clone(&srv);
    let srv_handler = handler.clone();
    let _srv_task = spawn_local(async move {
      let _ = srv_run.serve(srv_handler).await;
    });

    // 1. Valid client dials Plain (via blackhole proxy) and mTLS (directly) into one MultiPathRpcClient.
    let proxy = spawn_blackhole_proxy(plain_srv_addr);
    let client_ep = PeerClientEndpoint::new(current_net_core(), transport);
    let plain_conn: PeerRpcConn<PlatDriver> = timeout(
      Duration::from_secs(5),
      client_ep.connect(proxy.front_addr, NetClass::Private, "localhost", true),
    )
    .await
    .expect("plain connect timeout")
    .expect("plain connect");
    assert!(plain_conn.is_plain());

    let mtls_conn: PeerRpcConn<PlatDriver> = timeout(
      Duration::from_secs(5),
      client_ep.connect(mtls_srv_addr, NetClass::Public, "localhost", true),
    )
    .await
    .expect("mtls connect timeout")
    .expect("mtls connect");
    assert!(mtls_conn.is_mtls());

    let mp_cfg = MultiPathCfg {
      fail_threshold: 1,
      circuit_base_backoff: Duration::from_millis(80),
      ..MultiPathCfg::default()
    };
    let mp = MultiPathRpcClient::new(mp_cfg, PrivateFirstSelector(EcfBlestPathSelector::new()));
    mp.add_path(
      PathMeta::new(proxy.front_addr)
        .with_net_class(RpcNetClass::Private)
        .with_planes(PlaneMask::ALL)
        .with_nic_group(1)
        .with_weight(10),
      plain_conn,
    )
    .expect("add plain slot");
    mp.add_path(
      PathMeta::new(mtls_srv_addr)
        .with_net_class(RpcNetClass::Public)
        .with_planes(PlaneMask::ALL)
        .with_nic_group(2)
        .with_weight(10),
      mtls_conn,
    )
    .expect("add mtls slot");

    // Probe while both links are healthy; PrivateFirstSelector pins traffic to Plain first.
    let first_resp: PeerEcho = mp
      .unary_with_plan(
        CallPlan::new(Plane::Data).with_mode(SchedMode::LowestRtt),
        SVC_G11,
        M_ECHO,
        &PeerEcho {
          seq: 1,
          tag: String::from("probe-1"),
        },
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await
      .expect("initial mixed multipath RPC");
    assert_eq!(first_resp.seq, 1);
    assert!(
      handler.plain_hits.get() >= 1,
      "initial call must hit PeerRpcConn::Plain before blackhole failover"
    );

    // Blackhole Plain slot -> MultiPathRpcClient attempts Plain, trips CircuitOpen, and fails over to mTLS.
    proxy.active.set(false);
    let plain_before = handler.plain_hits.get();
    let mtls_before = handler.mtls_hits.get();
    let failover_resp: PeerEcho = mp
      .unary_with_plan(
        CallPlan::new(Plane::Data).with_mode(SchedMode::LowestRtt),
        SVC_G11,
        M_ECHO,
        &PeerEcho {
          seq: 2,
          tag: String::from("failover-mtls"),
        },
        CallOpts::default()
          .with_timeout(Duration::from_millis(800))
          .with_idem_key(2),
      )
      .await
      .expect("failover to PeerRpcConn::Mtls");
    assert_eq!(failover_resp.seq, 2);
    assert_eq!(failover_resp.tag, "failover-mtls");
    assert_eq!(handler.plain_hits.get(), plain_before);
    assert!(handler.mtls_hits.get() > mtls_before);

    let views = mp.slot_views(Plane::Data);
    let plain_view = views
      .iter()
      .find(|v| v.meta.addr == proxy.front_addr)
      .expect("plain slot view");
    let mtls_view = views
      .iter()
      .find(|v| v.meta.addr == mtls_srv_addr)
      .expect("mtls slot view");
    assert_eq!(plain_view.state, PathState::CircuitOpen);
    assert_eq!(mtls_view.state, PathState::ActiveFresh);

    // 2. Untrusted client PEM certificate (cli/tests/data/tls_cert.pem) is rejected by server mTLS CA.
    let untrusted_client_transport = PeerTransportCfg::from_resolved(
      1,
      Some(&ResolvedPeerMtlsCfg {
        peer_ca_cert: ca_path.clone(),
        peer_cert: cli_pem_path("tls_cert.pem"),
        peer_key: cli_pem_path("tls_key.pem"),
      }),
      DEFAULT_PEER_ALPN,
    )
    .expect("load untrusted client transport")
    .with_endpoint_cfg(EndpointCfg::default().with_drain_ms(50));
    let untrusted_ep = PeerClientEndpoint::new(current_net_core(), untrusted_client_transport);
    let untrusted_res = timeout(
      Duration::from_secs(3),
      untrusted_ep.connect(mtls_srv_addr, NetClass::Public, "localhost", true),
    )
    .await;
    assert!(
      matches!(untrusted_res, Ok(Err(SrvError::Server(_)))),
      "untrusted client PEM cert must fail mTLS handshake: {:?}",
      untrusted_res
        .as_ref()
        .map(|r| r
          .as_ref()
          .map(|conn| if conn.is_plain() { "plain" } else { "mtls" }))
    );

    // 3. Wrong CA root on client (tls_other_ca_cert.pem) rejects server certificate.
    let wrong_ca_transport = PeerTransportCfg::from_resolved(
      2,
      Some(&ResolvedPeerMtlsCfg {
        peer_ca_cert: cli_pem_path("tls_other_ca_cert.pem"),
        peer_cert: cert_path,
        peer_key: key_path,
      }),
      DEFAULT_PEER_ALPN,
    )
    .expect("load wrong CA transport")
    .with_endpoint_cfg(EndpointCfg::default().with_drain_ms(50));
    let wrong_ca_ep = PeerClientEndpoint::new(current_net_core(), wrong_ca_transport);
    let wrong_ca_res = timeout(
      Duration::from_secs(3),
      wrong_ca_ep.connect(mtls_srv_addr, NetClass::Public, "localhost", true),
    )
    .await;
    assert!(
      matches!(wrong_ca_res, Ok(Err(SrvError::Server(_)))),
      "wrong CA root must reject server PEM cert: {:?}",
      wrong_ca_res
        .as_ref()
        .map(|r| r
          .as_ref()
          .map(|conn| if conn.is_plain() { "plain" } else { "mtls" }))
    );

    srv.shutdown().await;
  }));
}

#[cfg(feature = "role-obj")]
fn reserve_two_udp_ports() -> Result<(SocketAddr, SocketAddr, UdpSocket), Box<dyn StdError>> {
  let lo = IpAddr::V4(Ipv4Addr::LOCALHOST);
  for _ in 0..64 {
    let sock_base = UdpSocket::bind(SocketAddr::new(lo, 0))?;
    let base_port = sock_base.local_addr()?.port();
    if base_port == u16::MAX {
      continue;
    }
    let obj_addr = SocketAddr::new(lo, base_port + 1);
    if UdpSocket::bind(obj_addr).is_ok() {
      return Ok((SocketAddr::new(lo, base_port), obj_addr, sock_base));
    }
  }
  Err("failed to reserve two consecutive UDP ports".into())
}

#[cfg(all(feature = "quic-mtls", feature = "role-obj"))]
#[test]
fn role_obj_peer_mtls_binds_base_plus_one_and_serves_rpc() -> Result<(), Box<dyn StdError>> {
  let tmp = TempDir::new("obj-offset");
  let data_dir = tmp.path().join("data");
  fs::create_dir_all(&data_dir)?;
  let ca_path = tmp.path().join("ca.pem");
  let cert_path = tmp.path().join("node.pem");
  let key_path = tmp.path().join("node.key");
  fs::write(&ca_path, hio_fixture::LOCALHOST_CERT_PEM)?;
  fs::write(&cert_path, hio_fixture::LOCALHOST_CERT_PEM)?;
  fs::write(&key_path, hio_fixture::KEY_PEM)?;

  let (base_addr, obj_addr, held_base_sock) = reserve_two_udp_ports()?;
  fs::write(
    tmp.path().join("node.nt"),
    format!(
      concat!(
        "node_id: 1\n",
        "worker_core_cnt: 1\n",
        "data_dir: {data}\n",
        "peer_listen: {base}\n",
        "advertise_endpoint_li:\n",
        "  - addr: {base}\n",
        "    net_class: public\n",
        "tls:\n",
        "  peer_ca_cert: {ca}\n",
        "  peer_cert: {cert}\n",
        "  peer_key: {key}\n",
      ),
      data = data_dir.display(),
      base = base_addr,
      ca = ca_path.display(),
      cert = cert_path.display(),
      key = key_path.display(),
    ),
  )?;

  let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from([
    "anydbd",
    "--roles",
    "obj",
    "--pg-enabled",
    "false",
    "--admin-listen",
    "127.0.0.1:0",
  ])?;
  let cfg = build_cfg_from_dir(&matches, tmp.path())?;
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;

  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    // Hold `base_addr` occupied so binding `obj_rpc` on `base` would fail immediately.
    let (_obj_store, handles) = boot_node_obj(&cfg, roles, 0, &stop).await?;

    let transport =
      PeerTransportCfg::from_resolved(1, cfg.dir_services.peer_mtls.as_ref(), DEFAULT_PEER_ALPN)?
        .with_endpoint_cfg(EndpointCfg::default().with_drain_ms(50));
    let client_ep = Rc::new(PeerClientEndpoint::new(current_net_core(), transport));
    let conn = timeout(
      Duration::from_secs(5),
      client_ep.connect(obj_addr, NetClass::Public, "localhost", true),
    )
    .await
    .map_err(|_| "mtls connect to obj port base+1 timed out")??;
    assert!(conn.is_mtls(), "obj port base+1 must negotiate mTLS");

    let dialer = Rc::new(PeerClientDialer::new(Rc::clone(&client_ep), true));
    let path_meta = PathMeta::new(obj_addr)
      .with_net_class(RpcNetClass::Public)
      .with_planes(PlaneMask::BULK);
    let peer_conn = Rc::new(
      ObjPeerConn::<PlatDriver, PeerRpcConn<PlatDriver>>::with_dialer_bulk_conns(
        dialer,
        vec![(path_meta, conn)],
      )?,
    );
    let cli =
      PeerObjClient::<PlatDriver, RemoteOnly, PeerRpcConn<PlatDriver>>::remote_conn_pool_reconnect(
        peer_conn,
        Duration::from_secs(3),
      );
    let desc = cli.describe_drives().await?;
    assert_eq!(desc.drive_li.len(), 1);

    let untrusted_transport = PeerTransportCfg::from_resolved(
      2,
      Some(&ResolvedPeerMtlsCfg {
        peer_ca_cert: ca_path.clone(),
        peer_cert: cli_pem_path("tls_cert.pem"),
        peer_key: cli_pem_path("tls_key.pem"),
      }),
      DEFAULT_PEER_ALPN,
    )?
    .with_endpoint_cfg(EndpointCfg::default().with_drain_ms(50));
    let untrusted_ep = PeerClientEndpoint::new(current_net_core(), untrusted_transport);
    let untrusted_res = timeout(
      Duration::from_secs(3),
      untrusted_ep.connect(obj_addr, NetClass::Public, "localhost", true),
    )
    .await;
    assert!(
      matches!(untrusted_res, Ok(Err(SrvError::Server(_)))),
      "untrusted peer cert must fail mTLS handshake on obj port base+1"
    );

    drop(held_base_sock);
    stop.trigger();
    for h in handles {
      h.await
        .map_err(|err| format!("obj listener join: {err}"))??;
    }
    Ok::<(), Box<dyn StdError>>(())
  }))?;
  Ok(())
}
