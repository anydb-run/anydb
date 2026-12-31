use core::{future::Future, pin::Pin, time::Duration};
use std::{
  fs,
  io::{Error as IoError, Read, Result as IoResult, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
  path::{Path, PathBuf},
  rc::Rc,
  thread::{JoinHandle, sleep as std_sleep},
};

use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_base::TimeoutCeiling;
use anydb_cli::{cfg::SslMode, wire::ClientCfg};
use anydb_net::Shutdown;
use anydb_pg_engine::{AnyDbConfig, EngineCtx, SharedEngineCfg};
use anydb_pg_proto::ServerSecret;
use anydb_spi_kv::{KvErr, KvStore, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  error::Result as SrvResult,
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    kv_adapter::NodeKvBackend,
    node_kv::boot_node_kv,
    node_topo::{M_SHARD_DRAIN, SVC_TOPO, ShardCtrlReq, ShardCtrlResp, ShardDrainReq},
  },
};
use anydb_tenant::TenantPlane;
use clap_args::clap::Command;
use hio::{Runtime, current_net_core, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

#[path = "../support/socket_dir.rs"]
mod socket_dir;
pub(super) use socket_dir::unique_dir;

pub(super) fn free_tcp_addr() -> SocketAddr {
  TcpListener::bind("127.0.0.1:0")
    .expect("bind tcp")
    .local_addr()
    .expect("tcp addr")
}

pub(super) fn free_peer_block() -> SocketAddr {
  for _ in 0..32 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr().expect("u0").port();
      if base < 65000
        && let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1))
        && let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2))
      {
        drop((u0, u1, u2));
        return SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base);
      }
    }
  }
  panic!("failed to reserve 3 consecutive UDP ports")
}

pub(super) fn base_daemon_cfg(dir: &Path) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  cfg
}

pub(super) struct StorageCfgOpts<'a> {
  pub(super) node_id: u32,
  pub(super) dir: &'a Path,
  pub(super) peer_base: SocketAddr,
  pub(super) peers: Vec<(u32, SocketAddr)>,
  pub(super) learner: bool,
  pub(super) init_shards: Option<Vec<u64>>,
  pub(super) kv_seeds: Vec<SocketAddr>,
  pub(super) obj_peers: Vec<SocketAddr>,
  pub(super) uds_path: Option<PathBuf>,
}

pub(super) fn storage_cfg(opts: StorageCfgOpts<'_>) -> DaemonCfg {
  let mut cfg = base_daemon_cfg(opts.dir);
  cfg.engine.shared.node_id = Some(opts.node_id);
  cfg.admin_listen = free_tcp_addr();
  cfg.admin_uds = opts.uds_path;
  cfg.node.enabled_role_li = if opts.obj_peers.is_empty() {
    vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus]
  } else {
    vec![NodeRole::Kv, NodeRole::Consensus]
  };
  cfg.node.cluster_id = Some(1);
  cfg.node.peer_listen = Some(opts.peer_base);
  cfg.node.consensus_peer_li = opts.peers;
  cfg.node.consensus_learner = opts.learner;
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = opts.init_shards;
  cfg.node.kv_peer_li = opts.kv_seeds;
  cfg.node.obj_peer_li = opts.obj_peers;
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

pub(super) struct QueryOnlySqlCfgOpts<'a> {
  pub(super) node_id: u32,
  pub(super) conf_dir: &'a Path,
  pub(super) pg_addr: SocketAddr,
  pub(super) admin_addr: SocketAddr,
  pub(super) kv_seeds: Vec<SocketAddr>,
  pub(super) obj_peers: Vec<SocketAddr>,
  pub(super) consensus_peers: Vec<(u32, SocketAddr)>,
}

pub(super) fn query_only_sql_cfg(opts: QueryOnlySqlCfgOpts<'_>) -> DaemonCfg {
  let mut cfg = base_daemon_cfg(opts.conf_dir);
  cfg.engine.shared.node_id = Some(opts.node_id);
  cfg.engine.shared.data_dir = None;
  cfg.admin_listen = opts.admin_addr;
  cfg.node.enabled_role_li = vec![NodeRole::Sql];
  cfg.node.kv_peer_li = opts.kv_seeds;
  cfg.node.obj_peer_li = opts.obj_peers;
  cfg.node.consensus_peer_li = opts.consensus_peers;
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = true;
    pg.plain_listen = opts.pg_addr;
  }
  cfg
}

pub(super) fn http_req(addr: SocketAddr, req: &str) -> IoResult<String> {
  let mut s = TcpStream::connect(addr)?;
  s.set_read_timeout(Some(Duration::from_secs(10)))?;
  s.write_all(req.as_bytes())?;
  let mut out = String::new();
  s.read_to_string(&mut out)?;
  Ok(out)
}

pub(super) fn wait_healthz_status(addr: SocketAddr, want_prefix: &str, tries: usize) -> bool {
  for _ in 0..tries {
    if let Ok(r) = http_req(
      addr,
      &format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"),
    ) && r.starts_with(want_prefix)
    {
      return true;
    }
    std_sleep(Duration::from_millis(50));
  }
  false
}

pub(super) type NodeJoin = JoinHandle<SrvResult<()>>;

pub(super) fn send_uds_init(
  sock: &Path,
  h1: NodeJoin,
  h2: NodeJoin,
) -> (NodeJoin, NodeJoin, String) {
  let mut conn = None;
  for _ in 0..480 {
    if h1.is_finished() {
      panic!(
        "storage node 1 exited before admin UDS init: {:?}",
        h1.join()
      );
    }
    if h2.is_finished() {
      panic!(
        "storage node 2 exited before admin UDS init: {:?}",
        h2.join()
      );
    }
    if let Ok(s) = StdUnixStream::connect(sock) {
      conn = Some(s);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let mut stream = conn.expect("connect admin UDS");
  stream
    .set_read_timeout(Some(Duration::from_secs(12)))
    .expect("timeout");
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  stream.read_exact(&mut hdr).expect("read challenge hdr");
  let ch_len = decode_uds_frame_len(hdr).expect("decode challenge len");
  let mut ch_buf = vec![0u8; ch_len];
  stream.read_exact(&mut ch_buf).expect("read challenge");
  let _parsed: AdminUdsChallenge = decode_uds_payload(&ch_buf).expect("decode challenge");
  let frame = encode_uds_frame(&AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  })
  .expect("encode init");
  stream.write_all(&frame).expect("write init");
  stream.flush().expect("flush init");
  stream.read_exact(&mut hdr).expect("read resp hdr");
  let resp_len = decode_uds_frame_len(hdr).expect("decode resp len");
  let mut resp_buf = vec![0u8; resp_len];
  stream.read_exact(&mut resp_buf).expect("read resp");
  let parsed: AdminUdsResponse = decode_uds_payload(&resp_buf).expect("decode resp");
  assert!(parsed.ok, "init failed: {:?}", parsed.message);
  (h1, h2, parsed.api_token.expect("init root api token"))
}

pub(super) fn seed_default_pg_org_via_remote_kv(
  kv_seeds: Vec<SocketAddr>,
  consensus_peers: Vec<(u32, SocketAddr)>,
) {
  let dir = unique_dir("seed_pg");
  let mut cli_cfg = base_daemon_cfg(&dir);
  cli_cfg.engine.shared.node_id = Some(99);
  cli_cfg.engine.shared.data_dir = None;
  cli_cfg.node.enabled_role_li = vec![NodeRole::Sql];
  cli_cfg.node.kv_peer_li = kv_seeds;
  cli_cfg.node.consensus_peer_li = consensus_peers;
  if let Some(pg) = cli_cfg
    .engine_li
    .iter_mut()
    .find(|e| e.kind == EngineId::PG)
  {
    pg.enabled = true;
  }
  let roles = validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("roles");
  Runtime::new().expect("rt seed").block_on(Box::pin(async {
    let stop = Shutdown::new();
    let boot_fut: Pin<Box<dyn Future<Output = _>>> =
      Box::pin(boot_node_kv(&cli_cfg, roles, 99, 0, None, &stop));
    let (kv_opt, hs) = boot_fut.await.expect("remote kv for seeding");
    let kv = kv_opt.expect("kv backend");
    let plane = Rc::new(TenantPlane::new(kv.clone()).expect("tenant plane"));
    let engine = Rc::new(
      EngineCtx::from_backend_with_plane(
        kv,
        plane,
        &AnyDbConfig {
          shared: SharedEngineCfg {
            node_id: Some(99),
            ..SharedEngineCfg::default()
          },
          ..AnyDbConfig::default()
        },
      )
      .expect("engine ctx"),
    );
    let seed_fut: Pin<Box<dyn Future<Output = _>>> =
      Box::pin(engine.seed("default", "anydb", "anydb", TimeoutCeiling::default()));
    let (_org, _db, mut role) = seed_fut.await.expect("seed default org/db/role");
    role.scram_verifier = Some(
      ServerSecret::from_password(b"secret", b"anydb-salt", 4096)
        .expect("scram")
        .encode()
        .into_bytes(),
    );
    let alter_fut: Pin<Box<dyn Future<Output = _>>> = Box::pin(engine.alter_role(&role));
    alter_fut.await.expect("set scram password");
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  }));
  let _ = fs::remove_dir_all(&dir);
}

pub(super) fn shard_ctrl_rpc(
  target_kv: SocketAddr,
  method_id: u32,
  shard_id: u64,
) -> ShardCtrlResp {
  assert_ne!(
    method_id, M_SHARD_DRAIN,
    "fenced drain must use shard_drain_rpc"
  );
  Runtime::new()
    .expect("rt shard ctrl")
    .block_on(Box::pin(async {
      let ep = PlainEndpoint::bind(
        current_net_core(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        PlainCfg::new(DcidRoute::new(0, 12)),
      )
      .expect("ep");
      let rpc = RpcClient::new(ep.connect(target_kv).await.expect("connect target kv"));
      rpc
        .unary_with_opts(
          SVC_TOPO,
          method_id,
          &ShardCtrlReq { shard_id },
          CallOpts::default().with_timeout(Duration::from_secs(12)),
        )
        .await
        .expect("shard ctrl rpc")
    }))
}

/// Sends a fenced drain whose expected owner and epoch the caller froze at initiation (`IF158`).
pub(super) fn shard_drain_rpc(target_kv: SocketAddr, req: &ShardDrainReq) -> ShardCtrlResp {
  Runtime::new()
    .expect("rt shard drain")
    .block_on(Box::pin(async {
      let ep = PlainEndpoint::bind(
        current_net_core(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        PlainCfg::new(DcidRoute::new(0, 12)),
      )
      .expect("ep");
      let rpc = RpcClient::new(ep.connect(target_kv).await.expect("connect target kv"));
      rpc
        .unary_with_opts(
          SVC_TOPO,
          M_SHARD_DRAIN,
          req,
          CallOpts::default().with_timeout(Duration::from_secs(12)),
        )
        .await
        .expect("shard drain rpc")
    }))
}

pub(super) fn pg_connect_cfg(port: u16) -> ClientCfg {
  ClientCfg {
    host: String::from("127.0.0.1"),
    port,
    user: String::from("anydb"),
    password: String::from("secret"),
    database: Some(String::from("anydb")),
    org: None,
    keyspace: None,
    application_name: String::from("if43-e2e"),
    ssl: SslMode::Disable,
  }
}

pub(super) fn peer_off(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

pub(super) struct RoleCfgOpts<'a> {
  pub(super) id: u32,
  pub(super) dir: &'a Path,
  pub(super) pb: SocketAddr,
  pub(super) roles: Vec<NodeRole>,
  pub(super) peers: Vec<(u32, SocketAddr)>,
  pub(super) kv_seeds: Vec<SocketAddr>,
  pub(super) obj_peers: Vec<SocketAddr>,
  pub(super) uds: Option<PathBuf>,
}

pub(super) fn role_cfg(opts: RoleCfgOpts<'_>) -> DaemonCfg {
  let mut c = base_daemon_cfg(opts.dir);
  c.engine.shared.node_id = Some(opts.id);
  c.admin_listen = free_tcp_addr();
  c.admin_uds = opts.uds;
  c.node.cluster_id = opts.roles.contains(&NodeRole::Consensus).then_some(1);
  c.node.enabled_role_li = opts.roles;
  c.node.peer_listen = Some(opts.pb);
  c.node.consensus_peer_li = opts.peers;
  c.node.kv_peer_li = opts.kv_seeds;
  c.node.obj_peer_li = opts.obj_peers;
  c.node.shard_count = Some(8);
  if let Some(pg) = c.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  c
}

pub(super) fn query_uds_witness_status(sock: &Path) -> IoResult<AdminUdsResponse> {
  let mut stream = StdUnixStream::connect(sock)?;
  stream.set_read_timeout(Some(Duration::from_secs(12)))?;
  let mut hdr = [0_u8; UDS_FRAME_LEN_PREFIX_BYTE];
  stream.read_exact(&mut hdr)?;
  let ch_len = decode_uds_frame_len(hdr).map_err(|err| IoError::other(err.to_string()))?;
  let mut ch_buf = vec![0_u8; ch_len];
  stream.read_exact(&mut ch_buf)?;
  let _challenge: AdminUdsChallenge =
    decode_uds_payload(&ch_buf).map_err(|err| IoError::other(err.to_string()))?;
  let frame = encode_uds_frame(&AdminUdsRequest::WitnessStatus)
    .map_err(|err| IoError::other(err.to_string()))?;
  stream.write_all(&frame)?;
  stream.flush()?;
  stream.read_exact(&mut hdr)?;
  let resp_len = decode_uds_frame_len(hdr).map_err(|err| IoError::other(err.to_string()))?;
  let mut resp_buf = vec![0_u8; resp_len];
  stream.read_exact(&mut resp_buf)?;
  decode_uds_payload(&resp_buf).map_err(|err| IoError::other(err.to_string()))
}

pub(super) fn wait_witness_uds_ready(sock: &Path, handle: &NodeJoin, tries: usize) {
  for _ in 0..tries {
    assert!(
      !handle.is_finished(),
      "witness exited before admin UDS ready on {}",
      sock.display()
    );
    if let Ok(resp) = query_uds_witness_status(sock)
      && resp.ok
      && resp.message.contains("\"member_li\":[1,2,3]")
    {
      return;
    }
    std_sleep(Duration::from_millis(50));
  }
  panic!("witness {} not ready", sock.display());
}

pub(super) fn assert_witness_members_unchanged(w_uds: &[PathBuf]) {
  for sock in w_uds {
    let resp = query_uds_witness_status(sock).expect("witness status");
    assert!(
      resp.ok && resp.message.contains("\"member_li\":[1,2,3]"),
      "witness member_li mutated on {}: {}",
      sock.display(),
      resp.message
    );
  }
}

pub(super) fn send_uds_init_single(sock: &Path) -> String {
  let mut conn = None;
  for _ in 0..480 {
    if let Ok(s) = StdUnixStream::connect(sock) {
      conn = Some(s);
      break;
    }
    std_sleep(Duration::from_millis(50));
  }
  let mut stream = conn.expect("connect admin UDS");
  stream
    .set_read_timeout(Some(Duration::from_secs(12)))
    .expect("timeout");
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  stream.read_exact(&mut hdr).expect("challenge hdr");
  let ch_len = decode_uds_frame_len(hdr).expect("challenge len");
  let mut ch_buf = vec![0u8; ch_len];
  stream.read_exact(&mut ch_buf).expect("challenge");
  let _parsed: AdminUdsChallenge = decode_uds_payload(&ch_buf).expect("decode challenge");
  let frame = encode_uds_frame(&AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  })
  .expect("enc");
  stream.write_all(&frame).expect("write");
  stream.flush().expect("flush");
  stream.read_exact(&mut hdr).expect("resp hdr");
  let resp_len = decode_uds_frame_len(hdr).expect("resp len");
  let mut resp_buf = vec![0u8; resp_len];
  stream.read_exact(&mut resp_buf).expect("resp");
  let parsed: AdminUdsResponse = decode_uds_payload(&resp_buf).expect("decode resp");
  assert!(parsed.ok, "init failed: {:?}", parsed.message);
  parsed.api_token.expect("init root api token")
}

pub(super) async fn wait_shard_fence_retry(kv: &NodeKvBackend, key: &[u8]) -> Option<ShardFence> {
  for _ in 0..40 {
    if let Ok(f) = kv.shard_fence(key) {
      return Some(f);
    }
    let _ = kv.get(key, None, None).await;
    sleep(Duration::from_millis(50)).await;
  }
  None
}

/// Resolves every write whose outcome was ambiguous against the authoritative owner fence.
pub(super) async fn reconcile_uncertain_writes(
  kv: &NodeKvBackend,
  uncertain: &[(Vec<u8>, Vec<u8>)],
) {
  for (k, v) in uncertain {
    let fence = wait_shard_fence_retry(kv, k)
      .await
      .expect("uncertain fence");
    let res = kv
      .write_batch(
        &[fence],
        &[WriteItem {
          key: k.clone(),
          op: WriteOp::Put(b"if37-aborted-seal".to_vec()),
          cond: WriteCond::IfAbsent,
        }],
        None,
      )
      .await;
    match res {
      Ok(_) => {
        // The ambiguous attempt left no value behind; the seal proves the key stayed absent.
        let got = kv.get(k, None, None).await.expect("read unknown key");
        assert_eq!(
          got,
          Some(b"if37-aborted-seal".to_vec()),
          "aborted uncertain write was not sealed: {k:?}"
        );
      }
      Err(KvErr::AlreadyExists) => {
        // The ambiguous attempt actually committed; the stored payload must match exactly.
        let got = kv.get(k, None, None).await.expect("read committed key");
        assert_eq!(
          got,
          Some(v.clone()),
          "committed uncertain payload mismatch: {k:?}"
        );
      }
      Err(other) => panic!("uncertain write failed to converge for {k:?}: {other:?}"),
    }
  }
}

/// Proves a sampled confirmed key rejects a duplicate conditional insert and keeps its payload.
pub(super) async fn assert_confirmed_no_duplicate(
  kv: &NodeKvBackend,
  confirmed: &[(Vec<u8>, Vec<u8>)],
) {
  let Some((k, v)) = confirmed.last() else {
    return;
  };
  let fence = wait_shard_fence_retry(kv, k)
    .await
    .expect("confirmed fence");
  let res = kv
    .write_batch(
      &[fence],
      &[WriteItem {
        key: k.clone(),
        op: WriteOp::Put(b"if37-duplicate-probe".to_vec()),
        cond: WriteCond::IfAbsent,
      }],
      None,
    )
    .await;
  assert!(
    matches!(res, Err(KvErr::AlreadyExists)),
    "confirmed key accepted a duplicate conditional write: {k:?} -> {res:?}"
  );
  let got = kv.get(k, None, None).await.expect("read confirmed key");
  assert_eq!(
    got,
    Some(v.clone()),
    "confirmed payload changed after duplicate probe: {k:?}"
  );
}
