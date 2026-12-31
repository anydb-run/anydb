use core::{future::Future, time::Duration};
use std::{
  collections::BTreeMap,
  fs,
  io::{Read, Result as IoResult, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  os::unix::net::UnixStream as StdUnixStream,
  path::{Path, PathBuf},
  result::Result as StdResult,
  thread::{Builder as ThreadBuilder, JoinHandle, sleep as std_sleep},
};

use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_cluster_topo::TopoSnapshot;
use anydb_kv_rpc::{KvGetReq, KvGetResp, M_GET, SVC_KV};
use anydb_kv_shard::lease_rpc::{
  LeaseRpcResp, LeaseViewReq, M_LEASE_VIEW, SVC_LEASE, WireLeaseView,
};
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  error::Error as SrvError,
  role::NodeRole,
  server::{
    admin_uds::{AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse},
    kv_adapter::NodeKvBackend,
    node_topo::{
      M_SHARD_ACQUIRE, M_SHARD_DRAIN, SVC_TOPO, ShardCtrlReq, ShardCtrlResp, ShardDrainReq,
      fetch_snapshot_from_seeds,
    },
    run_generic_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
use hio::{Runtime, current_net_core, time::sleep};
use hio_chan::{CloseHandle, mpmc};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient, RpcErr};
use memento_hash::{NodeId as RingNodeId, NodeRing, ShardId as RingShardId};

#[path = "../support/socket_dir.rs"]
mod socket_dir;
pub(super) use socket_dir::unique_dir;

pub(super) fn free_tcp_addr() -> SocketAddr {
  let l = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
  l.local_addr().expect("tcp addr")
}

pub(super) fn free_peer_block() -> SocketAddr {
  for _ in 0..48 {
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
  panic!("failed to allocate 3 consecutive UDP ports")
}

pub(super) fn peer_offset(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

pub(super) fn base_cfg(dir: &Path) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

pub(super) fn witness_cfg(
  id: u32,
  dir: &Path,
  peer_base: SocketAddr,
  peers: Vec<(u32, SocketAddr)>,
  learner: bool,
  shard_count: u32,
) -> DaemonCfg {
  let mut c = base_cfg(dir);
  c.engine.shared.node_id = Some(id);
  c.admin_listen = free_tcp_addr();
  c.admin_uds = Some(dir.join("admin.sock"));
  c.node.enabled_role_li = vec![NodeRole::Consensus];
  c.node.cluster_id = Some(1);
  c.node.peer_listen = Some(peer_base);
  c.node.consensus_peer_li = peers;
  c.node.consensus_learner = learner;
  c.node.shard_count = Some(shard_count);
  c
}

pub(super) struct DataNodeSpec {
  pub(super) witness_peers: Vec<(u32, SocketAddr)>,
  pub(super) kv_seeds: Vec<SocketAddr>,
  pub(super) obj_peers: Vec<SocketAddr>,
  pub(super) shard_count: u32,
  pub(super) uds_path: Option<PathBuf>,
}

pub(super) fn data_cfg(
  id: u32,
  dir: &Path,
  peer_base: SocketAddr,
  spec: DataNodeSpec,
) -> DaemonCfg {
  let mut c = base_cfg(dir);
  c.engine.shared.node_id = Some(id);
  c.admin_listen = free_tcp_addr();
  c.admin_uds = spec.uds_path;
  c.node.enabled_role_li = if spec.obj_peers.is_empty() {
    vec![NodeRole::Obj, NodeRole::Kv]
  } else {
    vec![NodeRole::Kv]
  };
  c.node.peer_listen = Some(peer_base);
  c.node.consensus_peer_li = spec.witness_peers;
  c.node.kv_peer_li = spec.kv_seeds;
  c.node.obj_peer_li = spec.obj_peers;
  c.node.shard_count = Some(spec.shard_count);
  c.node.init_shard_li = None;
  c
}

pub(super) fn compact_cfg(
  dir: &Path,
  kv_peers: Vec<SocketAddr>,
  obj_peers: Vec<SocketAddr>,
) -> DaemonCfg {
  let mut c = base_cfg(dir);
  c.engine.shared.node_id = Some(99);
  c.engine.shared.data_dir = None;
  c.admin_listen = free_tcp_addr();
  c.node.enabled_role_li = vec![NodeRole::Compact];
  c.node.kv_peer_li = kv_peers;
  c.node.obj_peer_li = obj_peers;
  c
}

/// Role bundle for nodes that combine data and consensus roles on one node id.
pub(super) struct NodeRoleSpec {
  pub(super) roles: Vec<NodeRole>,
  pub(super) learner: bool,
  pub(super) init_shards: Option<Vec<u64>>,
}

impl NodeRoleSpec {
  /// Builds a daemon config from this role bundle and `spec`.
  pub(super) fn build(
    &self,
    id: u32,
    dir: &Path,
    peer_base: SocketAddr,
    spec: DataNodeSpec,
  ) -> DaemonCfg {
    node_cfg_with_roles(
      id,
      dir,
      peer_base,
      self.roles.clone(),
      self.learner,
      self.init_shards.clone(),
      spec,
    )
  }
}

pub(super) fn node_cfg_with_roles(
  id: u32,
  dir: &Path,
  peer_base: SocketAddr,
  roles: Vec<NodeRole>,
  learner: bool,
  init_shards: Option<Vec<u64>>,
  spec: DataNodeSpec,
) -> DaemonCfg {
  let mut c = base_cfg(dir);
  c.engine.shared.node_id = Some(id);
  c.admin_listen = free_tcp_addr();
  c.admin_uds = spec.uds_path;
  c.node.cluster_id = roles.contains(&NodeRole::Consensus).then_some(1);
  c.node.enabled_role_li = roles;
  c.node.peer_listen = Some(peer_base);
  c.node.consensus_peer_li = spec.witness_peers;
  c.node.kv_peer_li = spec.kv_seeds;
  c.node.obj_peer_li = spec.obj_peers;
  c.node.consensus_learner = learner;
  c.node.shard_count = Some(spec.shard_count);
  c.node.init_shard_li = init_shards;
  c
}

pub(super) fn data_spec(
  witness_peers: Vec<(u32, SocketAddr)>,
  kv_seeds: Vec<SocketAddr>,
  obj_peers: Vec<SocketAddr>,
  shard_count: u32,
) -> DataNodeSpec {
  DataNodeSpec {
    witness_peers,
    kv_seeds,
    obj_peers,
    shard_count,
    uds_path: None,
  }
}

pub(super) fn http_req(addr: SocketAddr, req: &str) -> IoResult<String> {
  let mut s = TcpStream::connect(addr)?;
  s.set_read_timeout(Some(Duration::from_secs(10)))?;
  s.write_all(req.as_bytes())?;
  let mut buf = String::new();
  s.read_to_string(&mut buf)?;
  Ok(buf)
}

pub(super) fn wait_http_200(addr: SocketAddr, path: &str, tok: &str) -> String {
  let auth = if path.starts_with("/api/v1/") {
    format!("Authorization: Bearer {tok}\r\n")
  } else {
    String::new()
  };
  let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\n{auth}Connection: close\r\n\r\n");
  let mut last = String::new();
  for _ in 0..480 {
    match http_req(addr, &req) {
      Ok(resp) if resp.starts_with("HTTP/1.1 200") => return resp,
      Ok(resp) => last = resp,
      Err(err) => last = err.to_string(),
    }
    std_sleep(Duration::from_millis(50));
  }
  panic!("timed out waiting for HTTP 200 on {addr}{path}: {last}")
}

pub(super) fn wait_healthz(addr: SocketAddr) {
  let _ = wait_http_200(addr, "/healthz", "");
}

pub(super) fn send_witness_uds(sock: &Path, req: &AdminUdsRequest) -> AdminUdsResponse {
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
    .set_read_timeout(Some(Duration::from_secs(15)))
    .expect("timeout");
  let mut hdr = [0u8; UDS_FRAME_LEN_PREFIX_BYTE];
  stream.read_exact(&mut hdr).expect("read challenge hdr");
  let ch_len = decode_uds_frame_len(hdr).expect("decode challenge len");
  let mut ch_buf = vec![0u8; ch_len];
  stream.read_exact(&mut ch_buf).expect("read challenge");
  let _parsed: AdminUdsChallenge = decode_uds_payload(&ch_buf).expect("decode challenge");
  let frame = encode_uds_frame(req).expect("encode admin uds req");
  stream.write_all(&frame).expect("write admin uds req");
  stream.flush().expect("flush admin uds req");
  stream.read_exact(&mut hdr).expect("read resp hdr");
  let resp_len = decode_uds_frame_len(hdr).expect("decode resp len");
  let mut resp_buf = vec![0u8; resp_len];
  stream.read_exact(&mut resp_buf).expect("read resp");
  decode_uds_payload(&resp_buf).expect("decode resp")
}

pub(super) fn send_uds_init(sock: &Path) -> String {
  let parsed = send_witness_uds(
    sock,
    &AdminUdsRequest::Init {
      admin_user: String::from("admin"),
      password: String::from("TestPassw0rd!"),
      engine_mask: u64::MAX,
    },
  );
  assert!(parsed.ok, "init failed: {:?}", parsed.message);
  parsed.api_token.expect("init root api token")
}

pub(super) fn wait_witness_ready(sock: &Path) {
  let req = AdminUdsRequest::WitnessStatus;
  let mut last = String::new();
  for _ in 0..200 {
    let resp = send_witness_uds(sock, &req);
    if resp.ok {
      return;
    }
    last = resp.message;
    std_sleep(Duration::from_millis(50));
  }
  panic!("witness UDS {} not ready: {last}", sock.display());
}

pub(super) fn wait_witness_member(sock: &Path, expect: &str) -> String {
  let req = AdminUdsRequest::WitnessStatus;
  let mut last = String::new();
  for _ in 0..200 {
    let resp = send_witness_uds(sock, &req);
    last = resp.message;
    if resp.ok && last.contains(expect) {
      return last;
    }
    std_sleep(Duration::from_millis(50));
  }
  panic!("witness UDS {} missing {expect}: {last}", sock.display());
}

pub(super) fn rpc_connect_block<F, Fut, T>(addr: SocketAddr, f: F) -> T
where
  F: FnOnce(RpcClient<hio::PlatDriver>) -> Fut,
  Fut: Future<Output = T>,
{
  Runtime::new().expect("rt rpc").block_on(Box::pin(async {
    let ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 12)),
    )
    .expect("ep");
    f(RpcClient::new(ep.connect(addr).await.expect("connect rpc"))).await
  }))
}

pub(super) fn try_shard_ctrl_rpc<Req: icode::Encode>(
  target_kv: SocketAddr,
  method_id: u32,
  req: &Req,
) -> Result<ShardCtrlResp, hio_rpc::RpcErr> {
  rpc_connect_block(target_kv, |rpc| async move {
    rpc
      .unary_with_opts(
        SVC_TOPO,
        method_id,
        req,
        CallOpts::default().with_timeout(Duration::from_secs(12)),
      )
      .await
  })
}

pub(super) fn shard_ctrl_rpc<Req: icode::Encode>(
  target_kv: SocketAddr,
  method_id: u32,
  req: &Req,
) -> ShardCtrlResp {
  try_shard_ctrl_rpc(target_kv, method_id, req).expect("shard ctrl rpc")
}

pub(super) async fn view_lease(
  rpc: &RpcClient<hio::PlatDriver>,
  shard: u64,
) -> Option<WireLeaseView> {
  match rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_VIEW,
      &LeaseViewReq { shard, sync: true },
      CallOpts::default().with_timeout(Duration::from_secs(3)),
    )
    .await
    .expect("view rpc")
  {
    LeaseRpcResp::View(v) => v,
    other => panic!("unexpected lease view resp: {other:?}"),
  }
}

/// Handle to a node running [`anydb_srv::server::run_generic_topology_until_unpinned`] on a thread.
pub(super) struct RunningNode {
  stop: CloseHandle<mpmc::Null>,
  handle: JoinHandle<StdResult<(), SrvError>>,
}

impl RunningNode {
  /// Closes the stop channel and waits for the node thread to finish.
  pub(super) fn shutdown(self) {
    drop(self.stop);
    self.handle.join().expect("join node").expect("node run");
  }
}

pub(super) fn spawn_8m<F, T>(f: F) -> JoinHandle<T>
where
  F: FnOnce() -> T + Send + 'static,
  T: Send + 'static,
{
  ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(f)
    .expect("spawn 8m thread")
}

pub(super) fn spawn_node(cfg: DaemonCfg) -> RunningNode {
  let (stop, stop_rx) = mpmc::null_async();
  let handle = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cfg, stop_rx))
    .expect("spawn node");
  RunningNode { stop, handle }
}

/// Owns the nodes and temporary directories of one in-process test cluster.
pub(super) struct TestCluster {
  nodes: Vec<RunningNode>,
  dirs: Vec<PathBuf>,
}

impl TestCluster {
  pub(super) fn new() -> Self {
    Self {
      nodes: Vec::new(),
      dirs: Vec::new(),
    }
  }

  pub(super) fn add(&mut self, cfg: DaemonCfg, dir: PathBuf) {
    self.nodes.push(spawn_node(cfg));
    self.dirs.push(dir);
  }

  pub(super) fn add_witness(
    &mut self,
    id: u32,
    tag: &str,
    peer_base: SocketAddr,
    peers: Vec<(u32, SocketAddr)>,
    learner: bool,
    shard_count: u32,
  ) {
    let dir = unique_dir(tag);
    let sock = dir.join("admin.sock");
    self.add(
      witness_cfg(id, &dir, peer_base, peers, learner, shard_count),
      dir,
    );
    wait_witness_ready(&sock);
  }

  pub(super) fn add_data(&mut self, tag: &str, id: u32, peer_base: SocketAddr, spec: DataNodeSpec) {
    let dir = unique_dir(tag);
    self.add(data_cfg(id, &dir, peer_base, spec), dir);
  }

  /// Spawns a node built from `spec` and returns its admin listen address.
  pub(super) fn add_roles(
    &mut self,
    tag: &str,
    spec: &NodeRoleSpec,
    id: u32,
    peer_base: SocketAddr,
    node: DataNodeSpec,
  ) -> SocketAddr {
    let dir = unique_dir(tag);
    let cfg = spec.build(id, &dir, peer_base, node);
    let admin = cfg.admin_listen;
    self.add(cfg, dir);
    admin
  }

  /// Drops every stop channel first so consensus shutdown overlaps instead of serializing.
  pub(super) fn shutdown(self) {
    let mut handle_li = Vec::with_capacity(self.nodes.len());
    for node in self.nodes {
      let RunningNode { stop, handle } = node;
      drop(stop);
      handle_li.push(handle);
    }
    for h in handle_li {
      h.join().expect("join node").expect("node run");
    }
    for d in self.dirs {
      let _ = fs::remove_dir_all(d);
    }
  }
}

pub(super) fn wait_data_nodes_active(
  seed_w: SocketAddr,
  expected_ids: &[u64],
) -> (u32, TopoSnapshot) {
  Runtime::new()
    .expect("rt wait active")
    .block_on(Box::pin(async {
      let mut last = String::from("no snapshot");
      for _ in 0..480 {
        match fetch_snapshot_from_seeds(&[seed_w], 0).await {
          Ok((sc, snap)) => {
            let all_active = expected_ids.iter().all(|&id| {
              snap.member_li.iter().any(|m| {
                m.id.0 == id
                  && m.state == MemberState::Active
                  && m.is_role_routable(NodeRoleMask::DATA)
              })
            });
            if all_active {
              return (sc, snap);
            }
            last = format!("members={}", snap.member_li.len());
          }
          Err(err) => last = err.to_string(),
        }
        sleep(Duration::from_millis(50)).await;
      }
      panic!("timed out waiting for DATA nodes {expected_ids:?} via {seed_w}: {last}");
    }))
}

pub(super) fn wait_data_node_rejoined(
  seed_w: SocketAddr,
  node_id: u64,
  prev_incarnation: u64,
) -> (u32, TopoSnapshot) {
  Runtime::new()
    .expect("rt wait rejoin")
    .block_on(Box::pin(async {
      let mut last = String::from("no snapshot");
      for _ in 0..600 {
        match fetch_snapshot_from_seeds(&[seed_w], 0).await {
          Ok((sc, snap)) => {
            let rejoined = snap.member_li.iter().any(|m| {
              m.id.0 == node_id
                && m.incarnation > prev_incarnation
                && m.state == MemberState::Active
                && m.is_role_routable(NodeRoleMask::DATA)
            });
            if rejoined {
              return (sc, snap);
            }
            last = format!("members={}", snap.member_li.len());
          }
          Err(err) => last = err.to_string(),
        }
        sleep(Duration::from_millis(50)).await;
      }
      panic!(
        "timed out waiting for node {node_id} rejoin above {prev_incarnation} via {seed_w}: {last}"
      );
    }))
}

pub(super) fn wait_startup_claims_ready(
  seed_w: SocketAddr,
  expected_ids: &[u64],
  expected_shards: u32,
) -> (u32, TopoSnapshot) {
  for _ in 0..200 {
    let (sc, snap) = wait_data_nodes_active(seed_w, expected_ids);
    if snap.shard_override_li.len() == expected_shards as usize {
      return (sc, snap);
    }
    std_sleep(Duration::from_millis(50));
  }
  panic!("timed out waiting for {expected_shards} startup shard claims via {seed_w}");
}

/// Validates DATA-only ring membership and owner routing, returning each shard's ring slot.
pub(super) fn normalize_claims_by_ring(
  snap: &TopoSnapshot,
  claims: &BTreeMap<u64, u64>,
) -> BTreeMap<u64, usize> {
  let ring_snap = snap.ring.as_ref().expect("snapshot missing DATA ring");
  let ring = NodeRing::from_snapshot(ring_snap).expect("invalid DATA ring snapshot");
  assert_eq!(
    ring.active_node_li(),
    vec![RingNodeId(1), RingNodeId(2)],
    "ring must contain exactly DATA nodes 1 and 2"
  );
  let mut slots = BTreeMap::new();
  for (&sid, &owner) in claims {
    let routed = ring.route_shard(RingShardId(sid)).0;
    assert_eq!(
      owner, routed,
      "shard {sid} owner {owner} != ring route {routed}"
    );
    let slot = ring
      .slot_of(RingNodeId(owner))
      .expect("routed owner missing ring slot");
    slots.insert(sid, slot as usize);
  }
  slots
}

pub(super) fn collect_startup_claims(
  seed_w: SocketAddr,
  snap: &TopoSnapshot,
  shard_count: u32,
) -> BTreeMap<u64, u64> {
  let mut claims = BTreeMap::new();
  for &(shard, ov, _) in &snap.shard_override_li {
    if shard.0 < u64::from(shard_count) {
      claims.insert(shard.0, ov.owner.0);
    }
  }
  rpc_connect_block(seed_w, move |rpc| async move {
    for sid in 0..u64::from(shard_count) {
      let expected = claims.get(&sid).copied();
      let mut lease_owner = None;
      let mut matched = false;
      for _ in 0..100 {
        lease_owner = view_lease(&rpc, sid).await.and_then(|v| v.owner);
        if lease_owner == expected {
          matched = true;
          break;
        }
        sleep(Duration::from_millis(20)).await;
      }
      assert!(
        matched,
        "shard {sid} witness lease owner {lease_owner:?} != snapshot claim {expected:?}"
      );
    }
    claims
  })
}

async fn connect_plain(addr: SocketAddr) -> RpcClient<hio::PlatDriver> {
  let ep = PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute::new(0, 12)),
  )
  .expect("ep");
  RpcClient::new(ep.connect(addr).await.expect("connect plain rpc"))
}

pub(super) async fn lease_owner_view(addr: SocketAddr, shard: u64) -> Option<WireLeaseView> {
  let rpc = connect_plain(addr).await;
  view_lease(&rpc, shard).await
}

pub(super) async fn kv_get_direct(
  addr: SocketAddr,
  shard_id: u64,
  key: Vec<u8>,
) -> StdResult<KvGetResp, RpcErr> {
  let rpc = connect_plain(addr).await;
  rpc
    .unary_with_opts(
      SVC_KV,
      M_GET,
      &KvGetReq {
        shard_id,
        epoch: None,
        key,
      },
      CallOpts::default().with_timeout(Duration::from_secs(3)),
    )
    .await
}

pub(super) async fn shard_ctrl_rpc_live<Req: icode::Encode>(
  target_kv: SocketAddr,
  method_id: u32,
  req: &Req,
) -> ShardCtrlResp {
  let rpc = connect_plain(target_kv).await;
  rpc
    .unary_with_opts(
      SVC_TOPO,
      method_id,
      req,
      CallOpts::default().with_timeout(Duration::from_secs(12)),
    )
    .await
    .expect("shard ctrl rpc")
}

/// Probes keys until every shard has a representative key whose fence is routable.
pub(super) async fn discover_shard_keys(
  kv: &NodeKvBackend,
  prefix: &str,
  shard_count: u64,
) -> BTreeMap<u64, Vec<u8>> {
  let mut keys = BTreeMap::new();
  for i in 0..1024_u32 {
    let k = format!("{prefix}-{i}").into_bytes();
    // A peer may acquire the shard lazily; transient errors here are expected.
    if kv.get(&k, None, None).await.is_err() {
      sleep(Duration::from_millis(20)).await;
    }
    for _ in 0..25 {
      if let Ok(f) = kv.shard_fence(&k) {
        keys.entry(f.shard.0).or_insert(k.clone());
        break;
      }
      sleep(Duration::from_millis(20)).await;
    }
    if keys.len() as u64 == shard_count {
      break;
    }
  }
  assert_eq!(
    keys.len() as u64,
    shard_count,
    "must discover representative keys for all shards"
  );
  keys
}

/// Writes and reads back `val-{shard}` for every discovered representative key.
pub(super) async fn write_shard_values(kv: &NodeKvBackend, keys_by_shard: &BTreeMap<u64, Vec<u8>>) {
  for (&sid, k) in keys_by_shard {
    let val = format!("val-{sid}").into_bytes();
    let mut wrote = false;
    for _ in 0..30 {
      let Ok(fence) = kv.shard_fence(k) else {
        let _ = kv.get(k, None, None).await;
        sleep(Duration::from_millis(100)).await;
        continue;
      };
      let f = [fence];
      match kv
        .write_batch(
          &f,
          &[WriteItem {
            key: k.clone(),
            op: WriteOp::Put(val.clone()),
            cond: WriteCond::None,
          }],
          None,
        )
        .await
      {
        Ok(_) => {
          assert_eq!(kv.get(k, None, None).await.expect("get"), Some(val.clone()));
          wrote = true;
          break;
        }
        Err(_) => sleep(Duration::from_millis(100)).await,
      }
    }
    assert!(wrote, "shard {sid} write failed");
  }
}

/// Drains `shard_id` from its current owner and acquires it on `target_base`.
pub(super) async fn handoff_shard(
  owner_base: SocketAddr,
  owner: u64,
  expected_epoch: u64,
  target_base: SocketAddr,
  shard_id: u64,
) {
  let drain = shard_ctrl_rpc_live(
    owner_base,
    M_SHARD_DRAIN,
    &ShardDrainReq {
      shard_id,
      expected_owner: owner,
      expected_epoch,
    },
  )
  .await;
  assert!(
    drain.ok,
    "drain shard {shard_id} from node {owner} failed: {drain:?}"
  );
  let acq = shard_ctrl_rpc_live(target_base, M_SHARD_ACQUIRE, &ShardCtrlReq { shard_id }).await;
  assert!(
    acq.ok && acq.epoch > drain.epoch,
    "acquire shard {shard_id} on target failed: {acq:?}"
  );
}
