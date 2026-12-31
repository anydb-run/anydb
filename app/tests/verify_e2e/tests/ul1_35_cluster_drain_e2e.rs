//! Live 3-node heterogeneous E2E verification for `UL1_35` cross-node cluster drain barriers.

#[path = "ul1_35_cluster_drain_e2e/health.rs"]
mod health;
#[path = "ul1_35_cluster_drain_e2e/pg_wire.rs"]
mod pg_wire;

use core::time::Duration;
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  thread::{self, JoinHandle},
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_net::Shutdown;
use anydb_runtime_meta::{AnyDbConfig, SharedEngineCfg};
use anydb_spi_type::EngineId;
use anydb_srv::{
  DaemonCfg,
  config::EngineCfg,
  role::{NodeRole, NodeRoleCfg},
  server::{
    node_topo::{
      begin_cluster_drain_to_seeds, drain_batch::WireDrainBatchMemberId, fetch_snapshot_from_seeds,
    },
    run_generic_topology, run_topology_unpinned, serve,
  },
};
use hio::{Runtime, select, signal::ShutdownFlag, spawn_local};
use hio_exec::cold_pin;

/// Usage flush window that keeps SQL usage deltas buffered until the final shutdown flush.
const USAGE_FLUSH_INTERVAL_MS: u64 = 60_000;
/// Stack size used by in-process node threads in debug builds.
const NODE_STACK_BYTE: usize = 16 * 1024 * 1024;
/// Environment variable carrying one formal-topology child node fixture spec.
pub(crate) const TOPO_CHILD_ENV: &str = "ANYDB_UL1_35_TOPO_CHILD";
/// Test name the formal-topology child processes execute.
pub(crate) const TOPO_TEST_NAME: &str = "ul1_35_formal_topology_cluster_drain_and_usage_recovery";
/// Seeded PostgreSQL login, password and database of every SQL fixture node.
const PG_USER: &str = "anydb";
const PG_PASSWORD: &str = "secret";
const PG_DATABASE: &str = "anydb";

/// One in-process node thread together with the latch driving its shutdown.
struct NodeHandle {
  flag: ShutdownFlag,
  join: Option<JoinHandle<Result<(), String>>>,
}

impl NodeHandle {
  fn trigger_stop(&self) {
    self.flag.set();
  }

  fn is_done(&self) -> bool {
    self.join.as_ref().is_some_and(JoinHandle::is_finished)
  }

  fn join(mut self) -> Result<(), String> {
    self.join_finished()
  }

  /// Joins a node whose thread already finished and surfaces its exact shutdown error.
  fn join_finished(&mut self) -> Result<(), String> {
    let Some(join) = self.join.take() else {
      return Ok(());
    };
    join
      .join()
      .map_err(|_| String::from("node thread panicked during shutdown"))?
  }
}

impl Drop for NodeHandle {
  fn drop(&mut self) {
    self.flag.set();
    if let Some(join) = self.join.take() {
      let _ = join.join();
    }
  }
}

/// Removes one test directory even when the owning test unwinds.
struct DirGuard(PathBuf);

impl Drop for DirGuard {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn unique_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-ul1-35-e2e-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create e2e dir");
  dir
}

fn free_tcp_addr() -> SocketAddr {
  let l = TcpListener::bind("127.0.0.1:0").expect("bind tcp");
  l.local_addr().expect("tcp addr")
}

fn free_peer_block() -> SocketAddr {
  for _ in 0..64 {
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
  panic!("failed to allocate 3 consecutive UDP ports");
}

fn peer_offset(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

fn now_epoch_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .ok()
    .and_then(|d| u64::try_from(d.as_millis()).ok())
    .unwrap_or(1)
    .max(1)
}

/// Fixed addressing of one fixture node inside a cluster topology.
#[derive(Clone)]
struct NodeLayout {
  node_id: u32,
  dir: PathBuf,
  admin_listen: SocketAddr,
  peer_base: SocketAddr,
}

impl NodeLayout {
  fn new(node_id: u32, dir: &Path, admin_listen: SocketAddr, peer_base: SocketAddr) -> Self {
    Self {
      node_id,
      dir: dir.to_path_buf(),
      admin_listen,
      peer_base,
    }
  }
}

/// Builds one fixture node configuration and returns its PostgreSQL listener address.
fn build_node_cfg(
  layout: &NodeLayout,
  pg_enabled: bool,
  usage_flush_interval_ms: u64,
  consensus_peer_li: Vec<(u32, SocketAddr)>,
  obj_peer_li: Vec<SocketAddr>,
) -> (DaemonCfg, SocketAddr) {
  let pg_listen = pg_enabled.then(free_tcp_addr);
  let cfg = node_cfg(
    layout,
    pg_listen,
    usage_flush_interval_ms,
    consensus_peer_li,
    obj_peer_li,
  );
  let pg_addr = pg_listen.unwrap_or_else(|| SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0));
  (cfg, pg_addr)
}

/// Builds one fixture node configuration for an explicit PostgreSQL listener.
///
/// A `Some` listener enables PostgreSQL and adds the SQL role; `None` keeps the
/// engine disabled for a storage-only node that still votes in the consent witness.
fn node_cfg(
  layout: &NodeLayout,
  pg_listen: Option<SocketAddr>,
  usage_flush_interval_ms: u64,
  consensus_peer_li: Vec<(u32, SocketAddr)>,
  obj_peer_li: Vec<SocketAddr>,
) -> DaemonCfg {
  let pg_enabled = pg_listen.is_some();
  let mut role_li = if obj_peer_li.is_empty() {
    vec![NodeRole::Kv, NodeRole::Obj, NodeRole::Consensus]
  } else {
    vec![NodeRole::Kv, NodeRole::Consensus]
  };
  if pg_enabled {
    role_li.insert(0, NodeRole::Sql);
  }
  let plain_listen =
    pg_listen.unwrap_or_else(|| SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0));
  DaemonCfg {
    engine: AnyDbConfig {
      shared: SharedEngineCfg {
        data_dir: Some(layout.dir.clone()),
        node_id: Some(layout.node_id),
        worker_core_cnt: 1,
        usage_flush_interval_ms,
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    },
    engine_li: vec![EngineCfg {
      kind: EngineId::PG,
      enabled: pg_enabled,
      plain_listen,
      tls_listen: None,
    }],
    admin_listen: layout.admin_listen,
    uds_dir: None,
    admin_uds: None,
    node_key: None,
    conf_dir: layout.dir.clone(),
    shutdown_grace_ms: 1_500,
    node: NodeRoleCfg {
      enabled_role_li: role_li,
      peer_listen: Some(layout.peer_base),
      obj_peer_li,
      consensus_peer_li,
      cluster_id: Some(1),
      shard_count: Some(8),
      dns_enabled: Some(false),
      mail_enabled: Some(false),
      ..NodeRoleCfg::default()
    },
    dir_services: Default::default(),
  }
}

pub(crate) fn spawn_srv_node(cfg: DaemonCfg) -> NodeHandle {
  let flag = ShutdownFlag::new();
  let t_flag = flag.clone();
  let join = thread::Builder::new()
    .name(format!(
      "ul1_35_srv_{}",
      cfg.engine.shared.node_id.unwrap_or(0)
    ))
    .stack_size(NODE_STACK_BYTE)
    .spawn(move || -> Result<(), String> {
      let rt = Runtime::new().map_err(|err| err.to_string())?;
      rt.block_on(cold_pin(|| async move {
        let stop = Shutdown::new();
        let s_bridge = stop.clone();
        let bridge = spawn_local(async move {
          select(s_bridge.wait(), t_flag.wait()).await;
          s_bridge.trigger();
        });
        let serve_res = cold_pin(|| serve(cfg, stop.clone())).await;
        stop.trigger();
        let _ = bridge.await;
        serve_res.map_err(|err| err.to_string())
      }))
    })
    .expect("spawn ul1_35 srv thread");
  NodeHandle {
    flag,
    join: Some(join),
  }
}

fn wait_member_incarnation(seed_li: &[SocketAddr], node_id: u64, min_inc: u64) -> u64 {
  let dl = Instant::now() + Duration::from_secs(45);
  let rt = Runtime::new().expect("client runtime");
  loop {
    let snap = rt.block_on(Box::pin(fetch_snapshot_from_seeds(seed_li, 0)));
    if let Ok((_, snap)) = snap
      && let Some(m) = snap.member_li.iter().find(|m| m.id.0 == node_id)
      && m.incarnation >= min_inc
    {
      return m.incarnation;
    }
    assert!(
      Instant::now() < dl,
      "timed out waiting for member {node_id} incarnation >= {min_inc}"
    );
    thread::sleep(Duration::from_millis(100));
  }
}

/// Resolves one drain batch member from the live incarnation view.
fn drain_member(seed_li: &[SocketAddr], node_id: u64) -> WireDrainBatchMemberId {
  WireDrainBatchMemberId {
    node_id,
    incarnation: wait_member_incarnation(seed_li, node_id, 1),
  }
}

/// Starts one coordinated three-node cluster drain batch across the witness seeds.
fn begin_three_node_drain_batch(
  seed_li: &[SocketAddr],
  batch_id: u64,
  member_li: Vec<WireDrainBatchMemberId>,
  deadline_after_ms: u64,
) {
  let deadline_ms = now_epoch_ms().saturating_add(deadline_after_ms);
  let started = Runtime::new()
    .expect("topo client runtime")
    .block_on(Box::pin(async {
      let cli_stop = Shutdown::new();
      begin_cluster_drain_to_seeds(seed_li, 0, batch_id, member_li, deadline_ms, &cli_stop).await
    }))
    .expect("begin coordinated 3-node cluster drain");
  // Every coordinated fixture batch must cover all three nodes.
  assert_eq!(started.total_cnt, 3);
}

/// Dials a node PostgreSQL listener, retrying until its SQL topology is serving.
fn pg_connect(addr: SocketAddr) -> pg_wire::PgConn {
  let dl = Instant::now() + Duration::from_secs(45);
  loop {
    match pg_wire::PgConn::connect(addr, PG_USER, PG_PASSWORD, PG_DATABASE) {
      Ok(conn) => return conn,
      Err(_) if Instant::now() < dl => thread::sleep(Duration::from_millis(100)),
      Err(err) => panic!("pg wire connect to {addr}: {err}"),
    }
  }
}

#[test]
fn ul1_35_heterogeneous_three_node_cluster_drain_and_rolling_isolation() {
  let root = unique_dir("3node");
  let (d1, d2, d3) = (root.join("n1"), root.join("n2"), root.join("n3"));
  let [p1, p2, p3, p_obj] = health::alloc_four_peer_blocks();
  let (obj_addr, _obj_guard) = health::spawn_shared_obj_node(&root.join("obj"), p_obj);
  let _guard = DirGuard(root);
  let (a1, a2, a3) = (free_tcp_addr(), free_tcp_addr(), free_tcp_addr());
  let peers = vec![
    (1, peer_offset(p1, 2)),
    (2, peer_offset(p2, 2)),
    (3, peer_offset(p3, 2)),
  ];
  let seed_li = [peers[0].1, peers[1].1, peers[2].1];
  // Heterogeneous roles sharing a replicated object service so shard transfers survive reboot:
  // - Node 1: PG + KV + Consensus (shard/storage + witness voter)
  // - Node 2: PG + KV + Consensus (PG flush producer + witness voter)
  // - Node 3: KV + Consensus without PG listener (witness majority + storage)
  let layout1 = NodeLayout::new(1, &d1, a1, p1);
  let layout2 = NodeLayout::new(2, &d2, a2, p2);
  let layout3 = NodeLayout::new(3, &d3, a3, p3);
  let obj_li = vec![obj_addr];
  let (cfg1, _) = build_node_cfg(
    &layout1,
    true,
    USAGE_FLUSH_INTERVAL_MS,
    peers.clone(),
    obj_li.clone(),
  );
  let (cfg2, pg2) = build_node_cfg(
    &layout2,
    true,
    USAGE_FLUSH_INTERVAL_MS,
    peers.clone(),
    obj_li.clone(),
  );
  let (cfg3, _) = build_node_cfg(&layout3, false, USAGE_FLUSH_INTERVAL_MS, peers, obj_li);

  let mut n1 = spawn_srv_node(cfg1.clone());
  let mut n2 = spawn_srv_node(cfg2.clone());
  let mut n3 = spawn_srv_node(cfg3.clone());
  health::wait_nodes_ready(
    &mut [(&mut n1, a1), (&mut n2, a2), (&mut n3, a3)],
    Duration::from_secs(60),
  );

  let inc1 = wait_member_incarnation(&seed_li, 1, 1);
  let inc2 = wait_member_incarnation(&seed_li, 2, 1);
  let inc3_old = wait_member_incarnation(&seed_li, 3, 1);
  let member = |node_id: u64, incarnation: u64| WireDrainBatchMemberId {
    node_id,
    incarnation,
  };

  // 1. Single-node rolling restart completes quickly without blocking on peers.
  let roll_t0 = Instant::now();
  n3.trigger_stop();
  n3.join()
    .expect("rolling restart stop must succeed cleanly");
  assert!(
    roll_t0.elapsed() < Duration::from_secs(12),
    "rolling stop must not stall without an active drain batch"
  );
  assert!(health::http_healthz_ok(a1) && health::http_healthz_ok(a2));

  // Reboot node 3 and observe bumped incarnation.
  let mut n3 = spawn_srv_node(cfg3.clone());
  health::wait_nodes_ready(&mut [(&mut n3, a3)], Duration::from_secs(60));
  let inc3 = wait_member_incarnation(&seed_li, 3, inc3_old.saturating_add(1));

  // Seed durable rows through node 2 while its 60s usage window keeps deltas buffered.
  let mut pg = pg_connect(pg2);
  pg.seed_rows("ul1_35_items", 8);
  pg.close().expect("close seeded node 2 pg connection");

  // 2. Stale incarnation batch begin must be rejected.
  let stale_res = Runtime::new()
    .expect("topo client runtime")
    .block_on(Box::pin(async {
      let cli_stop = Shutdown::new();
      let dl = now_epoch_ms().saturating_add(15_000);
      let stale_member_li = vec![member(1, inc1), member(2, inc2), member(3, inc3_old)];
      begin_cluster_drain_to_seeds(&seed_li, 0, 900, stale_member_li, dl, &cli_stop).await
    }));
  assert!(
    stale_res.is_err(),
    "stale incarnation {inc3_old} must be rejected when active incarnation is {inc3}"
  );

  // 3. Coordinated cluster stop holds peers until the last node finishes flushing.
  begin_three_node_drain_batch(
    &seed_li,
    901,
    vec![member(1, inc1), member(2, inc2), member(3, inc3)],
    25_000,
  );

  // Stop node 1 (PG+KV) and node 3 (Storage+Witness) while node 2 stays active.
  n1.trigger_stop();
  n3.trigger_stop();
  thread::sleep(Duration::from_millis(600));
  assert!(
    !n1.is_done() && !n3.is_done(),
    "node 1 and node 3 must hold backends until node 2 completes final flush"
  );
  assert!(health::http_healthz_ok(a2), "node 2 must stay healthy");
  let mut live_pg = pg_connect(pg2);
  assert_eq!(
    live_pg
      .scalar("SELECT count(*) FROM ul1_35_items")
      .expect("count items while peers hold backends open")
      .as_deref(),
    Some("8"),
    "node 2 must keep serving SQL while peers hold backends open"
  );
  live_pg.close().expect("close live node 2 pg connection");

  // Stop node 2: final usage flush completes across live backends and releases all 3 nodes.
  n2.trigger_stop();
  n1.join().expect("node 1 coordinated stop");
  n2.join().expect("node 2 coordinated stop");
  n3.join().expect("node 3 coordinated stop");

  // 4. Reboot the whole cluster on the same data directories: rows and usage must survive.
  let mut n1 = spawn_srv_node(cfg1);
  let mut n2 = spawn_srv_node(cfg2);
  let mut n3 = spawn_srv_node(cfg3);
  health::wait_nodes_ready(
    &mut [(&mut n1, a1), (&mut n2, a2), (&mut n3, a3)],
    Duration::from_secs(60),
  );
  let mut pg = pg_connect(pg2);
  pg.assert_rows("ul1_35_items", 8);
  pg.assert_usage_persisted(8);
  pg.close().expect("close rebooted node 2 pg connection");
  for node in [&n1, &n2, &n3] {
    node.trigger_stop();
  }
  n1.join().expect("rebooted node 1 coordinated stop");
  n2.join().expect("rebooted node 2 coordinated stop");
  n3.join().expect("rebooted node 3 coordinated stop");
}

#[test]
fn ul1_35_partial_stop_times_out_and_preserves_failure() {
  let root = unique_dir("partial");
  let (d1, d2, d3) = (root.join("n1"), root.join("n2"), root.join("n3"));
  let _guard = DirGuard(root);
  let (a1, a2, a3) = (free_tcp_addr(), free_tcp_addr(), free_tcp_addr());
  let [p1, p2, p3] = health::alloc_three_peer_blocks();
  let peers = vec![
    (1, peer_offset(p1, 2)),
    (2, peer_offset(p2, 2)),
    (3, peer_offset(p3, 2)),
  ];
  let seed_li = [peers[0].1, peers[1].1, peers[2].1];
  let l1 = NodeLayout::new(1, &d1, a1, p1);
  let l2 = NodeLayout::new(2, &d2, a2, p2);
  let l3 = NodeLayout::new(3, &d3, a3, p3);
  let (cfg1, _) = build_node_cfg(
    &l1,
    true,
    USAGE_FLUSH_INTERVAL_MS,
    peers.clone(),
    Vec::new(),
  );
  let (cfg2, _) = build_node_cfg(
    &l2,
    true,
    USAGE_FLUSH_INTERVAL_MS,
    peers.clone(),
    Vec::new(),
  );
  let (cfg3, _) = build_node_cfg(&l3, false, USAGE_FLUSH_INTERVAL_MS, peers, Vec::new());

  let mut n1 = spawn_srv_node(cfg1);
  let mut n2 = spawn_srv_node(cfg2);
  let mut n3 = spawn_srv_node(cfg3);
  health::wait_nodes_ready(
    &mut [(&mut n1, a1), (&mut n2, a2), (&mut n3, a3)],
    Duration::from_secs(60),
  );

  // Only nodes 1 and 3 stop, so the batch must expire waiting for node 2.
  let member_li = vec![
    drain_member(&seed_li, 1),
    drain_member(&seed_li, 2),
    drain_member(&seed_li, 3),
  ];
  begin_three_node_drain_batch(&seed_li, 902, member_li, 1_500);
  n1.trigger_stop();
  n3.trigger_stop();
  let err1 = n1.join().expect_err("node 1 must surface drain timeout");
  let err3 = n3.join().expect_err("node 3 must surface drain timeout");
  for err in [&err1, &err3] {
    assert!(
      err.contains("drain"),
      "drain failure must stay non-empty and name the batch: {err}"
    );
  }
  assert!(
    [&err1, &err3]
      .iter()
      .any(|err| err.contains("nodes [2]") || err.contains("member 2")),
    "drain failure must preserve the missing member 2 detail: err1={err1}, err3={err3}"
  );
  assert!(health::http_healthz_ok(a2), "node 2 healthy after timeout");
  n2.trigger_stop();
  // The expired batch stays active, so the last member may report the preserved failure.
  if let Err(err) = n2.join() {
    assert!(
      err.contains("drain") || err.contains("timed out"),
      "node 2 shutdown failure must name the preserved batch or quorum timeout: {err}"
    );
  }
}

#[test]
fn ul1_35_multicore_core0_early_boot_error_does_not_hang() {
  let root = unique_dir("early-fail");
  let _guard = DirGuard(root.clone());
  let node_dir = root.join("node");
  fs::create_dir_all(&node_dir).expect("create node dir");
  let peer_base = free_peer_block();
  let layout = NodeLayout::new(1, &node_dir, free_tcp_addr(), peer_base);
  let (mut cfg, _) = build_node_cfg(
    &layout,
    false,
    USAGE_FLUSH_INTERVAL_MS,
    vec![(1, peer_offset(peer_base, 2))],
    Vec::new(),
  );
  cfg.engine.shared.worker_core_cnt = 2;
  // Core 1 parks on its boot channel while core 0 boots. Placing `admin_uds`
  // below a regular file makes core 0 fail inside `wait_bootstrap`, which must
  // release and wake core 1 instead of deadlocking the whole topology.
  let not_a_dir = root.join("not-a-dir");
  fs::write(&not_a_dir, b"x").expect("write placeholder file");
  cfg.admin_uds = Some(not_a_dir.join("admin.sock"));

  let join = thread::Builder::new()
    .name(String::from("ul1_35_early_boot"))
    .stack_size(NODE_STACK_BYTE)
    .spawn(move || run_generic_topology(cfg).map_err(|err| err.to_string()))
    .expect("spawn early boot thread");
  let deadline = Instant::now() + Duration::from_secs(15);
  while !join.is_finished() {
    assert!(
      Instant::now() < deadline,
      "multi-core early boot failure must return within 15s instead of hanging"
    );
    thread::sleep(Duration::from_millis(20));
  }
  let err = join
    .join()
    .expect("topology thread panicked")
    .expect_err("admin UDS failure below a regular file must surface as a boot error");
  assert!(
    err.contains("failed to create admin socket dir"),
    "unexpected boot error (expected wait_bootstrap admin UDS dir error): {err}"
  );
}

/// One formal-topology child node spec; witness peers are positional for nodes `1..N`.
pub(crate) struct TopoChildSpec {
  pub(crate) layout: NodeLayout,
  pg_listen: Option<SocketAddr>,
  consensus_peer_li: Vec<(u32, SocketAddr)>,
  obj_peer: SocketAddr,
}

impl TopoChildSpec {
  fn cfg(&self, worker_core_cnt: usize) -> DaemonCfg {
    let mut cfg = node_cfg(
      &self.layout,
      self.pg_listen,
      USAGE_FLUSH_INTERVAL_MS,
      self.consensus_peer_li.clone(),
      vec![self.obj_peer],
    );
    cfg.engine.shared.worker_core_cnt = worker_core_cnt;
    cfg
  }

  /// Encodes `node_id|dir|admin|peer|pg|witness_addrs|obj_peer` for the child env.
  pub(crate) fn encode(&self) -> String {
    let pg = self
      .pg_listen
      .map_or_else(String::new, |addr| addr.to_string());
    let peer = self
      .consensus_peer_li
      .iter()
      .map(|(_, addr)| addr.to_string())
      .collect::<Vec<_>>()
      .join(",");
    [
      self.layout.node_id.to_string(),
      self.layout.dir.display().to_string(),
      self.layout.admin_listen.to_string(),
      self.layout.peer_base.to_string(),
      pg,
      peer,
      self.obj_peer.to_string(),
    ]
    .join("|")
  }

  fn parse(raw: &str) -> Self {
    let field_li: Vec<&str> = raw.split('|').collect();
    if field_li.len() != 7 {
      panic!("malformed formal topology child spec: {raw}");
    }
    let addr = |text: &str| -> SocketAddr {
      text
        .parse()
        .unwrap_or_else(|err| panic!("child addr {text}: {err}"))
    };
    Self {
      layout: NodeLayout::new(
        field_li[0].parse().expect("child node id"),
        Path::new(field_li[1]),
        addr(field_li[2]),
        addr(field_li[3]),
      ),
      // An empty PostgreSQL field marks a storage-only child.
      pg_listen: field_li[4].parse().ok(),
      consensus_peer_li: field_li[5]
        .split(',')
        .enumerate()
        .map(|(idx, text)| {
          let node_id = u32::try_from(idx + 1).expect("witness node id");
          (node_id, addr(text))
        })
        .collect(),
      obj_peer: addr(field_li[6]),
    }
  }
}

use health::TopoChildren;

/// Runs one node of the formal multi-core topology inside a spawned child process.
fn run_topo_child(raw: &str) {
  let spec = TopoChildSpec::parse(raw);
  let sql = spec.pg_listen.is_some();
  let cfg = spec.cfg(if sql { 2 } else { 1 });
  let outcome = if sql {
    run_topology_unpinned(cfg)
  } else {
    run_generic_topology(cfg)
  };
  outcome.expect("formal topology child must finish its coordinated drain cleanly");
}

#[test]
fn ul1_35_formal_topology_cluster_drain_and_usage_recovery() {
  if let Ok(raw) = env::var(TOPO_CHILD_ENV) {
    run_topo_child(&raw);
    return;
  }
  let root = unique_dir("topo");
  let (d1, d2, d3) = (root.join("n1"), root.join("n2"), root.join("n3"));
  let [p1, p2, p3, p_obj] = health::alloc_four_peer_blocks();
  let (obj_addr, _obj_guard) = health::spawn_shared_obj_node(&root.join("obj"), p_obj);
  let _guard = DirGuard(root);
  let (a1, a2, a3) = (free_tcp_addr(), free_tcp_addr(), free_tcp_addr());
  let peers = vec![
    (1, peer_offset(p1, 2)),
    (2, peer_offset(p2, 2)),
    (3, peer_offset(p3, 2)),
  ];
  let seed_li = [peers[0].1, peers[1].1, peers[2].1];
  let pg2 = free_tcp_addr();
  let layouts = [
    NodeLayout::new(1, &d1, a1, p1),
    NodeLayout::new(2, &d2, a2, p2),
    NodeLayout::new(3, &d3, a3, p3),
  ];
  let spec = |idx: usize, pg_listen: Option<SocketAddr>| TopoChildSpec {
    layout: layouts[idx].clone(),
    pg_listen,
    consensus_peer_li: peers.clone(),
    obj_peer: obj_addr,
  };
  let spec_li = [
    spec(0, Some(free_tcp_addr())),
    spec(1, Some(pg2)),
    spec(2, None),
  ];

  let mut children = TopoChildren::spawn(&spec_li);
  health::wait_children_ready(&mut children, &[a1, a2, a3], Duration::from_secs(60));

  // Seed durable rows through the formal multi-core SQL nodes while node 2's
  // 60s usage window keeps deltas buffered until the final shutdown flush.
  let mut pg = pg_connect(pg2);
  pg.seed_rows("ul1_35_topo_items", 6);
  pg.close().expect("close formal topology pg connection");

  let member_li = vec![
    drain_member(&seed_li, 1),
    drain_member(&seed_li, 2),
    drain_member(&seed_li, 3),
  ];
  begin_three_node_drain_batch(&seed_li, 903, member_li, 25_000);

  // Terminate the two peers first and prove the last SQL node keeps serving them.
  children.terminate(0);
  children.terminate(2);
  thread::sleep(Duration::from_millis(600));
  assert!(
    children.poll_exit(0).is_none() && children.poll_exit(2).is_none(),
    "formal topology children 1 and 3 must hold backends until child 2 flushes"
  );
  assert!(health::http_healthz_ok(a2), "child 2 must stay healthy");
  children.terminate(1);
  for idx in 0..3 {
    let status = children.await_exit(idx, Duration::from_secs(45));
    assert!(
      status.success(),
      "formal topology child {idx} must exit successfully after the drain, got {status:?}"
    );
  }

  // Reboot every node on the same data directories and prove zero usage loss.
  let mut n1 = spawn_srv_node(spec_li[0].cfg(1));
  let mut n2 = spawn_srv_node(spec_li[1].cfg(1));
  let mut n3 = spawn_srv_node(spec_li[2].cfg(1));
  health::wait_nodes_ready(
    &mut [(&mut n1, a1), (&mut n2, a2), (&mut n3, a3)],
    Duration::from_secs(60),
  );
  let mut pg = pg_connect(pg2);
  pg.assert_rows("ul1_35_topo_items", 6);
  pg.assert_usage_persisted(6);
  pg.close().expect("close rebooted formal pg");
  for node in [&n1, &n2, &n3] {
    node.trigger_stop();
  }
  n1.join().expect("rebooted formal node 1 coordinated stop");
  n2.join().expect("rebooted formal node 2 coordinated stop");
  n3.join().expect("rebooted formal node 3 coordinated stop");
}
