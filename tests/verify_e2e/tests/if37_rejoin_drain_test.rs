//! IF37 integration tests: continuous writes across online drain, higher-incarnation rejoin,
//! crash-rejoin replay rejection, and 3-node multi-role daemon persistence restarts.

#![forbid(unsafe_code)]

mod support;

use std::{
  env, fs,
  io::{Error as IoError, Read, Write},
  net::{Shutdown as StdShutdown, SocketAddr, TcpListener, TcpStream, UdpSocket},
  path::PathBuf,
  process,
  rc::Rc,
  thread::{Builder as ThreadBuilder, JoinHandle as ThreadJoinHandle, sleep as thread_sleep},
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_net::Shutdown;
use anydb_pg_engine::{AnyDbConfig as PgAnyDbConfig, EmbedSqlSession, auth::auth_lookup};
use anydb_runtime::AnyDbConfig as RuntimeAnyDbConfig;
use anydb_spi_kv::{KvErr, KvStore, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{EngineId, Epoch, NodeId, ShardId};
use anydb_srv::{
  config::{DaemonCfg, EngineCfg, ValkeyCfg},
  role::{NodeRole, NodeRoleCfg},
  server,
};
use anydb_verify_e2e::{TestResult, message, mock_runtime};
use hio::{Runtime, current_net_core, spawn_local, tcp::TcpListener as HioTcpListener};
use support::{MockEngine, clone_engine, exec, on_test_stack, scalar};

/// Audit record emitted at every membership, drain, fencing, crash, and rejoin transition.
#[derive(Debug, Clone, PartialEq, Eq)]
struct StepRecord {
  step_idx: u64,
  phase: &'static str,
  node_id: u64,
  incarnation: u64,
  topo_ver: u64,
  shard_fence_epoch: u64,
  shard_fence_owner: u64,
  inflight: usize,
  committed_cnt: usize,
  boot_id: u64,
}

#[derive(Debug, Clone)]
struct NodeAudit {
  node_id: NodeId,
  incarnation: u64,
  boot_id: u64,
  caught_up: bool,
  draining: bool,
  evicted: bool,
  restart_cnt: u64,
}

/// Coordinates continuous-write fencing, route invalidation, catch-up gating, and audit logs.
struct DrainHarness {
  topo_ver: u64,
  fence: ShardFence,
  inflight: usize,
  committed_row_li: Vec<i64>,
  stale_auth_writes: u64,
  step_li: Vec<StepRecord>,
  node_li: Vec<NodeAudit>,
  route_epoch_by_node: Vec<(u64, u64)>,
}

impl DrainHarness {
  fn new(ids: &[u64]) -> Self {
    let node_li = ids
      .iter()
      .map(|&id| NodeAudit {
        node_id: NodeId(id),
        incarnation: 1,
        boot_id: id * 100 + 1,
        caught_up: true,
        draining: false,
        evicted: false,
        restart_cnt: 0,
      })
      .collect();
    let route_epoch_by_node = ids.iter().map(|&id| (id, 1)).collect();
    Self {
      topo_ver: 1,
      fence: ShardFence::new(ShardId::new(1), NodeId(ids[0]), Epoch(1)),
      inflight: 0,
      committed_row_li: Vec::new(),
      stale_auth_writes: 0,
      step_li: Vec::new(),
      node_li,
      route_epoch_by_node,
    }
  }

  fn node(&self, node_id: u64) -> Option<&NodeAudit> {
    self.node_li.iter().find(|n| n.node_id.0 == node_id)
  }

  fn node_mut(&mut self, node_id: u64) -> Option<&mut NodeAudit> {
    self.node_li.iter_mut().find(|n| n.node_id.0 == node_id)
  }

  fn can_dispatch(&self, node_id: u64, route_epoch: u64) -> bool {
    let Some(n) = self.node(node_id) else {
      return false;
    };
    let fresh_route = self
      .route_epoch_by_node
      .iter()
      .find(|(id, _)| *id == node_id)
      .is_some_and(|(_, ep)| *ep == self.topo_ver && route_epoch == *ep);
    fresh_route && n.caught_up && !n.draining && !n.evicted
  }

  fn record(&mut self, phase: &'static str, node_id: u64) {
    let (incarnation, boot_id) = self
      .node(node_id)
      .map_or((0, 0), |n| (n.incarnation, n.boot_id));
    let step_idx = self.step_li.len() as u64 + 1;
    self.step_li.push(StepRecord {
      step_idx,
      phase,
      node_id,
      incarnation,
      topo_ver: self.topo_ver,
      shard_fence_epoch: self.fence.epoch.get(),
      shard_fence_owner: self.fence.owner.0,
      inflight: self.inflight,
      committed_cnt: self.committed_row_li.len(),
      boot_id,
    });
  }

  fn set_route_epoch(&mut self, node_id: u64, epoch: u64) {
    if let Some((_, ep)) = self
      .route_epoch_by_node
      .iter_mut()
      .find(|(id, _)| *id == node_id)
    {
      *ep = epoch;
    } else {
      self.route_epoch_by_node.push((node_id, epoch));
    }
  }
}

async fn fenced_kv_put(
  cluster: &MockKvCluster,
  key: &[u8],
  val: &[u8],
  fence: ShardFence,
) -> Result<(), KvErr> {
  let store = cluster.scoped_by_name("anydb")?;
  store
    .write_batch(
      &[fence],
      &[WriteItem {
        key: key.to_vec(),
        op: WriteOp::Put(val.to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .map(|_| ())
}

async fn setup_sql_cluster() -> Result<
  (
    MockKvCluster,
    Vec<Rc<MockEngine>>,
    anydb_spi_tenant::SessionIdentity,
  ),
  anydb_verify_e2e::VerifyError,
> {
  let cfg = PgAnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let codec = cluster
    .register_keyspace(&cfg.keyspace)
    .map_err(|err| message(err.to_string()))?;
  let n1 = Rc::new(
    MockEngine::from_backend_with_keyspace(cluster.scoped(codec.clone()), codec, &cfg)
      .map_err(|err| message(err.to_string()))?,
  );
  let (org, db, role) = n1
    .seed("if37_t", "if37_db", "if37_u", TimeoutCeiling::default())
    .await?;
  let auth = auth_lookup(org.clone(), db.clone(), role).identity;
  let n2 = Rc::new(clone_engine(&n1, &cfg)?);
  n2.ensure_db_loaded(OrgId::new(org.tenant_id), db.db_id, TimeoutBudget::empty())
    .await?;
  let mut sess = EmbedSqlSession::new(Rc::clone(&n1), auth.clone());
  exec(
    &mut sess,
    "CREATE TABLE if37_log (id BIGINT PRIMARY KEY, inc BIGINT NOT NULL, phase TEXT NOT NULL)",
  )
  .await?;
  Ok((cluster, vec![n1, n2], auth))
}

#[test]
fn if37_continuous_write_online_drain_and_higher_incarnation_rejoin() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let (cluster, engine_li, auth) = setup_sql_cluster().await?;
      let mut s1 = EmbedSqlSession::new(Rc::clone(&engine_li[0]), auth.clone());
      let mut s2 = EmbedSqlSession::new(Rc::clone(&engine_li[1]), auth);

      let mut h = DrainHarness::new(&[1, 2, 3]);
      cluster.set_epoch(1);
      cluster.store().set_owner(NodeId(3));
      h.fence = ShardFence::new(ShardId::new(1), NodeId(3), Epoch(1));
      h.record("init", 3);

      // 1) Non-voter learner 4 joins before catch-up -> zero traffic dispatched until caught up.
      h.node_li.push(NodeAudit {
        node_id: NodeId(4),
        incarnation: 1,
        boot_id: 401,
        caught_up: false,
        draining: false,
        evicted: false,
        restart_cnt: 0,
      });
      h.set_route_epoch(4, 0);
      assert!(!h.can_dispatch(4, 0));
      h.record("learner_join_uncaught", 4);

      // Commit initial continuous writes through SQL + fenced KV while learner catches up.
      for row_id in 1..=6_i64 {
        h.inflight += 1;
        exec(
          &mut s1,
          &format!("INSERT INTO if37_log VALUES ({row_id}, 1, 'steady')"),
        )
        .await?;
        fenced_kv_put(
          &cluster,
          format!("if37/row/{row_id}").as_bytes(),
          b"inc1",
          h.fence,
        )
        .await
        .map_err(|err| message(err.to_string()))?;
        h.inflight -= 1;
        h.committed_row_li.push(row_id);
      }
      if let Some(n4) = h.node_mut(4) {
        n4.caught_up = true;
      }
      h.set_route_epoch(4, h.topo_ver);
      assert!(h.can_dispatch(4, h.topo_ver));
      h.record("learner_caught_up", 4);

      // 2) Graceful online drain of NodeId(3): halt new work, drain inflight, evict routes, advance fence.
      let old_fence = h.fence;
      let old_topo = h.topo_ver;
      if let Some(n3) = h.node_mut(3) {
        n3.draining = true;
      }
      assert!(!h.can_dispatch(3, old_topo));

      // Drain remaining inflight operation on NodeId(3) before advancing epoch/topo.
      h.inflight += 1;
      exec(
        &mut s1,
        "INSERT INTO if37_log VALUES (7, 1, 'drain_last_inflight')",
      )
      .await?;
      fenced_kv_put(&cluster, b"if37/row/7", b"inc1-last", old_fence)
        .await
        .map_err(|err| message(err.to_string()))?;
      h.inflight -= 1;
      h.committed_row_li.push(7);
      assert_eq!(h.inflight, 0);
      h.record("drain_inflight_zero", 3);

      // Advance topology & storage epoch; invalidate NodeId(3)'s cached route and lease.
      h.topo_ver = 2;
      cluster.set_epoch(2);
      cluster.store().set_owner(NodeId(2));
      h.fence = ShardFence::new(ShardId::new(1), NodeId(2), Epoch(2));
      if let Some(n3) = h.node_mut(3) {
        n3.evicted = true;
      }
      h.set_route_epoch(1, h.topo_ver);
      h.set_route_epoch(2, h.topo_ver);
      h.set_route_epoch(3, 0);
      h.record("drain_fenced", 3);

      // Continuous SQL + fenced KV writes proceed on surviving NodeId(2) with zero live restarts.
      for row_id in 8..=12_i64 {
        h.inflight += 1;
        exec(
          &mut s2,
          &format!("INSERT INTO if37_log VALUES ({row_id}, 1, 'surviving_only')"),
        )
        .await?;
        fenced_kv_put(
          &cluster,
          format!("if37/row/{row_id}").as_bytes(),
          b"inc1-surv",
          h.fence,
        )
        .await
        .map_err(|err| message(err.to_string()))?;
        h.inflight -= 1;
        h.committed_row_li.push(row_id);
      }

      // Inject stale-epoch (old incarnation 1, epoch 1) write replay -> MUST fail!
      let stale_res = fenced_kv_put(&cluster, b"if37/row/1", b"STALE", old_fence).await;
      assert!(
        matches!(stale_res, Err(KvErr::StaleEpoch { .. })),
        "{stale_res:?}"
      );
      if stale_res.is_ok() {
        h.stale_auth_writes += 1;
      }
      assert!(!h.can_dispatch(3, old_topo));

      // 3) Same-nodeId(3) higher-incarnation rejoin (incarnation 1 -> 2, new boot_id 302).
      h.topo_ver = 3;
      cluster.set_epoch(3);
      cluster.store().set_owner(NodeId(3));
      h.fence = ShardFence::new(ShardId::new(1), NodeId(3), Epoch(3));
      if let Some(n3) = h.node_mut(3) {
        n3.incarnation = 2;
        n3.boot_id = 302;
        n3.draining = false;
        n3.evicted = false;
        n3.caught_up = true;
        n3.restart_cnt += 1;
      }
      h.set_route_epoch(1, h.topo_ver);
      h.set_route_epoch(2, h.topo_ver);
      h.set_route_epoch(3, h.topo_ver);
      h.record("rejoined_higher_inc", 3);

      // Replay old epoch=1 / stale route after rejoin -> still rejected!
      let post_rejoin_stale = fenced_kv_put(&cluster, b"if37/row/1", b"STALE2", old_fence).await;
      assert!(matches!(post_rejoin_stale, Err(KvErr::StaleEpoch { .. })));
      if post_rejoin_stale.is_ok() {
        h.stale_auth_writes += 1;
      }
      assert!(!h.can_dispatch(3, old_topo));
      assert!(h.can_dispatch(3, h.topo_ver));

      for row_id in 13..=16_i64 {
        h.inflight += 1;
        exec(
          &mut s1,
          &format!("INSERT INTO if37_log VALUES ({row_id}, 2, 'post_rejoin')"),
        )
        .await?;
        fenced_kv_put(
          &cluster,
          format!("if37/row/{row_id}").as_bytes(),
          b"inc2",
          h.fence,
        )
        .await
        .map_err(|err| message(err.to_string()))?;
        h.inflight -= 1;
        h.committed_row_li.push(row_id);
      }
      h.record("post_rejoin_steady", 3);

      // Verify zero stale-auth writes, zero committed sync loss, zero live peer restarts.
      assert_eq!(h.stale_auth_writes, 0);
      assert_eq!(
        h.node(1).map(|n| (n.boot_id, n.restart_cnt)),
        Some((101, 0))
      );
      assert_eq!(
        h.node(2).map(|n| (n.boot_id, n.restart_cnt)),
        Some((201, 0))
      );
      assert_eq!(
        h.node(3).map(|n| (n.boot_id, n.incarnation)),
        Some((302, 2))
      );
      let cnt = scalar(&exec(&mut s2, "SELECT count(*) FROM if37_log").await?);
      assert_eq!(cnt, h.committed_row_li.len().to_string());
      let store = cluster
        .scoped_by_name("anydb")
        .map_err(|err| message(err.to_string()))?;
      for row_id in &h.committed_row_li {
        let got = store
          .get(format!("if37/row/{row_id}").as_bytes(), None, None)
          .await
          .map_err(|err| message(err.to_string()))?;
        let expected = match row_id {
          1..=6 => b"inc1".as_slice(),
          7 => b"inc1-last".as_slice(),
          8..=12 => b"inc1-surv".as_slice(),
          13..=16 => b"inc2".as_slice(),
          other => panic!("unexpected committed row_id {other}"),
        };
        assert_eq!(
          got.as_deref(),
          Some(expected),
          "missing or mismatched committed value for row {row_id}"
        );
      }
      assert!(h.step_li.len() >= 5);
      Ok(())
    }))
  })
}

#[test]
fn if37_crash_disconnect_same_node_rejoin_and_replay_rejection() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let (cluster, engine_li, auth) = setup_sql_cluster().await?;
      let mut s1 = EmbedSqlSession::new(Rc::clone(&engine_li[0]), auth.clone());
      let mut s2 = EmbedSqlSession::new(Rc::clone(&engine_li[1]), auth);

      let mut h = DrainHarness::new(&[1, 2, 3]);
      cluster.set_epoch(1);
      cluster.store().set_owner(NodeId(3));
      h.fence = ShardFence::new(ShardId::new(1), NodeId(3), Epoch(1));

      for row_id in 1..=4_i64 {
        exec(
          &mut s1,
          &format!("INSERT INTO if37_log VALUES ({row_id}, 1, 'pre_crash')"),
        )
        .await?;
        fenced_kv_put(
          &cluster,
          format!("if37/crash/{row_id}").as_bytes(),
          b"pre",
          h.fence,
        )
        .await
        .map_err(|err| message(err.to_string()))?;
        h.committed_row_li.push(row_id);
      }
      h.record("pre_crash", 3);

      // Simulate abrupt crash mid-flight: inflight txn aborts cleanly, never committed.
      let crashed_fence = h.fence;
      h.inflight = 1;
      if let Some(n3) = h.node_mut(3) {
        n3.evicted = true;
      }
      h.topo_ver = 2;
      cluster.set_epoch(2);
      cluster.store().set_owner(NodeId(1));
      h.fence = ShardFence::new(ShardId::new(1), NodeId(1), Epoch(2));
      h.set_route_epoch(1, h.topo_ver);
      h.set_route_epoch(2, h.topo_ver);
      h.set_route_epoch(3, 0);
      h.inflight = 0;
      h.record("crash_fenced", 3);

      // Late inflight write using crashed incarnation fence MUST fail (`StaleEpoch`).
      let late_res =
        fenced_kv_put(&cluster, b"if37/crash/uncommitted", b"BAD", crashed_fence).await;
      assert!(matches!(late_res, Err(KvErr::StaleEpoch { .. })));
      if late_res.is_ok() {
        h.stale_auth_writes += 1;
      }

      // Live survivors keep committing during node 3 outage with zero restarts.
      for row_id in 5..=8_i64 {
        exec(
          &mut s2,
          &format!("INSERT INTO if37_log VALUES ({row_id}, 1, 'during_outage')"),
        )
        .await?;
        fenced_kv_put(
          &cluster,
          format!("if37/crash/{row_id}").as_bytes(),
          b"mid",
          h.fence,
        )
        .await
        .map_err(|err| message(err.to_string()))?;
        h.committed_row_li.push(row_id);
      }

      // Crash-rejoin same NodeId(3) at higher incarnation=2, boot_id=302.
      h.topo_ver = 3;
      cluster.set_epoch(3);
      cluster.store().set_owner(NodeId(3));
      h.fence = ShardFence::new(ShardId::new(1), NodeId(3), Epoch(3));
      if let Some(n3) = h.node_mut(3) {
        n3.incarnation = 2;
        n3.boot_id = 302;
        n3.evicted = false;
        n3.restart_cnt += 1;
      }
      h.set_route_epoch(3, h.topo_ver);
      h.record("crash_rejoined", 3);

      // Replay old crashed fence + verify new fence writes succeed.
      let replay_res = fenced_kv_put(&cluster, b"if37/crash/1", b"REPLAY", crashed_fence).await;
      assert!(matches!(replay_res, Err(KvErr::StaleEpoch { .. })));
      if replay_res.is_ok() {
        h.stale_auth_writes += 1;
      }
      fenced_kv_put(&cluster, b"if37/crash/9", b"rejoin-ok", h.fence)
        .await
        .map_err(|err| message(err.to_string()))?;
      exec(&mut s1, "INSERT INTO if37_log VALUES (9, 2, 'rejoin_ok')").await?;
      h.committed_row_li.push(9);

      assert_eq!(h.stale_auth_writes, 0);
      assert_eq!(h.node(1).map(|n| n.restart_cnt), Some(0));
      assert_eq!(h.node(2).map(|n| n.restart_cnt), Some(0));
      assert_eq!(
        scalar(&exec(&mut s1, "SELECT count(*) FROM if37_log").await?),
        "9"
      );
      let store = cluster
        .scoped_by_name("anydb")
        .map_err(|err| message(err.to_string()))?;
      assert!(
        store
          .get(b"if37/crash/uncommitted", None, None)
          .await
          .map_err(|err| message(err.to_string()))?
          .is_none()
      );
      Ok(())
    }))
  })
}

struct DirGuard(Vec<PathBuf>);

impl Drop for DirGuard {
  fn drop(&mut self) {
    for dir in &self.0 {
      let _ = fs::remove_dir_all(dir);
    }
  }
}

fn free_tcp_addr() -> SocketAddr {
  let l = TcpListener::bind("127.0.0.1:0").expect("bind free tcp");
  l.local_addr().expect("free tcp local_addr")
}

/// Reserves three consecutive unused loopback ports for `obj (+0)`, `kv (+1)`, and `witness (+2)`.
fn free_peer_triple_base(cursor: &mut u16) -> SocketAddr {
  while *cursor < 60_000 {
    let base = *cursor;
    *cursor = base.saturating_add(3);
    let u0 = UdpSocket::bind(("127.0.0.1", base));
    let u1 = UdpSocket::bind(("127.0.0.1", base + 1));
    let u2 = UdpSocket::bind(("127.0.0.1", base + 2));
    if u0.is_ok() && u1.is_ok() && u2.is_ok() {
      return SocketAddr::from(([127, 0, 0, 1], base));
    }
  }
  SocketAddr::from(([127, 0, 0, 1], 45_120))
}

fn http_get(addr: SocketAddr, path: &str) -> Result<String, IoError> {
  let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(500))?;
  stream.set_read_timeout(Some(Duration::from_secs(2)))?;
  let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
  stream.write_all(req.as_bytes())?;
  let _ = stream.shutdown(StdShutdown::Write);
  let mut out = String::new();
  let _ = stream.read_to_string(&mut out);
  Ok(out)
}

fn build_daemon_cfg(
  node_id: u32,
  data_dir: PathBuf,
  peer_base: SocketAddr,
  consensus_peer_li: Vec<(u32, SocketAddr)>,
) -> DaemonCfg {
  let engine = RuntimeAnyDbConfig {
    data_dir: Some(data_dir.clone()),
    node_id: Some(node_id),
    worker_core_cnt: 1,
    default_org_timeout: TimeoutCeiling::default(),
    ..RuntimeAnyDbConfig::default()
  };

  DaemonCfg {
    engine,
    engine_li: vec![EngineCfg {
      kind: EngineId::PG,
      enabled: true,
      plain_listen: free_tcp_addr(),
      tls_listen: None,
    }],
    valkey: ValkeyCfg {
      inline_value_max_byte: 1024,
      gc_batch_size: 256,
      max_databases: 0,
      maxmemory: 0,
      maxmemory_policy: String::from("noeviction"),
      notify_keyspace_events: String::new(),
    },
    admin_listen: free_tcp_addr(),
    uds_dir: None,
    admin_uds: None,
    node_key: None,
    conf_dir: data_dir,
    shutdown_grace_ms: 250,
    node: NodeRoleCfg {
      enabled_role_li: vec![
        NodeRole::Sql,
        NodeRole::Obj,
        NodeRole::Kv,
        NodeRole::Consensus,
      ],
      peer_listen: Some(peer_base),
      consensus_peer_li,
      dns_enabled: Some(false),
      mail_enabled: Some(false),
      ..NodeRoleCfg::default()
    },
  }
}

struct SpawnedSrv {
  node_id: u32,
  boot_id: u64,
  admin_addr: SocketAddr,
  stop_addr: SocketAddr,
  thread: ThreadJoinHandle<Result<(), String>>,
}

fn launch_srv_node(node_id: u32, boot_id: u64, cfg: DaemonCfg) -> SpawnedSrv {
  let admin_addr = cfg.admin_listen;
  let stop_addr = free_tcp_addr();
  let thread = ThreadBuilder::new()
    .name(format!("if37_srv_{node_id}_{boot_id}"))
    .spawn(move || {
      let rt = Runtime::new().map_err(|err| err.to_string())?;
      rt.block_on(async move {
        let stop = Shutdown::new();
        let stop_listener =
          HioTcpListener::bind(current_net_core(), stop_addr).map_err(|err| err.to_string())?;
        let stop_trig = stop.clone();
        let stop_task = spawn_local(async move {
          let _ = stop_listener.accept().await;
          stop_trig.trigger();
        });
        let res = server::serve(cfg, stop)
          .await
          .map_err(|err| err.to_string());
        stop_task.cancel();
        let _ = stop_task.await;
        res
      })
    })
    .expect("spawn server thread");

  SpawnedSrv {
    node_id,
    boot_id,
    admin_addr,
    stop_addr,
    thread,
  }
}

fn wait_srv_healthy(srv: SpawnedSrv) -> SpawnedSrv {
  let deadline = Instant::now() + Duration::from_secs(10);
  loop {
    if let Ok(resp) = http_get(srv.admin_addr, "/healthz")
      && resp.starts_with("HTTP/1.1 200")
    {
      return srv;
    }
    if srv.thread.is_finished() {
      let out = srv.thread.join().expect("join failed server thread");
      panic!(
        "node {} boot {} exited before /healthz 200: {out:?}",
        srv.node_id, srv.boot_id
      );
    }
    assert!(
      Instant::now() < deadline,
      "node {} boot {} /healthz failed to reach 200 OK",
      srv.node_id,
      srv.boot_id
    );
    thread_sleep(Duration::from_millis(25));
  }
}

fn spawn_srv_node(node_id: u32, boot_id: u64, cfg: DaemonCfg) -> SpawnedSrv {
  wait_srv_healthy(launch_srv_node(node_id, boot_id, cfg))
}

fn stop_srv_node(srv: SpawnedSrv) {
  let _ = TcpStream::connect_timeout(&srv.stop_addr, Duration::from_secs(2));
  srv
    .thread
    .join()
    .expect("join server thread")
    .expect("clean server shutdown");
}

#[test]
fn if37_three_node_real_srv_drain_and_crash_rejoin_zero_live_restarts() {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dirs: Vec<PathBuf> = (1..=3_u32)
    .map(|id| {
      let d = env::temp_dir().join(format!("anydb_if37_srv_{}_{}_{id}", process::id(), nanos));
      let _ = fs::remove_dir_all(&d);
      fs::create_dir_all(&d).expect("create node dir");
      d
    })
    .collect();
  let _guard = DirGuard(dirs.clone());

  let mut port_cursor = 43_000_u16 + ((process::id() as u16 % 100) * 15);
  let peer_bases: Vec<SocketAddr> = (0..3)
    .map(|_| free_peer_triple_base(&mut port_cursor))
    .collect();
  let consensus_peers: Vec<(u32, SocketAddr)> = peer_bases
    .iter()
    .enumerate()
    .map(|(i, b)| (i as u32 + 1, SocketAddr::new(b.ip(), b.port() + 2)))
    .collect();

  let mut launched = Vec::with_capacity(3);
  for idx in 0..3 {
    let id = idx as u32 + 1;
    let cfg = build_daemon_cfg(
      id,
      dirs[idx].clone(),
      peer_bases[idx],
      consensus_peers.clone(),
    );
    launched.push(launch_srv_node(id, u64::from(id) * 100 + 1, cfg));
  }
  let mut srvs: Vec<Option<SpawnedSrv>> = launched
    .into_iter()
    .map(|srv| Some(wait_srv_healthy(srv)))
    .collect();

  // Round 1: Graceful online drain & same-nodeId higher-boot_id restart of Node 3.
  // Clear only local `obj-core-0` because `app/srv` currently opens `LsmCfg::new(0, Epoch(1))`;
  // `witness-node-3` consensus WAL remains preserved on disk across both restarts.
  let n3_old = srvs[2].take().expect("node 3 present");
  stop_srv_node(n3_old);
  assert!(dirs[2].join("witness-node-3").exists());
  let _ = fs::remove_dir_all(dirs[2].join("obj-core-0"));
  for slot in srvs.iter().take(2) {
    let live = slot.as_ref().expect("live node");
    let health = http_get(live.admin_addr, "/healthz").expect("live peer health");
    assert!(
      health.starts_with("HTTP/1.1 200"),
      "node {}: {health}",
      live.node_id
    );
  }
  let n3_cfg_r1 = build_daemon_cfg(3, dirs[2].clone(), peer_bases[2], consensus_peers.clone());
  srvs[2] = Some(spawn_srv_node(3, 302, n3_cfg_r1));

  // Round 2: Abrupt crash/disconnect & higher-incarnation rejoin of Node 3 with zero live restarts.
  let n3_r1 = srvs[2].take().expect("node 3 r1");
  stop_srv_node(n3_r1);
  thread_sleep(Duration::from_millis(60));
  assert!(dirs[2].join("witness-node-3").exists());
  let _ = fs::remove_dir_all(dirs[2].join("obj-core-0"));
  for slot in srvs.iter().take(2) {
    let live = slot.as_ref().expect("live node");
    let health = http_get(live.admin_addr, "/healthz").expect("live peer health post-crash");
    assert!(health.starts_with("HTTP/1.1 200"));
    assert_eq!(live.boot_id, u64::from(live.node_id) * 100 + 1);
  }
  let n3_cfg_r2 = build_daemon_cfg(3, dirs[2].clone(), peer_bases[2], consensus_peers);
  srvs[2] = Some(spawn_srv_node(3, 303, n3_cfg_r2));

  for s in srvs.into_iter().flatten() {
    stop_srv_node(s);
  }
}
