//! End-to-end `UpdateEndpoints` hot-reconfiguration test across KV (`DATA`) and `role-compact`
//! (`BULK`) clients without interrupting ongoing SQL reads and writes.

use std::{
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::Path,
  sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
  },
  thread::{self, JoinHandle},
  time::{Duration, Instant},
};

use anydb_net::Shutdown;
use anydb_runtime_meta::{AnyDbConfig, SharedEngineCfg};
use anydb_spi_type::{EngineId, NetClass, NodeEndpoint, NodeEndpointSet, NodeId};
use anydb_srv::{
  DaemonCfg,
  config::{ConfDirServicesCfg, EngineCfg},
  role::{CompiledRoleMask, NodeRole, NodeRoleCfg, validate_node_roles},
  server::{
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_topo::fetch_snapshot_from_seeds,
    node_witness::{WitnessBootOpts, boot_node_witness_with_relay_and_cluster_identity},
  },
};
use hio::{Either, Runtime, select, signal::ShutdownFlag};
use hio_exec::cold_pin;

use super::{
  harness::{
    ChildGuard, DirGuard, MpRoleMode, PG_DATABASE, PG_PASSWORD, PG_USER, PgConn, err_str,
    free_peer_block, free_tcp_addr, http_get, peer_off, unique_dir, wait_admin_ready, wait_ready,
  },
  proxy::UdpPathProxy,
  scenarios::{client_spec, local_ep},
};

const NODE_STACK_BYTES: usize = 16 * 1024 * 1024;
const WRITER_STACK_BYTES: usize = 8 * 1024 * 1024;

struct Node1Ctrl {
  ready: Arc<AtomicBool>,
  phase1_flag: ShutdownFlag,
  phase1_done: Arc<AtomicU64>,
  phase2_flag: ShutdownFlag,
  phase2_done: Arc<AtomicU64>,
  stop_flag: ShutdownFlag,
  join: Option<JoinHandle<Result<(), String>>>,
}

impl Drop for Node1Ctrl {
  fn drop(&mut self) {
    self.stop_flag.set();
    if let Some(join) = self.join.take() {
      let _ = join.join();
    }
  }
}

fn spawn_node1_with_topo_ctrl(
  root: &Path,
  p_a: SocketAddr,
  p_b: SocketAddr,
  ep_a: NodeEndpoint,
  ep_b: NodeEndpoint,
) -> Result<Node1Ctrl, String> {
  let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);
  let conf1 = root.join("conf_n1");
  let data1 = root.join("data_n1");
  fs::create_dir_all(&conf1).map_err(err_str)?;
  let cfg = DaemonCfg {
    engine: AnyDbConfig {
      shared: SharedEngineCfg {
        data_dir: Some(data1),
        node_id: Some(1),
        worker_core_cnt: 1,
        usage_flush_interval_ms: 60_000,
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    },
    engine_li: vec![EngineCfg {
      kind: EngineId::PG,
      enabled: false,
      plain_listen: free_tcp_addr(v4)?,
      tls_listen: None,
    }],
    admin_listen: free_tcp_addr(v4)?,
    uds_dir: None,
    admin_uds: None,
    node_key: None,
    conf_dir: conf1,
    shutdown_grace_ms: 1_500,
    node: NodeRoleCfg {
      enabled_role_li: vec![NodeRole::Kv, NodeRole::Obj, NodeRole::Consensus],
      peer_listen: Some(p_a),
      consensus_peer_li: vec![(1, peer_off(p_a, 2))],
      cluster_id: Some(1),
      shard_count: Some(8),
      dns_enabled: Some(false),
      mail_enabled: Some(false),
      ..NodeRoleCfg::default()
    },
    dir_services: ConfDirServicesCfg {
      peer_listen_li: vec![p_a, p_b],
      advertise_endpoint_li: Some(NodeEndpointSet::single(ep_a).map_err(err_str)?),
      ..ConfDirServicesCfg::default()
    },
  };
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).map_err(err_str)?;
  let set_ab = NodeEndpointSet::new([ep_a, ep_b]).map_err(err_str)?;
  let set_b = NodeEndpointSet::single(ep_b).map_err(err_str)?;

  let ready = Arc::new(AtomicBool::new(false));
  let phase1_flag = ShutdownFlag::new();
  let phase1_done = Arc::new(AtomicU64::new(0));
  let phase2_flag = ShutdownFlag::new();
  let phase2_done = Arc::new(AtomicU64::new(0));
  let stop_flag = ShutdownFlag::new();

  let t_ready = Arc::clone(&ready);
  let t_p1_flag = phase1_flag.clone();
  let t_p1_done = Arc::clone(&phase1_done);
  let t_p2_flag = phase2_flag.clone();
  let t_p2_done = Arc::clone(&phase2_done);
  let t_stop = stop_flag.clone();

  let join = thread::Builder::new()
    .name(String::from("g11_node1_upd_ep"))
    .stack_size(NODE_STACK_BYTES)
    .spawn(move || -> Result<(), String> {
      let rt = Runtime::new().map_err(err_str)?;
      rt.block_on(cold_pin(|| async move {
        let stop = Shutdown::new();
        let (obj_opt, obj_hs) = cold_pin(|| boot_node_obj(&cfg, roles, 0, &stop))
          .await
          .map_err(err_str)?;
        let obj = obj_opt.ok_or_else(|| String::from("node1 local obj store missing"))?;
        let mesh = KvNodeMesh::new(1, 8);
        if let Some(dir) = cfg.engine.shared.data_dir.as_deref() {
          let _ = mesh.plan_cache_budget_for_dir(dir);
        }
        let witness_h = cold_pin(|| {
          boot_node_witness_with_relay_and_cluster_identity(
            &cfg,
            roles,
            WitnessBootOpts {
              node_id: 1,
              core_idx: 0,
              relay: Some(mesh.witness().clone()),
              cluster_identity: obj.stable_cluster_identity(),
            },
            &stop,
          )
        })
        .await
        .map_err(err_str)?;
        let (_kv_opt, kv_hs) = cold_pin(|| {
          boot_node_kv_with_mesh(
            &cfg,
            roles,
            NodeKvBootOpts {
              node_id: 1,
              core_idx: 0,
              obj: Some(obj),
              mesh: Some(mesh.clone()),
            },
            &stop,
          )
        })
        .await
        .map_err(err_str)?;
        t_ready.store(true, Ordering::Release);

        let mut phase_err: Option<String> = None;
        if matches!(
          select(t_stop.wait(), t_p1_flag.wait()).await,
          Either::Right(())
        ) {
          match apply_node1_update(&mesh, &set_ab).await {
            Ok(ver) => t_p1_done.store(ver, Ordering::Release),
            Err(err) => {
              t_p1_done.store(u64::MAX, Ordering::Release);
              phase_err = Some(err);
            }
          }
        }
        if phase_err.is_none()
          && matches!(
            select(t_stop.wait(), t_p2_flag.wait()).await,
            Either::Right(())
          )
        {
          match apply_node1_update(&mesh, &set_b).await {
            Ok(ver) => t_p2_done.store(ver, Ordering::Release),
            Err(err) => {
              t_p2_done.store(u64::MAX, Ordering::Release);
              phase_err = Some(err);
            }
          }
        }
        t_stop.wait().await;
        stop.trigger();
        for h in obj_hs.into_iter().chain(kv_hs).chain(witness_h) {
          let _ = h.await;
        }
        match phase_err {
          Some(err) => Err(err),
          None => Ok(()),
        }
      }))
    })
    .map_err(err_str)?;

  Ok(Node1Ctrl {
    ready,
    phase1_flag,
    phase1_done,
    phase2_flag,
    phase2_done,
    stop_flag,
    join: Some(join),
  })
}

async fn apply_node1_update(mesh: &KvNodeMesh, ep_set: &NodeEndpointSet) -> Result<u64, String> {
  let (_, _, snap) = mesh.topo().build_snapshot().await.map_err(err_str)?;
  let inc = snap
    .member_li
    .iter()
    .find(|m| m.id == NodeId::new(1))
    .map(|m| m.incarnation)
    .ok_or_else(|| String::from("node 1 missing from snapshot"))?;
  let changed = mesh
    .topo()
    .update_member_endpoints(NodeId::new(1), inc, ep_set.clone(), snap.ver)
    .await
    .map_err(err_str)?;
  if !changed {
    return Err(String::from("update_member_endpoints did not apply"));
  }
  let (ver, ..) = mesh.topo().build_snapshot().await.map_err(err_str)?;
  Ok(ver)
}

fn wait_phase_done(done: &AtomicU64, label: &str, budget: Duration) -> Result<u64, String> {
  let deadline = Instant::now() + budget;
  loop {
    let val = done.load(Ordering::Acquire);
    if val == u64::MAX {
      return Err(format!("{label} failed inside node1"));
    }
    if val > 0 {
      return Ok(val);
    }
    if Instant::now() >= deadline {
      return Err(format!("{label} timed out after {budget:?}"));
    }
    thread::sleep(Duration::from_millis(20));
  }
}

fn wait_topo_condition(
  seed: SocketAddr,
  budget: Duration,
  pred: impl Fn(u64, usize) -> bool,
) -> Result<(), String> {
  let rt = Runtime::new().map_err(err_str)?;
  let deadline = Instant::now() + budget;
  loop {
    if let Ok((_, snap)) = rt.block_on(Box::pin(fetch_snapshot_from_seeds(&[seed], 0))) {
      let ep_cnt = snap
        .member_li
        .iter()
        .find(|m| m.id == NodeId::new(1))
        .map_or(0, |m| m.endpoint_li.len());
      if pred(snap.ver.0, ep_cnt) {
        return Ok(());
      }
    }
    if Instant::now() >= deadline {
      return Err(format!("topology condition on {seed} timed out"));
    }
    thread::sleep(Duration::from_millis(50));
  }
}

/// Verifies `UpdateEndpoints` hot-add and retirement of endpoints without interrupting ongoing
/// SQL reads/writes (`DATA` plane) or `role-compact` object polling (`BULK` plane).
pub(super) fn run_update_endpoints_hot_reconfigure_and_compact() -> Result<(), String> {
  let root = unique_dir("update_ep_compact")?;
  let _guard = DirGuard(root.clone());
  let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);

  let p_a = free_peer_block(v4)?;
  let p_b = free_peer_block(v4)?;
  let (proxy_a_kv, proxy_a_obj) = UdpPathProxy::new_contiguous_pair(p_a, Duration::ZERO)?;
  let (proxy_b_kv, proxy_b_obj) = UdpPathProxy::new_contiguous_pair(p_b, Duration::ZERO)?;

  let ep_a = local_ep(proxy_a_kv.front_addr(), NetClass::Private, 0, 200)?;
  let ep_b = local_ep(proxy_b_kv.front_addr(), NetClass::Private, 1, 150)?;
  let mut node1 = spawn_node1_with_topo_ctrl(&root, p_a, p_b, ep_a, ep_b)?;

  let ready_dl = Instant::now() + Duration::from_secs(60);
  while !node1.ready.load(Ordering::Acquire) {
    if Instant::now() >= ready_dl {
      return Err(String::from("node1 failed to become ready"));
    }
    thread::sleep(Duration::from_millis(50));
  }

  let gw_spec = client_spec(
    &root,
    2,
    MpRoleMode::Gateway,
    vec![p_a],
    vec![proxy_a_obj.front_addr()],
    Vec::new(),
  )?;
  let mut gw = ChildGuard::spawn(&gw_spec)?;
  wait_ready(
    gw_spec.admin_listen,
    gw_spec.pg_listen,
    Duration::from_secs(90),
  )?;

  let compact_spec = client_spec(
    &root,
    3,
    MpRoleMode::Compact,
    vec![p_a],
    vec![proxy_a_obj.front_addr()],
    Vec::new(),
  )?;
  let mut compact = ChildGuard::spawn(&compact_spec)?;
  wait_admin_ready(compact_spec.admin_listen, Duration::from_secs(90))?;

  let probe_dl = Instant::now() + Duration::from_secs(15);
  while proxy_a_obj.tx_packets() == 0 {
    if Instant::now() >= probe_dl {
      return Err(String::from(
        "compact worker never probed obj store via initial BULK path",
      ));
    }
    thread::sleep(Duration::from_millis(40));
  }

  let mut cgw = PgConn::connect(gw_spec.pg_listen, PG_USER, PG_PASSWORD, PG_DATABASE)?;
  cgw.query("CREATE TABLE g11_upd_ep (id INT PRIMARY KEY, v INT)")?;
  for id in 1..=10_u32 {
    cgw.query(&format!(
      "INSERT INTO g11_upd_ep VALUES ({id}, {})",
      id * 11
    ))?;
  }
  assert!(proxy_a_kv.tx_packets() > 0);
  assert_eq!(proxy_b_kv.tx_packets(), 0);
  assert_eq!(proxy_b_obj.tx_packets(), 0);

  // Ensure node1's local `NodeTopoCoord` has synced the gateway + compact member announcements
  // from the local witness before mutating endpoints.
  let rt = Runtime::new().map_err(err_str)?;
  let (_, w_snap) = rt
    .block_on(Box::pin(fetch_snapshot_from_seeds(&[peer_off(p_a, 2)], 0)))
    .map_err(err_str)?;
  wait_topo_condition(p_a, Duration::from_secs(15), |ver, _| ver >= w_snap.ver.0)?;

  // Keep continuous SQL reads and writes running across both UpdateEndpoints phases.
  let stop_rw = Arc::new(AtomicBool::new(false));
  let stop_rw_flag = Arc::clone(&stop_rw);
  let gw_pg = gw_spec.pg_listen;
  let rw_handle = thread::Builder::new()
    .stack_size(WRITER_STACK_BYTES)
    .spawn(move || -> Result<u32, String> {
      let mut conn = PgConn::connect(gw_pg, PG_USER, PG_PASSWORD, PG_DATABASE)?;
      let mut next_id = 11_u32;
      while !stop_rw_flag.load(Ordering::Relaxed) {
        conn.query(&format!(
          "INSERT INTO g11_upd_ep VALUES ({next_id}, {})",
          next_id * 11
        ))?;
        let got = conn.scalar(&format!("SELECT v FROM g11_upd_ep WHERE id = {next_id}"))?;
        if got != Some((next_id * 11).to_string()) {
          return Err(format!("read-your-writes mismatch on {next_id}: {got:?}"));
        }
        next_id += 1;
        thread::sleep(Duration::from_millis(20));
      }
      conn.close()?;
      Ok(next_id - 1)
    })
    .map_err(err_str)?;

  // Phase 1: hot-add endpoint B alongside endpoint A.
  node1.phase1_flag.set();
  let ver1 = wait_phase_done(
    &node1.phase1_done,
    "phase1 hot-add",
    Duration::from_secs(15),
  )?;
  wait_topo_condition(p_a, Duration::from_secs(15), |ver, eps| {
    ver >= ver1 && eps == 2
  })?;
  let expand_dl = Instant::now() + Duration::from_secs(10);
  while proxy_b_kv.tx_packets() == 0 || proxy_b_obj.tx_packets() == 0 {
    if Instant::now() >= expand_dl {
      stop_rw.store(true, Ordering::Relaxed);
      let _ = rw_handle.join();
      return Err(format!(
        "hot-added path B did not receive traffic (kv={}, obj={})",
        proxy_b_kv.tx_packets(),
        proxy_b_obj.tx_packets()
      ));
    }
    thread::sleep(Duration::from_millis(40));
  }

  // Phase 2: retire endpoint A, leaving only endpoint B, and blackhole A completely.
  node1.phase2_flag.set();
  let ver2 = wait_phase_done(&node1.phase2_done, "phase2 retire", Duration::from_secs(15))?;
  wait_topo_condition(p_a, Duration::from_secs(15), |ver, eps| {
    ver >= ver2 && eps == 1
  })?;
  thread::sleep(Duration::from_millis(300));
  proxy_a_kv.set_active(false);
  proxy_a_obj.set_active(false);

  let b_kv_0 = proxy_b_kv.tx_packets();
  let b_obj_0 = proxy_b_obj.tx_packets();
  let post_dl = Instant::now() + Duration::from_secs(10);
  while proxy_b_kv.tx_packets() <= b_kv_0 + 5 || proxy_b_obj.tx_packets() <= b_obj_0 + 2 {
    if Instant::now() >= post_dl {
      stop_rw.store(true, Ordering::Relaxed);
      let _ = rw_handle.join();
      return Err(format!(
        "traffic did not continue on endpoint B after retiring A (kv: {b_kv_0}->{}, obj: {b_obj_0}->{})",
        proxy_b_kv.tx_packets(),
        proxy_b_obj.tx_packets()
      ));
    }
    thread::sleep(Duration::from_millis(40));
  }

  stop_rw.store(true, Ordering::Relaxed);
  let max_written = rw_handle
    .join()
    .map_err(|_| String::from("continuous rw thread panicked"))??;

  assert!(http_get(gw_spec.admin_listen, "/healthz")?.contains("200"));
  assert!(http_get(compact_spec.admin_listen, "/healthz")?.contains("200"));
  assert_eq!(
    cgw.scalar("SELECT COUNT(*) FROM g11_upd_ep")?,
    Some(max_written.to_string())
  );

  let _ = cgw.close();
  assert!(compact.stop_and_wait(Duration::from_secs(60))?.success());
  assert!(gw.stop_and_wait(Duration::from_secs(60))?.success());
  node1.stop_flag.set();
  if let Some(join) = node1.join.take() {
    join
      .join()
      .map_err(|_| String::from("node1 thread panicked"))??;
  }
  Ok(())
}
