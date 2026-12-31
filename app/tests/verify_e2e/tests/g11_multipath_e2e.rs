//! `G11` end-to-end multi-path and dual-stack cluster regression tests.
//!
//! Covers:
//! 1. `node.nt` parsing of `peer_listen_li`, `advertise_endpoint_li`, and `consensus.witness_li`.
//! 2. Multi-process IPv4 multi-path cluster (`peer_listen_li` + `advertise_endpoint_li` across two
//!    NIC groups), unreachable-primary failover for a stateless gateway, and continuous writes across
//!    single-node loss with explicit `<= 2000 ms` failover write SLA assertions.
//! 3. Dual-NIC multi-path concurrent write traffic distribution and aggregation across NIC groups.
//! 4. Explicit `[::1]` loopback bindability probe and live dual-stack IPv4 + IPv6 multi-path cluster
//!    connectivity when IPv6 loopback is available on the host.
//! 5. Low-RTT local path preference over a higher-weight high-latency cross-region path.
//! 6. Single-link blackhole `<= 500 ms` failover while all storage and gateway nodes stay alive.
//! 7. Dynamic `UpdateEndpoints` hot-add and retirement across KV (`DATA`) and `role-compact`
//!    (`BULK`) paths without interrupting ongoing reads and writes.

#![recursion_limit = "256"]

#[path = "g11_multipath_e2e/harness.rs"]
mod harness;
#[cfg(feature = "quic-mtls")]
#[path = "g11_multipath_e2e/mtls.rs"]
mod mtls;
#[path = "g11_multipath_e2e/mtls_conf.rs"]
mod mtls_conf;
#[path = "g11_multipath_e2e/proxy.rs"]
mod proxy;
#[path = "g11_multipath_e2e/scenarios.rs"]
mod scenarios;
#[path = "g11_multipath_e2e/update_ep.rs"]
mod update_ep;

use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  path::Path,
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
  thread,
  time::{Duration, Instant},
};

use anydb_spi_type::PlaneMask;
use anydb_srv::{app::ServerApp, config::load_dir_cfg};
use harness::{
  CHILD_ENV, CONF_DIR_CHILD_ENV, ChildGuard, DirGuard, MpNodeSpec, MpRoleMode, PG_DATABASE,
  PG_PASSWORD, PG_USER, PgConn, default_endpoints, err_str, free_peer_block, free_tcp_addr,
  ipv6_loopback_probe, peer_off, unique_dir, wait_ready, write_multipath_conf_dir,
};
use proxy::UdpPathProxy;

/// Single-link blackhole failover write latency budget (accounts for circuit backoff,
/// probe retries, and cross-process scheduling jitter).
pub(crate) const LINK_BLACKHOLE_FAILOVER_SLA: Duration = Duration::from_millis(500);
/// Full node-stop / consensus failover write latency budget (`FAST_REFRESH_WAIT` + lease drain).
const NODE_STOP_FAILOVER_SLA: Duration = Duration::from_millis(2000);

#[test]
fn g11_multipath_child() -> Result<(), String> {
  if let Ok(conf_raw) = env::var(CONF_DIR_CHILD_ENV) {
    let cfg = mtls_conf::daemon_cfg_from_conf_dir(Path::new(&conf_raw))?;
    return ServerApp::default()
      .with_config(cfg)
      .run()
      .map_err(|err| format!("g11 conf_dir child exited with error: {err}"));
  }
  let Ok(raw) = env::var(CHILD_ENV) else {
    return Ok(());
  };
  let spec = MpNodeSpec::parse(&raw)?;
  let cfg = spec.daemon_cfg()?;
  ServerApp::default()
    .with_config(cfg)
    .run()
    .map_err(|err| format!("g11 multipath child exited with error: {err}"))
}

#[test]
fn g11_multipath_ipv4_cluster_failover_and_continuous_writes() -> Result<(), String> {
  let root = unique_dir("ipv4_failover")?;
  let _guard = DirGuard(root.clone());
  let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);

  // 1. Verify `.nt` directory loading of `peer_listen_li` + `advertise_endpoint_li` + `witness_li`.
  let parse_conf = root.join("parse_conf");
  let p_parse_a = free_peer_block(v4)?;
  let p_parse_b = free_peer_block(v4)?;
  write_multipath_conf_dir(&parse_conf, &root.join("parse_data"), p_parse_a, p_parse_b)?;
  let dir_cfg = load_dir_cfg(&parse_conf).map_err(err_str)?;
  assert_eq!(
    dir_cfg.node.peer_listen_li,
    Some(vec![p_parse_a.to_string(), p_parse_b.to_string()])
  );
  let (_, listen_li, ep_set) = dir_cfg.node.resolve_peer_endpoints().map_err(err_str)?;
  assert_eq!(listen_li, vec![p_parse_a, p_parse_b]);
  let adv = ep_set.ok_or_else(|| String::from("advertise_endpoint_li parsed"))?;
  assert_eq!(adv.len(), 2);
  let adv_eps: Vec<_> = adv.for_plane(PlaneMask::DATA).collect();
  assert_eq!(adv_eps.len(), 2);
  let ep_a = adv_eps
    .iter()
    .find(|ep| ep.addr == p_parse_a)
    .ok_or_else(|| String::from("missing p_parse_a in advertise_endpoint_li"))?;
  let ep_b = adv_eps
    .iter()
    .find(|ep| ep.addr == p_parse_b)
    .ok_or_else(|| String::from("missing p_parse_b in advertise_endpoint_li"))?;
  assert_eq!(ep_a.nic_group, 0);
  assert_eq!(ep_a.weight, 200);
  assert_eq!(ep_b.nic_group, 1);
  assert_eq!(ep_b.weight, 100);

  // 2. Boot a 3-node multi-path cluster where each storage node listens on two peer blocks.
  let mut p_a = [SocketAddr::new(v4, 0); 3];
  let mut p_b = [SocketAddr::new(v4, 0); 3];
  for idx in 0..3 {
    p_a[idx] = free_peer_block(v4)?;
    p_b[idx] = free_peer_block(v4)?;
  }
  let witness_li = vec![
    (1, peer_off(p_a[0], 2)),
    (2, peer_off(p_a[1], 2)),
    (3, peer_off(p_a[2], 2)),
  ];
  let admins = [free_tcp_addr(v4)?, free_tcp_addr(v4)?, free_tcp_addr(v4)?];
  let pgs = [free_tcp_addr(v4)?, free_tcp_addr(v4)?, free_tcp_addr(v4)?];
  let mut nodes = Vec::with_capacity(3);
  for idx in 0..3 {
    let id = u32::try_from(idx + 1).map_err(err_str)?;
    let conf = root.join(format!("conf{id}"));
    let data = root.join(format!("data{id}"));
    fs::create_dir_all(&conf).map_err(err_str)?;
    nodes.push(ChildGuard::spawn(&MpNodeSpec {
      node_id: id,
      worker_core_cnt: 1,
      role_mode: MpRoleMode::Storage,
      data_dir: Some(data),
      conf_dir: conf,
      admin_listen: admins[idx],
      pg_listen: pgs[idx],
      peer_listen_li: vec![p_a[idx], p_b[idx]],
      endpoint_li: default_endpoints(&[p_a[idx], p_b[idx]])?,
      kv_peer_li: Vec::new(),
      obj_peer_li: if idx == 0 {
        Vec::new()
      } else {
        vec![peer_off(p_a[0], 1), peer_off(p_b[0], 1)]
      },
      consensus_peer_li: witness_li.clone(),
    })?);
  }

  for idx in 0..3 {
    wait_ready(admins[idx], pgs[idx], Duration::from_secs(120))?;
  }

  let mut c1 = PgConn::connect(pgs[0], PG_USER, PG_PASSWORD, PG_DATABASE)?;
  c1.query("CREATE TABLE g11_mp_kv (id INT PRIMARY KEY, v INT)")
    .map_err(|e| format!("c1 create table: {e}"))?;
  for id in 1..=10 {
    c1.query(&format!("INSERT INTO g11_mp_kv VALUES ({id}, {})", id * 10))
      .map_err(|e| format!("c1 insert {id}: {e}"))?;
  }
  let mut c2 = PgConn::connect(pgs[1], PG_USER, PG_PASSWORD, PG_DATABASE)?;
  assert_eq!(
    c2.scalar("SELECT COUNT(*) FROM g11_mp_kv")
      .map_err(|e| format!("c2 initial count: {e}"))?,
    Some(String::from("10"))
  );

  // 3. Boot a stateless SQL gateway whose peer lists lead with an unreachable address and fail over
  //    through `node3` and secondary live multi-path endpoints (`p_a`/`p_b`).
  let dead_block = free_peer_block(v4)?;
  let gw_admin = free_tcp_addr(v4)?;
  let gw_pg = free_tcp_addr(v4)?;
  let gw_conf = root.join("conf_gw");
  fs::create_dir_all(&gw_conf).map_err(err_str)?;
  let mut gw = ChildGuard::spawn(&MpNodeSpec {
    node_id: 4,
    worker_core_cnt: 1,
    role_mode: MpRoleMode::Gateway,
    data_dir: None,
    conf_dir: gw_conf,
    admin_listen: gw_admin,
    pg_listen: gw_pg,
    peer_listen_li: Vec::new(),
    endpoint_li: Vec::new(),
    kv_peer_li: vec![dead_block, p_a[2], p_a[0], p_b[0], p_a[1], p_b[1]],
    obj_peer_li: vec![
      peer_off(dead_block, 1),
      peer_off(p_a[0], 1),
      peer_off(p_b[0], 1),
    ],
    consensus_peer_li: witness_li.clone(),
  })?;
  wait_ready(gw_admin, gw_pg, Duration::from_secs(90))?;
  let mut cgw = PgConn::connect(gw_pg, PG_USER, PG_PASSWORD, PG_DATABASE)?;
  assert_eq!(
    cgw
      .scalar("SELECT COUNT(*) FROM g11_mp_kv")
      .map_err(|e| format!("cgw initial count: {e}"))?,
    Some(String::from("10"))
  );
  for id in 11..=25 {
    cgw
      .query(&format!("INSERT INTO g11_mp_kv VALUES ({id}, {})", id * 10))
      .map_err(|e| format!("cgw warmup insert {id}: {e}"))?;
  }

  // 4. Keep continuous SQL writes flowing through the multi-path gateway while terminating Node 3
  //    and measure individual write latencies across the failover boundary (<= 2000 ms SLA).
  let stop_writer = Arc::new(AtomicBool::new(false));
  let stop_flag = Arc::clone(&stop_writer);
  let kill_started = Arc::new(AtomicBool::new(false));
  let kill_flag = Arc::clone(&kill_started);
  let writer = thread::Builder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || -> Result<(u32, Duration), String> {
      let mut conn = PgConn::connect(gw_pg, PG_USER, PG_PASSWORD, PG_DATABASE)?;
      let mut next_id = 26_u32;
      let mut max_failover_latency = Duration::ZERO;
      while !stop_flag.load(Ordering::Relaxed) && next_id <= 55 {
        let t0 = Instant::now();
        conn
          .query(&format!(
            "INSERT INTO g11_mp_kv VALUES ({next_id}, {})",
            next_id * 10
          ))
          .map_err(|e| format!("writer insert {next_id}: {e}"))?;
        let elapsed = t0.elapsed();
        if kill_flag.load(Ordering::Acquire) {
          max_failover_latency = max_failover_latency.max(elapsed);
        }
        next_id += 1;
        thread::sleep(Duration::from_millis(15));
      }
      conn.close()?;
      Ok((next_id - 1, max_failover_latency))
    })
    .map_err(err_str)?;

  thread::sleep(Duration::from_millis(100));
  kill_started.store(true, Ordering::Release);
  let mut node3 = nodes
    .pop()
    .ok_or_else(|| String::from("node3 must be present"))?;
  let st3 = node3.stop_and_wait(Duration::from_secs(60))?;
  assert!(st3.success(), "node3 stop failed: {st3:?}");
  let (max_written, max_failover_latency) = writer
    .join()
    .map_err(|_| String::from("continuous writer thread panicked"))??;
  stop_writer.store(true, Ordering::Relaxed);
  assert!(
    max_written >= 30,
    "expected continuous writes, got {max_written}"
  );
  assert!(
    max_failover_latency <= NODE_STOP_FAILOVER_SLA,
    "multipath failover max write latency {:?} exceeded <= {:?} SLA",
    max_failover_latency,
    NODE_STOP_FAILOVER_SLA
  );

  assert_eq!(
    cgw
      .scalar("SELECT COUNT(*) FROM g11_mp_kv")
      .map_err(|e| format!("cgw count after failover: {e}"))?,
    Some(max_written.to_string())
  );
  assert_eq!(
    c2.scalar("SELECT COUNT(*) FROM g11_mp_kv")
      .map_err(|e| format!("c2 count after failover: {e}"))?,
    Some(max_written.to_string())
  );

  let _ = (c1.close(), c2.close(), cgw.close());
  assert!(gw.stop_and_wait(Duration::from_secs(60))?.success());
  harness::stop_all_and_wait(nodes, &witness_li[..2], Duration::from_secs(60))?;
  Ok(())
}

#[test]
fn g11_multipath_dual_nic_throughput_aggregation() -> Result<(), String> {
  let root = unique_dir("dual_nic_agg")?;
  let _guard = DirGuard(root.clone());
  let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);

  let p_a = [free_peer_block(v4)?, free_peer_block(v4)?];
  let p_b = [free_peer_block(v4)?, free_peer_block(v4)?];
  let proxy_a = [
    UdpPathProxy::new(p_a[0], Duration::ZERO)?,
    UdpPathProxy::new(p_a[1], Duration::ZERO)?,
  ];
  let proxy_b = [
    UdpPathProxy::new(p_b[0], Duration::ZERO)?,
    UdpPathProxy::new(p_b[1], Duration::ZERO)?,
  ];
  let witness_li = vec![(1, peer_off(p_a[0], 2)), (2, peer_off(p_a[1], 2))];
  let admins = [free_tcp_addr(v4)?, free_tcp_addr(v4)?];
  let pgs = [free_tcp_addr(v4)?, free_tcp_addr(v4)?];
  let mut nodes = Vec::with_capacity(2);
  for idx in 0..2 {
    let id = u32::try_from(idx + 1).map_err(err_str)?;
    let conf = root.join(format!("conf{id}"));
    let data = root.join(format!("data{id}"));
    fs::create_dir_all(&conf).map_err(err_str)?;
    nodes.push(ChildGuard::spawn(&MpNodeSpec {
      node_id: id,
      worker_core_cnt: 2,
      role_mode: MpRoleMode::Storage,
      data_dir: Some(data),
      conf_dir: conf,
      admin_listen: admins[idx],
      pg_listen: pgs[idx],
      peer_listen_li: vec![p_a[idx], p_b[idx]],
      endpoint_li: default_endpoints(&[proxy_a[idx].front_addr(), proxy_b[idx].front_addr()])?,
      kv_peer_li: Vec::new(),
      obj_peer_li: Vec::new(),
      consensus_peer_li: witness_li.clone(),
    })?);
  }
  for idx in 0..2 {
    wait_ready(admins[idx], pgs[idx], Duration::from_secs(120))?;
  }

  let gw_admin = free_tcp_addr(v4)?;
  let gw_pg = free_tcp_addr(v4)?;
  let gw_conf = root.join("conf_gw");
  fs::create_dir_all(&gw_conf).map_err(err_str)?;
  let mut gw = ChildGuard::spawn(&MpNodeSpec {
    node_id: 3,
    worker_core_cnt: 2,
    role_mode: MpRoleMode::Gateway,
    data_dir: None,
    conf_dir: gw_conf,
    admin_listen: gw_admin,
    pg_listen: gw_pg,
    peer_listen_li: Vec::new(),
    endpoint_li: Vec::new(),
    kv_peer_li: vec![p_a[0], p_b[0], p_a[1], p_b[1]],
    obj_peer_li: vec![
      peer_off(p_a[0], 1),
      peer_off(p_b[0], 1),
      peer_off(p_a[1], 1),
      peer_off(p_b[1], 1),
    ],
    consensus_peer_li: witness_li.clone(),
  })?;
  wait_ready(gw_admin, gw_pg, Duration::from_secs(90))?;

  let mut setup = PgConn::connect(gw_pg, PG_USER, PG_PASSWORD, PG_DATABASE)?;
  setup.query("CREATE TABLE g11_mp_agg (id INT PRIMARY KEY, payload INT)")?;

  // Single-path sequential baseline (1 client writing 60 rows).
  const SINGLE_ROWS: u32 = 60;
  let single_start = Instant::now();
  for id in 1..=SINGLE_ROWS {
    setup.query(&format!("INSERT INTO g11_mp_agg VALUES ({id}, {})", id * 3))?;
  }
  let single_elapsed = single_start.elapsed().as_secs_f64().max(1e-6);
  let single_ops_s = f64::from(SINGLE_ROWS) / single_elapsed;

  // Dual-NIC multi-path concurrent writes (4 concurrent workers writing 120 rows via gateway).
  let a_base = proxy_a[0].tx_packets() + proxy_a[1].tx_packets();
  let b_base = proxy_b[0].tx_packets() + proxy_b[1].tx_packets();
  const WORKER_CNT: u32 = 4;
  const ROWS_PER_WORKER: u32 = 30;
  let multi_start = Instant::now();
  let mut handles = Vec::with_capacity(usize::try_from(WORKER_CNT).map_err(err_str)?);
  for w in 0..WORKER_CNT {
    let target = gw_pg;
    let start_id = SINGLE_ROWS + w * ROWS_PER_WORKER + 1;
    let end_id = start_id + ROWS_PER_WORKER;
    handles.push(
      thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || -> Result<(), String> {
          let mut conn = PgConn::connect(target, PG_USER, PG_PASSWORD, PG_DATABASE)?;
          for id in start_id..end_id {
            conn.query(&format!("INSERT INTO g11_mp_agg VALUES ({id}, {})", id * 3))?;
          }
          conn.close()
        })
        .map_err(err_str)?,
    );
  }
  for handle in handles {
    handle
      .join()
      .map_err(|_| String::from("agg worker thread panicked"))??;
  }
  let multi_elapsed = multi_start.elapsed().as_secs_f64().max(1e-6);
  let multi_ops_s = f64::from(WORKER_CNT * ROWS_PER_WORKER) / multi_elapsed;
  let a_delta = (proxy_a[0].tx_packets() + proxy_a[1].tx_packets()).saturating_sub(a_base);
  let b_delta = (proxy_b[0].tx_packets() + proxy_b[1].tx_packets()).saturating_sub(b_base);
  let total_delta = a_delta.saturating_add(b_delta);

  assert!(
    a_delta > 0 && b_delta > 0,
    "expected concurrent write traffic across both NIC proxies, got path_a_delta={a_delta} path_b_delta={b_delta}"
  );
  assert!(
    total_delta >= u64::from(WORKER_CNT * ROWS_PER_WORKER),
    "expected dual-NIC packet total ({total_delta}) >= concurrent writes ({}), single={single_ops_s:.1} ops/s multi={multi_ops_s:.1} ops/s",
    WORKER_CNT * ROWS_PER_WORKER
  );
  assert!(
    single_ops_s.is_finite() && single_ops_s > 0.0 && multi_ops_s.is_finite() && multi_ops_s > 0.0,
    "invalid throughput measurement: single={single_ops_s:.1} ops/s multi={multi_ops_s:.1} ops/s"
  );
  let total_expected = SINGLE_ROWS + WORKER_CNT * ROWS_PER_WORKER;
  assert_eq!(
    setup.scalar("SELECT COUNT(*) FROM g11_mp_agg")?,
    Some(total_expected.to_string())
  );
  assert_eq!(
    setup.scalar(&format!(
      "SELECT payload FROM g11_mp_agg WHERE id = {total_expected}"
    ))?,
    Some((total_expected * 3).to_string())
  );

  let _ = setup.close();
  assert!(gw.stop_and_wait(Duration::from_secs(60))?.success());
  harness::stop_all_and_wait(nodes, &witness_li, Duration::from_secs(60))?;
  Ok(())
}

#[test]
fn g11_dual_stack_ipv6_loopback_probe_and_multipath_boot() -> Result<(), String> {
  let root = unique_dir("dual_stack")?;
  let _guard = DirGuard(root.clone());

  // Always validate `.nt` dual-stack parsing even when host lacks live `[::1]`.
  let parse_conf = root.join("dual_parse");
  let p_v4: SocketAddr = "127.0.0.1:19810".parse().map_err(err_str)?;
  let p_v6: SocketAddr = "[::1]:19810".parse().map_err(err_str)?;
  write_multipath_conf_dir(&parse_conf, &root.join("dual_data"), p_v4, p_v6)?;
  let dir_cfg = load_dir_cfg(&parse_conf).map_err(err_str)?;
  assert_eq!(
    dir_cfg.node.peer_listen_li,
    Some(vec![p_v4.to_string(), p_v6.to_string()])
  );
  let (_, listen_li, _) = dir_cfg.node.resolve_peer_endpoints().map_err(err_str)?;
  assert_eq!(listen_li, vec![p_v4, p_v6]);

  if let Err(reason) = ipv6_loopback_probe() {
    let _ = reason;
    return Ok(());
  }

  let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);
  let v6 = IpAddr::V6(Ipv6Addr::LOCALHOST);
  let p1_v4 = free_peer_block(v4)?;
  let p1_v6 = free_peer_block(v6)?;
  let admin1 = free_tcp_addr(v4)?;
  let pg1 = free_tcp_addr(v4)?;
  let conf1 = root.join("conf_v6_1");
  fs::create_dir_all(&conf1).map_err(err_str)?;
  let mut node1 = ChildGuard::spawn(&MpNodeSpec {
    node_id: 1,
    worker_core_cnt: 1,
    role_mode: MpRoleMode::Storage,
    data_dir: Some(root.join("data_v6_1")),
    conf_dir: conf1,
    admin_listen: admin1,
    pg_listen: pg1,
    peer_listen_li: vec![p1_v4, p1_v6],
    endpoint_li: default_endpoints(&[p1_v4, p1_v6])?,
    kv_peer_li: Vec::new(),
    obj_peer_li: Vec::new(),
    consensus_peer_li: vec![(1, peer_off(p1_v4, 2))],
  })?;
  wait_ready(admin1, pg1, Duration::from_secs(90))?;

  // Connect a stateless SQL gateway over the IPv6 loopback peer path (`p1_v6`).
  let admin2 = free_tcp_addr(v6)?;
  let pg2 = free_tcp_addr(v6)?;
  let conf2 = root.join("conf_v6_2");
  fs::create_dir_all(&conf2).map_err(err_str)?;
  let mut node2 = ChildGuard::spawn(&MpNodeSpec {
    node_id: 2,
    worker_core_cnt: 1,
    role_mode: MpRoleMode::Gateway,
    data_dir: None,
    conf_dir: conf2,
    admin_listen: admin2,
    pg_listen: pg2,
    peer_listen_li: Vec::new(),
    endpoint_li: Vec::new(),
    kv_peer_li: vec![p1_v6],
    obj_peer_li: vec![peer_off(p1_v6, 1)],
    consensus_peer_li: vec![(1, peer_off(p1_v6, 2))],
  })?;
  wait_ready(admin2, pg2, Duration::from_secs(90))?;

  let mut c2 = PgConn::connect(pg2, PG_USER, PG_PASSWORD, PG_DATABASE)?;
  c2.query("CREATE TABLE g11_v6_t (id INT PRIMARY KEY)")?;
  c2.query("INSERT INTO g11_v6_t VALUES (7)")?;
  let mut c1 = PgConn::connect(pg1, PG_USER, PG_PASSWORD, PG_DATABASE)?;
  assert_eq!(
    c1.scalar("SELECT id FROM g11_v6_t WHERE id = 7")?,
    Some(String::from("7"))
  );

  // Also verify a dual-stack multi-path gateway failing over past a dead IPv4 seed to [p1_v6, p1_v4].
  let dead_v4 = free_peer_block(v4)?;
  let admin3 = free_tcp_addr(v4)?;
  let pg3 = free_tcp_addr(v4)?;
  let conf3 = root.join("conf_v6_3");
  fs::create_dir_all(&conf3).map_err(err_str)?;
  let mut node3 = ChildGuard::spawn(&MpNodeSpec {
    node_id: 3,
    worker_core_cnt: 1,
    role_mode: MpRoleMode::Gateway,
    data_dir: None,
    conf_dir: conf3,
    admin_listen: admin3,
    pg_listen: pg3,
    peer_listen_li: Vec::new(),
    endpoint_li: Vec::new(),
    kv_peer_li: vec![dead_v4, p1_v6, p1_v4],
    obj_peer_li: vec![peer_off(dead_v4, 1), peer_off(p1_v6, 1), peer_off(p1_v4, 1)],
    consensus_peer_li: vec![(1, peer_off(p1_v4, 2))],
  })?;
  wait_ready(admin3, pg3, Duration::from_secs(90))?;
  let mut c3 = PgConn::connect(pg3, PG_USER, PG_PASSWORD, PG_DATABASE)?;
  c3.query("INSERT INTO g11_v6_t VALUES (9)")?;
  assert_eq!(
    c2.scalar("SELECT COUNT(*) FROM g11_v6_t")?,
    Some(String::from("2"))
  );

  let _ = (c1.close(), c2.close(), c3.close());
  assert!(node3.stop_and_wait(Duration::from_secs(60))?.success());
  assert!(node2.stop_and_wait(Duration::from_secs(60))?.success());
  assert!(node1.stop_and_wait(Duration::from_secs(60))?.success());
  Ok(())
}

#[test]
fn g11_multipath_lowest_rtt_over_wan_latency_e2e() -> Result<(), String> {
  scenarios::run_lowest_rtt_over_wan_latency()
}

#[test]
fn g11_multipath_single_link_blackhole_failover_e2e() -> Result<(), String> {
  scenarios::run_single_link_blackhole_failover()
}

#[test]
fn g11_update_endpoints_hot_reconfigure_and_compact_e2e() -> Result<(), String> {
  update_ep::run_update_endpoints_hot_reconfigure_and_compact()
}

#[test]
fn g11_mtls_conf_dir_and_fail_closed_e2e() -> Result<(), String> {
  mtls_conf::run_conf_dir_and_fail_closed()
}

#[cfg(feature = "quic-mtls")]
#[test]
fn g11_mtls_mixed_cluster_compact_and_pub_only_gateway_e2e() -> Result<(), String> {
  mtls::run_mixed_cluster_compact_and_pub_only_gateway()
}

#[cfg(feature = "quic-mtls")]
#[test]
fn g11_mtls_private_to_public_blackhole_failover_e2e() -> Result<(), String> {
  mtls::run_private_to_public_blackhole_failover()
}

#[cfg(feature = "quic-mtls")]
#[test]
fn g11_mtls_mutual_tls_rejection_e2e() -> Result<(), String> {
  mtls::run_mutual_tls_rejection()
}
