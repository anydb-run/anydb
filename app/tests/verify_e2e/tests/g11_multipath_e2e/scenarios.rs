//! End-to-end scenarios for `G11`: RTT-aware path selection and single-link blackhole failover.

use std::{
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::Path,
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
  thread,
  time::{Duration, Instant},
};

use anydb_spi_type::{NetClass, NodeEndpoint, PlaneMask};

use super::{
  LINK_BLACKHOLE_FAILOVER_SLA,
  harness::{
    ChildGuard, DirGuard, MpNodeSpec, MpRoleMode, PG_DATABASE, PG_PASSWORD, PG_USER, PgConn,
    connect_pg_retry, err_str, free_peer_block, free_tcp_addr, http_get, peer_off,
    stop_all_and_wait, unique_dir, wait_ready,
  },
  proxy::UdpPathProxy,
};

const WRITER_STACK_BYTES: usize = 8 * 1024 * 1024;

pub(super) fn local_ep(
  addr: SocketAddr,
  net_class: NetClass,
  nic_group: u8,
  weight: u16,
) -> Result<NodeEndpoint, String> {
  NodeEndpoint::new(addr, net_class, PlaneMask::ALL, nic_group, weight).map_err(err_str)
}

fn storage_spec(
  root: &Path,
  node_id: u32,
  peer_listen_li: Vec<SocketAddr>,
  endpoint_li: Vec<NodeEndpoint>,
  witness_li: Vec<(u32, SocketAddr)>,
) -> Result<MpNodeSpec, String> {
  let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);
  let conf = root.join(format!("conf{node_id}"));
  let data = root.join(format!("data{node_id}"));
  fs::create_dir_all(&conf).map_err(err_str)?;
  Ok(MpNodeSpec {
    node_id,
    worker_core_cnt: 1,
    role_mode: MpRoleMode::Storage,
    data_dir: Some(data),
    conf_dir: conf,
    admin_listen: free_tcp_addr(v4)?,
    pg_listen: free_tcp_addr(v4)?,
    peer_listen_li,
    endpoint_li,
    kv_peer_li: Vec::new(),
    obj_peer_li: Vec::new(),
    consensus_peer_li: witness_li,
  })
}

pub(super) fn client_spec(
  root: &Path,
  node_id: u32,
  role_mode: MpRoleMode,
  kv_peer_li: Vec<SocketAddr>,
  obj_peer_li: Vec<SocketAddr>,
  consensus_peer_li: Vec<(u32, SocketAddr)>,
) -> Result<MpNodeSpec, String> {
  let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);
  let conf = root.join(format!("conf_{node_id}"));
  fs::create_dir_all(&conf).map_err(err_str)?;
  Ok(MpNodeSpec {
    node_id,
    worker_core_cnt: 1,
    role_mode,
    data_dir: None,
    conf_dir: conf,
    admin_listen: free_tcp_addr(v4)?,
    pg_listen: free_tcp_addr(v4)?,
    peer_listen_li: Vec::new(),
    endpoint_li: Vec::new(),
    kv_peer_li,
    obj_peer_li,
    consensus_peer_li,
  })
}

/// Verifies that read and write RPC traffic prefers the low-RTT local path over a higher-weight
/// cross-region high-latency path on live multi-process servers.
pub(super) fn run_lowest_rtt_over_wan_latency() -> Result<(), String> {
  let root = unique_dir("rtt_wan")?;
  let _guard = DirGuard(root.clone());
  let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);

  let mut p_fast = [SocketAddr::new(v4, 0); 2];
  let mut p_slow = [SocketAddr::new(v4, 0); 2];
  for idx in 0..2 {
    p_fast[idx] = free_peer_block(v4)?;
    p_slow[idx] = free_peer_block(v4)?;
  }
  let proxy_fast = [
    UdpPathProxy::new(p_fast[0], Duration::ZERO)?,
    UdpPathProxy::new(p_fast[1], Duration::ZERO)?,
  ];
  let proxy_slow = [
    UdpPathProxy::new(p_slow[0], Duration::from_millis(40))?,
    UdpPathProxy::new(p_slow[1], Duration::from_millis(40))?,
  ];
  let witness_li = vec![(1, peer_off(p_fast[0], 2)), (2, peer_off(p_fast[1], 2))];

  let mut nodes = Vec::with_capacity(2);
  let mut specs = Vec::with_capacity(2);
  for idx in 0..2 {
    let id = u32::try_from(idx + 1).map_err(err_str)?;
    // Place the 40 ms cross-region path at a higher static weight (200 vs 50) so only
    // measured RTT telemetry drives path selection onto the 0 ms local link.
    let eps = vec![
      local_ep(proxy_slow[idx].front_addr(), NetClass::Private, 1, 200)?,
      local_ep(proxy_fast[idx].front_addr(), NetClass::Private, 0, 50)?,
    ];
    let spec = storage_spec(
      &root,
      id,
      vec![p_fast[idx], p_slow[idx]],
      eps,
      witness_li.clone(),
    )?;
    nodes.push(ChildGuard::spawn(&spec)?);
    specs.push(spec);
  }
  for spec in &specs {
    wait_ready(spec.admin_listen, spec.pg_listen, Duration::from_secs(120))?;
  }

  let gw_spec = client_spec(
    &root,
    3,
    MpRoleMode::Gateway,
    vec![p_fast[0], p_fast[1]],
    vec![peer_off(p_fast[0], 1), peer_off(p_fast[1], 1)],
    witness_li.clone(),
  )?;
  let mut gw = ChildGuard::spawn(&gw_spec)?;
  wait_ready(
    gw_spec.admin_listen,
    gw_spec.pg_listen,
    Duration::from_secs(90),
  )?;

  let mut cgw = PgConn::connect(gw_spec.pg_listen, PG_USER, PG_PASSWORD, PG_DATABASE)?;
  cgw.query("CREATE TABLE g11_rtt_pref (id INT PRIMARY KEY, v INT)")?;
  for id in 1..=12_u32 {
    cgw.query(&format!(
      "INSERT INTO g11_rtt_pref VALUES ({id}, {})",
      id * 7
    ))?;
  }
  for id in 1..=12_u32 {
    let val = cgw.scalar(&format!("SELECT v FROM g11_rtt_pref WHERE id = {id}"))?;
    assert_eq!(val, Some((id * 7).to_string()));
  }

  let fast_base = proxy_fast[0].tx_packets() + proxy_fast[1].tx_packets();
  let slow_base = proxy_slow[0].tx_packets() + proxy_slow[1].tx_packets();
  assert!(
    fast_base > 0,
    "expected warm-up traffic on low-RTT proxies, got {fast_base}"
  );
  assert!(
    slow_base > 0,
    "expected cold-start probe on high-latency proxies, got {slow_base}"
  );

  for id in 13..=62_u32 {
    cgw.query(&format!(
      "INSERT INTO g11_rtt_pref VALUES ({id}, {})",
      id * 7
    ))?;
  }
  for id in 1..=50_u32 {
    let val = cgw.scalar(&format!("SELECT v FROM g11_rtt_pref WHERE id = {id}"))?;
    assert_eq!(val, Some((id * 7).to_string()));
  }

  let fast_delta = (proxy_fast[0].tx_packets() + proxy_fast[1].tx_packets()) - fast_base;
  let slow_delta = (proxy_slow[0].tx_packets() + proxy_slow[1].tx_packets()) - slow_base;
  assert!(
    fast_delta >= 50,
    "expected >= 50 packets on low-RTT path, got {fast_delta}"
  );
  assert!(
    fast_delta >= slow_delta.saturating_mul(4) + 10,
    "low-RTT path ({fast_delta} pkts) must dominate high-latency path ({slow_delta} pkts)"
  );

  let metrics_resp = http_get(gw_spec.admin_listen, "/metrics")?;
  assert!(
    metrics_resp.contains("200"),
    "gateway /metrics failed: {metrics_resp:?}"
  );
  assert_eq!(
    cgw.scalar("SELECT COUNT(*) FROM g11_rtt_pref")?,
    Some(String::from("62"))
  );

  let _ = cgw.close();
  assert!(gw.stop_and_wait(Duration::from_secs(60))?.success());
  stop_all_and_wait(nodes, &witness_li, Duration::from_secs(60))?;
  Ok(())
}

/// Verifies `<= 500 ms` seamless write failover when blackholing only the primary link while all
/// storage and gateway processes remain online.
pub(super) fn run_single_link_blackhole_failover() -> Result<(), String> {
  let root = unique_dir("link_blackhole")?;
  let _guard = DirGuard(root.clone());
  let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);

  let mut p_a = [SocketAddr::new(v4, 0); 3];
  let mut p_b = [SocketAddr::new(v4, 0); 3];
  for idx in 0..3 {
    p_a[idx] = free_peer_block(v4)?;
    p_b[idx] = free_peer_block(v4)?;
  }
  let proxy_a = [
    UdpPathProxy::new(p_a[0], Duration::ZERO)?,
    UdpPathProxy::new(p_a[1], Duration::ZERO)?,
    UdpPathProxy::new(p_a[2], Duration::ZERO)?,
  ];
  let proxy_b = [
    UdpPathProxy::new(p_b[0], Duration::from_millis(3))?,
    UdpPathProxy::new(p_b[1], Duration::from_millis(3))?,
    UdpPathProxy::new(p_b[2], Duration::from_millis(3))?,
  ];
  let witness_li = vec![
    (1, peer_off(p_b[0], 2)),
    (2, peer_off(p_b[1], 2)),
    (3, peer_off(p_b[2], 2)),
  ];

  let mut nodes = Vec::with_capacity(3);
  let mut specs = Vec::with_capacity(3);
  for idx in 0..3 {
    let id = u32::try_from(idx + 1).map_err(err_str)?;
    let eps = vec![
      local_ep(proxy_a[idx].front_addr(), NetClass::Private, 0, 200)?,
      local_ep(proxy_b[idx].front_addr(), NetClass::Private, 1, 100)?,
    ];
    let spec = storage_spec(&root, id, vec![p_a[idx], p_b[idx]], eps, witness_li.clone())?;
    nodes.push(ChildGuard::spawn(&spec)?);
    specs.push(spec);
  }
  for spec in &specs {
    wait_ready(spec.admin_listen, spec.pg_listen, Duration::from_secs(120))?;
  }

  let gw_spec = client_spec(
    &root,
    4,
    MpRoleMode::Gateway,
    vec![p_b[0], p_b[1], p_b[2]],
    vec![
      peer_off(p_b[0], 1),
      peer_off(p_b[1], 1),
      peer_off(p_b[2], 1),
    ],
    witness_li.clone(),
  )?;
  let mut gw = ChildGuard::spawn(&gw_spec)?;
  wait_ready(
    gw_spec.admin_listen,
    gw_spec.pg_listen,
    Duration::from_secs(90),
  )?;

  let mut cgw = PgConn::connect(gw_spec.pg_listen, PG_USER, PG_PASSWORD, PG_DATABASE)?;
  cgw.query("CREATE TABLE g11_link_loss (id INT PRIMARY KEY, v INT)")?;
  for id in 1..=15_u32 {
    cgw.query(&format!(
      "INSERT INTO g11_link_loss VALUES ({id}, {})",
      id * 5
    ))?;
  }
  for id in 1..=6_u32 {
    let _ = cgw.scalar(&format!("SELECT v FROM g11_link_loss WHERE id = {id}"))?;
  }
  let a_before: u64 = proxy_a.iter().map(UdpPathProxy::tx_packets).sum();
  let b_before: u64 = proxy_b.iter().map(UdpPathProxy::tx_packets).sum();
  assert!(
    a_before > 0,
    "expected warm-up traffic on primary link proxy_a"
  );

  let stop_writer = Arc::new(AtomicBool::new(false));
  let stop_flag = Arc::clone(&stop_writer);
  let blackhole_armed = Arc::new(AtomicBool::new(false));
  let armed_flag = Arc::clone(&blackhole_armed);
  let gw_pg = gw_spec.pg_listen;
  let writer = thread::Builder::new()
    .stack_size(WRITER_STACK_BYTES)
    .spawn(move || -> Result<(u32, Duration), String> {
      let mut conn = PgConn::connect(gw_pg, PG_USER, PG_PASSWORD, PG_DATABASE)?;
      let mut next_id = 16_u32;
      let mut max_failover_latency = Duration::ZERO;
      while !stop_flag.load(Ordering::Relaxed) && next_id <= 60 {
        let t0 = Instant::now();
        conn.query(&format!(
          "INSERT INTO g11_link_loss VALUES ({next_id}, {})",
          next_id * 5
        ))?;
        let elapsed = t0.elapsed();
        if armed_flag.load(Ordering::Acquire) {
          max_failover_latency = max_failover_latency.max(elapsed);
        }
        next_id += 1;
        thread::sleep(Duration::from_millis(10));
      }
      conn.close()?;
      Ok((next_id - 1, max_failover_latency))
    })
    .map_err(err_str)?;

  thread::sleep(Duration::from_millis(100));
  blackhole_armed.store(true, Ordering::Release);
  for p in &proxy_a {
    p.set_active(false);
  }
  for p in &proxy_a {
    p.wait_quiesced()?;
  }
  let a_frozen: u64 = proxy_a.iter().map(UdpPathProxy::tx_packets).sum();

  let (max_written, max_failover_latency) = writer
    .join()
    .map_err(|_| String::from("continuous writer thread panicked"))??;
  stop_writer.store(true, Ordering::Relaxed);
  assert!(
    max_written >= 35,
    "expected continuous writes across link loss, got {max_written}"
  );
  assert!(
    max_failover_latency <= LINK_BLACKHOLE_FAILOVER_SLA,
    "single-link blackhole failover write latency {:?} exceeded <= {:?} SLA",
    max_failover_latency,
    LINK_BLACKHOLE_FAILOVER_SLA
  );

  let a_final: u64 = proxy_a.iter().map(UdpPathProxy::tx_packets).sum();
  let b_after: u64 = proxy_b.iter().map(UdpPathProxy::tx_packets).sum();
  assert_eq!(
    a_final, a_frozen,
    "blackholed primary link must stop forwarding packets"
  );
  assert!(
    b_after > b_before + 10,
    "writes must fail over onto backup link (before={b_before}, after={b_after})"
  );

  for (idx, node) in nodes.iter_mut().enumerate() {
    assert!(
      node.is_running()?,
      "storage node {} must stay alive after single-link loss",
      idx + 1
    );
    let hz = http_get(specs[idx].admin_listen, "/healthz")?;
    assert!(
      hz.contains("200"),
      "storage node {} /healthz: {hz}",
      idx + 1
    );
  }
  assert!(gw.is_running()?, "gateway must stay alive");

  let mut c2 = connect_pg_retry(specs[1].pg_listen, Duration::from_secs(15))?;
  assert_eq!(
    cgw.scalar("SELECT COUNT(*) FROM g11_link_loss")?,
    Some(max_written.to_string())
  );
  assert_eq!(
    c2.scalar("SELECT COUNT(*) FROM g11_link_loss")?,
    Some(max_written.to_string())
  );

  let _ = (c2.close(), cgw.close());
  assert!(gw.stop_and_wait(Duration::from_secs(60))?.success());
  stop_all_and_wait(nodes, &witness_li, Duration::from_secs(60))?;
  Ok(())
}
