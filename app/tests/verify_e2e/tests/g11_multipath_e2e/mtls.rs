//! End-to-end mTLS runtime verification for `G11` Layer 2C (`M5`).
//!
//! Covers mixed `Private` (`PlainCrc32c`) / `Public` (`MtlsAead`) 3-node clusters,
//! `p_pub`-only mTLS gateways, embedded + standalone `NodeRole::Compact`, `<= 500 ms`
//! Private -> Public blackhole failover, and cross-process mutual TLS rejection.

use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::{Path, PathBuf},
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
  thread,
  time::{Duration, Instant},
};

use anydb_spi_type::{NetClass, NodeEndpointSet};
use anydb_srv::{
  config::load_dir_cfg,
  server::{
    node_topo::fetch_snapshot_from_seeds_with_mtls,
    peer_mtls::{DEFAULT_PEER_ALPN, PeerClientEndpoint, PeerTransportCfg},
  },
};
use hio::{Runtime, current_net_core, time::timeout};

use super::{
  LINK_BLACKHOLE_FAILOVER_SLA,
  harness::{
    ChildGuard, DirGuard, PG_DATABASE, PG_PASSWORD, PG_USER, PgConn, connect_pg_retry, err_str,
    free_peer_block, free_tcp_addr, http_get, peer_off, stop_all_and_wait, unique_dir,
    wait_admin_ready, wait_ready,
  },
  mtls_conf::{
    CertFixtures, ClientDirSpec, MtlsTriplet, StorageDirSpec, write_client_mtls_conf_dir,
    write_storage_mtls_conf_dir,
  },
  proxy::UdpPathProxy,
  scenarios::local_ep,
};

const WRITER_STACK_BYTES: usize = 8 * 1024 * 1024;

fn resolve_mtls_from_dir(conf_dir: &Path) -> Result<(PeerTransportCfg, NodeEndpointSet), String> {
  let dir_cfg = load_dir_cfg(conf_dir).map_err(err_str)?;
  let creds = dir_cfg
    .node
    .resolve_peer_mtls(false)
    .map_err(err_str)?
    .ok_or_else(|| String::from("expected resolved peer_mtls in conf_dir"))?;
  let (_, _, ep_opt) = dir_cfg.node.resolve_peer_endpoints().map_err(err_str)?;
  let ep_set = ep_opt.ok_or_else(|| String::from("expected advertise_endpoint_li in conf_dir"))?;
  let transport = PeerTransportCfg::from_resolved(0, Some(&creds), DEFAULT_PEER_ALPN)
    .map_err(|err| format!("load peer transport cfg: {err}"))?;
  Ok((transport, ep_set))
}

fn probe_mtls_handshake(
  addr: SocketAddr,
  transport: PeerTransportCfg,
  net_class: NetClass,
) -> Result<(), String> {
  let rt = Runtime::new().map_err(err_str)?;
  rt.block_on(Box::pin(async move {
    let ep = PeerClientEndpoint::new(current_net_core(), transport);
    let conn = timeout(
      Duration::from_secs(3),
      ep.connect_addr(addr, net_class, true),
    )
    .await
    .map_err(|_| format!("mTLS handshake to `{addr}` timed out"))?
    .map_err(|err| format!("mTLS handshake to `{addr}` rejected: {err}"))?;
    if net_class == NetClass::Public && !conn.is_mtls() {
      return Err(format!("expected PeerRpcConn::Mtls for `{addr}`"));
    }
    Ok(())
  }))
}

/// Verifies a 3-node mixed Private/Public storage cluster with embedded `NodeRole::Compact`,
/// a mixed gateway, a strictly `p_pub` mTLS-only gateway, and a `p_pub`-only `Compact` node.
pub(super) fn run_mixed_cluster_compact_and_pub_only_gateway() -> Result<(), String> {
  let root = unique_dir("mtls_mixed_cluster")?;
  let _guard = DirGuard(root.clone());
  let certs = CertFixtures::materialize(&root)?;
  let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);

  let mut p_priv = [SocketAddr::new(v4, 0); 3];
  let mut p_pub = [SocketAddr::new(v4, 0); 3];
  for idx in 0..3 {
    p_priv[idx] = free_peer_block(v4)?;
    p_pub[idx] = free_peer_block(v4)?;
  }
  // Route node 1's Public ports (+0 KV, +1 Obj, +2 Witness) through counting proxies to prove
  // real mTLS traffic crosses all three peer services.
  let (pub_proxy_kv, pub_proxy_obj, pub_proxy_wit) =
    UdpPathProxy::new_contiguous_triple(p_pub[0], Duration::ZERO)?;

  let witness_priv = vec![
    (1, peer_off(p_priv[0], 2)),
    (2, peer_off(p_priv[1], 2)),
    (3, peer_off(p_priv[2], 2)),
  ];
  let admins = [free_tcp_addr(v4)?, free_tcp_addr(v4)?, free_tcp_addr(v4)?];
  let pgs = [free_tcp_addr(v4)?, free_tcp_addr(v4)?, free_tcp_addr(v4)?];
  let mut nodes = Vec::with_capacity(3);
  for idx in 0..3 {
    let id = u32::try_from(idx + 1).map_err(err_str)?;
    let conf = root.join(format!("storage_conf_{id}"));
    let data = root.join(format!("storage_data_{id}"));
    let eps = [
      local_ep(p_priv[idx], NetClass::Private, 0, 200)?,
      local_ep(p_pub[idx], NetClass::Public, 1, 100)?,
    ];
    write_storage_mtls_conf_dir(&StorageDirSpec {
      conf_dir: &conf,
      data_dir: &data,
      node_id: id,
      worker_core_cnt: 2,
      admin_listen: admins[idx],
      pg_listen: pgs[idx],
      peer_listen_li: &[p_priv[idx], p_pub[idx]],
      endpoints: &eps,
      witness_li: &witness_priv,
      tls: Some(certs.valid()),
      embedded_compact: true,
    })?;
    nodes.push(ChildGuard::spawn_from_conf_dir(&conf)?);
  }
  for idx in 0..3 {
    wait_ready(admins[idx], pgs[idx], Duration::from_secs(120))?;
  }

  // Boot mixed Private+Public gateway.
  let gw_mixed_admin = free_tcp_addr(v4)?;
  let gw_mixed_pg = free_tcp_addr(v4)?;
  let gw_mixed_conf = root.join("gw_mixed_conf");
  let gw_mixed_eps = [
    local_ep(p_priv[0], NetClass::Private, 0, 200)?,
    local_ep(p_pub[0], NetClass::Public, 1, 100)?,
  ];
  write_client_mtls_conf_dir(&ClientDirSpec {
    conf_dir: &gw_mixed_conf,
    node_id: 4,
    admin_listen: gw_mixed_admin,
    pg_listen: Some(gw_mixed_pg),
    endpoints: &gw_mixed_eps,
    kv_peer_li: &[
      p_priv[0], p_pub[0], p_priv[1], p_pub[1], p_priv[2], p_pub[2],
    ],
    obj_peer_li: &[
      peer_off(p_priv[0], 1),
      peer_off(p_pub[0], 1),
      peer_off(p_priv[1], 1),
      peer_off(p_pub[1], 1),
      peer_off(p_priv[2], 1),
      peer_off(p_pub[2], 1),
    ],
    witness_li: &witness_priv,
    tls: Some(certs.valid()),
    compact_only: false,
  })?;
  let mut gw_mixed = ChildGuard::spawn_from_conf_dir(&gw_mixed_conf)?;
  wait_ready(gw_mixed_admin, gw_mixed_pg, Duration::from_secs(90))?;

  let mut c_mix = PgConn::connect(gw_mixed_pg, PG_USER, PG_PASSWORD, PG_DATABASE)?;
  c_mix.query("CREATE TABLE g11_mtls_mix (id INT PRIMARY KEY, tag TEXT)")?;
  for id in 1..=12_u32 {
    c_mix.query(&format!(
      "INSERT INTO g11_mtls_mix VALUES ({id}, 'mix-{id}')"
    ))?;
  }

  // Boot strictly `p_pub` mTLS-only SQL gateway (zero `p_priv` addresses configured).
  let gw_pub_admin = free_tcp_addr(v4)?;
  let gw_pub_pg = free_tcp_addr(v4)?;
  let gw_pub_conf = root.join("gw_pub_conf");
  let gw_pub_eps = [
    local_ep(pub_proxy_kv.front_addr(), NetClass::Public, 1, 200)?,
    local_ep(p_pub[1], NetClass::Public, 1, 150)?,
    local_ep(p_pub[2], NetClass::Public, 1, 100)?,
  ];
  let witness_pub = [
    (1_u32, pub_proxy_wit.front_addr()),
    (2_u32, peer_off(p_pub[1], 2)),
    (3_u32, peer_off(p_pub[2], 2)),
  ];
  write_client_mtls_conf_dir(&ClientDirSpec {
    conf_dir: &gw_pub_conf,
    node_id: 5,
    admin_listen: gw_pub_admin,
    pg_listen: Some(gw_pub_pg),
    endpoints: &gw_pub_eps,
    kv_peer_li: &[pub_proxy_kv.front_addr(), p_pub[1], p_pub[2]],
    obj_peer_li: &[
      pub_proxy_obj.front_addr(),
      peer_off(p_pub[1], 1),
      peer_off(p_pub[2], 1),
    ],
    witness_li: &witness_pub,
    tls: Some(certs.valid()),
    compact_only: false,
  })?;
  let mut gw_pub = ChildGuard::spawn_from_conf_dir(&gw_pub_conf)?;
  wait_ready(gw_pub_admin, gw_pub_pg, Duration::from_secs(90))?;

  // Boot `p_pub`-only standalone `NodeRole::Compact` client exercising Obj (+1) over mTLS.
  let compact_pub_admin = free_tcp_addr(v4)?;
  let compact_pub_conf = root.join("compact_pub_conf");
  write_client_mtls_conf_dir(&ClientDirSpec {
    conf_dir: &compact_pub_conf,
    node_id: 6,
    admin_listen: compact_pub_admin,
    pg_listen: None,
    endpoints: &gw_pub_eps,
    kv_peer_li: &[pub_proxy_kv.front_addr(), p_pub[1]],
    obj_peer_li: &[pub_proxy_obj.front_addr(), peer_off(p_pub[1], 1)],
    witness_li: &witness_pub,
    tls: Some(certs.valid()),
    compact_only: true,
  })?;
  let mut compact_pub = ChildGuard::spawn_from_conf_dir(&compact_pub_conf)?;
  wait_admin_ready(compact_pub_admin, Duration::from_secs(90))?;

  let mut c_pub = PgConn::connect(gw_pub_pg, PG_USER, PG_PASSWORD, PG_DATABASE)?;
  assert_eq!(
    c_pub.scalar("SELECT COUNT(*) FROM g11_mtls_mix")?,
    Some(String::from("12"))
  );
  for id in 13..=24_u32 {
    c_pub.query(&format!(
      "INSERT INTO g11_mtls_mix VALUES ({id}, 'pub-{id}')"
    ))?;
  }
  let mut c_s2 = PgConn::connect(pgs[1], PG_USER, PG_PASSWORD, PG_DATABASE)?;
  assert_eq!(
    c_s2.scalar("SELECT COUNT(*) FROM g11_mtls_mix")?,
    Some(String::from("24"))
  );
  assert_eq!(
    c_mix.scalar("SELECT tag FROM g11_mtls_mix WHERE id = 24")?,
    Some(String::from("pub-24"))
  );

  // Verify `fetch_snapshot_from_seeds_with_mtls` over Public mTLS witness port before checking
  // packet counters on all three Public peer proxies (`+0` KV, `+1` Obj, `+2` Witness).
  let gw_pub_dir_cfg = load_dir_cfg(&gw_pub_conf).map_err(err_str)?;
  let gw_pub_mtls = gw_pub_dir_cfg
    .node
    .resolve_peer_mtls(false)
    .map_err(err_str)?;
  let (_, _, gw_pub_ep_set) = gw_pub_dir_cfg
    .node
    .resolve_peer_endpoints()
    .map_err(err_str)?;
  let rt = Runtime::new().map_err(err_str)?;
  let (sc, snap) = rt
    .block_on(Box::pin(fetch_snapshot_from_seeds_with_mtls(
      &[pub_proxy_wit.front_addr()],
      0,
      gw_pub_mtls.as_ref(),
      gw_pub_ep_set.as_ref(),
    )))
    .map_err(err_str)?;
  assert_eq!(sc, 8);
  assert!(
    snap.member_li.iter().filter(|m| m.id.0 <= 3).count() == 3,
    "expected 3 storage members in mTLS snapshot"
  );

  // Verify real mTLS traffic passed through Public KV (+0), Obj (+1), and Witness (+2) proxies.
  let obj_dl = Instant::now() + Duration::from_secs(15);
  while pub_proxy_obj.tx_packets() == 0 || pub_proxy_obj.rx_packets() == 0 {
    if Instant::now() >= obj_dl {
      return Err(format!(
        "p_pub-only compact never exchanged mTLS Obj packets (tx={}, rx={})",
        pub_proxy_obj.tx_packets(),
        pub_proxy_obj.rx_packets()
      ));
    }
    thread::sleep(Duration::from_millis(40));
  }
  assert!(
    pub_proxy_kv.tx_packets() > 0 && pub_proxy_kv.rx_packets() > 0,
    "expected mTLS KV packets on p_pub proxy"
  );
  assert!(
    pub_proxy_wit.tx_packets() > 0 && pub_proxy_wit.rx_packets() > 0,
    "expected mTLS Witness packets on p_pub proxy"
  );

  for (idx, admin) in admins.iter().enumerate() {
    let hz = http_get(*admin, "/healthz")?;
    assert!(hz.contains("200"), "storage {} /healthz: {hz}", idx + 1);
  }
  assert!(http_get(compact_pub_admin, "/healthz")?.contains("200"));
  assert!(http_get(gw_pub_admin, "/healthz")?.contains("200"));

  let _ = (c_mix.close(), c_pub.close(), c_s2.close());
  assert!(
    compact_pub
      .stop_and_wait(Duration::from_secs(60))?
      .success()
  );
  assert!(gw_pub.stop_and_wait(Duration::from_secs(60))?.success());
  assert!(gw_mixed.stop_and_wait(Duration::from_secs(60))?.success());
  stop_all_and_wait(nodes, &witness_priv, Duration::from_secs(60))?;
  Ok(())
}

/// Verifies `<= 500 ms` seamless Private -> Public mTLS blackhole failover across both SQL writes
/// (`DATA` plane) and `NodeRole::Compact` object polling (`BULK` plane).
pub(super) fn run_private_to_public_blackhole_failover() -> Result<(), String> {
  let root = unique_dir("mtls_blackhole")?;
  let _guard = DirGuard(root.clone());
  let certs = CertFixtures::materialize(&root)?;
  let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);

  let mut p_priv = [SocketAddr::new(v4, 0); 3];
  let mut p_pub = [SocketAddr::new(v4, 0); 3];
  let mut priv_kv_proxies = Vec::with_capacity(3);
  let mut priv_obj_proxies = Vec::with_capacity(3);
  let mut pub_kv_proxies = Vec::with_capacity(3);
  let mut pub_obj_proxies = Vec::with_capacity(3);

  for idx in 0..3 {
    p_priv[idx] = free_peer_block(v4)?;
    p_pub[idx] = free_peer_block(v4)?;
    let (pk, po) = UdpPathProxy::new_contiguous_pair(p_priv[idx], Duration::ZERO)?;
    let (mk, mo) = UdpPathProxy::new_contiguous_pair(p_pub[idx], Duration::ZERO)?;
    priv_kv_proxies.push(pk);
    priv_obj_proxies.push(po);
    pub_kv_proxies.push(mk);
    pub_obj_proxies.push(mo);
  }

  let witness_li = vec![
    (1, peer_off(p_priv[0], 2)),
    (2, peer_off(p_priv[1], 2)),
    (3, peer_off(p_priv[2], 2)),
  ];
  let admins = [free_tcp_addr(v4)?, free_tcp_addr(v4)?, free_tcp_addr(v4)?];
  let pgs = [free_tcp_addr(v4)?, free_tcp_addr(v4)?, free_tcp_addr(v4)?];
  let mut nodes = Vec::with_capacity(3);
  for idx in 0..3 {
    let id = u32::try_from(idx + 1).map_err(err_str)?;
    let conf = root.join(format!("bh_storage_conf_{id}"));
    let data = root.join(format!("bh_storage_data_{id}"));
    let eps = [
      local_ep(priv_kv_proxies[idx].front_addr(), NetClass::Private, 0, 200)?,
      local_ep(pub_kv_proxies[idx].front_addr(), NetClass::Public, 1, 100)?,
    ];
    write_storage_mtls_conf_dir(&StorageDirSpec {
      conf_dir: &conf,
      data_dir: &data,
      node_id: id,
      worker_core_cnt: 2,
      admin_listen: admins[idx],
      pg_listen: pgs[idx],
      peer_listen_li: &[p_priv[idx], p_pub[idx]],
      endpoints: &eps,
      witness_li: &witness_li,
      tls: Some(certs.valid()),
      embedded_compact: true,
    })?;
    nodes.push(ChildGuard::spawn_from_conf_dir(&conf)?);
  }
  for idx in 0..3 {
    wait_ready(admins[idx], pgs[idx], Duration::from_secs(120))?;
  }

  let gw_admin = free_tcp_addr(v4)?;
  let gw_pg = free_tcp_addr(v4)?;
  let gw_conf = root.join("bh_gw_conf");
  let gw_eps = [
    local_ep(priv_kv_proxies[0].front_addr(), NetClass::Private, 0, 200)?,
    local_ep(pub_kv_proxies[0].front_addr(), NetClass::Public, 1, 100)?,
    local_ep(priv_kv_proxies[1].front_addr(), NetClass::Private, 0, 200)?,
    local_ep(pub_kv_proxies[1].front_addr(), NetClass::Public, 1, 100)?,
    local_ep(priv_kv_proxies[2].front_addr(), NetClass::Private, 0, 200)?,
    local_ep(pub_kv_proxies[2].front_addr(), NetClass::Public, 1, 100)?,
  ];
  write_client_mtls_conf_dir(&ClientDirSpec {
    conf_dir: &gw_conf,
    node_id: 4,
    admin_listen: gw_admin,
    pg_listen: Some(gw_pg),
    endpoints: &gw_eps,
    kv_peer_li: &[
      priv_kv_proxies[0].front_addr(),
      pub_kv_proxies[0].front_addr(),
      priv_kv_proxies[1].front_addr(),
      pub_kv_proxies[1].front_addr(),
      priv_kv_proxies[2].front_addr(),
      pub_kv_proxies[2].front_addr(),
    ],
    obj_peer_li: &[
      priv_obj_proxies[0].front_addr(),
      pub_obj_proxies[0].front_addr(),
      priv_obj_proxies[1].front_addr(),
      pub_obj_proxies[1].front_addr(),
    ],
    witness_li: &witness_li,
    tls: Some(certs.valid()),
    compact_only: false,
  })?;
  let mut gw = ChildGuard::spawn_from_conf_dir(&gw_conf)?;
  wait_ready(gw_admin, gw_pg, Duration::from_secs(90))?;

  let compact_admin = free_tcp_addr(v4)?;
  let compact_conf = root.join("bh_compact_conf");
  let compact_eps = [
    local_ep(priv_kv_proxies[0].front_addr(), NetClass::Private, 0, 200)?,
    local_ep(pub_kv_proxies[0].front_addr(), NetClass::Public, 1, 100)?,
  ];
  write_client_mtls_conf_dir(&ClientDirSpec {
    conf_dir: &compact_conf,
    node_id: 5,
    admin_listen: compact_admin,
    pg_listen: None,
    endpoints: &compact_eps,
    kv_peer_li: &[
      priv_kv_proxies[0].front_addr(),
      pub_kv_proxies[0].front_addr(),
    ],
    obj_peer_li: &[
      priv_obj_proxies[0].front_addr(),
      pub_obj_proxies[0].front_addr(),
    ],
    witness_li: &witness_li,
    tls: Some(certs.valid()),
    compact_only: true,
  })?;
  let mut compact = ChildGuard::spawn_from_conf_dir(&compact_conf)?;
  wait_admin_ready(compact_admin, Duration::from_secs(90))?;

  let mut cgw = PgConn::connect(gw_pg, PG_USER, PG_PASSWORD, PG_DATABASE)?;
  cgw.query("CREATE TABLE g11_mtls_bh (id INT PRIMARY KEY, v INT)")?;
  for id in 1..=15_u32 {
    cgw.query(&format!(
      "INSERT INTO g11_mtls_bh VALUES ({id}, {})",
      id * 9
    ))?;
  }
  let obj_warm_dl = Instant::now() + Duration::from_secs(10);
  while priv_obj_proxies[0].tx_packets() == 0 {
    if Instant::now() >= obj_warm_dl {
      return Err(String::from("compact did not warm up Private Obj path"));
    }
    thread::sleep(Duration::from_millis(30));
  }
  let priv_kv_warm: u64 = priv_kv_proxies.iter().map(UdpPathProxy::tx_packets).sum();
  assert!(priv_kv_warm > 0, "expected initial traffic on Private KV");
  let pub_kv_before: u64 = pub_kv_proxies.iter().map(UdpPathProxy::tx_packets).sum();
  let pub_obj_before = pub_obj_proxies[0].tx_packets();

  let stop_writer = Arc::new(AtomicBool::new(false));
  let stop_flag = Arc::clone(&stop_writer);
  let blackhole_armed = Arc::new(AtomicBool::new(false));
  let armed_flag = Arc::clone(&blackhole_armed);
  let writer = thread::Builder::new()
    .stack_size(WRITER_STACK_BYTES)
    .spawn(move || -> Result<(u32, Duration), String> {
      let mut conn = PgConn::connect(gw_pg, PG_USER, PG_PASSWORD, PG_DATABASE)?;
      let mut next_id = 16_u32;
      let mut max_failover_latency = Duration::ZERO;
      while !stop_flag.load(Ordering::Relaxed) && next_id <= 60 {
        let t0 = Instant::now();
        conn.query(&format!(
          "INSERT INTO g11_mtls_bh VALUES ({next_id}, {})",
          next_id * 9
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
  for p in priv_kv_proxies.iter().chain(priv_obj_proxies.iter()) {
    p.set_active(false);
  }
  for p in priv_kv_proxies.iter().chain(priv_obj_proxies.iter()) {
    p.wait_quiesced()?;
  }
  let priv_kv_frozen: u64 = priv_kv_proxies.iter().map(UdpPathProxy::tx_packets).sum();
  let priv_obj_frozen: u64 = priv_obj_proxies.iter().map(UdpPathProxy::tx_packets).sum();

  let (max_written, max_failover_latency) = writer
    .join()
    .map_err(|_| String::from("continuous mtls writer thread panicked"))??;
  stop_writer.store(true, Ordering::Relaxed);
  assert!(
    max_written >= 35,
    "expected continuous writes across Private->mTLS blackhole, got {max_written}"
  );
  assert!(
    max_failover_latency <= LINK_BLACKHOLE_FAILOVER_SLA,
    "Private->mTLS blackhole failover write latency {:?} exceeded <= {:?} SLA",
    max_failover_latency,
    LINK_BLACKHOLE_FAILOVER_SLA
  );

  // Confirm ObjStore client (`compact`) also switches onto Public mTLS link.
  // Allow >20s because compact_worker MAX_IDLE_BACKOFF_MS is 20s per gv3_17.
  let obj_fail_dl = Instant::now() + Duration::from_secs(35);
  while pub_obj_proxies[0].tx_packets() <= pub_obj_before + 2 {
    if Instant::now() >= obj_fail_dl {
      return Err(format!(
        "ObjStore traffic did not fail over to Public mTLS (before={pub_obj_before}, after={})",
        pub_obj_proxies[0].tx_packets()
      ));
    }
    thread::sleep(Duration::from_millis(40));
  }

  let priv_kv_final: u64 = priv_kv_proxies.iter().map(UdpPathProxy::tx_packets).sum();
  let priv_obj_final: u64 = priv_obj_proxies.iter().map(UdpPathProxy::tx_packets).sum();
  let pub_kv_after: u64 = pub_kv_proxies.iter().map(UdpPathProxy::tx_packets).sum();
  assert_eq!(priv_kv_final, priv_kv_frozen);
  assert_eq!(priv_obj_final, priv_obj_frozen);
  assert!(
    pub_kv_after > pub_kv_before + 10,
    "KV traffic must fail over to Public mTLS (before={pub_kv_before}, after={pub_kv_after})"
  );

  let mut c2 = connect_pg_retry(pgs[1], Duration::from_secs(15))?;
  assert_eq!(
    cgw.scalar("SELECT COUNT(*) FROM g11_mtls_bh")?,
    Some(max_written.to_string())
  );
  assert_eq!(
    c2.scalar("SELECT COUNT(*) FROM g11_mtls_bh")?,
    Some(max_written.to_string())
  );
  assert!(compact.is_running()?);
  assert!(http_get(compact_admin, "/healthz")?.contains("200"));

  let _ = (c2.close(), cgw.close());
  assert!(compact.stop_and_wait(Duration::from_secs(60))?.success());
  assert!(gw.stop_and_wait(Duration::from_secs(60))?.success());
  stop_all_and_wait(nodes, &witness_li, Duration::from_secs(60))?;
  Ok(())
}

fn spawn_and_assert_rejected_gateway(
  root: &Path,
  tag: &str,
  node_id: u32,
  p_pub: SocketAddr,
  tls: MtlsTriplet<'_>,
) -> Result<(), String> {
  let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);
  let admin = free_tcp_addr(v4)?;
  let pg = free_tcp_addr(v4)?;
  let conf = root.join(format!("reject_gw_{tag}"));
  let eps = [local_ep(p_pub, NetClass::Public, 1, 100)?];
  write_client_mtls_conf_dir(&ClientDirSpec {
    conf_dir: &conf,
    node_id,
    admin_listen: admin,
    pg_listen: Some(pg),
    endpoints: &eps,
    kv_peer_li: &[p_pub],
    obj_peer_li: &[peer_off(p_pub, 1)],
    witness_li: &[(1, peer_off(p_pub, 2))],
    tls: Some(tls),
    compact_only: false,
  })?;
  let mut gw = ChildGuard::spawn_from_conf_dir(&conf)?;
  let dl = Instant::now() + Duration::from_secs(6);
  while Instant::now() < dl {
    if !gw.is_running()? {
      return Ok(());
    }
    if PgConn::connect(pg, PG_USER, PG_PASSWORD, PG_DATABASE).is_ok() {
      let _ = gw.stop_and_wait(Duration::from_secs(10));
      return Err(format!(
        "untrusted gateway `{tag}` unexpectedly became PG-ready against Public mTLS node"
      ));
    }
    thread::sleep(Duration::from_millis(100));
  }
  let _ = gw.stop_and_wait(Duration::from_secs(15));
  Ok(())
}

/// Verifies mutual TLS certificate and CA enforcement across real processes and all three
/// Public peer service listeners (KV `+0`, Obj `+1`, Witness `+2`).
pub(super) fn run_mutual_tls_rejection() -> Result<(), String> {
  let root = unique_dir("mtls_reject")?;
  let _guard = DirGuard(root.clone());
  let certs = CertFixtures::materialize(&root)?;
  let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);

  let p_priv = free_peer_block(v4)?;
  let p_pub = free_peer_block(v4)?;
  let admin1 = free_tcp_addr(v4)?;
  let pg1 = free_tcp_addr(v4)?;
  let conf1 = root.join("srv_conf");
  let eps1 = [
    local_ep(p_priv, NetClass::Private, 0, 200)?,
    local_ep(p_pub, NetClass::Public, 1, 100)?,
  ];
  write_storage_mtls_conf_dir(&StorageDirSpec {
    conf_dir: &conf1,
    data_dir: &root.join("srv_data"),
    node_id: 1,
    worker_core_cnt: 1,
    admin_listen: admin1,
    pg_listen: pg1,
    peer_listen_li: &[p_priv, p_pub],
    endpoints: &eps1,
    witness_li: &[(1, peer_off(p_priv, 2))],
    tls: Some(certs.valid()),
    embedded_compact: false,
  })?;
  let mut srv = ChildGuard::spawn_from_conf_dir(&conf1)?;
  wait_ready(admin1, pg1, Duration::from_secs(120))?;

  let write_probe_conf = |name: &str, tls: MtlsTriplet<'_>| -> Result<PathBuf, String> {
    let dir = root.join(name);
    write_client_mtls_conf_dir(&ClientDirSpec {
      conf_dir: &dir,
      node_id: 99,
      admin_listen: free_tcp_addr(v4)?,
      pg_listen: None,
      endpoints: &[local_ep(p_pub, NetClass::Public, 1, 100)?],
      kv_peer_li: &[p_pub],
      obj_peer_li: &[peer_off(p_pub, 1)],
      witness_li: &[(1, peer_off(p_pub, 2))],
      tls: Some(tls),
      compact_only: false,
    })?;
    Ok(dir)
  };

  let (valid_transport, valid_eps) = resolve_mtls_from_dir(&conf1)?;
  let (untrusted_transport, _) =
    resolve_mtls_from_dir(&write_probe_conf("probe_untrusted", certs.untrusted())?)?;
  let (wrong_ca_transport, _) =
    resolve_mtls_from_dir(&write_probe_conf("probe_wrong_ca", certs.wrong_ca())?)?;

  for offset in [0_u16, 1, 2] {
    let target = peer_off(p_pub, offset);
    probe_mtls_handshake(target, valid_transport.clone(), NetClass::Public)?;
    assert!(
      probe_mtls_handshake(target, untrusted_transport.clone(), NetClass::Public).is_err(),
      "untrusted client cert must be rejected by Public port +{offset} ({target})"
    );
    assert!(
      probe_mtls_handshake(target, wrong_ca_transport.clone(), NetClass::Public).is_err(),
      "wrong CA root must reject Public port +{offset} ({target})"
    );
  }

  // Also verify `fetch_snapshot_from_seeds_with_mtls` succeeds with valid creds and fails with bad creds.
  let valid_dir = load_dir_cfg(&conf1).map_err(err_str)?;
  let valid_creds = valid_dir.node.resolve_peer_mtls(false).map_err(err_str)?;
  let untrusted_dir = load_dir_cfg(&root.join("probe_untrusted")).map_err(err_str)?;
  let untrusted_creds = untrusted_dir
    .node
    .resolve_peer_mtls(false)
    .map_err(err_str)?;
  let rt = Runtime::new().map_err(err_str)?;
  assert!(
    rt.block_on(Box::pin(fetch_snapshot_from_seeds_with_mtls(
      &[peer_off(p_pub, 2)],
      0,
      valid_creds.as_ref(),
      Some(&valid_eps),
    )))
    .is_ok()
  );
  assert!(
    rt.block_on(Box::pin(fetch_snapshot_from_seeds_with_mtls(
      &[peer_off(p_pub, 2)],
      0,
      untrusted_creds.as_ref(),
      Some(&valid_eps),
    )))
    .is_err()
  );

  // Verify untrusted child processes cannot join or pass readiness against `p_pub`.
  spawn_and_assert_rejected_gateway(&root, "untrusted", 10, p_pub, certs.untrusted())?;
  spawn_and_assert_rejected_gateway(&root, "wrong_ca", 11, p_pub, certs.wrong_ca())?;

  assert!(srv.stop_and_wait(Duration::from_secs(60))?.success());
  Ok(())
}
