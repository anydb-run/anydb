use core::{error::Error, time::Duration};
use std::{
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  thread::Builder as ThreadBuilder,
};

use anydb_kv_shard::lease_rpc::{
  LeaseRpcResp, LeaseViewReq, M_LEASE_VIEW, SVC_LEASE, WireLeaseView,
};
use anydb_net::Shutdown;
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::build_cfg_from_dir_with_mask,
  error::Error as SrvError,
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    run_generic_topology_until_unpinned,
  },
};
use hio::{Runtime, current_net_core, time::sleep};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

use super::support::{
  TestResult, empty_matches, free_peer_block, free_tcp_port, full_mask, peer_offset, unique_dir,
  write_nt,
};

async fn view_lease(
  rpc: &RpcClient<hio::PlatDriver>,
  shard: u64,
) -> Result<Option<WireLeaseView>, Box<dyn Error>> {
  match rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_VIEW,
      &LeaseViewReq { shard, sync: true },
      CallOpts::default().with_timeout(Duration::from_secs(3)),
    )
    .await?
  {
    LeaseRpcResp::View(v) => Ok(v),
    other => Err(format!("unexpected lease view response: {other:?}").into()),
  }
}

#[test]
fn sy1_42_small_lease_ttl_bounds_validation_and_500ms_failover() -> TestResult {
  let kv_bad_dir = unique_dir("sy142_bad_min_ttl")?;
  let bad_peer = free_peer_block()?;
  let bad_admin = free_tcp_port()?;
  let bad_nt = format!(
    "node_id: 50\nworker_core_cnt: 1\ndata_dir: {}\nadmin_listen: 127.0.0.1:{bad_admin}\npeer_listen: {bad_peer}\ntls:\n  mode: disabled\nconsensus:\n  cluster_id: 1\n  shard_count: 2\n  lease_ttl_ms: 100\n  heartbeat_ms: 20\n",
    kv_bad_dir.display()
  );
  write_nt(&kv_bad_dir, "node.nt", &bad_nt)?;
  write_nt(&kv_bad_dir, "obj.nt", "enabled: true\n")?;
  let matches = empty_matches()?;
  let mut bad_cfg = build_cfg_from_dir_with_mask(&matches, &kv_bad_dir, full_mask())?;
  bad_cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  bad_cfg.node.dns_enabled = Some(false);
  bad_cfg.node.mail_enabled = Some(false);
  if let Some(pg) = bad_cfg
    .engine_li
    .iter_mut()
    .find(|e| e.kind == EngineId::PG)
  {
    pg.enabled = false;
  }
  let bad_roles = validate_node_roles(&bad_cfg, CompiledRoleMask::current(), &[])?;
  let err = Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(1, 1);
    let _ = mesh.plan_cache_budget_for_dir(&kv_bad_dir);
    let res = boot_node_kv_with_mesh(
      &bad_cfg,
      bad_roles,
      NodeKvBootOpts {
        node_id: 50,
        core_idx: 0,
        obj: None,
        mesh: Some(mesh),
      },
      &stop,
    )
    .await;
    stop.trigger();
    res
  }));
  let _ = fs::remove_dir_all(&kv_bad_dir);
  let Err(SrvError::Invalid(msg)) = err else {
    return Err("expected Invalid error for lease_ttl_ms < 200".into());
  };
  assert!(
    msg.contains("lease_ttl_ms"),
    "unexpected min lease_ttl_ms error: {msg}"
  );

  // 3-witness cluster with 500ms lease TTL: stopping w1 must failover within budget without expiring.
  let (d1, d2, d3, dk) = (
    unique_dir("sy142_500_w1")?,
    unique_dir("sy142_500_w2")?,
    unique_dir("sy142_500_w3")?,
    unique_dir("sy142_500_kv")?,
  );
  let [p1, p2, p3, pk] = [
    free_peer_block()?,
    free_peer_block()?,
    free_peer_block()?,
    free_peer_block()?,
  ];
  let w1 = peer_offset(p1, 2);
  let w2 = peer_offset(p2, 2);
  let w3 = peer_offset(p3, 2);
  let peers_str = format!("    - 1@{w1}\n    - 2@{w2}\n    - 3@{w3}\n");

  let mut witness_cfgs = Vec::with_capacity(3);
  for (id, p, dir) in [(1_u32, p1, &d1), (2, p2, &d2), (3, p3, &d3)] {
    let admin = free_tcp_port()?;
    let nt = format!(
      "node_id: {id}\nworker_core_cnt: 1\ndata_dir: {}\nadmin_listen: 127.0.0.1:{admin}\npeer_listen: {p}\ntls:\n  mode: disabled\nconsensus:\n  cluster_id: 1\n  shard_count: 2\n  lease_ttl_ms: 500\n  heartbeat_ms: 40\n  consensus_peer_li:\n{peers_str}",
      dir.display()
    );
    write_nt(dir, "node.nt", &nt)?;
    let mut cfg = build_cfg_from_dir_with_mask(&matches, dir, full_mask())?;
    cfg.node.enabled_role_li = vec![NodeRole::Consensus];
    cfg.node.dns_enabled = Some(false);
    cfg.node.mail_enabled = Some(false);
    if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
      pg.enabled = false;
    }
    witness_cfgs.push(cfg);
  }
  let c3 = witness_cfgs.pop().ok_or("missing c3")?;
  let c2 = witness_cfgs.pop().ok_or("missing c2")?;
  let c1 = witness_cfgs.pop().ok_or("missing c1")?;
  let (s1_tx, s1_rx) = mpmc::null_async();
  let (s2_tx, s2_rx) = mpmc::null_async();
  let (s3_tx, s3_rx) = mpmc::null_async();
  let h1 = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(c1, s1_rx))?;
  let h2 = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(c2, s2_rx))?;
  let h3 = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(c3, s3_rx))?;

  let kv_admin = free_tcp_port()?;
  let kv_nt = format!(
    "node_id: 51\nworker_core_cnt: 1\ndata_dir: {}\nadmin_listen: 127.0.0.1:{kv_admin}\npeer_listen: {pk}\ntls:\n  mode: disabled\nkv_peer_li:\n  - {w1}\n  - {w2}\nconsensus:\n  cluster_id: 1\n  shard_count: 2\n  lease_ttl_ms: 500\n  heartbeat_ms: 40\n  consensus_peer_li:\n{peers_str}",
    dk.display()
  );
  write_nt(&dk, "node.nt", &kv_nt)?;
  write_nt(&dk, "obj.nt", "enabled: true\n")?;
  let mut kv_cfg = build_cfg_from_dir_with_mask(&matches, &dk, full_mask())?;
  kv_cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv];
  kv_cfg.node.init_shard_li = Some(vec![0]);
  kv_cfg.node.dns_enabled = Some(false);
  kv_cfg.node.mail_enabled = Some(false);
  if let Some(pg) = kv_cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  let kv_roles = validate_node_roles(&kv_cfg, CompiledRoleMask::current(), &[])?;

  let res = Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(1, 1);
    let _ = mesh.plan_cache_budget_for_dir(&dk);
    let (obj_opt, mut khs) = boot_node_obj(&kv_cfg, kv_roles, 0, &stop).await?;
    let (kv_opt, kv_hs) = boot_node_kv_with_mesh(
      &kv_cfg,
      kv_roles,
      NodeKvBootOpts {
        node_id: 51,
        core_idx: 0,
        obj: obj_opt,
        mesh: Some(mesh),
      },
      &stop,
    )
    .await?;
    khs.extend(kv_hs);
    let _kv = kv_opt.ok_or("missing kv at 500ms lease ttl")?;

    let ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 54)),
    )?;
    let rpc2 = RpcClient::new(ep.connect(w2).await?);
    let before = view_lease(&rpc2, 0)
      .await?
      .ok_or("missing shard 0 lease at 500ms ttl")?;
    assert_eq!(before.ttl_ms, 500);

    // Stop primary witness w1 and verify renewal continues on remaining 2/3 quorum.
    drop(s1_tx);
    h1.join().map_err(|_| "w1 panicked")??;

    let mut renewed = before;
    for _ in 0..80 {
      sleep(Duration::from_millis(50)).await;
      let cur = view_lease(&rpc2, 0)
        .await?
        .ok_or("missing shard 0 lease after w1 stop")?;
      if cur.owner == Some(51) && cur.epoch == before.epoch && cur.seq > before.seq {
        renewed = cur;
        break;
      }
    }
    assert!(
      renewed.seq > before.seq,
      "500ms TTL lease did not fail over renewal after w1 stop: before={before:?}, last={renewed:?}"
    );
    stop.trigger();
    for h in khs {
      let _ = h.await;
    }
    Ok::<(), Box<dyn Error>>(())
  }));

  drop(s2_tx);
  drop(s3_tx);
  let _ = h2.join();
  let _ = h3.join();
  let _ = fs::remove_dir_all(&d1);
  let _ = fs::remove_dir_all(&d2);
  let _ = fs::remove_dir_all(&d3);
  let _ = fs::remove_dir_all(&dk);
  res
}
