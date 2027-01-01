//! `SR1_02` integration tests: degraded `4+2` EC cold start with recovery healing,
//! resumable cross-pool rebalance under concurrent writes/deletes, independent lease
//! coordination, and `GET /api/v1/obj/pool/rebalance` admin endpoint verification.

#![cfg(feature = "role-obj")]

use core::{error::Error as CoreError, time::Duration};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket},
  path::{Path, PathBuf},
  process,
  thread::sleep as std_sleep,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

#[path = "common/sr1_02_harness.rs"]
mod harness;
use anydb_base::encode_hex;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_heal::{HealBudgetCfg, RebalanceCfg, RebalanceCheckpoint};
use anydb_obj_pool::{
  ClusterCfg, DriveHealth, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr, PoolState,
  single_drive_profile,
};
use anydb_obj_wal_rep::{ReplicaProbe, probe_replica};
use anydb_spi_obj::{CodecKind, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{EngineId, PoolId, SetId, offset_peer_addr};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::{NodeRole, NvmeDeviceCfg},
  server::{
    node_obj::{
      EcRebalanceObs, GcClusterCoord, ObjGcLoopCfg, ObjRebalanceLoopCfg, REBALANCE_LEASE_KEY,
      spawn_ec_gc_loop_with_cfg, spawn_ec_rebalance_loop_with_cfg,
    },
    obj_adapter::LocalDiskObj,
  },
};
use clap_args::clap::Command;
use harness::{NodeHandle, spawn_obj_node, spawn_obj_nodes_parallel};
use hio::Runtime;
use hio_exec::{sleep, timeout};

type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

struct CleanTempDir(PathBuf);

impl Drop for CleanTempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn temp_dir(tag: &str) -> TestResult<CleanTempDir> {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-sr1-02-{tag}-{}-{nanos}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(CleanTempDir(dir))
}

fn parse_key(raw: &str) -> TestResult<ObjKey> {
  Ok(ObjKey::parse(raw).map_err(|err| format!("invalid key `{raw}`: {err}"))?)
}

fn raw_overwrite() -> PutCond {
  PutCond::overwrite().with_codec(CodecKind::Raw)
}

fn make_pool_cfg<B: Clone>(pool_id: u32, prefix: &str, k: u8, m: u8, drives: &[B]) -> PoolCfg<B> {
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(idx, d)| DriveSpec::new(format!("{prefix}-d{idx}"), d.clone()))
    .collect();
  let mut profile = single_drive_profile(u32::from(k) * 4096);
  profile.data_cnt = k;
  profile.parity_cnt = m;
  PoolCfg::new(
    PoolId(pool_id),
    profile,
    100,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  )
}

fn make_pattern(seed: u8, len: usize) -> Vec<u8> {
  (0..len)
    .map(|i| seed.wrapping_add(u8::try_from(i % 251).unwrap_or(0)))
    .collect()
}

fn alloc_peer_base() -> TestResult<SocketAddr> {
  for _ in 0..64 {
    let base = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))?;
    let port = base.local_addr()?.port();
    if port == u16::MAX {
      continue;
    }
    if UdpSocket::bind((Ipv4Addr::LOCALHOST, port + 1)).is_ok() {
      return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port));
    }
  }
  Err("unable to allocate contiguous UDP peer port pair".into())
}

fn make_node_cfg(
  dir: &Path,
  node_id: u32,
  peer: SocketAddr,
  obj_peers: &[SocketAddr],
  drive_cnt: usize,
) -> TestResult<DaemonCfg> {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .map_err(|err| format!("parse default args: {err}"))?;
  let mut cfg =
    config::build_cfg(&matches, FileCfg::default()).map_err(|err| format!("build cfg: {err}"))?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(node_id);
  cfg.admin_listen = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  cfg.node.peer_listen = Some(peer);
  cfg.node.obj_peer_li = obj_peers.to_vec();
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  let mut nvme_li = Vec::with_capacity(drive_cnt);
  for idx in 0..drive_cnt {
    let path = dir.join(format!("d{idx}"));
    fs::create_dir_all(&path)?;
    nvme_li.push(NvmeDeviceCfg {
      path,
      io_budget_cost: 2048,
      ec_k: 4,
      ec_m: 2,
    });
  }
  cfg.node.nvme_li = nvme_li;
  Ok(cfg)
}

async fn read_vol_uuid(path: &Path) -> TestResult<String> {
  let disk =
    LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(path.join("obj-core-0"))).await?);
  Ok(format!("vol#{}", encode_hex(&disk.vol_uuid())))
}

async fn disk_has_pecl(path: &Path) -> TestResult<bool> {
  let disk =
    LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(path.join("obj-core-0"))).await?);
  let key = parse_key("sys/node/pool_layout")?;
  Ok(matches!(
    probe_replica(&disk, &key).await,
    Ok(ReplicaProbe::Committed { .. })
  ))
}

async fn disk_has_shard_for(path: &Path, logical_key: &str) -> TestResult<bool> {
  let disk =
    LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(path.join("obj-core-0"))).await?);
  let needle = format!("/{logical_key}/");
  let mut cursor = None;
  loop {
    let page = disk
      .list_page(&ListPageReq {
        prefix: "p".into(),
        start_after: cursor,
        limit: 256,
      })
      .await?;
    if page
      .item_li
      .iter()
      .any(|item| item.key.as_str().contains(&needle))
    {
      return Ok(true);
    }
    if !page.truncated {
      return Ok(false);
    }
    cursor = page.next_cursor;
  }
}

fn wait_healed(node: &NodeHandle, key: &str, probe_key: &str, timeout_dur: Duration) -> TestResult {
  let deadline = Instant::now() + timeout_dur;
  loop {
    let _ = node.get(key)?;
    let _ = node.put(probe_key, make_pattern(0x99, 32 * 1024));
    let health = node.health_li()?;
    if health.iter().all(|h| *h == DriveHealth::Healthy) && node.all_shards_present(key)? {
      return Ok(());
    }
    if Instant::now() >= deadline {
      return Err(format!("drives or shards for `{key}` failed to heal: {health:?}").into());
    }
    std_sleep(Duration::from_millis(300));
  }
}

fn build_cluster_cfgs(
  root: &Path,
  node_cnt: usize,
  drive_cnt: usize,
) -> TestResult<(Vec<PathBuf>, Vec<DaemonCfg>)> {
  let peers = (0..node_cnt)
    .map(|_| alloc_peer_base())
    .collect::<TestResult<Vec<_>>>()?;
  let obj_peers: Vec<SocketAddr> = peers.iter().map(|&p| offset_peer_addr(p, 1)).collect();
  let dirs: Vec<PathBuf> = (0..node_cnt).map(|i| root.join(format!("n{i}"))).collect();
  let cfgs = (0..node_cnt)
    .map(|i| make_node_cfg(&dirs[i], (i + 1) as u32, peers[i], &obj_peers, drive_cnt))
    .collect::<TestResult<Vec<_>>>()?;
  Ok((dirs, cfgs))
}

fn check_local_shards(paths: &[PathBuf], key: &str, any_disk: bool) -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let mut found = false;
    for path in paths {
      let has = disk_has_shard_for(path, key).await?;
      assert!(any_disk || has, "disk {path:?} missing healed shard: {key}");
      found |= has;
    }
    assert!(!any_disk || found, "no recovered disk holds shard: {key}");
    Ok::<_, Box<dyn CoreError>>(())
  }))
}

#[test]
fn sr1_02_degraded_ec_cold_start_and_recovery_heal() -> TestResult {
  let root = temp_dir("degraded-4-2")?;
  let (dirs, cfgs) = build_cluster_cfgs(&root.0, 3, 2)?;
  // Phase 1: full 3-host (6-drive, 4+2) boot and populate EC objects (> 16 KiB).
  let mut booted =
    spawn_obj_nodes_parallel(cfgs[..3].iter().cloned().map(|c| (c, Vec::new())).collect())?;
  let (n2, n1, n0) = (
    booted.pop().ok_or("missing n2")?,
    booted.pop().ok_or("missing n1")?,
    booted.pop().ok_or("missing n0")?,
  );
  let mut baseline = Vec::new();
  for i in 0..8_u8 {
    let (key, val) = (
      format!("sr1-02/base-{i}"),
      make_pattern(i.wrapping_mul(17), 32 * 1024),
    );
    n0.put(&key, val.clone())?;
    assert_eq!(&n1.get(&key)?, &val);
    baseline.push((key, val));
  }
  let n2_disks = [dirs[2].join("d0"), dirs[2].join("d1")];
  let missing_eps = Runtime::new()?.block_on(Box::pin(async {
    Ok::<_, Box<dyn CoreError>>(vec![
      read_vol_uuid(&n2_disks[0]).await?,
      read_vol_uuid(&n2_disks[1]).await?,
    ])
  }))?;
  for n in [n0, n1, n2] {
    n.stop()?;
  }

  // Phase 2: restart surviving nodes 0 & 1 with node 2 down (4 online drives == K=4).
  let mut deg = spawn_obj_nodes_parallel(vec![
    (cfgs[0].clone(), missing_eps.clone()),
    (cfgs[1].clone(), missing_eps),
  ])?;
  let (n1, n0) = (
    deg.pop().ok_or("missing n1")?,
    deg.pop().ok_or("missing n0")?,
  );
  assert!(
    n0.health_li()?
      .iter()
      .all(|h| *h == DriveHealth::CircuitOpen)
  );
  for (key, val) in &baseline {
    assert_eq!(&n0.get(key)?, val);
    assert_eq!(&n1.get(key)?, val);
  }
  let (deg_key, deg_val) = ("sr1-02/while-degraded", make_pattern(0x5A, 48 * 1024));
  n0.put(deg_key, deg_val.clone())?;
  assert_eq!(n1.get(deg_key)?, deg_val);

  // Phase 3: bring node 2 back online and verify healed shard reaches node 2's local disk.
  let n2 = spawn_obj_node(cfgs[2].clone(), Vec::new())?;
  wait_healed(
    &n0,
    deg_key,
    "sr1-02/probe-after-recover",
    Duration::from_secs(20),
  )?;
  assert_eq!(n2.get(deg_key)?, deg_val);
  for n in [n0, n1, n2] {
    n.stop()?;
  }
  check_local_shards(&n2_disks, deg_key, true)
}

#[test]
fn sr1_02_six_node_one_drive_degraded_restart_and_heal() -> TestResult {
  let root = temp_dir("six-node-4-2")?;
  let (dirs, cfgs) = build_cluster_cfgs(&root.0, 6, 1)?;
  let nodes = spawn_obj_nodes_parallel(cfgs.iter().cloned().map(|c| (c, Vec::new())).collect())?;
  let (base_key, base_val) = ("sr1-02/six-base", make_pattern(0x33, 32 * 1024));
  nodes[0].put(base_key, base_val.clone())?;
  assert_eq!(nodes[5].get(base_key)?, base_val);
  for node in nodes {
    node.stop()?;
  }

  let (pecl_flags, eps) = Runtime::new()?.block_on(Box::pin(async {
    let (mut flags, mut ep_li) = (Vec::with_capacity(6), Vec::with_capacity(6));
    for dir in &dirs {
      let d0 = dir.join("d0");
      flags.push(disk_has_pecl(&d0).await?);
      ep_li.push(read_vol_uuid(&d0).await?);
    }
    Ok::<_, Box<dyn CoreError>>((flags, ep_li))
  }))?;
  // Node 6 is outside the 5-node metadata replica group and only holds vol_owner locally.
  let node6 = pecl_flags
    .iter()
    .position(|&h| !h)
    .ok_or("no non-PECL node")?;
  let offline: Vec<usize> = (0..6).filter(|&i| i != node6).take(2).collect();
  let missing: Vec<String> = offline.iter().map(|&i| eps[i].clone()).collect();
  let live_ids: Vec<usize> = (0..6).filter(|i| !offline.contains(i)).collect();
  let mut live: Vec<(usize, NodeHandle)> = live_ids
    .iter()
    .copied()
    .zip(spawn_obj_nodes_parallel(
      live_ids
        .iter()
        .map(|&i| (cfgs[i].clone(), missing.clone()))
        .collect(),
    )?)
    .collect();
  let n6 = &live
    .iter()
    .find(|(i, _)| *i == node6)
    .ok_or("missing n6")?
    .1;
  assert!(
    n6.health_li()?
      .iter()
      .all(|h| *h == DriveHealth::CircuitOpen)
  );
  assert_eq!(n6.get(base_key)?, base_val);
  let (deg_key, deg_val) = ("sr1-02/six-degraded", make_pattern(0x7C, 48 * 1024));
  n6.put(deg_key, deg_val.clone())?;
  for &i in &offline {
    live.push((i, spawn_obj_node(cfgs[i].clone(), Vec::new())?));
  }
  let n6 = &live
    .iter()
    .find(|(i, _)| *i == node6)
    .ok_or("missing n6")?
    .1;
  wait_healed(n6, deg_key, "sr1-02/six-probe", Duration::from_secs(20))?;
  for (_, node) in live {
    node.stop()?;
  }
  let offline_disks: Vec<PathBuf> = offline.iter().map(|&i| dirs[i].join("d0")).collect();
  check_local_shards(&offline_disks, deg_key, false)
}
fn make_rebalance_loop_cfg(
  max_obj_per_pass: usize,
  active_pause_ms: u64,
  obs: &EcRebalanceObs,
) -> ObjRebalanceLoopCfg {
  ObjRebalanceLoopCfg {
    initial_delay: Duration::ZERO,
    idle_interval: Duration::from_millis(10),
    active_pause: Duration::from_millis(active_pause_ms),
    retry_backoff: Duration::from_millis(10),
    max_backoff: Duration::from_millis(40),
    rebalance: RebalanceCfg {
      max_obj_per_pass,
      max_byte_per_pass: 4 * 1024 * 1024,
    },
    budget: HealBudgetCfg::default(),
    io_budget: None,
    obs: Some(obs.clone()),
    preferred_dst_pool: Some(PoolId(2)),
  }
}
#[hio::test]
async fn sr1_02_online_rebalance_concurrent_mutations_resume_and_decommission() -> TestResult {
  let meta = MemObjStore::new();
  let (p1_drives, p2_drives): (Vec<_>, Vec<_>) = (
    (0..3).map(|_| MemObjStore::new()).collect(),
    (0..6).map(|_| MemObjStore::new()).collect(),
  );
  let (p1_cfg, p2_cfg) = (
    make_pool_cfg(1, "p1", 2, 1, &p1_drives),
    make_pool_cfg(2, "p2", 4, 2, &p2_drives),
  );
  let cluster_cfg = ClusterCfg {
    gc_grace: Duration::ZERO,
    ..ClusterCfg::default()
  };
  let cluster = PoolCluster::open(meta.clone(), cluster_cfg, vec![p1_cfg.clone()]).await?;
  let mut expected_orig = Vec::new();
  for i in 0..18_u8 {
    let key = parse_key(&format!("mig/k-{i:02}"))?;
    let data = make_pattern(i.wrapping_add(1), if i % 3 == 0 { 4096 } else { 32 * 1024 });
    cluster.put_ec(&key, &data, raw_overwrite()).await?;
    expected_orig.push((key, data));
  }
  // Expand heterogeneous pool 2 (4+2) and drain pool 1 (2+1), then start rebalance.
  let ticket = cluster.preflight_expand(p2_cfg.clone())?;
  cluster.commit_expand_persisted(ticket).await?;
  cluster.drain_pool_persisted(PoolId(1)).await?;
  let (stop1, obs1) = (Shutdown::new(), EcRebalanceObs::new());
  let cfg1 = make_rebalance_loop_cfg(3, 5, &obs1);
  let h1 = spawn_ec_rebalance_loop_with_cfg(cluster.clone(), meta.clone(), &stop1, cfg1)?;
  // Apply concurrent overwrites and deletes while pool 1 drains.
  let (ow1_k, ow1_v) = (parse_key("mig/k-05")?, make_pattern(0xEE, 40 * 1024));
  let (ow2_k, ow2_v) = (parse_key("mig/k-15")?, make_pattern(0xDD, 24 * 1024));
  let del_k = parse_key("mig/k-07")?;
  cluster.put_ec(&ow1_k, &ow1_v, raw_overwrite()).await?;
  cluster.put_ec(&ow2_k, &ow2_v, raw_overwrite()).await?;
  assert!(cluster.delete_ec(&del_k).await?);
  obs1
    .wait_until(|s| s.batch_cnt >= 1 && s.migrated_objs >= 1)
    .await;
  stop1.trigger();
  let _ = h1.await;
  let ckpt_key = parse_key("sys/heal/rebalance/1/v1")?;
  assert!(RebalanceCheckpoint::decode(&meta.get(&ckpt_key).await?.data)?.batch_cnt >= 1);
  // Reopen PoolCluster and resume rebalance from persisted checkpoint to completion.
  let reopened =
    PoolCluster::open_existing(meta.clone(), cluster_cfg, vec![p1_cfg, p2_cfg]).await?;
  assert_eq!(reopened.pool_state(PoolId(1)), Some(PoolState::Draining));
  let (stop2, obs2) = (Shutdown::new(), EcRebalanceObs::new());
  let mut gc_cfg = ObjGcLoopCfg::default();
  (
    gc_cfg.initial_delay,
    gc_cfg.idle_interval,
    gc_cfg.active_pause,
  ) = (
    Duration::ZERO,
    Duration::from_millis(10),
    Duration::from_millis(1),
  );
  let gc_h2 = spawn_ec_gc_loop_with_cfg(reopened.clone(), &stop2, gc_cfg)?;
  let cfg2 = make_rebalance_loop_cfg(4, 2, &obs2);
  let h2 = spawn_ec_rebalance_loop_with_cfg(reopened.clone(), meta.clone(), &stop2, cfg2)?;

  let final_snap = timeout(
    Duration::from_secs(10),
    obs2.wait_until(|s| s.decommissioned_pools >= 1),
  )
  .await
  .map_err(|_| "decomm timeout")?;
  assert!(final_snap.completed);
  assert_eq!(
    reopened.pool_state(PoolId(1)),
    Some(PoolState::Decommissioned)
  );
  assert!(!reopened.has_live_objects_in_pool(PoolId(1)).await?);
  for (key, orig) in &expected_orig {
    if key == &del_k {
      let err = reopened
        .get_ec(key)
        .await
        .err()
        .ok_or("deleted key resurrected")?;
      assert!(matches!(err, PoolErr::Obj(ObjErr::NotFound)));
    } else if key == &ow1_k {
      assert_eq!(reopened.get_ec(key).await?, ow1_v);
    } else if key == &ow2_k {
      assert_eq!(reopened.get_ec(key).await?, ow2_v);
    } else {
      assert_eq!(&reopened.get_ec(key).await?, orig);
    }
  }

  let final_ckpt = RebalanceCheckpoint::decode(&meta.get(&ckpt_key).await?.data)?;
  assert!(final_ckpt.completed);

  stop2.trigger();
  let _ = h2.await;
  let _ = gc_h2.await;
  Ok(())
}

#[hio::test]
async fn sr1_02_rebalance_coord_uses_independent_lease_key() -> TestResult {
  let meta = MemObjStore::new();
  let (stale, stagger) = (Duration::from_millis(80), Duration::from_millis(20));
  let mut gc_owner =
    GcClusterCoord::new(meta.clone(), "gc-n0".into(), 0).with_timeouts(stale, stagger);
  let mut rb0 = GcClusterCoord::new(meta.clone(), "rb-n0".into(), 0)
    .with_lease_key(REBALANCE_LEASE_KEY)
    .with_timeouts(stale, stagger);
  let mut rb1 = GcClusterCoord::new(meta.clone(), "rb-n1".into(), 1)
    .with_lease_key(REBALANCE_LEASE_KEY)
    .with_timeouts(stale, stagger);
  assert!(gc_owner.try_acquire_or_renew().await?);
  assert!(rb0.try_acquire_or_renew().await? && !rb1.try_acquire_or_renew().await?);
  assert!(meta.head(&parse_key(REBALANCE_LEASE_KEY)?).await.is_ok());
  assert!(meta.head(&parse_key("sys/pool/gc_lease")?).await.is_ok());
  sleep(Duration::from_millis(120)).await;
  assert!(rb1.try_acquire_or_renew().await? && !rb0.try_acquire_or_renew().await?);
  Ok(())
}

fn alloc_peer_base_on(ip: IpAddr) -> TestResult<SocketAddr> {
  for _ in 0..64 {
    let base = UdpSocket::bind((ip, 0))?;
    let port = base.local_addr()?.port();
    if port < u16::MAX - 1
      && UdpSocket::bind((ip, port + 1)).is_ok()
      && UdpSocket::bind((ip, port + 2)).is_ok()
    {
      return Ok(SocketAddr::new(ip, port));
    }
  }
  Err("unable to allocate contiguous UDP peer port triplet".into())
}

#[test]
fn sr1_02_dualstack_cold_start_and_single_family_degraded_open() -> TestResult {
  let root = temp_dir("dualstack-4-2")?;
  let v4 = IpAddr::V4(Ipv4Addr::LOCALHOST);
  let second_ip = if UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).is_ok() {
    IpAddr::V6(Ipv6Addr::LOCALHOST)
  } else {
    v4
  };
  let mut bases: Vec<(SocketAddr, SocketAddr)> = Vec::with_capacity(3);
  for _ in 0..3 {
    let pa = loop {
      let cand = alloc_peer_base_on(v4)?;
      if !bases.iter().any(|&(a, b)| {
        a.port().abs_diff(cand.port()) < 3 || (second_ip == v4 && b.port().abs_diff(cand.port()) < 3)
      }) {
        break cand;
      }
    };
    let pb = loop {
      let cand = alloc_peer_base_on(second_ip)?;
      let overlap_a = second_ip == v4 && pa.port().abs_diff(cand.port()) < 3;
      let overlap_prev = bases.iter().any(|&(a, b)| {
        b.port().abs_diff(cand.port()) < 3 || (second_ip == v4 && a.port().abs_diff(cand.port()) < 3)
      });
      if !overlap_a && !overlap_prev {
        break cand;
      }
    };
    bases.push((pa, pb));
  }
  let mut obj_peers = Vec::with_capacity(6);
  let mut cons_peers = Vec::with_capacity(6);
  for (idx, &(pa, pb)) in bases.iter().enumerate() {
    let nid = (idx + 1) as u32;
    obj_peers.push(offset_peer_addr(pa, 1));
    obj_peers.push(offset_peer_addr(pb, 1));
    cons_peers.push((nid, offset_peer_addr(pa, 2)));
    cons_peers.push((nid, offset_peer_addr(pb, 2)));
  }
  let mut dirs = Vec::with_capacity(3);
  let mut cfgs = Vec::with_capacity(3);
  for (idx, &(pa, pb)) in bases.iter().enumerate() {
    let dir = root.0.join(format!("n{idx}"));
    let mut cfg = make_node_cfg(&dir, (idx + 1) as u32, pa, &obj_peers, 2)?;
    cfg.dir_services.peer_listen_li = vec![pa, pb];
    cfg.node.consensus_peer_li = cons_peers.clone();
    dirs.push(dir);
    cfgs.push(cfg);
  }

  let mut booted =
    spawn_obj_nodes_parallel(cfgs.iter().cloned().map(|c| (c, Vec::new())).collect())?;
  let (n2, n1, n0) = (
    booted.pop().ok_or("missing n2")?,
    booted.pop().ok_or("missing n1")?,
    booted.pop().ok_or("missing n0")?,
  );
  let (base_k, base_v) = ("sr1-02/ds-base", make_pattern(0x21, 32 * 1024));
  n0.put(base_k, base_v.clone())?;
  assert_eq!(n1.get(base_k)?, base_v);
  assert_eq!(n2.get(base_k)?, base_v);

  let (n1_eps, n2_eps) = Runtime::new()?.block_on(Box::pin(async {
    Ok::<_, Box<dyn CoreError>>((
      vec![
        read_vol_uuid(&dirs[1].join("d0")).await?,
        read_vol_uuid(&dirs[1].join("d1")).await?,
      ],
      vec![
        read_vol_uuid(&dirs[2].join("d0")).await?,
        read_vol_uuid(&dirs[2].join("d1")).await?,
      ],
    ))
  }))?;
  for n in [n0, n1, n2] {
    n.stop()?;
  }

  // Restart with n2 down and n1 listening only on its second address family/channel (`pb`).
  let mut n1_single_family = cfgs[1].clone();
  n1_single_family.node.peer_listen = Some(bases[1].1);
  n1_single_family.dir_services.peer_listen_li = vec![bases[1].1];
  let n0_watch: Vec<String> = n1_eps.into_iter().chain(n2_eps.clone()).collect();
  let mut deg = spawn_obj_nodes_parallel(vec![
    (cfgs[0].clone(), n0_watch),
    (n1_single_family, n2_eps),
  ])?;
  let (n1, n0) = (
    deg.pop().ok_or("missing n1")?,
    deg.pop().ok_or("missing n0")?,
  );
  let health = n0.health_li()?;
  assert_eq!(health.len(), 4);
  assert_eq!(health[0], DriveHealth::Healthy);
  assert_eq!(health[1], DriveHealth::Healthy);
  assert_eq!(health[2], DriveHealth::CircuitOpen);
  assert_eq!(health[3], DriveHealth::CircuitOpen);
  assert_eq!(n0.get(base_k)?, base_v);

  let (deg_k, deg_v) = ("sr1-02/ds-degraded", make_pattern(0x63, 48 * 1024));
  n0.put(deg_k, deg_v.clone())?;
  assert_eq!(n1.get(deg_k)?, deg_v);

  let n2 = spawn_obj_node(cfgs[2].clone(), Vec::new())?;
  wait_healed(&n0, deg_k, "sr1-02/ds-probe", Duration::from_secs(20))?;
  assert_eq!(n2.get(deg_k)?, deg_v);
  for n in [n0, n1, n2] {
    n.stop()?;
  }
  Ok(())
}

#[cfg(feature = "role-sql")]
#[test]
fn sr1_02_rebalance_admin_http_endpoint() -> TestResult {
  use core::cell::RefCell;
  use std::{net::TcpListener, rc::Rc};

  use anydb_mock_kv::MemKvStore;
  use anydb_spi_tenant::{ApiTokenIssueReq, CAP_CLUSTER_ADMIN, CapMask};
  use anydb_spi_type::{EngineMask, PrincipalId, TenantId};
  use anydb_srv::{
    admin::{
      MetricsSnapshot,
      http::{AdminState, serve_with_report_and_usage},
    },
    server::{
      obj_adapter::{NodeObjDrive, NodePoolMetaStore},
      stat::spawn_obj_pool_stats_reporter,
    },
  };
  use anydb_tenant::TenantPlane;
  use hio::{
    buf::{AsyncReadRent, WriteRentExt},
    current_net_core, spawn_local,
    tcp::TcpStream,
  };

  let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
  let addr = listener.local_addr()?;
  drop(listener);
  let root = temp_dir("rebal-http")?;

  Runtime::new()?.block_on(Box::pin(async move {
    let meta_disk =
      LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(root.0.join("meta"))).await?);
    let mut drives = Vec::with_capacity(3);
    for i in 0..3 {
      let disk =
        LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(root.0.join(format!("d{i}")))).await?);
      drives.push(NodeObjDrive::Local(disk));
    }
    let pool = PoolCluster::open(
      NodePoolMetaStore::Single(meta_disk),
      ClusterCfg::default(),
      vec![make_pool_cfg(1, "http", 2, 1, &drives)],
    )
    .await?;

    let stop = Shutdown::new();
    let stats_h = spawn_obj_pool_stats_reporter(77, pool, vec![root.0.clone()], None, &stop)?;

    let plane = Rc::new(TenantPlane::new(MemKvStore::new())?);
    plane.bootstrap_root(EngineMask::ALL).await?;
    let root_p = PrincipalId::new(1).ok_or("invalid root principal")?;
    let token = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: TenantId::ROOT,
        caller_principal_id: root_p,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: Some(root_p),
        label: "rebal-admin",
        engine_mask: EngineMask::ALL,
        cap_mask: CapMask::from_raw(CAP_CLUSTER_ADMIN),
        resource_id: None,
        expires_ms: None,
      })
      .await?
      .token;

    let snap = MetricsSnapshot {
      node_id: 77,
      ..MetricsSnapshot::default()
    };
    let state = AdminState::new(Rc::new(RefCell::new(snap)), None, None, None).with_auth_plane(plane);
    let srv_stop = stop.clone();
    let srv_h = spawn_local(async move { serve_with_report_and_usage(addr, state, srv_stop).await });

    let req = format!(
      "GET /api/v1/obj/pool/rebalance HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut stream = loop {
      match timeout(Duration::from_millis(500), TcpStream::connect(current_net_core(), addr)).await {
        Ok(Ok(s)) => break s,
        _ if Instant::now() < deadline => sleep(Duration::from_millis(15)).await,
        _ => return Err("admin http connect timed out".into()),
      }
    };
    let (res, _) = stream.write_all(req.into_bytes()).await;
    res?;
    let mut raw = Vec::new();
    loop {
      let (r, buf) = stream.read(vec![0_u8; 8192]).await;
      let n = r?;
      if n == 0 {
        break;
      }
      raw.extend_from_slice(&buf.as_slice()[..n]);
    }
    let text = String::from_utf8_lossy(&raw);
    assert!(text.starts_with("HTTP/1.1 200"), "unexpected response: {text}");
    for field in [
      "\"ok\":true",
      "\"migrated_objs\":",
      "\"migrated_bytes\":",
      "\"draining_pool_li\":",
      "\"decommissioned_pools\":",
    ] {
      assert!(text.contains(field), "missing {field}: {text}");
    }

    stop.trigger();
    let _ = timeout(Duration::from_secs(2), srv_h).await;
    let _ = timeout(Duration::from_secs(2), stats_h).await;
    Ok::<(), Box<dyn CoreError>>(())
  }))?;
  Ok(())
}
