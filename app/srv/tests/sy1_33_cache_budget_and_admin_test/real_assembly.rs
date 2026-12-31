use core::{error::Error, time::Duration};
use std::{
  fs,
  io::{Read, Write},
  net::{IpAddr, Ipv4Addr, Shutdown as NetShut, SocketAddr, TcpListener, TcpStream, UdpSocket},
  path::Path,
  rc::Rc,
  thread::{Builder as ThreadBuilder, JoinHandle, sleep as std_sleep},
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::TopoView;
use anydb_kv_rpc::KvRpcClient;
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{COLOCATION_KEY_TAG, EngineId, NodeId, ShardId};
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  error::Result as SrvResult,
  role::{NodeRole, NvmeDeviceCfg},
  server::{
    admin_uds::{AdminUdsRequest, AdminUdsResponse},
    kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore},
    node_kv::{DEFAULT_CACHE_REGION_CNT, NodeCacheStats},
    node_topo::fetch_snapshot_from_seeds,
    run_generic_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
use hio::{PlatDriver, current_net_core};
use hio_chan::{MAsyncRx, mpmc};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::RpcClient;

use super::*;

const GEN_ROLES: &[NodeRole] = &[NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
#[cfg(feature = "role-sql")]
const SQL_ROLES: &[NodeRole] = &[
  NodeRole::Obj,
  NodeRole::Kv,
  NodeRole::Consensus,
  NodeRole::Sql,
];

const FLUSH_VAL_BYTES: usize = 24 * 1024;
// Exceeding DEFAULT_MEMTABLE_MAX_BYTE (16 MiB) * max_imm_layers (4) triggers a live SST flush.
const FLUSH_KEY_CNT: usize = 2_820;
const WRITE_BATCH_KEYS: usize = 8;
const ROUND_KEY_STEP: usize = 20;
const ROUND_KEY_CNT: usize = 20;
const ROUND_RESIZE_BYTES: [u64; 3] = [128 * KIB, 192 * KIB, 128 * KIB];

fn free_peers() -> Result<SocketAddr, Box<dyn Error>> {
  for _ in 0..32 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr()?.port();
      if base < 65000
        && let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1))
        && let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2))
      {
        drop((u0, u1, u2));
        return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
      }
    }
  }
  Err("no free UDP port block".into())
}

fn init_req() -> AdminUdsRequest {
  AdminUdsRequest::Init {
    admin_user: String::from("admin"),
    password: String::from("TestPassw0rd!"),
    engine_mask: u64::MAX,
  }
}

async fn uds_wait(
  sock: &Path,
  req: &AdminUdsRequest,
  hs: &[&JoinHandle<SrvResult<()>>],
) -> Result<AdminUdsResponse, Box<dyn Error>> {
  for _ in 0..400 {
    assert!(!hs.iter().any(|h| h.is_finished()), "node exited early");
    if let Ok(resp) = send_admin_req(sock, req).await {
      return Ok(resp);
    }
    sleep(Duration::from_millis(25)).await;
  }
  Err(format!("timeout {}", sock.display()).into())
}

fn wait_healthz(addr: SocketAddr, hs: &[&JoinHandle<SrvResult<()>>]) -> TestResult {
  let req = format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
  for _ in 0..400 {
    assert!(!hs.iter().any(|h| h.is_finished()), "node exited early");
    if let Ok(mut s) = TcpStream::connect(addr) {
      let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
      if s.write_all(req.as_bytes()).is_ok() {
        let _ = s.shutdown(NetShut::Write);
        let mut out = String::new();
        if s.read_to_string(&mut out).is_ok() && out.starts_with("HTTP/1.1 200") {
          return Ok(());
        }
      }
    }
    std_sleep(Duration::from_millis(25));
  }
  Err(format!("timeout /healthz on {addr}").into())
}

fn node_cfg(
  tag: &str,
  node_id: u32,
  workers: usize,
  roles: &[NodeRole],
  shards: &[u64],
  peer: Option<SocketAddr>,
  pg_enabled: bool,
) -> Result<DaemonCfg, Box<dyn Error>> {
  let dir = unique_temp_dir(tag)?;
  let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = dir.clone();
  cfg.engine.shared.data_dir = (!shards.is_empty()).then_some(dir);
  cfg.engine.shared.node_id = Some(node_id);
  cfg.engine.shared.worker_core_cnt = workers;
  cfg.admin_listen = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
  cfg.admin_uds = Some(cfg.conf_dir.join("admin.sock"));
  cfg.node.enabled_role_li = roles.to_vec();
  cfg.node.cluster_id = Some(1);
  cfg.node.peer_listen = peer;
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  cfg.node_key = None;
  cfg.node.nvme_li.clear();
  if roles.contains(&NodeRole::Obj) {
    let disk = cfg.conf_dir.join("disk");
    fs::create_dir_all(&disk)?;
    cfg.node.nvme_li.push(NvmeDeviceCfg {
      path: disk,
      ..NvmeDeviceCfg::default()
    });
  }
  if !shards.is_empty() {
    cfg.node.shard_count = Some(u32::try_from(shards.len())?);
    cfg.node.init_shard_li = Some(shards.to_vec());
  }
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = pg_enabled;
    if pg_enabled {
      pg.plain_listen = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    }
  }
  Ok(cfg)
}

fn check_if185_dirs(dir: &Path, cores: usize) -> TestResult {
  let rcnt = u64::try_from(DEFAULT_CACHE_REGION_CNT)?;
  for c in 0..cores {
    let cdir = dir.join(format!("cache-core-{c}"));
    assert!(cdir.is_dir(), "missing {}", cdir.display());
    let mut reg_len = None;
    for r in 0..DEFAULT_CACHE_REGION_CNT {
      let len = fs::metadata(cdir.join(format!("region_{r:04}.acache")))?.len();
      assert!(len > 0 && len % ALIGN_64K == 0 && *reg_len.get_or_insert(len) == len);
    }
    assert!(reg_len.ok_or("no regions")? * rcnt <= 512 * MIB);
  }
  assert!(!dir.join(format!("cache-core-{cores}")).exists());
  Ok(())
}

async fn connect_live_kv(
  peer: SocketAddr,
  node_id: u32,
  hs: &[&JoinHandle<SrvResult<()>>],
) -> Result<(PlainEndpoint<PlatDriver>, NodeKvBackend), Box<dyn Error>> {
  let target_id = NodeId(u64::from(node_id));
  let mut ready_snap = None;
  for _ in 0..200 {
    assert!(!hs.iter().any(|h| h.is_finished()), "node exited early");
    if let Ok((sc, snap)) = fetch_snapshot_from_seeds(&[peer], 0).await
      && snap.member_li.iter().any(|m| {
        m.id == target_id
          && m.state == MemberState::Active
          && m.is_role_routable(NodeRoleMask::DATA)
      })
    {
      ready_snap = Some((sc, snap));
      break;
    }
    sleep(Duration::from_millis(25)).await;
  }
  let (sc, snap) = ready_snap.ok_or("timed out waiting for active KV topology")?;
  let mut router = ClusterRouter::new(NodeId(99), sc, TopoView::default())?;
  let _ = router.install_snapshot(&snap)?;
  let ep = PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute::new(0, 33)),
  )?;
  let conn = ep.connect(peer).await?;
  let client = Rc::new(KvRpcClient::new(
    router,
    NodeLocalKv::default(),
    Duration::from_secs(30),
    4,
  ));
  let _ = client.add_peer(target_id, RpcClient::new(conn));
  let kv = NodeKvBackend::remote(RemoteKvStore::new(client)?);
  Ok((ep, kv))
}

fn fill_pattern(idx: usize) -> Vec<u8> {
  let byte = u8::try_from((idx.wrapping_mul(37).wrapping_add(11)) & 0xff).unwrap_or(0x5a);
  vec![byte; FLUSH_VAL_BYTES]
}

async fn seed_shard0_sst(
  kv: &NodeKvBackend,
  hs: &[&JoinHandle<SrvResult<()>>],
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Box<dyn Error>> {
  let mut entries = Vec::with_capacity(FLUSH_KEY_CNT);
  for idx in 0..64_000_usize {
    let shard = format!("sy133-{idx:05}");
    let shard_len = u8::try_from(shard.len())?;
    let mut key = Vec::with_capacity(2 + shard.len() + 5);
    key.push(COLOCATION_KEY_TAG);
    key.push(shard_len);
    key.extend_from_slice(shard.as_bytes());
    key.extend_from_slice(b":live");
    if kv.shard_fence(&key)?.shard == ShardId(0) {
      let val = fill_pattern(entries.len());
      entries.push((key, val));
      if entries.len() == FLUSH_KEY_CNT {
        break;
      }
    }
  }
  assert_eq!(entries.len(), FLUSH_KEY_CNT, "need enough shard-0 keys");

  // Warm shard-0 routing before issuing large write batches.
  let _ = kv.get(&entries[0].0, None, None).await?;
  for chunk in entries.chunks(WRITE_BATCH_KEYS) {
    assert!(!hs.iter().any(|h| h.is_finished()), "node exited early");
    let fence = kv.shard_fence(&chunk[0].0)?;
    let items: Vec<WriteItem> = chunk
      .iter()
      .map(|(k, v)| WriteItem {
        key: k.clone(),
        op: WriteOp::Put(v.clone()),
        cond: WriteCond::None,
      })
      .collect();
    kv.write_batch(&[fence], &items, None).await?;
  }
  Ok(entries)
}

async fn fetch_cache_stats(
  uds: &Path,
  hs: &[&JoinHandle<SrvResult<()>>],
) -> Result<NodeCacheStats, Box<dyn Error>> {
  let resp = uds_wait(uds, &AdminUdsRequest::CacheStats, hs).await?;
  assert!(resp.ok, "CacheStats failed: {}", resp.message);
  Ok(sonic_rs::from_str(&resp.message)?)
}

async fn check_live_uds_rounds(
  uds: &Path,
  peer: SocketAddr,
  node_id: u32,
  hs: &[&JoinHandle<SrvResult<()>>],
  cores: usize,
) -> Result<NodeCacheStats, Box<dyn Error>> {
  let initial = fetch_cache_stats(uds, hs).await?;
  assert_eq!(
    (initial.core_cnt, initial.corrupt_cnt, initial.write_failed),
    (cores, 0, 0)
  );

  let (_ep, kv) = connect_live_kv(peer, node_id, hs).await?;
  let entries = seed_shard0_sst(&kv, hs).await?;

  let mut prev = fetch_cache_stats(uds, hs).await?;
  for (round, &mem_limit) in ROUND_RESIZE_BYTES.iter().enumerate() {
    let resize = AdminUdsRequest::CacheResize {
      mem_max_byte: mem_limit,
    };
    let resize_resp = uds_wait(uds, &resize, hs).await?;
    assert!(
      resize_resp.ok,
      "round {round} CacheResize failed: {}",
      resize_resp.message
    );

    let start = round * ROUND_KEY_STEP;
    let slice = &entries[start..start + ROUND_KEY_CNT];
    // Read each SST block twice so TinyLfuAdmit (min_freq=2) admits evicted blocks to RegionCache.
    for _pass in 0..2 {
      for (key, expected) in slice {
        let got = kv.get(key, None, None).await?.ok_or("missing seeded key")?;
        assert_eq!(got, *expected);
      }
    }

    // Wait briefly for background RegionCache spill writes triggered by S3Fifo eviction.
    let mut after_spill = fetch_cache_stats(uds, hs).await?;
    for _ in 0..100 {
      if after_spill.disk_write_bytes > prev.disk_write_bytes && after_spill.disk_live_bytes > 0 {
        break;
      }
      sleep(Duration::from_millis(25)).await;
      after_spill = fetch_cache_stats(uds, hs).await?;
    }
    assert!(
      after_spill.disk_write_bytes > prev.disk_write_bytes && after_spill.disk_live_bytes > 0,
      "round {round} expected disk cache spill writes, prev={} after={}",
      prev.disk_write_bytes,
      after_spill.disk_write_bytes
    );

    // Re-read the hot tail twice so S3Fifo hits in memory, then re-read evicted cold blocks from disk.
    for (key, expected) in &slice[ROUND_KEY_CNT - 2..] {
      let got = kv
        .get(key, None, None)
        .await?
        .ok_or("missing hot SST key")?;
      assert_eq!(got, *expected);
    }
    for (key, expected) in &slice[..4] {
      let got = kv
        .get(key, None, None)
        .await?
        .ok_or("missing cold SST key")?;
      assert_eq!(got, *expected);
    }

    let resize_post = uds_wait(uds, &resize, hs).await?;
    assert!(resize_post.ok, "round {round} post-traffic resize failed");
    let cur = fetch_cache_stats(uds, hs).await?;
    let cap = u64::try_from(cores)? * mem_limit;
    assert_eq!(
      (cur.core_cnt, cur.corrupt_cnt, cur.write_failed),
      (cores, 0, 0)
    );
    assert!(
      cur.mem_byte <= cap,
      "round {round} mem_byte {} exceeded cap {cap}",
      cur.mem_byte
    );
    assert!(
      cur.req_cnt > prev.req_cnt
        && cur.hits > prev.hits
        && cur.misses > prev.misses
        && cur.obj_fetch > prev.obj_fetch
        && cur.mem_hit > prev.mem_hit
        && cur.disk_hit > prev.disk_hit
        && cur.disk_write_bytes > prev.disk_write_bytes,
      "round {round} counters did not advance across live SST traffic: prev={prev:?} cur={cur:?}"
    );
    assert_eq!(
      cur.mem_hit + cur.queue_hit + cur.disk_hit + cur.coalesced_hit,
      cur.hits
    );
    assert!(
      cur.hit_rate > 0.0
        && cur.hit_rate <= 1.0
        && cur.byte_hit_rate > 0.0
        && cur.byte_hit_rate <= 1.0
        && cur.write_amplification > 0.0,
      "round {round} derived ratios invalid: hit_rate={} byte_hit_rate={} write_amp={}",
      cur.hit_rate,
      cur.byte_hit_rate,
      cur.write_amplification
    );
    prev = cur;
  }
  Ok(prev)
}

fn run_local_case(
  tag: &str,
  cores: usize,
  cfg: DaemonCfg,
  run_fn: fn(DaemonCfg, MAsyncRx<mpmc::Null>) -> SrvResult<()>,
) -> Result<NodeCacheStats, Box<dyn Error>> {
  let (dir, admin) = (cfg.conf_dir.clone(), cfg.admin_listen);
  let peer = cfg
    .node
    .peer_listen
    .ok_or("live assembly test requires peer_listen")?;
  let node_id = cfg.engine.shared.node_id.unwrap_or(1);
  let uds = dir.join("admin.sock");
  let (stop_tx, stop_rx) = mpmc::null_async();
  let h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_fn(cfg, stop_rx))?;
  let res = Runtime::new()?.block_on(Box::pin(async {
    assert!(
      uds_wait(&uds, &init_req(), &[&h]).await?.ok,
      "{tag} init failed"
    );
    wait_healthz(admin, &[&h])?;
    let stats = check_live_uds_rounds(&uds, peer, node_id, &[&h], cores).await?;
    check_if185_dirs(&dir, cores)?;
    Ok::<NodeCacheStats, Box<dyn Error>>(stats)
  }));
  drop(stop_tx);
  let joined = h.join().map_err(|_| "topology thread panicked");
  let _ = fs::remove_dir_all(&dir);
  let stats = res?;
  joined??;
  Ok(stats)
}

#[test]
fn sy1_33_generic_assembly_uds_reads_and_resizes_all_cores() -> TestResult {
  let cfg = node_cfg("gen", 1, 2, GEN_ROLES, &[0, 1], Some(free_peers()?), false)?;
  let stats = run_local_case("generic", 2, cfg, run_generic_topology_until_unpinned)?;
  assert_eq!(
    (stats.core_cnt, stats.corrupt_cnt, stats.write_failed),
    (2, 0, 0)
  );
  assert!(stats.hits > 0 && stats.disk_hit > 0 && stats.mem_hit > 0);
  Ok(())
}

#[cfg(feature = "role-sql")]
#[test]
fn sy1_33_sql_local_and_remote_kv_assembly_uds() -> TestResult {
  use anydb_srv::server::run_topology_until_unpinned;

  let pb_l = free_peers()?;
  let lcfg = node_cfg("sql-n1", 1, 2, SQL_ROLES, &[0, 1, 2], Some(pb_l), true)?;
  let sql_stats = run_local_case("sql-n1", 3, lcfg, run_topology_until_unpinned)?;
  assert_eq!(sql_stats.core_cnt, 3);

  let pb = free_peers()?;
  let st_cfg = node_cfg("st-peer", 1, 1, GEN_ROLES, &[0, 1], Some(pb), false)?;
  let mut rem_cfg = node_cfg("sql-rem", 2, 2, &[NodeRole::Sql], &[], None, true)?;
  rem_cfg.node.kv_peer_li = vec![pb];
  rem_cfg.node.obj_peer_li = vec![SocketAddr::new(pb.ip(), pb.port() + 1)];
  let (st_dir, st_admin) = (st_cfg.conf_dir.clone(), st_cfg.admin_listen);
  let (rem_dir, rem_admin) = (rem_cfg.conf_dir.clone(), rem_cfg.admin_listen);
  let ((st_tx, st_rx), (r_tx, r_rx)) = (mpmc::null_async(), mpmc::null_async());
  let st_h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(st_cfg, st_rx))?;
  let r_h = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_topology_until_unpinned(rem_cfg, r_rx))?;
  let r_res: TestResult = Runtime::new()?.block_on(Box::pin(async {
    let st_uds = st_dir.join("admin.sock");
    assert!(uds_wait(&st_uds, &init_req(), &[&st_h]).await?.ok);
    wait_healthz(st_admin, &[&st_h])?;
    wait_healthz(rem_admin, &[&st_h, &r_h])?;
    let rem_uds = rem_dir.join("admin.sock");
    for req in [
      AdminUdsRequest::CacheStats,
      AdminUdsRequest::CacheResize { mem_max_byte: MIB },
    ] {
      let resp = uds_wait(&rem_uds, &req, &[&st_h, &r_h]).await?;
      assert!(!resp.ok && resp.message.contains("unavailable"));
    }
    for entry in fs::read_dir(&rem_dir)? {
      let name = entry?.file_name();
      assert!(!name.to_string_lossy().starts_with("cache-core-"));
    }
    Ok(())
  }));
  drop((r_tx, st_tx));
  let (rj, sj) = (
    r_h.join().map_err(|_| "rem panic"),
    st_h.join().map_err(|_| "st panic"),
  );
  let _ = (fs::remove_dir_all(&rem_dir), fs::remove_dir_all(&st_dir));
  r_res?;
  rj??;
  sj??;
  Ok(())
}
