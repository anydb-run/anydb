use core::{error::Error, time::Duration};
use std::{
  fs,
  io::{ErrorKind, Read, Write},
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
use hio_buf::io_align;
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

const FLUSH_VAL_BYTES: usize = 48 * 1024;
const INCOMPRESSIBLE_PREFIX_BYTES: usize = 9_600;
// Exceeding DEFAULT_MEMTABLE_MAX_BYTE (16 MiB) * max_imm_layers (4) triggers a live SST flush.
const FLUSH_KEY_CNT: usize = 1_420;
const RAW_DISK_BYTES: u64 = 256 * MIB;
const WRITE_BATCH_KEYS: usize = 8;
const ROUND_KEY_STEP: usize = 30;
const ROUND_KEY_CNT: usize = 30;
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
    if hs.iter().any(|h| h.is_finished()) {
      return Err("node exited early".into());
    }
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
    if hs.iter().any(|h| h.is_finished()) {
      return Err("node exited early".into());
    }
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

struct NodeSpec<'a> {
  roles: &'a [NodeRole],
  shards: &'a [u64],
  peer: Option<SocketAddr>,
  pg_enabled: bool,
}

fn node_cfg(
  tag: &str,
  node_id: u32,
  workers: usize,
  spec: NodeSpec<'_>,
) -> Result<DaemonCfg, Box<dyn Error>> {
  let dir = unique_temp_dir(tag)?;
  let build = (|| -> Result<DaemonCfg, Box<dyn Error>> {
    let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
    let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
    cfg.conf_dir = dir.clone();
    cfg.engine.shared.data_dir = (!spec.shards.is_empty()).then_some(dir.clone());
    cfg.engine.shared.node_id = Some(node_id);
    cfg.engine.shared.worker_core_cnt = workers;
    cfg.admin_listen = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    cfg.admin_uds = Some(cfg.conf_dir.join("admin.sock"));
    cfg.node.enabled_role_li = spec.roles.to_vec();
    cfg.node.cluster_id = Some(1);
    cfg.node.peer_listen = spec.peer;
    cfg.node.dns_enabled = Some(false);
    cfg.node.mail_enabled = Some(false);
    cfg.node_key = None;
    cfg.node.nvme_li.clear();
    if spec.roles.contains(&NodeRole::Obj) {
      // Default DirSegVol (64 MiB, 32 MiB usable after reserve) cannot hold 66.1 MiB WAL + SST peak;
      // a sparse 256 MiB raw image provides 224 MiB usable segments without changing obj/disk defaults.
      let disk = cfg.conf_dir.join("disk.img");
      fs::File::create(&disk)?.set_len(RAW_DISK_BYTES)?;
      cfg.node.nvme_li.push(NvmeDeviceCfg {
        path: disk,
        ..NvmeDeviceCfg::default()
      });
    }
    if !spec.shards.is_empty() {
      cfg.node.shard_count = Some(u32::try_from(spec.shards.len())?);
      cfg.node.init_shard_li = Some(spec.shards.to_vec());
    }
    if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
      pg.enabled = spec.pg_enabled;
      if spec.pg_enabled {
        pg.plain_listen = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
      }
    }
    Ok(cfg)
  })();
  if build.is_err() {
    let _ = fs::remove_dir_all(&dir);
  }
  build
}

struct AcrgHdr {
  region_id: u16,
  align: u32,
  region_byte: u64,
}

fn read_acrg_hdr(file: &mut fs::File, path: &Path) -> Result<AcrgHdr, Box<dyn Error>> {
  let mut buf = [0_u8; 32];
  file.read_exact(&mut buf)?;
  assert_eq!(
    &buf[0..4],
    b"ACRG",
    "invalid ACRG magic in {}",
    path.display()
  );
  let ver = u16::from_le_bytes(buf[4..6].try_into()?);
  assert_eq!(
    ver,
    3,
    "unexpected ACRG version {ver} in {}",
    path.display()
  );
  Ok(AcrgHdr {
    region_id: u16::from_le_bytes(buf[6..8].try_into()?),
    align: u32::from_le_bytes(buf[8..12].try_into()?),
    region_byte: u64::from_le_bytes(buf[20..28].try_into()?),
  })
}

fn check_if185_dirs(dir: &Path, cores: usize) -> TestResult {
  let rcnt = u64::try_from(DEFAULT_CACHE_REGION_CNT)?;
  let expected_align = u32::try_from(io_align())?;
  let align_u64 = u64::from(expected_align);
  for c in 0..cores {
    let cdir = dir.join(format!("cache-core-{c}"));
    assert!(cdir.is_dir(), "missing {}", cdir.display());
    let mut region_byte_r0 = None;
    for r in 0..DEFAULT_CACHE_REGION_CNT {
      let path = cdir.join(format!("region_{r:04}.acache"));
      let mut file = match fs::File::open(&path) {
        Ok(file) => file,
        Err(err) if r >= 1 && err.kind() == ErrorKind::NotFound => continue,
        Err(err) => return Err(err.into()),
      };
      let len = file.metadata()?.len();
      let hdr = read_acrg_hdr(&mut file, &path)?;
      assert_eq!(hdr.region_id, u16::try_from(r)?);
      assert_eq!(hdr.align, expected_align);
      let rbyte = *region_byte_r0.get_or_insert(hdr.region_byte);
      assert_eq!(hdr.region_byte, rbyte);
      assert!(
        rbyte > 0 && rbyte % ALIGN_64K == 0 && rbyte.saturating_mul(rcnt) <= 512 * MIB,
        "invalid region_byte {rbyte} in {}",
        path.display()
      );
      assert!(
        len >= align_u64 && len % align_u64 == 0 && len <= rbyte,
        "invalid region len {len} in {}",
        path.display()
      );
      if c == 0 && r == 0 {
        assert!(
          len > align_u64,
          "expected disk spill beyond header in {}, len={len}",
          path.display()
        );
      }
    }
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
  // Mix an incompressible SplitMix64 prefix with a zero tail so Lz4Fast keeps each SST
  // block ~9.6 KiB (total L0 SST ~12.8 MiB < 16 MiB) while still triggering cache eviction.
  let mut out = vec![0_u8; FLUSH_VAL_BYTES];
  let mut state = u64::try_from(idx)
    .unwrap_or(u64::MAX)
    .wrapping_mul(0xbf58_476d_1ce4_e5b9)
    ^ 0x94d0_49bb_1331_11eb;
  for chunk in out[..INCOMPRESSIBLE_PREFIX_BYTES].chunks_mut(8) {
    state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    let bytes = z.to_le_bytes();
    chunk.copy_from_slice(&bytes[..chunk.len()]);
  }
  out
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
  let cfg = node_cfg(
    "gen",
    1,
    2,
    NodeSpec {
      roles: GEN_ROLES,
      shards: &[0, 1],
      peer: Some(free_peers()?),
      pg_enabled: false,
    },
  )?;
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
  let lcfg = node_cfg(
    "sql-n1",
    1,
    2,
    NodeSpec {
      roles: SQL_ROLES,
      shards: &[0, 1, 2],
      peer: Some(pb_l),
      pg_enabled: true,
    },
  )?;
  let sql_stats = run_local_case("sql-n1", 3, lcfg, run_topology_until_unpinned)?;
  assert_eq!(sql_stats.core_cnt, 3);

  let rt = Runtime::new()?;
  let pb = free_peers()?;
  let st_cfg = node_cfg(
    "st-peer",
    1,
    1,
    NodeSpec {
      roles: GEN_ROLES,
      shards: &[0, 1],
      peer: Some(pb),
      pg_enabled: false,
    },
  )?;
  let st_dir = st_cfg.conf_dir.clone();
  let mut rem_cfg = match node_cfg(
    "sql-rem",
    2,
    2,
    NodeSpec {
      roles: &[NodeRole::Sql],
      shards: &[],
      peer: None,
      pg_enabled: true,
    },
  ) {
    Ok(cfg) => cfg,
    Err(err) => {
      let _ = fs::remove_dir_all(&st_dir);
      return Err(err);
    }
  };
  rem_cfg.node.kv_peer_li = vec![pb];
  rem_cfg.node.obj_peer_li = vec![SocketAddr::new(pb.ip(), pb.port() + 1)];
  let (st_admin, rem_dir, rem_admin) = (
    st_cfg.admin_listen,
    rem_cfg.conf_dir.clone(),
    rem_cfg.admin_listen,
  );
  let (st_tx, st_rx) = mpmc::null_async();
  let st_h = match ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(st_cfg, st_rx))
  {
    Ok(h) => h,
    Err(err) => {
      let _ = (fs::remove_dir_all(&rem_dir), fs::remove_dir_all(&st_dir));
      return Err(err.into());
    }
  };
  let st_res: TestResult = rt.block_on(Box::pin(async {
    let st_uds = st_dir.join("admin.sock");
    if !uds_wait(&st_uds, &init_req(), &[&st_h]).await?.ok {
      return Err("st-peer init failed".into());
    }
    wait_healthz(st_admin, &[&st_h])?;
    Ok(())
  }));
  let (mut r_res, mut rj): (TestResult, _) = (Ok(()), None);
  if st_res.is_ok() {
    let (r_tx, r_rx) = mpmc::null_async();
    match ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_topology_until_unpinned(rem_cfg, r_rx))
    {
      Ok(r_h) => {
        r_res = rt.block_on(Box::pin(async {
          wait_healthz(rem_admin, &[&st_h, &r_h])?;
          let rem_uds = rem_dir.join("admin.sock");
          for req in [
            AdminUdsRequest::CacheStats,
            AdminUdsRequest::CacheResize { mem_max_byte: MIB },
          ] {
            let resp = uds_wait(&rem_uds, &req, &[&st_h, &r_h]).await?;
            if resp.ok || !resp.message.contains("unavailable") {
              return Err(format!("unexpected remote cache resp: {resp:?}").into());
            }
          }
          for entry in fs::read_dir(&rem_dir)? {
            let name = entry?.file_name();
            if name.to_string_lossy().starts_with("cache-core-") {
              return Err(format!("unexpected local cache dir {}", name.to_string_lossy()).into());
            }
          }
          Ok(())
        }));
        // Shut down and join the remote-KV SQL node before stopping `st_h` so
        // its infra shutdown usage flush still has an active KV backend.
        drop(r_tx);
        rj = Some(r_h.join().map_err(|_| "rem panic"));
      }
      Err(err) => r_res = Err(err.into()),
    }
  }
  drop(st_tx);
  let sj = st_h.join().map_err(|_| "st panic");
  let _ = (fs::remove_dir_all(&rem_dir), fs::remove_dir_all(&st_dir));
  st_res?;
  r_res?;
  if let Some(rj) = rj {
    rj??;
  }
  sj??;
  Ok(())
}
