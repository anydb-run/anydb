//! Regression tests for `SY1_33`: bounded cache disk budget (`region_byte * region_cnt`),
//! `data_dir` capacity clamping, and admin UDS cache metrics / hot shrink control.

#![cfg(feature = "role-kv")]

use core::{error::Error, time::Duration};
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::admin_uds::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_cache_hybrid::{HybridAdmit, HybridCache, TinyLfuAdmission, open_region_cache};
use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_cache::{
  BlockCache, BlockKey, BlockKind, BlockLoader, CacheErr, CacheHint, CacheResult,
};
use anydb_spi_type::ShardId;
use anydb_srv::server::{
  admin_uds::{
    AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse, BootGate, spawn_admin_uds_task_with_cache,
  },
  node_kv::{
    DEFAULT_CACHE_REGION_CNT, KvNodeMesh, NodeCacheStats, clamp_budget_with_avail_disk,
    plan_cache_budget, plan_cache_budget_with_regions, probe_dir_avail_bytes,
    spawn_core_cache_ctrl_loop,
  },
};
use anydb_tenant::TenantPlane;
use hio::{Runtime, current_driver, current_net_core, uds::UnixStream};
use hio_buf::{AlignedBuf, ReadRentExt, WriteRentExt};
use hio_cache::{HybridCfg, RegionCfg};
use hio_exec::sleep;
use hio_trait::AsyncWriteRent;

type TestResult = Result<(), Box<dyn Error>>;

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;
const GIB: u64 = 1024 * MIB;
const ALIGN_64K: u64 = 64 * KIB;

struct PatternLoader;

impl BlockLoader for PatternLoader {
  async fn load(&self, key: BlockKey) -> CacheResult<AlignedBuf> {
    let fill = u8::try_from((key.sst_id.wrapping_mul(17) + key.block_off / 4096) & 0xff)
      .map_err(|err| CacheErr::Internal(Box::from(err.to_string())))?;
    let len = usize::try_from(key.block_len)
      .map_err(|err| CacheErr::Internal(Box::from(err.to_string())))?;
    Ok(AlignedBuf::from_slice(&vec![fill; len]))
  }
}

fn unique_temp_dir(tag: &str) -> Result<PathBuf, Box<dyn Error>> {
  let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
  let dir = env::temp_dir().join(format!("anydb-sy1-33-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

async fn read_uds_frame(stream: &mut UnixStream) -> Result<Vec<u8>, Box<dyn Error>> {
  let (res, hdr_buf) = stream
    .read_exact(vec![0u8; UDS_FRAME_LEN_PREFIX_BYTE])
    .await;
  res.map_err(|err| err.to_string())?;
  let hdr: [u8; UDS_FRAME_LEN_PREFIX_BYTE] = hdr_buf
    .try_into()
    .map_err(|_| "admin uds header length mismatch")?;
  let len = decode_uds_frame_len(hdr)?;
  let (res, payload) = stream.read_exact(vec![0u8; len]).await;
  res.map_err(|err| err.to_string())?;
  Ok(payload)
}

async fn write_all_uds(stream: &mut UnixStream, data: Vec<u8>) -> Result<(), Box<dyn Error>> {
  let (res, _) = stream.write_all(data).await;
  res.map_err(|err| err.to_string())?;
  Ok(())
}

async fn send_admin_req(
  sock: &Path,
  req: &AdminUdsRequest,
) -> Result<AdminUdsResponse, Box<dyn Error>> {
  let mut stream = UnixStream::connect(current_net_core(), sock)
    .await
    .map_err(|err| err.to_string())?;
  let challenge_buf = read_uds_frame(&mut stream).await?;
  let _challenge: AdminUdsChallenge = decode_uds_payload(&challenge_buf)?;
  let frame = encode_uds_frame(req)?;
  write_all_uds(&mut stream, frame).await?;
  stream.flush().await.map_err(|err| err.to_string())?;
  let resp_buf = read_uds_frame(&mut stream).await?;
  Ok(decode_uds_payload(&resp_buf)?)
}

#[test]
fn sy1_33_region_byte_times_region_cnt_equals_per_core_disk_quota_and_clamps_dir() -> TestResult {
  // 16 cores with 64 GiB host RAM: 16 GiB total node budget => 1 GiB DRAM/core,
  // 512 MiB disk/core split across DEFAULT_CACHE_REGION_CNT (4) => 128 MiB/region.
  let plan = plan_cache_budget(16, Some(64 * GIB))?;
  assert_eq!(plan.dram_cap, usize::try_from(GIB)?);
  assert_eq!(plan.region_cnt, DEFAULT_CACHE_REGION_CNT);
  assert_eq!(plan.region_byte, 128 * MIB);
  assert_eq!(plan.region_byte % ALIGN_64K, 0);
  assert_eq!(
    plan.region_byte * u64::try_from(plan.region_cnt)?,
    512 * MIB
  );
  assert_eq!(plan.disk_total_cap(), 512 * MIB);

  // Explicit region_cnt = 8 splits the same 512 MiB per-core disk quota into 8 x 64 MiB.
  let split8 = plan_cache_budget_with_regions(16, Some(64 * GIB), 8, None)?;
  assert_eq!(split8.region_cnt, 8);
  assert_eq!(split8.region_byte, 64 * MIB);
  assert_eq!(split8.disk_total_cap(), 512 * MIB);

  // Clamping against 64 MiB free filesystem space across 4 cores reserves 75% headroom:
  // (64 MiB / 4) / 4 cores = 4 MiB/core => 4 regions x 1 MiB.
  let clamped = clamp_budget_with_avail_disk(plan, 4, 64 * MIB)?;
  assert_eq!(clamped.dram_cap, plan.dram_cap);
  assert_eq!(clamped.region_cnt, DEFAULT_CACHE_REGION_CNT);
  assert_eq!(clamped.region_byte, MIB);
  assert_eq!(clamped.disk_total_cap(), 4 * MIB);

  // Insufficient filesystem headroom fails closed instead of ignoring capacity.
  let tiny_err = clamp_budget_with_avail_disk(plan, 4, 256 * KIB);
  assert!(
    matches!(
      tiny_err,
      Err(ref msg) if msg.contains("below minimum KV disk cache budget")
    ),
    "256 KiB free space must fail closed: {tiny_err:?}"
  );

  // Out-of-bounds region_cnt fails closed.
  assert!(matches!(
    plan_cache_budget_with_regions(1, Some(GIB), 1, None),
    Err(ref msg) if msg.contains("KV disk cache region_cnt")
  ));
  assert!(matches!(
    plan_cache_budget_with_regions(1, Some(GIB), 1025, None),
    Err(ref msg) if msg.contains("KV disk cache region_cnt")
  ));

  // Existing and nested non-existent data_dir paths both resolve filesystem free space.
  let dir = unique_temp_dir("avail")?;
  assert!(probe_dir_avail_bytes(&dir).is_some());
  assert!(probe_dir_avail_bytes(&dir.join("nested").join("not-yet-created")).is_some());
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[test]
fn sy1_33_admin_uds_exposes_cache_stats_and_hot_resizes_mem_without_losing_writes() -> TestResult {
  let dir = unique_temp_dir("uds")?;
  let uds_path = dir.join("admin.sock");
  let cache_dir = dir.join("cache-core-0");

  let rt = Runtime::new()?;
  let res: TestResult = rt.block_on(async {
    let mut region_cfg = RegionCfg::new(&cache_dir, DEFAULT_CACHE_REGION_CNT, 512 * KIB);
    region_cfg.direct = false;
    region_cfg.fixed_buf_slots = 16;
    let region = open_region_cache(current_driver(), region_cfg).await?;

    let cache = HybridCache::with_cfg(
      HybridCfg::new(4 * usize::try_from(MIB)?)
        .with_write_throttle(128 * 1024 * 1024, 16 * 1024 * 1024),
      region,
      MemObjStore::new(),
      HybridAdmit::from(TinyLfuAdmission::new(256)),
    );
    let loader = PatternLoader;

    // Populate > 2 MiB of MetaHigh 64 KiB blocks so mem_byte exceeds 1 MiB and eviction admits to NVMe.
    let mut keys = Vec::with_capacity(36);
    for idx in 0..36_u64 {
      let key = BlockKey {
        shard: ShardId::new(1),
        sst_id: 7,
        block_off: idx * 64 * KIB,
        block_len: 64 * 1024,
        kind: BlockKind::Meta,
      };
      let buf = cache.get_or_load(key, &loader, CacheHint::MetaHigh).await?;
      assert_eq!(buf.as_ref().len(), 64 * 1024);
      keys.push(key);
    }
    // Issue a batch of memory hits so hit_rate and mem_hit are non-zero.
    for &key in keys.iter().take(8) {
      let buf = cache.get_or_load(key, &loader, CacheHint::MetaHigh).await?;
      assert_eq!(buf.as_ref().len(), 64 * 1024);
    }

    let mesh = KvNodeMesh::new_with_mem_probe(1, 1, || Some(4 * GIB));
    let ctrl = mesh.cache_ctrl();
    let stop = Shutdown::new();
    let ctrl_rx = mesh.core_cache_ctrl_rx(0).ok_or("missing core 0 ctrl rx")?;
    let ctrl_handle =
      spawn_core_cache_ctrl_loop(cache.clone(), ctrl_rx, Some(ctrl.clone()), &stop)?;

    let plane = Rc::new(TenantPlane::new(MemKvStore::new())?);
    let gate = BootGate::new(true);
    spawn_admin_uds_task_with_cache(plane, uds_path.clone(), None, gate, &stop, ctrl).await?;
    for _ in 0..50 {
      if uds_path.exists() {
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }

    // 1. Query read-only cache metrics over 0600 admin UDS.
    let stats_resp = send_admin_req(&uds_path, &AdminUdsRequest::CacheStats).await?;
    assert!(stats_resp.ok, "cache-stats failed: {}", stats_resp.message);
    let before: NodeCacheStats = sonic_rs::from_str(&stats_resp.message)?;
    assert_eq!(before.core_cnt, 1);
    assert_eq!(before.req_cnt, 44);
    assert_eq!(before.misses, 36);
    assert_eq!(before.hits, 8);
    assert_eq!(before.mem_hit, 8);
    assert_eq!(before.obj_fetch, 36);
    assert!(
      before.hit_rate > 0.1,
      "expected positive hit_rate: {before:?}"
    );
    assert!(
      before.mem_byte > MIB,
      "expected resident mem_byte > 1 MiB before shrink, got {}",
      before.mem_byte
    );
    assert_eq!(before.corrupt_cnt, 0);
    assert_eq!(before.write_failed, 0);

    // 2. Hot-resize S3Fifo memory cap down to 1 MiB via admin UDS and verify immediate clamp.
    let resize_resp = send_admin_req(
      &uds_path,
      &AdminUdsRequest::CacheResize { mem_max_byte: MIB },
    )
    .await?;
    assert!(
      resize_resp.ok,
      "cache-resize failed: {}",
      resize_resp.message
    );
    let resized: NodeCacheStats = sonic_rs::from_str(&resize_resp.message)?;
    assert!(
      resized.mem_byte <= MIB,
      "expected mem_byte <= 1 MiB immediately after resize, got {}",
      resized.mem_byte
    );

    // 3. Drain evicted MetaHigh blocks to NVMe and verify disk hits and zero write loss.
    cache.try_drain_writes().await?;
    let mut disk_hit_seen = false;
    for &key in &keys {
      let expected_fill =
        u8::try_from((key.sst_id.wrapping_mul(17) + key.block_off / 4096) & 0xff)?;
      let loaded = cache.get_or_load(key, &loader, CacheHint::MetaHigh).await?;
      assert_eq!(loaded.as_ref().len(), 64 * 1024);
      assert!(loaded.as_ref().iter().all(|&b| b == expected_fill));
      let after_read = send_admin_req(&uds_path, &AdminUdsRequest::CacheStats).await?;
      let snap: NodeCacheStats = sonic_rs::from_str(&after_read.message)?;
      if snap.disk_hit > 0 {
        disk_hit_seen = true;
      }
    }
    let final_resp = send_admin_req(&uds_path, &AdminUdsRequest::CacheStats).await?;
    assert!(final_resp.ok);
    let final_stats: NodeCacheStats = sonic_rs::from_str(&final_resp.message)?;
    assert!(
      disk_hit_seen || final_stats.disk_hit > 0,
      "expected NVMe disk hits after 1 MiB shrink: {final_stats:?}"
    );
    assert!(final_stats.disk_live_bytes > 0);
    assert!(final_stats.write_amplification > 0.0);
    assert_eq!(final_stats.write_failed, 0);
    assert_eq!(final_stats.corrupt_cnt, 0);

    stop.trigger();
    let _ = ctrl_handle.await;
    cache.close().await?;
    Ok(())
  });

  let _ = fs::remove_dir_all(&dir);
  res
}
