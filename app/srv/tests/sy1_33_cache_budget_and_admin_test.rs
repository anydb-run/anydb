//! Regression tests for `SY1_33` cache disk budget, `data_dir` clamping, and admin UDS control.

#![cfg(feature = "role-kv")]

use core::{cell::Cell, error::Error, time::Duration};
use std::{
  fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_admin_proto::{
  UDS_FRAME_LEN_PREFIX_BYTE, decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};
use anydb_cache_hybrid::{HybridAdmit, HybridCache, TinyLfuAdmit, open_region_cache};
use anydb_mock_kv::spi::MemKvStore;
use anydb_net::Shutdown;
use anydb_spi_cache::{
  BlockCache, BlockKey, BlockKind, BlockLoader, CacheErr, CacheHint, CachePayload, CacheResult,
};
use anydb_spi_type::ShardId;
use anydb_srv::server::{
  admin_uds::{
    AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse, BootGate, spawn_admin_uds_task,
  },
  node_kv::{
    CacheBudgetPlan, CacheSubBudget, CoreCacheCtrlCmd, CoreCacheSnapshot, DEFAULT_CACHE_REGION_CNT,
    KvNodeMesh, NodeCacheCtrl, clamp_budget_for_dir, clamp_budget_with_avail_disk,
    plan_cache_budget, plan_cache_budget_for_dir, plan_cache_budget_with_regions,
    probe_dir_avail_bytes, spawn_core_cache_ctrl_loop,
  },
};
use anydb_tenant::TenantPlane;
use hio::{Runtime, current_driver, current_net_core, spawn_local, uds::UnixStream};
use hio_buf::{ReadRentExt, WriteRentExt};
use hio_cache::{CacheStats, HybridCfg, RegionCfg};
use hio_chan::mpmc;
use hio_exec::sleep;
use hio_trait::AsyncWriteRent;

type TestResult = Result<(), Box<dyn Error>>;

#[test]
fn if185_hot_core_cannot_borrow_cold_core_payload_grant() -> TestResult {
  let dir = unique_temp_dir("hot-cold")?;
  let plan = CacheBudgetPlan {
    dram_cap: 4 * MIB as usize,
    region_cnt: 4,
    region_byte: 512 * KIB,
  };
  let sub = plan.sub_budget_for_cores(2);
  let result: TestResult = Runtime::new()?.block_on(Box::pin(async {
    let mut cache_li = Vec::new();
    for core_idx in 0..2 {
      let cfg = RegionCfg::new(
        dir.join(format!("cache-core-{core_idx}")),
        plan.region_cnt,
        plan.region_byte,
      )
      .with_direct(false)
      .with_write_buf_byte(sub.write_buf_byte)
      .with_fixed_buf_pool(sub.fixed_buf_slot_cnt, sub.fixed_buf_block_byte)
      .with_recover_window_byte(sub.recover_window_byte);
      let hcfg = HybridCfg::new(sub.block_cache_byte)
        .with_write_queue_bounds(sub.write_queue_item_cnt, sub.write_queue_byte)
        .with_write_throttle(sub.write_rate_bps, sub.write_burst_byte);
      cache_li.push(HybridCache::with_cfg(
        hcfg,
        open_region_cache(current_driver(), cfg).await?,
        HybridAdmit::from(TinyLfuAdmit::new(sub.expected_block_cnt)),
      ));
    }
    let (hot, cold, loader) = (&cache_li[0], &cache_li[1], PatternLoader);
    for idx in 0..96 {
      let key = BlockKey {
        shard: ShardId::new(1),
        sst_id: 71,
        block_off: idx * 64 * KIB,
        block_len: 64 * 1024,
        kind: BlockKind::Data,
      };
      let _ = hot.get_or_load(key, &loader, CacheHint::Normal).await?;
      let resident = usize::try_from(hot.stats().mem_byte)?;
      assert!(resident <= sub.block_cache_byte);
      assert!(resident + sub.payload_total_byte() - sub.block_cache_byte <= plan.dram_cap);
      assert_eq!(cold.stats().mem_byte, 0);
    }
    assert!(hot.stats().mem_evicted > 0);
    for cache in &cache_li {
      cache.close().await?;
    }
    Ok(())
  }));
  fs::remove_dir_all(dir)?;
  result
}

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;
const GIB: u64 = 1024 * MIB;
const ALIGN_64K: u64 = 64 * KIB;

fn payload_sum(s: &CacheSubBudget) -> usize {
  let fixed = s.wal_cache_byte + s.fixed_buf_byte + s.write_buf_byte;
  fixed + s.index_byte + s.admit_byte + s.write_queue_byte + s.block_cache_byte
}

struct PatternLoader;

impl PatternLoader {
  fn pattern_bytes(&self, key: BlockKey) -> CacheResult<Vec<u8>> {
    let fill = u8::try_from((key.sst_id.wrapping_mul(17) + key.block_off / 4096) & 0xff)
      .map_err(|err| CacheErr::Internal(Box::from(err.to_string())))?;
    let len = usize::try_from(key.block_len)
      .map_err(|err| CacheErr::Internal(Box::from(err.to_string())))?;
    Ok(vec![fill; len])
  }
}

impl BlockLoader for PatternLoader {
  async fn load_payload(&self, key: BlockKey) -> CacheResult<CachePayload> {
    let bytes = self.pattern_bytes(key)?;
    Ok(CachePayload::Slice(Rc::from(bytes)))
  }
}

fn unique_temp_dir(tag: &str) -> Result<PathBuf, Box<dyn Error>> {
  let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
  // Keep paths short under `/tmp` so macOS `admin.sock` fits within `sockaddr_un`.
  let dir = PathBuf::from("/tmp").join(format!("sy133-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

async fn read_uds_frame(stream: &mut UnixStream) -> Result<Vec<u8>, Box<dyn Error>> {
  let (res, hdr_buf) = stream
    .read_exact(vec![0u8; UDS_FRAME_LEN_PREFIX_BYTE])
    .await;
  res.map_err(|err| err.to_string())?;
  let hdr: [u8; UDS_FRAME_LEN_PREFIX_BYTE] = hdr_buf.try_into().map_err(|_| "hdr len mismatch")?;
  let (res, payload) = stream
    .read_exact(vec![0u8; decode_uds_frame_len(hdr)?])
    .await;
  res.map_err(|err| err.to_string())?;
  Ok(payload)
}

async fn send_admin_req(
  sock: &Path,
  req: &AdminUdsRequest,
) -> Result<AdminUdsResponse, Box<dyn Error>> {
  let mut stream = UnixStream::connect(current_net_core(), sock)
    .await
    .map_err(|err| err.to_string())?;
  let _challenge: AdminUdsChallenge = decode_uds_payload(&read_uds_frame(&mut stream).await?)?;
  let (res, _) = stream.write_all(encode_uds_frame(req)?).await;
  res.map_err(|err| err.to_string())?;
  stream.flush().await.map_err(|err| err.to_string())?;
  Ok(decode_uds_payload(&read_uds_frame(&mut stream).await?)?)
}

#[test]
fn sy1_33_region_byte_times_region_cnt_equals_per_core_disk_quota_and_clamps_dir() -> TestResult {
  // 16 cores, 64 GiB RAM: 16 GiB node budget => 1 GiB DRAM/core, 512 MiB disk/4 regions.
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
  let split8 = plan_cache_budget_with_regions(16, Some(64 * GIB), 8, Some(64 * GIB))?;
  assert_eq!(split8.region_cnt, 8);
  assert_eq!(split8.region_byte, 64 * MIB);
  assert_eq!(split8.disk_total_cap(), 512 * MIB);

  // Clamping 64 MiB free over 4 cores reserves 75%: 4 MiB/core => 4 regions x 1 MiB.
  let clamped = clamp_budget_with_avail_disk(plan, 4, 64 * MIB)?;
  assert_eq!(clamped.dram_cap, plan.dram_cap);
  assert_eq!(clamped.region_cnt, DEFAULT_CACHE_REGION_CNT);
  assert_eq!(clamped.region_byte, MIB);
  assert_eq!(clamped.disk_total_cap(), 4 * MIB);

  // Insufficient filesystem headroom fails closed instead of ignoring capacity.
  let tiny = clamp_budget_with_avail_disk(plan, 4, 256 * KIB);
  assert!(tiny.is_err_and(|m| m.contains("below minimum KV disk cache budget")));

  // Out-of-bounds region_cnt fails closed.
  for cnt in [1, 1025] {
    assert!(
      plan_cache_budget_with_regions(1, Some(GIB), cnt, Some(GIB))
        .is_err_and(|m| m.contains("KV disk cache region_cnt"))
    );
  }

  // Existing and nested non-existent data_dir paths both resolve filesystem free space.
  let dir = unique_temp_dir("avail")?;
  assert!(probe_dir_avail_bytes(&dir).is_some());
  assert!(probe_dir_avail_bytes(&dir.join("nested").join("not-yet-created")).is_some());
  // Missing relative paths fall back to the working directory filesystem.
  let relative_missing = Path::new("sy133-relative-probe-missing").join("not-yet-created");
  assert!(probe_dir_avail_bytes(&relative_missing).is_some());
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}

#[test]
fn if185_startup_disk_plan_clamps_once_and_is_shared_by_mesh_clone() -> TestResult {
  let (mem_cnt, disk_cnt) = (Cell::new(0_usize), Cell::new(0_usize));
  let bump = |c: &Cell<usize>, val: u64| {
    c.set(c.get() + 1);
    Some(val)
  };
  let mesh = KvNodeMesh::new_with_probes(
    4,
    4,
    || bump(&mem_cnt, 4 * GIB),
    || bump(&disk_cnt, 64 * MIB),
  );
  assert_eq!((mem_cnt.get(), disk_cnt.get()), (1, 1));
  let expected = clamp_budget_with_avail_disk(plan_cache_budget(4, Some(4 * GIB))?, 4, 64 * MIB)?;
  let cloned = mesh.clone();
  for cached_mesh in [&mesh, &cloned] {
    let plan = cached_mesh.plan_cache_budget_for_dir(Path::new("unused-probe-path"))?;
    assert_eq!((plan, plan.disk_total_cap()), (expected, 4 * MIB));
  }
  assert_eq!((mem_cnt.get(), disk_cnt.get()), (1, 1));
  Ok(())
}

#[test]
fn if185_compatible_memory_probe_constructor_caches_first_directory_plan() -> TestResult {
  let dir = unique_temp_dir("if185-compat")?;
  let mem_cnt = Cell::new(0_usize);
  let mesh = KvNodeMesh::new_with_mem_probe(1, 1, || {
    mem_cnt.set(mem_cnt.get() + 1);
    Some(4 * GIB)
  });
  assert_eq!(mem_cnt.get(), 1);
  let (first, cached) = (
    mesh.plan_cache_budget_for_dir(&dir)?,
    mesh.clone().plan_cache_budget_for_dir(&dir)?,
  );
  assert_eq!(
    (cached.dram_cap, cached.region_byte, cached.region_cnt),
    (first.dram_cap, first.region_byte, first.region_cnt)
  );
  assert!(mesh.plan_cache_budget_for_dir(&dir.join("other")).is_err());
  assert_eq!(mem_cnt.get(), 1);
  fs::remove_dir_all(&dir)?;
  Ok(())
}

#[test]
fn if185_sub_budget_accounts_for_disjoint_payload_and_recovery_scratch() -> TestResult {
  let mut base = None;
  for _round in 0..3 {
    let mut li = Vec::new();
    for core_cnt in [1_usize, 4, 64] {
      let plan = plan_cache_budget(core_cnt, Some(4 * GIB))?;
      let sub = plan.sub_budget_for_cores(core_cnt);
      assert_eq!(
        (payload_sum(&sub), sub.payload_total_byte()),
        (plan.dram_cap, plan.dram_cap)
      );
      assert!(sub.payload_total_byte() <= plan.dram_cap);
      assert_eq!(sub.validate_for_plan(&plan), Ok(()));
      assert!(plan.dram_cap.saturating_mul(core_cnt) <= usize::try_from(GIB)?);
      let fixed = sub.wal_cache_byte + sub.fixed_buf_byte + sub.write_buf_byte;
      let rest = sub.index_byte + sub.admit_byte + sub.write_queue_byte + sub.block_cache_byte;
      assert_eq!(fixed + rest, plan.dram_cap);
      assert_eq!(
        sub.fixed_buf_byte,
        sub.fixed_buf_slot_cnt * sub.fixed_buf_block_byte
      );
      assert_eq!(u64::try_from(sub.fixed_buf_block_byte)?, ALIGN_64K);
      assert!(sub.write_buf_byte <= usize::try_from(plan.region_byte - ALIGN_64K)?);
      assert!(sub.expected_block_cnt > 0 && sub.index_byte > 0 && sub.admit_byte > 0);
      assert!((1..=256).contains(&sub.write_queue_item_cnt));
      assert!(sub.write_queue_item_cnt <= sub.write_queue_byte / 8192);
      assert_eq!(sub.extra_resident_byte(), sub.recover_window_byte);
      assert!(sub.recover_window_byte <= sub.fixed_buf_block_byte);
      assert!(sub.write_burst_byte <= u64::try_from(sub.write_queue_byte)?);
      assert!(sub.write_rate_bps > 0);
      assert_eq!(
        sub.daily_write_byte(),
        sub.write_rate_bps.saturating_mul(86_400)
      );
      let mut saturated = sub;
      saturated.write_rate_bps = u64::MAX;
      assert_eq!(saturated.daily_write_byte(), u64::MAX);
      let mut over = sub;
      over.block_cache_byte = over.block_cache_byte.saturating_add(1);
      assert!(
        over
          .validate_for_plan(&plan)
          .is_err_and(|msg| msg.contains("exceeds DRAM grant"))
      );
      assert!(core_cnt != 1 || plan.sub_budget() == sub);
      li.push((core_cnt, plan, sub));
    }
    assert_eq!(*base.get_or_insert_with(|| li.clone()), li);
  }
  Ok(())
}

#[test]
fn if185_directory_constructor_binds_startup_path_even_when_planning_fails() -> TestResult {
  let dir = unique_temp_dir("if185-startup-dir")?;
  let mesh = KvNodeMesh::new_for_dir(1, 1, &dir);
  let cached_mesh = &mesh;
  let first = cached_mesh
    .plan_cache_budget_for_dir(&dir)
    .map(|p| (p.dram_cap, p.region_byte, p.region_cnt))
    .map_err(|e| e.to_string());
  let cloned = mesh.clone();
  let cached = cloned
    .resolve_cache_budget_for_dir(&dir)
    .map(|p| (p.dram_cap, p.region_byte, p.region_cnt))
    .map_err(|e| e.to_string());
  assert_eq!(first, cached);
  let mismatch = cloned.plan_cache_budget_for_dir(&dir.join("different"));
  assert!(mismatch.is_err_and(|err| err.to_string().contains("differs from startup directory")));
  assert!(mesh.plan_cache_budget_for_dir(Path::new("")).is_err());
  fs::remove_dir_all(&dir)?;
  Ok(())
}

#[test]
fn if185_resolve_requires_pre_loop_directory_plan() -> TestResult {
  let dir = unique_temp_dir("if185-unplanned")?;
  let mesh = KvNodeMesh::new_with_mem_probe(1, 1, || Some(4 * GIB));
  let err = mesh
    .resolve_cache_budget_for_dir(&dir)
    .expect_err("unplanned resolve must fail");
  assert!(
    err
      .to_string()
      .contains("not initialized before entering the event loop"),
    "unexpected unplanned resolve error: {err}"
  );
  fs::remove_dir_all(&dir)?;
  Ok(())
}

#[test]
fn sy1_33_sub_budget_conserves_minimum_and_128_mib_grants() -> TestResult {
  let mut base = None;
  for _round in 0..3 {
    let mut li = Vec::new();
    for byte in [4 * MIB, 128 * MIB] {
      let plan = CacheBudgetPlan {
        dram_cap: usize::try_from(byte)?,
        region_cnt: 4,
        region_byte: 128 * MIB,
      };
      for cores in [1, 4, 64] {
        let sub = plan.sub_budget_for_cores(cores);
        assert_eq!(
          (payload_sum(&sub), sub.payload_total_byte()),
          (plan.dram_cap, plan.dram_cap)
        );
        assert_eq!(
          sub.wal_cache_byte,
          (plan.dram_cap / 8).min(16 * MIB as usize)
        );
        assert_eq!(sub.index_byte, sub.expected_block_cnt * 32);
        let admit = 4 * sub.expected_block_cnt.max(1024).next_power_of_two();
        assert_eq!(sub.admit_byte, admit);
        let rem = plan.dram_cap - sub.wal_cache_byte - sub.fixed_buf_byte - sub.write_buf_byte;
        assert!(sub.index_byte + sub.admit_byte <= rem / 8);
        assert!(sub.block_cache_byte > 0);
        assert!(sub.write_buf_byte <= ALIGN_64K as usize);
        assert_eq!(sub.extra_resident_byte(), sub.recover_window_byte);
        assert_eq!(sub.daily_write_byte(), sub.write_rate_bps * 86_400);
        li.push((byte, cores, plan, sub));
      }
    }
    assert_eq!(*base.get_or_insert_with(|| li.clone()), li);
  }
  Ok(())
}

#[test]
fn sy1_33_invalid_capacity_and_directory_probe_fail_closed() -> TestResult {
  let plan = plan_cache_budget(1, Some(GIB))?;
  let dir = unique_temp_dir("fail-closed")?;
  let file = dir.join("file");
  fs::write(&file, b"not a directory")?;
  #[cfg(unix)]
  let blocked = {
    // SAFETY: geteuid has no pointer arguments or side effects.
    if unsafe { libc::geteuid() } == 0 {
      None
    } else {
      let blocked = dir.join("blocked");
      fs::create_dir(&blocked)?;
      Some(blocked)
    }
  };
  for _round in 0..3 {
    for mem in [None, Some(0), Some(MIB)] {
      assert!(
        plan_cache_budget_with_regions(1, mem, 4, Some(GIB)).is_err_and(|m| m.contains("memory"))
      );
    }
    assert!(plan_cache_budget_with_regions(0, Some(GIB), 4, Some(GIB)).is_err());
    assert!(
      plan_cache_budget_with_regions(1, Some(GIB), DEFAULT_CACHE_REGION_CNT, None)
        .is_err_and(|m| m.contains("disk"))
    );
    assert!(clamp_budget_with_avail_disk(plan, 0, GIB).is_err());
    for disk in [0, 1, 256 * KIB] {
      assert!(
        plan_cache_budget_with_regions(1, Some(GIB), 4, Some(disk))
          .is_err_and(|m| m.contains("disk"))
      );
      assert!(clamp_budget_with_avail_disk(plan, 1, disk).is_err());
    }
    for dram_cap in [0, MIB as usize, 4 * MIB as usize - 1] {
      assert!(clamp_budget_with_avail_disk(CacheBudgetPlan { dram_cap, ..plan }, 1, GIB).is_err());
    }
    for path in [PathBuf::new(), file.clone(), file.join("child")] {
      assert!(clamp_budget_for_dir(plan, 1, &path).is_err());
      assert!(probe_dir_avail_bytes(&path).is_none());
      assert!(plan_cache_budget_for_dir(1, Some(GIB), 4, &path).is_err());
    }
    #[cfg(unix)]
    if let Some(blocked) = blocked.as_ref() {
      use std::{fs::Permissions, os::unix::fs::PermissionsExt};

      fs::set_permissions(blocked, Permissions::from_mode(0o000))?;
      let denied = clamp_budget_for_dir(plan, 1, blocked);
      let nested = clamp_budget_for_dir(plan, 1, &blocked.join("child"));
      let planned = plan_cache_budget_for_dir(1, Some(GIB), 4, blocked);
      fs::set_permissions(blocked, Permissions::from_mode(0o700))?;
      assert!(denied.is_err());
      assert!(nested.is_err());
      assert!(planned.is_err());
    }
  }
  assert!(!dir.join("cache-core-0").exists());
  fs::remove_dir_all(dir)?;
  Ok(())
}

#[cfg(all(feature = "role-obj", feature = "role-consensus"))]
#[path = "sy1_33_cache_budget_and_admin_test/real_assembly.rs"]
mod real_assembly;

#[test]
fn sy1_33_node_cache_ctrl_rejects_empty_cores_and_rolls_back_on_core_failure() -> TestResult {
  assert!(NodeCacheCtrl::try_new(Vec::new()).is_err());

  let dir = unique_temp_dir("rollback")?;
  let cache_dir = dir.join("cache-core-0");
  let two_mib = usize::try_from(2 * MIB)?;
  let half_mib = usize::try_from(512 * KIB)?;
  let quarter_mib = usize::try_from(256 * KIB)?;

  let rt = Runtime::new()?;
  let res: TestResult = rt.block_on(Box::pin(async {
    let mut region_cfg = RegionCfg::new(&cache_dir, DEFAULT_CACHE_REGION_CNT, 512 * KIB);
    region_cfg.direct = false;
    region_cfg.fixed_buf_slots = 16;
    let hcfg = HybridCfg::new(4 * usize::try_from(MIB)?).with_write_throttle(128 * MIB, 16 * MIB);
    let cache = HybridCache::with_cfg(
      hcfg,
      open_region_cache(current_driver(), region_cfg).await?,
      HybridAdmit::from(TinyLfuAdmit::new(256)),
    );
    let ((tx0, rx0), (tx1, rx1), stop) = (
      mpmc::bounded_async::<CoreCacheCtrlCmd>(16),
      mpmc::bounded_async::<CoreCacheCtrlCmd>(16),
      Shutdown::new(),
    );
    let ctrl_h0 = spawn_core_cache_ctrl_loop(cache.clone(), rx0, &stop)?;
    let mut mock_core1 = Some(spawn_local(async move {
      let (mut cur_max, snap) = (
        Some(two_mib),
        CoreCacheSnapshot {
          stats: CacheStats::default(),
          disk_live_bytes: 0,
        },
      );
      while let Ok(cmd) = rx1.recv().await {
        match cmd {
          CoreCacheCtrlCmd::Stats { reply } => drop(reply.try_send(snap)),
          CoreCacheCtrlCmd::SetMemMaxByte { max_byte, reply } => {
            cur_max = Some(max_byte);
            let _ = reply.try_send(snap);
          }
          CoreCacheCtrlCmd::SwapMemMaxByte { max_byte, reply } if max_byte == half_mib => {
            drop(reply);
            break;
          }
          CoreCacheCtrlCmd::SwapMemMaxByte { max_byte, reply } => {
            let _ = reply.try_send((snap, cur_max.replace(max_byte)));
          }
        }
      }
    }));

    let ctrl = NodeCacheCtrl::try_new(vec![tx0.clone(), tx1])?;
    let init_stats = ctrl.set_mem_max_byte(two_mib).await?;
    assert_eq!(init_stats.core_cnt, 2);

    let loader = PatternLoader;
    for range in [0..24_u64, 24..44_u64] {
      for idx in range.clone() {
        let key = BlockKey {
          shard: ShardId::new(1),
          sst_id: 91,
          block_off: idx * 64 * KIB,
          block_len: 64 * 1024,
          kind: BlockKind::Meta,
        };
        let _ = cache.get_or_load(key, &loader, CacheHint::MetaHigh).await?;
      }
      assert!(cache.stats().mem_byte > MIB);
      if range.start == 0 {
        let shrunk = ctrl.set_mem_max_byte(usize::try_from(MIB)?).await?;
        assert_eq!(shrunk.core_cnt, 2);
        assert!(shrunk.mem_byte <= MIB);
        assert!(cache.stats().mem_byte <= MIB);
        assert_eq!(shrunk.write_failed, 0);
        let restored = ctrl.set_mem_max_byte(two_mib).await?;
        assert_eq!(restored.core_cnt, 2);
      }
      let fail_byte = if range.start == 0 {
        half_mib
      } else {
        quarter_mib
      };
      assert!(ctrl.set_mem_max_byte(fail_byte).await.is_err());
      if range.start == 0
        && let Some(handle) = mock_core1.take()
      {
        let _ = handle.await;
      }
      let (reply, rx) = mpmc::one_async();
      let cmd = CoreCacheCtrlCmd::SwapMemMaxByte {
        max_byte: two_mib,
        reply,
      };
      tx0.send(cmd).await?;
      assert_eq!(rx.recv().await?.1, Some(two_mib));
    }

    stop.trigger();
    let _ = ctrl_h0.await;
    cache.close().await?;
    Ok(())
  }));

  let _ = fs::remove_dir_all(&dir);
  res
}

#[test]
fn sy1_33_admin_uds_without_cache_ctrl_rejects_cache_commands() -> TestResult {
  let dir = unique_temp_dir("uds-no-cache")?;
  let uds_path = dir.join("admin.sock");

  let rt = Runtime::new()?;
  let res: TestResult = rt.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let plane = Rc::new(TenantPlane::new(MemKvStore::new())?);
    let gate = BootGate::new(true);
    spawn_admin_uds_task(plane, uds_path.clone(), None, gate, &stop).await?;
    for _ in 0..50 {
      if uds_path.exists() {
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }

    for req in [
      AdminUdsRequest::CacheStats,
      AdminUdsRequest::CacheResize { mem_max_byte: MIB },
    ] {
      let resp = send_admin_req(&uds_path, &req).await?;
      assert!(!resp.ok && resp.message.contains("unavailable"));
    }
    stop.trigger();
    Ok(())
  }));

  let _ = fs::remove_dir_all(&dir);
  res
}

#[test]
fn if185_unified_startup_plan_probes_once_and_caps_region_total() -> TestResult {
  const ALIGN: u64 = 64 * KIB;

  let mut baseline = None;
  for _round in 0..3 {
    let mut core_li = Vec::new();
    for cores in [1_usize, 4, 64] {
      let (mem_cnt, disk_cnt) = (Cell::new(0_usize), Cell::new(0_usize));
      let mesh = KvNodeMesh::new_with_probes(
        cores,
        u32::try_from(cores)?,
        || {
          mem_cnt.set(mem_cnt.get() + 1);
          Some(4 * GIB)
        },
        || {
          disk_cnt.set(disk_cnt.get() + 1);
          Some(64 * GIB)
        },
      );
      assert_eq!((mem_cnt.get(), disk_cnt.get()), (1, 1));
      let plan = mesh.plan_cache_budget_for_dir(Path::new("if185-unified-plan"))?;
      let cached = mesh
        .clone()
        .resolve_cache_budget_for_dir(Path::new("if185-unified-plan"))?;
      assert_eq!((plan, mesh.cache_budget()?), (cached, plan));
      assert_eq!((mem_cnt.get(), disk_cnt.get()), (1, 1));
      let cores_u64 = u64::try_from(cores)?;
      assert!(u64::try_from(plan.dram_cap)? * cores_u64 <= GIB);
      assert!(plan.disk_total_cap() * cores_u64 <= 64 * GIB / 4);
      assert_eq!(plan.region_byte % ALIGN, 0);
      assert_eq!(
        plan.region_byte * u64::try_from(plan.region_cnt)?,
        plan.disk_total_cap()
      );
      let sub = plan.sub_budget_for_cores(cores);
      assert_eq!(sub.payload_total_byte(), plan.dram_cap);
      assert_eq!(sub.validate_for_plan(&plan), Ok(()));
      assert!(
        sub.wal_cache_byte > 0
          && sub.fixed_buf_byte > 0
          && sub.index_byte > 0
          && sub.block_cache_byte > 0
          && sub.write_queue_byte > 0
      );
      core_li.push((cores, plan, sub));
    }
    assert_eq!(*baseline.get_or_insert_with(|| core_li.clone()), core_li);
  }

  let (mem_cnt, disk_cnt) = (Cell::new(0_usize), Cell::new(0_usize));
  let small = KvNodeMesh::new_with_probes(
    4,
    4,
    || {
      mem_cnt.set(mem_cnt.get() + 1);
      Some(4 * GIB)
    },
    || {
      disk_cnt.set(disk_cnt.get() + 1);
      Some(64 * MIB)
    },
  );
  let clamped = small.cache_budget()?;
  assert_eq!(
    clamped,
    small.plan_cache_budget_for_dir(Path::new("if185-unified-small"))?
  );
  assert_eq!(clamped.disk_total_cap() * 4, 16 * MIB);
  assert_eq!((mem_cnt.get(), disk_cnt.get()), (1, 1));
  Ok(())
}
