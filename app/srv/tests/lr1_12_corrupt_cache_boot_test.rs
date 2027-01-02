//! Integration tests for `LR1_12`: KV node restarts cleanly under `RecoverMode::Safe`
//! when a cache region suffers mid-region bit-flip corruption, preserves valid prefix hits,
//! misses entries at/after corruption with origin fallback, and increments `recover_corrupt_region_cnt`.
#![cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]
#![recursion_limit = "256"]

use core::cell::Cell;
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::open_region_cache;
use anydb_net::Shutdown;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    bootstrap::ListenerHandle,
    kv_adapter::NodeKvBackend,
    node::boot_node_obj,
    node_kv::{
      CacheBudgetPlan, KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh, clamp_budget_for_dir,
    },
    node_witness::{WitnessBootOpts, boot_node_witness_with_relay_and_cluster_identity},
  },
};
use clap_args::clap::Command;
use hio::{Runtime, current_driver};
use hio_buf::io_align;
use hio_cache::{
  AlwaysAdmit, BATCH_HDR_LEN, BATCH_MAGIC, BlockKey, BlockKind, CacheBytes, CacheHint,
  DatasetIdentity, DiskCacheErr, ENTRY_HDR_LEN, HybridCache, HybridCfg, REGION_HDR_LEN,
  RecoverMode, RegionCfg, WritePolicy,
};

#[path = "support/port_window.rs"]
mod port_window;

use port_window::{cursor_for, port_free};

type TestResult = Result<(), String>;

const REGION_ID_LEN: usize = 52;
const BLOCK_LEN: u32 = 16;

thread_local! {
  static SEQ: Cell<u64> = const { Cell::new(0) };
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn unique_dir(tag: &str) -> Result<CleanDir, String> {
  let seq = SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-lr1-12-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).map_err(|err| format!("create temp dir {}: {err}", dir.display()))?;
  Ok(CleanDir(dir))
}

fn alloc_port_block(width: u16) -> Result<SocketAddr, String> {
  let cursor = cursor_for(true);
  let (start, end) = cursor.window();
  let span = u32::from(end - start) + 1;
  for _ in 0..span / u32::from(width) {
    let base = cursor.next_port(width);
    if base <= end.saturating_sub(width - 1) && (0..width).all(|off| port_free(base + off)) {
      return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
    }
  }
  for _ in 0..48 {
    let listener = TcpListener::bind("127.0.0.1:0").map_err(|err| format!("bind tcp: {err}"))?;
    let base = listener
      .local_addr()
      .map_err(|err| format!("tcp local_addr: {err}"))?
      .port();
    drop(listener);
    if base > 0 && base < 65_000 && (0..width).all(|off| port_free(base + off)) {
      return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
    }
  }
  Err(format!(
    "failed to allocate {width} consecutive loopback ports"
  ))
}

fn free_tcp_addr() -> Result<SocketAddr, String> {
  alloc_port_block(1)
}

fn free_peer_block() -> Result<SocketAddr, String> {
  alloc_port_block(3)
}

fn base_cfg(dir: &Path) -> Result<DaemonCfg, String> {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .map_err(|err| format!("default matches: {err}"))?;
  let mut cfg = config::build_cfg(&matches, FileCfg::default())
    .map_err(|err| format!("default daemon cfg: {err}"))?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.node_id = Some(1);
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.admin_listen = free_tcp_addr()?;
  cfg.admin_uds = None;
  cfg.node_key = None;
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.cluster_id = Some(1);
  cfg.node.peer_listen = Some(free_peer_block()?);
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  Ok(cfg)
}

fn preplanned_mesh(cfg: &DaemonCfg) -> Result<(KvNodeMesh, CacheBudgetPlan), String> {
  let mesh = KvNodeMesh::new(1, 2);
  let dir = cfg
    .engine
    .shared
    .data_dir
    .as_deref()
    .ok_or_else(|| String::from("missing data_dir"))?;
  let plan = mesh
    .plan_cache_budget_for_dir(dir)
    .map_err(|err| format!("plan cache budget: {err}"))?;
  let budget = clamp_budget_for_dir(plan, 1, dir).map_err(|err| format!("clamp budget: {err}"))?;
  Ok((mesh, budget))
}

fn read_region_dataset_id(cache_dir: &Path) -> Result<DatasetIdentity, String> {
  let raw = fs::read(cache_dir.join("region_0000.acache"))
    .map_err(|err| format!("read region_0000: {err}"))?;
  let tail = raw
    .get(REGION_HDR_LEN..REGION_HDR_LEN + REGION_ID_LEN)
    .ok_or_else(|| String::from("region_0000 sector 0 too short"))?;
  if &raw[..4] != b"ACRG" || &tail[0..4] != b"ACID" {
    return Err(String::from("missing ACRG header or ACID identity trailer"));
  }
  let mut cluster_id = [0_u8; 16];
  cluster_id.copy_from_slice(&tail[8..24]);
  let mut history_id = [0_u8; 16];
  history_id.copy_from_slice(&tail[24..40]);
  let gen_bytes: [u8; 8] = tail[40..48]
    .try_into()
    .map_err(|_| String::from("invalid generation slice"))?;
  DatasetIdentity::new(cluster_id, history_id, u64::from_le_bytes(gen_bytes))
    .ok_or_else(|| String::from("invalid zero DatasetIdentity"))
}

fn block_key(block_off: u64) -> BlockKey {
  BlockKey {
    shard_id: 1,
    obj_id: 42,
    block_off,
    block_len: BLOCK_LEN,
    block_kind: BlockKind::Data,
  }
}

fn single_batch_region_cfg(
  cache_dir: &Path,
  budget: CacheBudgetPlan,
  dataset_id: DatasetIdentity,
  recover_mode: RecoverMode,
) -> RegionCfg {
  let sub = budget.sub_budget();
  RegionCfg::new(cache_dir, budget.region_cnt, budget.region_byte)
    .with_dataset_id(dataset_id)
    .with_recover_mode(recover_mode)
    .with_direct(true)
    // Flush every put into its own aligned batch so mid-region corruption targets batch 2 cleanly.
    .with_write_buf_byte(0)
    .with_fixed_buf_pool(sub.fixed_buf_slot_cnt, sub.fixed_buf_block_byte)
    .with_recover_window_byte(sub.recover_window_byte)
}

async fn seed_three_batches_and_corrupt_mid(
  cache_dir: &Path,
  budget: CacheBudgetPlan,
  dataset_id: DatasetIdentity,
) -> Result<(usize, [(BlockKey, [u8; 16]); 3]), String> {
  let r0 = cache_dir.join("region_0000.acache");
  let base_off = fs::metadata(&r0)
    .map_err(|err| format!("stat region_0000 before seed: {err}"))?
    .len() as usize;
  let align = io_align();
  let entries = [
    (block_key(0), [0x11_u8; 16]),
    (block_key(16), [0x22_u8; 16]),
    (block_key(32), [0x33_u8; 16]),
  ];

  let rcfg = single_batch_region_cfg(cache_dir, budget, dataset_id, RecoverMode::Safe);
  let disk = open_region_cache(current_driver(), rcfg)
    .await
    .map_err(|err| format!("open region cache for seed: {err}"))?;
  for (key, val) in &entries {
    disk
      .put(&key.encode(), val)
      .await
      .map_err(|err| format!("seed batch put: {err}"))?;
  }
  disk
    .close()
    .await
    .map_err(|err| format!("close region cache after seed: {err}"))?;

  let mut raw = fs::read(&r0).map_err(|err| format!("read region_0000 for flip: {err}"))?;
  let batch1_off = base_off;
  let batch2_off = batch1_off + align;
  let batch3_off = batch2_off + align;
  for (label, off) in [
    ("batch-1", batch1_off),
    ("batch-2", batch2_off),
    ("batch-3", batch3_off),
  ] {
    if raw.get(off..off + 4) != Some(&BATCH_MAGIC) {
      return Err(format!("missing ACCB magic for {label} at offset {off}"));
    }
  }

  // Flip one bit inside batch 2's value payload so entry CRC fails while header/tail stay intact.
  let flip_off = batch2_off + BATCH_HDR_LEN + ENTRY_HDR_LEN + entries[1].0.encode().len();
  let raw_len = raw.len();
  let target = raw
    .get_mut(flip_off)
    .ok_or_else(|| format!("flip offset {flip_off} out of bounds ({raw_len})"))?;
  *target ^= 0x01;
  fs::write(&r0, &raw).map_err(|err| format!("write corrupted region_0000: {err}"))?;

  Ok((batch2_off, entries))
}

async fn shutdown_handles(stop: &Shutdown, handles: Vec<ListenerHandle>) {
  stop.trigger();
  for h in handles {
    let _ = h.await;
  }
}

async fn boot_single_kv_node(
  cfg: &DaemonCfg,
  mesh: KvNodeMesh,
  stop: &Shutdown,
) -> Result<(NodeKvBackend, Vec<ListenerHandle>), String> {
  let roles = validate_node_roles(cfg, CompiledRoleMask::current(), &[])
    .map_err(|err| format!("validate roles: {err}"))?;
  let mut handles = Vec::new();
  let (obj_opt, obj_hs) = boot_node_obj(cfg, roles, 0, stop)
    .await
    .map_err(|err| format!("boot_node_obj: {err}"))?;
  handles.extend(obj_hs);
  match boot_node_witness_with_relay_and_cluster_identity(
    cfg,
    roles,
    WitnessBootOpts {
      node_id: 1,
      core_idx: 0,
      relay: Some(mesh.witness().clone()),
      cluster_identity: None,
    },
    stop,
  )
  .await
  {
    Ok(Some(wh)) => handles.push(wh),
    Ok(None) => {}
    Err(err) => {
      shutdown_handles(stop, handles).await;
      return Err(format!("boot_node_witness_with_relay: {err}"));
    }
  }
  let opts = NodeKvBootOpts {
    node_id: 1,
    core_idx: 0,
    obj: obj_opt,
    mesh: Some(mesh),
  };
  match boot_node_kv_with_mesh(cfg, roles, opts, stop).await {
    Ok((kv_opt, kv_hs)) => {
      handles.extend(kv_hs);
      let kv = match kv_opt {
        Some(kv) => kv,
        None => {
          shutdown_handles(stop, handles).await;
          return Err(String::from("expected local KV backend"));
        }
      };
      Ok((kv, handles))
    }
    Err(err) => {
      shutdown_handles(stop, handles).await;
      Err(format!("boot_node_kv_with_mesh: {err}"))
    }
  }
}

fn is_addr_in_use(err: &str) -> bool {
  err.contains("Address already in use") || err.contains("os error 98")
}

async fn boot_kv_node_with_port_retry(
  cfg: &mut DaemonCfg,
) -> Result<
  (
    NodeKvBackend,
    Vec<ListenerHandle>,
    Shutdown,
    CacheBudgetPlan,
  ),
  String,
> {
  for attempt in 0..4 {
    let (mesh, budget) = preplanned_mesh(cfg)?;
    let stop = Shutdown::new();
    match boot_single_kv_node(cfg, mesh, &stop).await {
      Ok((kv, handles)) => return Ok((kv, handles, stop, budget)),
      Err(err) if is_addr_in_use(&err) && attempt < 3 => {
        cfg.admin_listen = free_tcp_addr()?;
        cfg.node.peer_listen = Some(free_peer_block()?);
      }
      Err(err) => return Err(err),
    }
  }
  Err(String::from("exhausted peer port allocation retries"))
}

#[test]
fn lr1_12_kv_node_restarts_after_mid_region_corrupt_and_serves_origin() -> TestResult {
  let root = unique_dir("kv-restart")?;
  let mut cfg = base_cfg(&root.0)?;
  let key_a = b"k/lr1_12/origin_a".to_vec();
  let key_b = b"k/lr1_12/origin_b".to_vec();
  let val_a = vec![0xA1_u8; 4096];
  let val_b = vec![0xB2_u8; 4096];
  let cache_dir = root.0.join("cache-core-0");
  let r0 = cache_dir.join("region_0000.acache");

  let rt = Runtime::new().map_err(|err| format!("runtime init: {err}"))?;

  // Phase 1: Boot real KV node, commit two origin entries, and shut down cleanly.
  let budget = rt.block_on(Box::pin(async {
    let (kv, handles, stop, budget) = boot_kv_node_with_port_retry(&mut cfg).await?;
    let res = async {
      let fence_a = [kv
        .shard_fence(&key_a)
        .map_err(|err| format!("fence_a: {err}"))?];
      kv.write_batch(
        &fence_a,
        &[WriteItem {
          key: key_a.clone(),
          op: WriteOp::Put(val_a.clone()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .map_err(|err| format!("write key_a: {err}"))?;
      let fence_b = [kv
        .shard_fence(&key_b)
        .map_err(|err| format!("fence_b: {err}"))?];
      kv.write_batch(
        &fence_b,
        &[WriteItem {
          key: key_b.clone(),
          op: WriteOp::Put(val_b.clone()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .map_err(|err| format!("write key_b: {err}"))?;
      Ok::<CacheBudgetPlan, String>(budget)
    }
    .await;
    drop(kv);
    shutdown_handles(&stop, handles).await;
    res
  }))?;

  let dataset_id = read_region_dataset_id(&cache_dir)?;

  // Phase 2: Seed three distinct cache batches and flip one bit in the middle batch.
  let batch2_off = rt.block_on(Box::pin(async {
    let (off, _) = seed_three_batches_and_corrupt_mid(&cache_dir, budget, dataset_id).await?;
    Ok::<usize, String>(off)
  }))?;

  // Phase 3: Restart real KV node (open_core_hybrid_cache pins RecoverMode::Safe).
  rt.block_on(Box::pin(async {
    let (kv, handles, stop, _) = boot_kv_node_with_port_retry(&mut cfg).await?;
    let res = async {
      let len_after_boot = fs::metadata(&r0)
        .map_err(|err| format!("stat region_0000 after restart: {err}"))?
        .len();
      if len_after_boot != batch2_off as u64 {
        return Err(format!(
          "expected Safe recovery to truncate region_0000 to {batch2_off}, got {len_after_boot}"
        ));
      }
      let got_a = kv
        .get(&key_a, None, None)
        .await
        .map_err(|err| format!("get key_a after restart: {err}"))?;
      let got_b = kv
        .get(&key_b, None, None)
        .await
        .map_err(|err| format!("get key_b after restart: {err}"))?;
      if got_a.as_deref() != Some(val_a.as_slice()) || got_b.as_deref() != Some(val_b.as_slice()) {
        return Err(String::from(
          "origin KV values mismatch after corrupt-cache restart",
        ));
      }
      Ok::<(), String>(())
    }
    .await;
    drop(kv);
    shutdown_handles(&stop, handles).await;
    res
  }))
}

#[test]
fn lr1_12_safe_reopen_hits_prefix_misses_suffix_and_counts_corrupt_region() -> TestResult {
  let root = unique_dir("safe-reopen")?;
  let mut cfg = base_cfg(&root.0)?;
  let cache_dir = root.0.join("cache-core-0");
  let r0 = cache_dir.join("region_0000.acache");
  let rt = Runtime::new().map_err(|err| format!("runtime init: {err}"))?;

  // Initialize region 0 with a real DatasetIdentity via a minimal node boot and shutdown.
  let budget = rt.block_on(Box::pin(async {
    let (kv, handles, stop, budget) = boot_kv_node_with_port_retry(&mut cfg).await?;
    drop(kv);
    shutdown_handles(&stop, handles).await;
    Ok::<CacheBudgetPlan, String>(budget)
  }))?;

  let dataset_id = read_region_dataset_id(&cache_dir)?;

  rt.block_on(Box::pin(async {
    let (batch2_off, entries) =
      seed_three_batches_and_corrupt_mid(&cache_dir, budget, dataset_id).await?;

    // Strict mode must reject the mid-region bit flip with Corrupt.
    let strict_cfg = single_batch_region_cfg(&cache_dir, budget, dataset_id, RecoverMode::Strict);
    let strict_res = open_region_cache(current_driver(), strict_cfg).await;
    if !matches!(strict_res, Err(DiskCacheErr::Corrupt)) {
      return Err(String::from(
        "Strict reopen must fail with DiskCacheErr::Corrupt",
      ));
    }

    // Safe mode must succeed, truncate at batch 2, and count the corrupted region.
    let safe_cfg = single_batch_region_cfg(&cache_dir, budget, dataset_id, RecoverMode::Safe);
    let reopened = open_region_cache(current_driver(), safe_cfg)
      .await
      .map_err(|err| format!("Safe reopen must succeed: {err}"))?;
    let corrupt_regions = reopened.recover_corrupt_region_cnt();
    if corrupt_regions < 1 {
      return Err(format!(
        "expected recover_corrupt_region_cnt >= 1, got {corrupt_regions}"
      ));
    }
    let len_after_safe = fs::metadata(&r0)
      .map_err(|err| format!("stat region_0000 after safe reopen: {err}"))?
      .len();
    if len_after_safe != batch2_off as u64 {
      return Err(format!(
        "expected region_0000 truncated to {batch2_off}, got {len_after_safe}"
      ));
    }

    let hybrid = HybridCache::try_with_cfg(
      HybridCfg::new(0).with_write_policy(WritePolicy::WriteThrough),
      reopened,
      AlwaysAdmit,
    )
    .map_err(|err| format!("open hybrid cache: {err}"))?;

    let loads = Cell::new(0_u32);
    let (k1, v1) = entries[0];
    let (k2, v2) = entries[1];
    let (k3, v3) = entries[2];

    let got1 = hybrid
      .get_or_load_with(k1, CacheHint::Normal, || {
        loads.set(loads.get() + 1);
        async move { Ok(CacheBytes::Slice(Rc::from(v1.as_slice()))) }
      })
      .await
      .map_err(|err| format!("load k1: {err}"))?;
    if got1.as_slice() != v1 || loads.get() != 0 {
      return Err(String::from(
        "entry before corruption must hit cache without origin load",
      ));
    }

    let got2 = hybrid
      .get_or_load_with(k2, CacheHint::Normal, || {
        loads.set(loads.get() + 1);
        async move { Ok(CacheBytes::Slice(Rc::from(v2.as_slice()))) }
      })
      .await
      .map_err(|err| format!("load k2: {err}"))?;
    let got3 = hybrid
      .get_or_load_with(k3, CacheHint::Normal, || {
        loads.set(loads.get() + 1);
        async move { Ok(CacheBytes::Slice(Rc::from(v3.as_slice()))) }
      })
      .await
      .map_err(|err| format!("load k3: {err}"))?;
    if got2.as_slice() != v2 || got3.as_slice() != v3 || loads.get() != 2 {
      return Err(String::from(
        "entries at/after corruption must miss cache and fall back to origin",
      ));
    }

    if hybrid.disk().recover_corrupt_region_cnt() < 1 {
      return Err(String::from(
        "hybrid.disk().recover_corrupt_region_cnt() must stay >= 1",
      ));
    }
    hybrid
      .close()
      .await
      .map_err(|err| format!("close hybrid cache: {err}"))?;
    Ok::<(), String>(())
  }))
}
