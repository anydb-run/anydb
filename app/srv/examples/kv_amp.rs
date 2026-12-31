//! Standalone KV read/write amplification and tail-latency benchmark example.
//!
//! Wires `DiskObjStore` wrapped in `CountingObjStore`, `HybridCache`,
//! `LsmEngine`, `LsmKvStore`, and background `CompactionWorker` scheduling over
//! a Zipfian hotspot write workload with configurable tombstone density.

use core::future::Future;
use std::{
  cell::{Cell, RefCell},
  env, fs,
  io::{self, BufWriter, Write},
  path::Path,
  process::{self, ExitCode},
  rc::Rc,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridAdmit, HybridCache, open_region_cache};
use anydb_kv_compact_sched::{SchedPolicy, TierPolicy};
use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{CompactionWorker, WorkerCfg, WorkerOutcome};
use anydb_kv_format::FilterKeyDomain;
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine};
use anydb_kv_txn::LsmKvStore;
use anydb_spi_kv::{KeyRange, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{
  DeleteCond, DirectTransferProbe, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjReadSession,
  ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq,
  StreamPutInit,
};
use anydb_spi_type::{Epoch, ShardId, hlc_to_tso_u64};
use anydb_srv::server::{
  local_stack::{LocalObjStore, open_disk_obj},
  node_kv::{ShardCompactPolicy, drive_shard_compaction_once_with_gc_floor, scope_for_shard},
};
use hio::{
  PlatDriver, Runtime, spawn_local,
  time::{sleep, wall_clock_ms},
  try_current_driver,
};
use hio_buf::io_align;
use hio_cache::{HybridCfg, RegionCfg};
use hlc_clock::{DEFAULT_MAX_DRIFT_MS, HlcClock, SysWallClock};
use serde::Serialize;
use sonic_rs::to_string_pretty;

const USAGE: &str =
  "Usage: kv_amp [--keys N] [--ops N] [--tombstone-ratio R] [--value-bytes N] [--json PATH]\n";
const RNG_SEED: u64 = 0x9e37_79b9_7f4a_7c15;

type BenchObj = CountingObjStore<LocalObjStore>;
type BenchEngine = LsmEngine<BenchObj, PlatDriver, HybridCache<PlatDriver>>;
type BenchStore = LsmKvStore<BenchObj, SysWallClock, PlatDriver>;

#[derive(Debug, Clone, Serialize)]
struct CliConfig {
  keys: usize,
  ops: usize,
  tombstone_ratio: f64,
  value_bytes: usize,
  #[serde(skip_serializing)]
  json_path: Option<String>,
}

fn parse_cli() -> Result<Option<CliConfig>, String> {
  let args: Vec<String> = env::args().skip(1).collect();
  let mut cfg = CliConfig {
    keys: 4_096,
    ops: 16_384,
    tombstone_ratio: 0.35,
    value_bytes: 256,
    json_path: None,
  };
  let next_val = |idx: &mut usize, flag: &str| -> Result<&str, String> {
    *idx += 1;
    args
      .get(*idx)
      .map(String::as_str)
      .ok_or_else(|| format!("missing {flag}"))
  };
  let mut idx = 0_usize;
  while idx < args.len() {
    let flag = args[idx].as_str();
    match flag {
      "-h" | "--help" => return Ok(None),
      "--keys" | "--ops" | "--value-bytes" => {
        let raw = next_val(&mut idx, flag)?;
        let val = raw
          .parse::<usize>()
          .map_err(|e| format!("invalid {flag} '{raw}': {e}"))?;
        if val == 0 {
          return Err(format!("{flag} must be >= 1"));
        }
        match flag {
          "--keys" => cfg.keys = val,
          "--ops" => cfg.ops = val,
          _ => cfg.value_bytes = val,
        }
      }
      "--tombstone-ratio" => {
        let raw = next_val(&mut idx, flag)?;
        let val = raw
          .parse::<f64>()
          .map_err(|e| format!("invalid {flag} '{raw}': {e}"))?;
        if !val.is_finite() || !(0.0..=1.0).contains(&val) {
          return Err(format!("{flag} must be in [0.0, 1.0], got {raw}"));
        }
        cfg.tombstone_ratio = val;
      }
      "--json" => {
        let raw = next_val(&mut idx, flag)?;
        if raw.is_empty() {
          return Err(String::from("--json path must not be empty"));
        }
        cfg.json_path = Some(raw.to_owned());
      }
      other => return Err(format!("unknown argument '{other}'")),
    }
    idx += 1;
  }
  Ok(Some(cfg))
}

/// Deterministic Zipfian sampler backed by xorshift64 and precomputed CDF.
struct ZipfRng {
  state: u64,
  cdf: Vec<f64>,
}

impl ZipfRng {
  fn new(keys: usize, skew: f64) -> Self {
    let mut cdf = Vec::with_capacity(keys);
    let mut norm = 0.0_f64;
    for rank in 1..=keys {
      norm += 1.0 / (rank as f64).powf(skew);
      cdf.push(norm);
    }
    if norm > 0.0 {
      for slot in &mut cdf {
        *slot /= norm;
      }
    }
    if let Some(last) = cdf.last_mut() {
      *last = 1.0;
    }
    Self {
      state: RNG_SEED,
      cdf,
    }
  }

  fn next_u64(&mut self) -> u64 {
    let mut v = self.state;
    v ^= v << 13;
    v ^= v >> 7;
    v ^= v << 17;
    self.state = v;
    v
  }

  fn sample_key(&mut self) -> usize {
    let u = ((self.next_u64() >> 11) as f64) / ((1_u64 << 53) as f64);
    self
      .cdf
      .partition_point(|&b| b < u)
      .min(self.cdf.len().saturating_sub(1))
  }
}

/// Computes microsecond latency percentiles from nanosecond samples.
fn summarize_ns(samples: &mut [u64]) -> LatencySummary {
  if samples.is_empty() {
    return LatencySummary::default();
  }
  samples.sort_unstable();
  let n = samples.len();
  let sum: u128 = samples.iter().map(|&ns| u128::from(ns)).sum();
  let q = |p: usize, d: usize| {
    samples[(n * p).div_ceil(d).max(1).saturating_sub(1).min(n - 1)] as f64 / 1_000.0
  };
  LatencySummary {
    count: n as u64,
    mean_us: (sum as f64 / n as f64) / 1_000.0,
    p50_us: q(50, 100),
    p95_us: q(95, 100),
    p99_us: q(99, 100),
    p999_us: q(999, 1000),
    max_us: samples[n - 1] as f64 / 1_000.0,
  }
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
struct LatencySummary {
  count: u64,
  mean_us: f64,
  p50_us: f64,
  p95_us: f64,
  p99_us: f64,
  p999_us: f64,
  max_us: f64,
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
struct DirIo {
  total: u64,
  sst: u64,
  wal: u64,
  meta: u64,
  ops: u64,
}

impl DirIo {
  fn add(&mut self, key: &str, bytes: u64) {
    self.total = self.total.saturating_add(bytes);
    self.ops = self.ops.saturating_add(1);
    if key.contains("/sst/") {
      self.sst = self.sst.saturating_add(bytes);
    } else if key.contains("/wal/") {
      self.wal = self.wal.saturating_add(bytes);
    } else {
      self.meta = self.meta.saturating_add(bytes);
    }
  }
}

/// Per-core `!Send` `ObjStore` + `ObjStreamStore` decorator metering physical bytes.
#[derive(Clone)]
struct CountingObjStore<O> {
  inner: O,
  counters: Rc<RefCell<(DirIo, DirIo)>>,
}

impl<O> CountingObjStore<O> {
  fn new(inner: O) -> Self {
    Self {
      inner,
      counters: Rc::new(RefCell::new((DirIo::default(), DirIo::default()))),
    }
  }

  fn snapshot(&self) -> (DirIo, DirIo) {
    *self.counters.borrow()
  }

  fn r(&self, key: &str, bytes: usize) {
    self.counters.borrow_mut().0.add(key, bytes as u64);
  }

  fn w(&self, key: &str, bytes: u64) {
    self.counters.borrow_mut().1.add(key, bytes);
  }
}

impl<O: ObjStore> ObjStore for CountingObjStore<O> {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let meta = self.inner.put(key, data, cond).await?;
    self.w(key.as_str(), data.len() as u64);
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let obj = self.inner.get(key).await?;
    self.r(key.as_str(), obj.data.len());
    Ok(obj)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let buf = self.inner.range_read(key, range).await?;
    self.r(key.as_str(), buf.len());
    Ok(buf)
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    self.inner.open_read_session(key).await
  }

  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    let buf = self.inner.range_read_with_session(session, range).await?;
    self.r(session.key().as_str(), buf.len());
    Ok(buf)
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.inner.read_page(req).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  fn cluster_identity(&self) -> Option<[u8; 16]> {
    self.inner.cluster_identity()
  }

  fn max_stream_obj_bytes(&self) -> Option<u64> {
    self.inner.max_stream_obj_bytes()
  }
}

impl<O: ObjStreamStore> ObjStreamStore for CountingObjStore<O> {
  type PinnedFile = O::PinnedFile;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let key = init.key.as_str().to_owned();
    let meta = self.inner.put_stream(init, next_chunk).await?;
    self.w(&key, meta.size_byte);
    Ok(meta)
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    let key = req.key.as_str().to_owned();
    let bytes = self.inner.get_stream(req, on_chunk).await?;
    self.r(&key, usize::try_from(bytes).unwrap_or(usize::MAX));
    Ok(bytes)
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe<Self::PinnedFile>> {
    self.inner.probe_direct_transfer(key, range).await
  }
}

#[derive(Debug, Serialize)]
struct WriteRunStats {
  logical_write_bytes: u64,
  puts_executed: u64,
  tombstones_written: u64,
}

#[derive(Debug, Serialize)]
struct ReadRunStats {
  logical_read_bytes: u64,
  gets_executed: u64,
  get_hits: u64,
  scans_executed: u64,
  scan_rows: u64,
  get_latency_us: LatencySummary,
  scan_latency_us: LatencySummary,
}

#[derive(Debug, Serialize)]
struct KvAmpReport {
  benchmark: &'static str,
  config: CliConfig,
  logical_write_bytes: u64,
  logical_read_bytes: u64,
  physical_write_bytes: u64,
  physical_read_bytes: u64,
  write_amp: f64,
  read_amp: f64,
  read_phase_physical_read_bytes: u64,
  read_phase_read_amp: f64,
  write_detail: DirIo,
  read_detail: DirIo,
  compaction_jobs_committed: u64,
  compaction_worker_runs: u64,
  sst_count_after: usize,
  total_sst_bytes_after: u64,
  cache_hits: u64,
  cache_misses: u64,
  writes: WriteRunStats,
  reads: ReadRunStats,
}

fn format_key(mut idx: usize) -> Vec<u8> {
  let mut key = *b"kv_amp:0000000000000000";
  for pos in (7..key.len()).rev() {
    key[pos] = b'0' + (idx % 10) as u8;
    idx /= 10;
  }
  key.to_vec()
}

fn fill_payload(buf: &mut [u8], seq: u64) {
  let mut x = seq ^ RNG_SEED;
  for chunk in buf.chunks_mut(8) {
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    chunk.copy_from_slice(&x.to_le_bytes()[..chunk.len()]);
  }
}

struct BgCompactCtx {
  obj: BenchObj,
  shard_id: ShardId,
  engine: BenchEngine,
  policy: ShardCompactPolicy,
  gc_floor: Cell<u64>,
  committed: Cell<u64>,
  worker_runs: Cell<u64>,
  comp_store: CompactionsStore<BenchObj>,
}

async fn schedule_round(ctx: &BgCompactCtx) -> Result<bool, String> {
  let floor = (ctx.gc_floor.get() > 0).then(|| ctx.gc_floor.get());
  let rep = drive_shard_compaction_once_with_gc_floor(
    &ctx.obj,
    ctx.shard_id,
    &ctx.engine,
    ctx.policy,
    wall_clock_ms(),
    floor,
  )
  .await
  .map_err(|e| format!("compaction schedule: {e}"))?;
  ctx
    .committed
    .set(ctx.committed.get() + rep.committed_jobs as u64);
  Ok(rep.scheduled_job)
}

async fn compact_tick(ctx: &BgCompactCtx, worker_id: &str) -> Result<bool, String> {
  let pre = schedule_round(ctx).await?;
  let mut worker = CompactionWorker::new(
    ctx.comp_store.clone(),
    WorkerCfg {
      worker_id: Box::from(worker_id),
      bottommost_level: ctx.policy.sched.max_level,
      next_output_sst_id: ctx.engine.manifest_snapshot().next_sst_id + 1024,
    },
  );
  let mut worked = false;
  while let WorkerOutcome::Compacted { .. } = worker
    .run_once(wall_clock_ms())
    .await
    .map_err(|e| format!("compaction worker: {e}"))?
  {
    worked = true;
    ctx.worker_runs.set(ctx.worker_runs.get() + 1);
  }
  Ok(pre || worked || schedule_round(ctx).await?)
}

async fn run_writes(
  kv: &BenchStore,
  cfg: &CliConfig,
  rng: &mut ZipfRng,
  gc_floor: &Cell<u64>,
) -> Result<WriteRunStats, String> {
  let fence = [kv
    .shard_fence(b"kv_amp:0")
    .map_err(|e| format!("fence: {e}"))?];
  let mut logical_write_bytes = 0_u64;
  for start in (0..cfg.keys).step_by(64) {
    let end = (start + 64).min(cfg.keys);
    let mut batch = Vec::with_capacity(end - start);
    for idx in start..end {
      let key = format_key(idx);
      let mut val = vec![0_u8; cfg.value_bytes];
      fill_payload(&mut val, idx as u64 + 1);
      logical_write_bytes += (key.len() + val.len()) as u64;
      batch.push(WriteItem {
        key,
        op: WriteOp::Put(val),
        cond: WriteCond::None,
      });
    }
    let ts = kv
      .write_batch(&fence, &batch, None)
      .await
      .map_err(|e| format!("seed: {e}"))?;
    gc_floor.set(hlc_to_tso_u64(ts).map_err(|e| format!("tso: {e}"))?);
  }

  let (mut puts_executed, mut tombstones_written) = (0_u64, 0_u64);
  let mut payload = vec![0_u8; cfg.value_bytes];
  let mut delayed = gc_floor.get();
  let lag_stride = (cfg.ops / 4).max(1);
  for op_idx in 0..cfg.ops {
    let key = format_key(rng.sample_key());
    let draw = ((rng.next_u64() >> 11) as f64) / ((1_u64 << 53) as f64);
    let op = if draw < cfg.tombstone_ratio {
      tombstones_written += 1;
      logical_write_bytes += key.len() as u64;
      WriteOp::Delete
    } else {
      puts_executed += 1;
      fill_payload(&mut payload, (op_idx as u64).wrapping_add(0x1000_0001));
      logical_write_bytes += (key.len() + payload.len()) as u64;
      WriteOp::Put(payload.clone())
    };
    let item = WriteItem {
      key,
      op,
      cond: WriteCond::None,
    };
    let ts = kv
      .write_batch(&fence, &[item], None)
      .await
      .map_err(|e| format!("write: {e}"))?;
    let tso = hlc_to_tso_u64(ts).map_err(|e| format!("tso: {e}"))?;
    if op_idx % lag_stride == 0 {
      gc_floor.set(delayed);
      delayed = tso;
    }
  }
  Ok(WriteRunStats {
    logical_write_bytes,
    puts_executed,
    tombstones_written,
  })
}

async fn run_reads(
  kv: &BenchStore,
  cfg: &CliConfig,
  rng: &mut ZipfRng,
) -> Result<ReadRunStats, String> {
  let get_ops = cfg.ops.clamp(256, 8_192);
  let scan_ops = (cfg.ops / 8).clamp(64, 1_024);
  let (mut get_ns, mut scan_ns) = (Vec::with_capacity(get_ops), Vec::with_capacity(scan_ops));
  let (mut logical_read, mut get_hits, mut scan_rows) = (0_u64, 0_u64, 0_u64);

  for _ in 0..get_ops {
    let key = format_key(rng.sample_key());
    let begin = Instant::now();
    let val = kv
      .get(&key, None, None)
      .await
      .map_err(|e| format!("get: {e}"))?;
    get_ns.push(u64::try_from(begin.elapsed().as_nanos()).unwrap_or(u64::MAX));
    logical_read = logical_read.saturating_add(key.len() as u64);
    if let Some(bytes) = val {
      get_hits = get_hits.saturating_add(1);
      logical_read = logical_read.saturating_add(bytes.len() as u64);
    }
  }

  for _ in 0..scan_ops {
    let start_idx = (rng.next_u64() as usize) % cfg.keys;
    let end_idx = (start_idx + 32).min(cfg.keys);
    let range = KeyRange::forward(format_key(start_idx), format_key(end_idx), 32);
    let begin = Instant::now();
    let pairs = kv
      .scan(&range, None, None)
      .await
      .map_err(|e| format!("scan: {e}"))?;
    scan_ns.push(u64::try_from(begin.elapsed().as_nanos()).unwrap_or(u64::MAX));
    for pair in pairs {
      scan_rows = scan_rows.saturating_add(1);
      logical_read = logical_read.saturating_add((pair.key.len() + pair.val.len()) as u64);
    }
  }

  Ok(ReadRunStats {
    logical_read_bytes: logical_read,
    gets_executed: get_ops as u64,
    get_hits,
    scans_executed: scan_ops as u64,
    scan_rows,
    get_latency_us: summarize_ns(&mut get_ns),
    scan_latency_us: summarize_ns(&mut scan_ns),
  })
}

async fn run_bench_async(cfg: &CliConfig, root: &Path) -> Result<KvAmpReport, String> {
  let driver = try_current_driver().ok_or_else(|| String::from("missing active hio driver"))?;
  let obj = CountingObjStore::new(
    open_disk_obj(root.join("obj"))
      .await
      .map_err(|e| format!("disk obj: {e}"))?,
  );
  let region_byte = (4 * io_align() as u64).max(256 * 1024);
  let region = open_region_cache(driver, RegionCfg::new(root.join("cache"), 2, region_byte))
    .await
    .map_err(|e| format!("region cache: {e}"))?;
  let cache = HybridCache::try_with_cfg(HybridCfg::new(64 * 1024), region, HybridAdmit::default())
    .map_err(|e| format!("hybrid cache: {e}"))?;

  let shard_id = ShardId::new(0);
  let scope = scope_for_shard(shard_id);
  let lsm_cfg = LsmCfg {
    scope: Box::from(scope.as_str()),
    memtable_max_byte: 32 * 1024,
    wal_group_max_bytes: 8 * 1024,
    durability: DurabilityMode::AsyncBatch,
    ..LsmCfg::mvcc(shard_id.0, Epoch(1))
  };

  let engine = LsmEngine::open(lsm_cfg, obj.clone(), cache.clone())
    .await
    .map_err(|e| format!("lsm open: {e}"))?;
  let clock = HlcClock::system(DEFAULT_MAX_DRIFT_MS).map_err(|e| format!("clock: {e}"))?;
  let kv = LsmKvStore::new(clock, vec![engine.clone()], 1).map_err(|e| format!("kv store: {e}"))?;
  let mut comp_store = CompactionsStore::new(obj.clone(), scope)
    .with_shard(shard_id)
    .with_epoch(Epoch(1));
  comp_store
    .sync_epoch()
    .await
    .map_err(|e| format!("compaction epoch: {e}"))?;

  let bg_ctx = Rc::new(BgCompactCtx {
    obj: obj.clone(),
    shard_id,
    engine: engine.clone(),
    policy: ShardCompactPolicy {
      poll_ms: 5,
      lease_timeout_ms: 5_000,
      sched: SchedPolicy {
        l0_trigger_cnt: 3,
        level_base_byte: 64 * 1024,
        level_ratio: 4,
        tombstone_pct: 20,
        max_level: 4,
      },
      tier: TierPolicy {
        key_domain: FilterKeyDomain::UserKeyPrefix,
        ..TierPolicy::default()
      },
    },
    gc_floor: Cell::new(0),
    committed: Cell::new(0),
    worker_runs: Cell::new(0),
    comp_store,
  });

  let stop = Rc::new(Cell::new(false));
  let bg_handle = spawn_local({
    let (ctx, stop_c) = (Rc::clone(&bg_ctx), Rc::clone(&stop));
    async move {
      while !stop_c.get() {
        if ctx.engine.async_loss_window().frozen_layers > 0 {
          let _ = ctx.engine.flush().await;
        }
        let _ = compact_tick(&ctx, "kv-amp-bg-worker").await;
        sleep(Duration::from_millis(5)).await;
      }
    }
  });

  let mut rng = ZipfRng::new(cfg.keys, 0.99);
  let writes = run_writes(&kv, cfg, &mut rng, &bg_ctx.gc_floor).await?;
  stop.set(true);
  let _ = bg_handle.await;
  while engine
    .flush()
    .await
    .map_err(|e| format!("final flush: {e}"))?
    .is_some()
  {}
  for _ in 0..64 {
    if !compact_tick(&bg_ctx, "kv-amp-drain").await? {
      break;
    }
  }

  let (pre_read, _) = obj.snapshot();
  let reads = run_reads(&kv, cfg, &mut rng).await?;
  let (read_detail, write_detail) = obj.snapshot();
  let read_phase_bytes = read_detail.total.saturating_sub(pre_read.total);
  let manifest = engine.manifest_snapshot();
  let cache_stat = engine.cache_stat();
  engine
    .close()
    .await
    .map_err(|e| format!("close lsm: {e}"))?;
  cache
    .close()
    .await
    .map_err(|e| format!("close cache: {e}"))?;
  let ratio = |num: u64, den: u64| {
    if den == 0 {
      0.0
    } else {
      num as f64 / den as f64
    }
  };

  Ok(KvAmpReport {
    benchmark: "kv_amp",
    config: cfg.clone(),
    logical_write_bytes: writes.logical_write_bytes,
    logical_read_bytes: reads.logical_read_bytes,
    physical_write_bytes: write_detail.total,
    physical_read_bytes: read_detail.total,
    write_amp: ratio(write_detail.total, writes.logical_write_bytes),
    read_amp: ratio(read_detail.total, reads.logical_read_bytes),
    read_phase_physical_read_bytes: read_phase_bytes,
    read_phase_read_amp: ratio(read_phase_bytes, reads.logical_read_bytes),
    write_detail,
    read_detail,
    compaction_jobs_committed: bg_ctx.committed.get(),
    compaction_worker_runs: bg_ctx.worker_runs.get(),
    sst_count_after: manifest.sst_li.len(),
    total_sst_bytes_after: manifest.sst_li.iter().map(|s| s.size_byte).sum(),
    cache_hits: cache_stat.hits,
    cache_misses: cache_stat.misses,
    writes,
    reads,
  })
}

fn write_summary(report: &KvAmpReport) -> Result<(), String> {
  let mut out = BufWriter::new(io::stdout().lock());
  writeln!(
    out,
    "kv_amp keys={} ops={} tomb={:.2} val_b={} w_amp={:.3} r_amp={:.3} r_phase_amp={:.3}",
    report.config.keys,
    report.config.ops,
    report.config.tombstone_ratio,
    report.config.value_bytes,
    report.write_amp,
    report.read_amp,
    report.read_phase_read_amp
  )
  .map_err(|e| format!("stdout: {e}"))?;
  for (tag, lat) in [
    ("get", report.reads.get_latency_us),
    ("scan", report.reads.scan_latency_us),
  ] {
    writeln!(
      out,
      "{tag}_us(mean={:.2},p50={:.2},p95={:.2},p99={:.2},p999={:.2},max={:.2})",
      lat.mean_us, lat.p50_us, lat.p95_us, lat.p99_us, lat.p999_us, lat.max_us
    )
    .map_err(|e| format!("stdout: {e}"))?;
  }
  out.flush().map_err(|e| format!("stdout: {e}"))
}

fn real_main() -> Result<(), String> {
  let Some(cfg) = parse_cli()? else {
    let mut out = BufWriter::new(io::stdout().lock());
    out
      .write_all(USAGE.as_bytes())
      .map_err(|e| format!("stdout: {e}"))?;
    return out.flush().map_err(|e| format!("stdout: {e}"));
  };
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let temp_dir = env::temp_dir().join(format!("anydb-kv-amp-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&temp_dir);
  fs::create_dir_all(&temp_dir).map_err(|e| format!("create {}: {e}", temp_dir.display()))?;
  let rt = Runtime::new().map_err(|e| format!("hio runtime: {e}"))?;
  let run_res = rt.block_on(Box::pin(run_bench_async(&cfg, &temp_dir)));
  let _ = fs::remove_dir_all(&temp_dir);
  let report = run_res?;

  write_summary(&report)?;
  if let Some(path) = cfg.json_path.as_deref() {
    let json = to_string_pretty(&report).map_err(|e| format!("json: {e}"))?;
    fs::write(path, json.as_bytes()).map_err(|e| format!("write {path}: {e}"))?;
  }
  Ok(())
}

fn main() -> ExitCode {
  match real_main() {
    Ok(()) => ExitCode::SUCCESS,
    Err(msg) => {
      let mut err = BufWriter::new(io::stderr().lock());
      let _ = writeln!(err, "kv_amp: {msg}");
      let _ = err.flush();
      ExitCode::FAILURE
    }
  }
}
