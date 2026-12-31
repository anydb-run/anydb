//! GV1_47 regression tests for range-only SST metadata, streaming usage sweep, and idle backoff.

use core::{cell::Cell, future::Future, time::Duration};
use std::rc::Rc;

use anydb_kv_compact_worker::bottommost_usage_key;
use anydb_kv_format::SST_TAIL_PREFETCH_BYTES;
use anydb_kv_shard::{HotCfg, LeaseAuthority, RemoteLeaseClient, ShardAuthView, ShardMgr};
use anydb_net::Shutdown;
use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi};
use anydb_spi_compact::CompactionJob;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStreamStore, PutCond,
  RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{DeadlineMs, JobId, NodeId};
use anydb_srv::{
  config::{self, FileCfg},
  server::node_kv::{spawn_shard_compact_loop, sweep_expired_usage_reports},
};
use hio::time::sleep;

use super::*;

#[derive(Clone, Default)]
struct CountingObj {
  inner: MemObjStore,
  sst_get_cnt: Rc<Cell<usize>>,
  sst_range_cnt: Rc<Cell<usize>>,
  sst_range_bytes: Rc<Cell<usize>>,
  any_get_cnt: Rc<Cell<usize>>,
}

impl CountingObj {
  fn reset(&self) {
    self.sst_get_cnt.set(0);
    self.sst_range_cnt.set(0);
    self.sst_range_bytes.set(0);
    self.any_get_cnt.set(0);
  }
}

impl ObjStore for CountingObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.any_get_cnt.set(self.any_get_cnt.get() + 1);
    if key.as_str().contains("/sst/") {
      self.sst_get_cnt.set(self.sst_get_cnt.get() + 1);
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let data = self.inner.range_read(key, range).await?;
    if key.as_str().contains("/sst/") {
      self.sst_range_cnt.set(self.sst_range_cnt.get() + 1);
      self
        .sst_range_bytes
        .set(self.sst_range_bytes.get() + data.len());
    }
    Ok(data)
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn read_page(
    &self,
    req: anydb_spi_obj::ReadPageReq<'_>,
  ) -> ObjResult<anydb_spi_obj::ReadPage> {
    self.inner.read_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for CountingObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F: FnMut() -> Fut, Fut: Future<Output = ObjResult<Option<Vec<u8>>>>>(
    &self,
    init: StreamPutInit,
    next_chunk: F,
  ) -> ObjResult<ObjMeta> {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F: FnMut(Vec<u8>) -> Fut, Fut: Future<Output = ObjResult<()>>>(
    &self,
    req: StreamGetReq,
    on_chunk: F,
  ) -> ObjResult<u64> {
    self.inner.get_stream(req, on_chunk).await
  }
}

#[derive(Clone)]
pub(super) struct SimpleLeaseAuth {
  clock_ms: Rc<Cell<u64>>,
  fenced_epoch: Rc<Cell<Epoch>>,
  serviceable: Rc<Cell<Option<LeaseGrant>>>,
  seq: Rc<Cell<u64>>,
}

impl SimpleLeaseAuth {
  pub(super) fn new(clock_ms: Rc<Cell<u64>>) -> Self {
    Self {
      clock_ms,
      fenced_epoch: Rc::new(Cell::new(Epoch(0))),
      serviceable: Rc::new(Cell::new(None)),
      seq: Rc::new(Cell::new(0)),
    }
  }

  fn stale_epoch(&self, epoch: Epoch) -> DriverErr {
    DriverErr::StaleEpoch {
      expected: self.fenced_epoch.get(),
      actual: epoch,
    }
  }

  fn lease_grant(&self, shard: ShardId, owner: NodeId, epoch: Epoch, ttl_ms: u64) -> LeaseGrant {
    LeaseGrant {
      shard,
      owner,
      epoch,
      expire_ms: DeadlineMs(self.clock_ms.get().saturating_add(ttl_ms)),
    }
  }
}

impl LeaseAuthority for SimpleLeaseAuth {
  async fn begin_handoff(&mut self, shard: ShardId, owner: NodeId) -> DriverResult<LeaseGrant> {
    let epoch = Epoch(self.fenced_epoch.get().0.saturating_add(1));
    self.fenced_epoch.set(epoch);
    self.serviceable.set(None);
    self.seq.set(0);
    let mut grant = self.lease_grant(shard, owner, epoch, 0);
    grant.expire_ms = DeadlineMs(0);
    Ok(grant)
  }

  async fn publish(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    ttl_ms: u64,
  ) -> DriverResult<LeaseGrant> {
    if self.fenced_epoch.get() != epoch {
      return Err(self.stale_epoch(epoch));
    }
    self.seq.set(self.seq.get().saturating_add(1));
    let grant = self.lease_grant(shard, owner, epoch, ttl_ms);
    self.serviceable.set(Some(grant));
    Ok(grant)
  }

  async fn renew(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    prev_gen: u64,
    ttl_ms: u64,
  ) -> DriverResult<LeaseGrant> {
    if self.fenced_epoch.get() != epoch || self.seq.get() != prev_gen {
      return Err(self.stale_epoch(epoch));
    }
    self.seq.set(self.seq.get().saturating_add(1));
    let grant = self.lease_grant(shard, owner, epoch, ttl_ms);
    self.serviceable.set(Some(grant));
    Ok(grant)
  }

  async fn revoke(
    &mut self,
    _shard: ShardId,
    _owner: NodeId,
    epoch: Epoch,
    seq: u64,
  ) -> DriverResult<()> {
    if self.fenced_epoch.get() != epoch || self.seq.get() != seq {
      return Err(self.stale_epoch(epoch));
    }
    self.serviceable.set(None);
    Ok(())
  }

  async fn sync_view(&self, _shard: ShardId) -> DriverResult<Option<(ShardAuthView, u64)>> {
    let fenced_epoch = self.fenced_epoch.get();
    if fenced_epoch.0 == 0 {
      return Ok(None);
    }
    Ok(Some((
      ShardAuthView {
        fenced_epoch,
        serviceable: self.serviceable.get(),
      },
      self.seq.get(),
    )))
  }
}

// Deterministic splitmix64 payload that resists block compression.
fn incompressible_payload(batch: u8, idx: u16, len: usize) -> Vec<u8> {
  let mut state = ((batch as u64) << 40) ^ ((idx as u64) << 8) ^ 0xD1B5_4A32_D192_ED03;
  let mut out = Vec::with_capacity(len.next_multiple_of(8));
  while out.len() < len {
    state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    out.extend_from_slice(&z.to_le_bytes());
  }
  out.truncate(len);
  out
}

#[test]
fn gv1_47_inspect_output_sst_meta_uses_range_read_without_full_get() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = CountingObj::default();
    let shard_id = ShardId(147);
    let scope = scope_for_shard(shard_id);
    let mut lsm_cfg = LsmCfg::new(shard_id.0, Epoch(1));
    lsm_cfg.block_size_byte = 4 * 1024;
    let engine: LsmEngine<_, hio::PlatDriver, _> =
      LsmEngine::open_with_cache(lsm_cfg, obj.clone(), PassThroughCache).await?;

    // Write > 100 KiB across 3 L0 SSTs so compacted L1 SST exceeds SST_TAIL_PREFETCH_BYTES (64 KiB).
    for batch in 0..3_u8 {
      for idx in 0..80_u16 {
        let key = format!("gv1-47-k-{:04}", u16::from(batch) * 80 + idx).into_bytes();
        let val = incompressible_payload(batch, idx, 512);
        engine.put(key, val.clone()).await?;
      }
      engine.flush().await?.ok_or("missing flushed L0 SST")?;
    }

    let policy = test_policy();
    let now_ms = 5_000_000_u64;
    let sched_rep = drive_shard_compaction_once(&obj, shard_id, &engine, policy, now_ms).await?;
    assert!(sched_rep.scheduled_job);

    let store = CompactionsStore::new(obj.clone(), scope.as_str())
      .with_shard(shard_id)
      .with_epoch(Epoch(1));
    let mut worker = CompactionWorker::new(
      store,
      WorkerCfg {
        worker_id: Box::from("gv1-47-range-worker"),
        bottommost_level: 1,
        next_output_sst_id: 1,
      },
    );
    let WorkerOutcome::Compacted { output_sst_id, .. } = worker.run_once(now_ms + 10).await? else {
      return Err("expected compacted output SST".into());
    };

    obj.reset();
    let commit_rep =
      drive_shard_compaction_once(&obj, shard_id, &engine, policy, now_ms + 20).await?;
    assert_eq!(commit_rep.committed_jobs, 1);
    assert_eq!(
      obj.sst_get_cnt.get(),
      0,
      "inspect_output_sst_meta must not download full SST via obj.get"
    );
    assert!(
      obj.sst_range_cnt.get() > 0,
      "inspect_output_sst_meta must read SST footer and boundary blocks via range_read"
    );

    let snap = engine.manifest_snapshot();
    assert_eq!(snap.sst_li.len(), 1);
    let meta = &snap.sst_li[0];
    assert!(meta.size_byte > SST_TAIL_PREFETCH_BYTES as u64);
    assert!(
      (obj.sst_range_bytes.get() as u64) < meta.size_byte,
      "range_read bytes ({}) must remain strictly smaller than full SST ({})",
      obj.sst_range_bytes.get(),
      meta.size_byte
    );
    assert_eq!(meta.sst_id, output_sst_id.0);
    assert_eq!(meta.min_key, b"gv1-47-k-0000");
    assert_eq!(meta.max_key, b"gv1-47-k-0239");
    assert_eq!(meta.entry_cnt, 240);
    Ok(())
  }))
}

#[test]
fn gv1_47_sweep_expired_usage_reports_streams_multi_page_bounded() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let shard_id = ShardId(148);
    let scope = scope_for_shard(shard_id);
    let store = CompactionsStore::new(obj.clone(), scope.clone())
      .with_shard(shard_id)
      .with_epoch(Epoch(1));

    // Seed 300 reports (> USAGE_LIST_LIMIT 256) so sweeping spans multiple pages.
    for id in 1..=300_u64 {
      let key = bottommost_usage_key(&scope, JobId::new(id).ok_or("job id")?)?;
      obj.put(&key, b"AUSG-stream", PutCond::if_absent()).await?;
    }

    let active = [CompactionJob {
      id: JobId::new(42).ok_or("job id")?,
      shard: shard_id,
      input_sst_li: Vec::new(),
      output_sst_li: Vec::new(),
      target_level: 1,
      state: CompactionJobState::Running,
      worker_id: None,
      epoch: Epoch(1),
      manifest_ver: 0,
      published_manifest_ver: None,
      heartbeat_ms: 0,
      err_msg: None,
    }];

    let deleted = sweep_expired_usage_reports(&store, &active, 2).await?;
    assert_eq!(deleted, 297);
    assert_eq!(sweep_expired_usage_reports(&store, &active, 2).await?, 0);

    let prefix = format!("compactions/{scope}/usage/");
    let page = obj.list_page(&ListPageReq::prefix(&prefix, 64)).await?;
    let mut left_ids: Vec<u64> = page
      .item_li
      .iter()
      .filter_map(|item| {
        item
          .key
          .as_str()
          .strip_prefix(&prefix)?
          .strip_suffix(".ausg")?
          .parse()
          .ok()
      })
      .collect();
    left_ids.sort_unstable();
    assert_eq!(left_ids, vec![42, 299, 300]);
    Ok(())
  }))
}

#[test]
fn gv1_47_idle_compact_poller_eliminates_10ms_get_storm() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = CountingObj::default();
    let clock = Rc::new(Cell::new(10_000_u64));
    let mgr: Rc<ShardMgr<CountingObj, hio::PlatDriver, PassThroughCache>> = Rc::new(
      ShardMgr::new_with_cache(
        NodeId(1),
        60_000,
        obj.clone(),
        PassThroughCache,
        HotCfg::default(),
      )?
      .with_clock_ms(Rc::clone(&clock)),
    );
    let auth = SimpleLeaseAuth::new(Rc::clone(&clock));
    let mut client = RemoteLeaseClient::new(Rc::clone(&mgr), auth);
    let shard_id = ShardId(149);
    let _ = client.acquire(shard_id).await?;

    let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
    let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
    cfg.node.compact_poll_ms = 10;

    obj.reset();
    let stop = Shutdown::new();
    let handle = spawn_shard_compact_loop(&cfg, obj.clone(), Rc::clone(&mgr), &stop)?;
    sleep(Duration::from_millis(200)).await;
    stop.trigger();
    let _ = handle.await;

    // Without idle fingerprint skip + ExpBackoff, 200ms / 10ms = ~20 rounds * 3 GETs = ~60 GETs.
    let gets = obj.any_get_cnt.get();
    assert!(
      gets <= 6,
      "idle shard poller issued {gets} GETs in 200ms; expected <= 6"
    );
    Ok(())
  }))
}
