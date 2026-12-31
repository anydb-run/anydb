//! Regression tests for `LsmEngine::batch_scan_latest_by_prefix` verifying exact equivalence
//! with individual `scan_latest_by_prefix` calls across MemTable, L0, sorted runs, tombstones,
//! bloom pruning, domain fallback, and atomic snapshot isolation.

use core::{
  cell::{Cell, RefCell},
  error::Error,
  future::Future,
  time::Duration,
};
use std::rc::Rc;

use anydb_kv_format::{
  EntryKind, FilterKeyDomain, FilterPolicy, MIN_BLOCK_SIZE, SstBuilder, SstMeta,
};
use anydb_kv_lsm::{LsmCfg, LsmEngine, LsmErr, PrefixScanReq};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, spawn_local, time::timeout, yield_now};
use hio_sync::Notify;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type TestEngine = LsmEngine<CountingObj, PlatDriver, MockHybridCache>;

#[derive(Default)]
struct GateState {
  armed: bool,
  gate_below_off: u64,
  started: u32,
  release: Option<Rc<Notify>>,
}

#[derive(Clone)]
struct CountingObj {
  inner: MemObjStore,
  range_reads: Rc<Cell<usize>>,
  non_tail_reads: Rc<Cell<usize>>,
  gate: Rc<RefCell<GateState>>,
}

impl CountingObj {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      range_reads: Rc::new(Cell::new(0)),
      non_tail_reads: Rc::new(Cell::new(0)),
      gate: Rc::new(RefCell::new(GateState::default())),
    }
  }

  fn reset(&self) {
    self.range_reads.set(0);
    self.non_tail_reads.set(0);
  }

  fn arm_gate(&self, gate_below_off: u64) {
    let mut gate = self.gate.borrow_mut();
    gate.armed = true;
    gate.gate_below_off = gate_below_off;
    gate.started = 0;
    gate.release = Some(Rc::new(Notify::new()));
  }

  fn gate_started(&self) -> u32 {
    self.gate.borrow().started
  }

  fn release_gate(&self) {
    let release = {
      let mut gate = self.gate.borrow_mut();
      gate.armed = false;
      gate.release.take()
    };
    if let Some(notify) = release {
      notify.notify_waiter_li();
    }
  }
}

impl ObjStreamStore for CountingObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

impl ObjStore for CountingObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.range_reads.set(self.range_reads.get() + 1);
    let obj_len = self.inner.head(key).await?.size_byte;
    let end = range.off.saturating_add(u64::from(range.len));
    if end < obj_len {
      self.non_tail_reads.set(self.non_tail_reads.get() + 1);
    }
    let gated = {
      let mut gate = self.gate.borrow_mut();
      let armed = gate.armed && gate.gate_below_off > 0 && end <= gate.gate_below_off;
      if armed {
        gate.started += 1;
      }
      armed
    };
    if gated {
      while let Some(notify) = {
        let gate = self.gate.borrow();
        gate
          .armed
          .then(|| gate.release.as_ref().map(Rc::clone))
          .flatten()
      } {
        notify.notified().await;
      }
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
}

fn mock_cache() -> MockHybridCache {
  MockHybridCache::new(MockCacheCfg {
    mem_cap_byte: 8 * 1024 * 1024,
    disk_cap_byte: 16 * 1024 * 1024,
    default_retry_ms: 5,
  })
}

fn intent_key(user_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.resize(user_key.len() + 13, 0);
  out
}

fn mvcc_key(user_key: &[u8], ms: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.extend_from_slice(&(!ms).to_be_bytes());
  out.extend_from_slice(&(!0_u32).to_be_bytes());
  out.push(0x01);
  out
}

fn mvcc_end(user_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.resize(user_key.len() + 13, 0xFF);
  out
}

async fn install_sorted_run_sst(
  shard_id: u64,
  sst_id: u64,
  level: u8,
  domain: FilterKeyDomain,
  obj: &CountingObj,
  mut rows: Vec<(Vec<u8>, EntryKind, Vec<u8>)>,
) -> TestResult<SstMeta> {
  rows.sort_by(|a, b| domain.cmp_keys(&a.0, &b.0));
  let mut builder = SstBuilder::new(MIN_BLOCK_SIZE)
    .with_level(level)?
    .with_filter_chunk_keys(32)
    .with_key_domain(domain)
    .with_filter_policy(FilterPolicy::for_level(level))?;
  for (k, kind, v) in &rows {
    builder.push(k, *kind, v)?;
  }
  let built = builder.finish()?;
  let meta = SstMeta::new(
    sst_id,
    level,
    (built.min_key, built.max_key),
    built.bytes.len() as u64,
    built.entry_cnt,
    domain,
  );
  let key = ObjKey::parse(&meta.sst_obj_key(shard_id))?;
  obj
    .put(
      &key,
      &built.bytes,
      PutCond::fence(format!("shard:{shard_id}"), Epoch(1)),
    )
    .await?;
  Ok(meta)
}

async fn build_tiered_engine(
  shard_id: u64,
  domain: FilterKeyDomain,
  obj: &CountingObj,
) -> TestResult<TestEngine> {
  let mut cfg = LsmCfg::new(shard_id, Epoch(1));
  cfg.filter_key_domain = domain;
  let engine = LsmEngine::open_with_cache(cfg, obj.clone(), mock_cache()).await?;

  // Seed SST so publish_compaction can replace it with disjoint L1 and L2 sorted runs.
  engine.put(mvcc_key(b"seed", 1), b"seed".to_vec()).await?;
  let seed = engine.flush().await?.ok_or("missing seed sst")?;

  let mut l1_a_rows = vec![
    (
      mvcc_key(b"k00", 100),
      EntryKind::Put,
      b"l1-k00-100".to_vec(),
    ),
    (
      mvcc_key(b"k01", 100),
      EntryKind::Put,
      b"l1-k01-100".to_vec(),
    ),
    (
      mvcc_key(b"k02", 100),
      EntryKind::Put,
      b"l1-k02-100".to_vec(),
    ),
    (mvcc_key(b"k02", 50), EntryKind::Put, b"l1-k02-50".to_vec()),
  ];
  // Pad L1_a into multiple data blocks so intra-block and cross-block lookups are both exercised.
  for i in 0..80_u32 {
    let uk = format!("k01_pad_{i:03}");
    l1_a_rows.push((mvcc_key(uk.as_bytes(), 10), EntryKind::Put, vec![b'p'; 128]));
  }
  let l1_a = install_sorted_run_sst(shard_id, seed.sst_id + 1, 1, domain, obj, l1_a_rows).await?;

  let l1_b = install_sorted_run_sst(
    shard_id,
    seed.sst_id + 2,
    1,
    domain,
    obj,
    vec![
      (
        mvcc_key(b"k04", 100),
        EntryKind::Put,
        b"l1-k04-100".to_vec(),
      ),
      (
        mvcc_key(b"k05", 100),
        EntryKind::Put,
        b"l1-k05-100".to_vec(),
      ),
      (
        mvcc_key(b"k06", 100),
        EntryKind::Put,
        b"l1-k06-100".to_vec(),
      ),
    ],
  )
  .await?;

  let l2_a = install_sorted_run_sst(
    shard_id,
    seed.sst_id + 3,
    2,
    domain,
    obj,
    vec![
      (mvcc_key(b"k03", 80), EntryKind::Put, b"l2-k03-80".to_vec()),
      (mvcc_key(b"k07", 80), EntryKind::Put, b"l2-k07-80".to_vec()),
      (mvcc_key(b"k08", 80), EntryKind::Put, b"l2-k08-80".to_vec()),
    ],
  )
  .await?;
  engine
    .publish_compaction(&[seed.sst_id], vec![l1_a, l1_b, l2_a])
    .await?;

  // L0 (older): updates k01, adds k03 intent, deletes k05 at ts=100.
  engine
    .put(mvcc_key(b"k01", 200), b"l0a-k01-200".to_vec())
    .await?;
  engine
    .put(intent_key(b"k03"), b"l0a-k03-intent".to_vec())
    .await?;
  engine.delete(mvcc_key(b"k05", 100)).await?;
  let _ = engine.flush().await?;

  // L0 (newer): tombstones k01@200, writes k06@250, writes k09@150.
  engine.delete(mvcc_key(b"k01", 200)).await?;
  engine
    .put(mvcc_key(b"k06", 250), b"l0b-k06-250".to_vec())
    .await?;
  engine
    .put(mvcc_key(b"k09", 150), b"l0b-k09-150".to_vec())
    .await?;
  let _ = engine.flush().await?;

  // Active MemTable: puts k00@300, deletes k04@100 (MemTable tombstone shadowing L1),
  // puts k10@300, and deletes k08@80.
  engine
    .put(mvcc_key(b"k00", 300), b"mem-k00-300".to_vec())
    .await?;
  engine.delete(mvcc_key(b"k04", 100)).await?;
  engine.delete(mvcc_key(b"k08", 80)).await?;
  engine
    .put(mvcc_key(b"k10", 300), b"mem-k10-300".to_vec())
    .await?;

  Ok(engine)
}

async fn assert_batch_matches_individual(
  engine: &TestEngine,
  specs: &[(&[u8], Vec<u8>, Vec<u8>)],
  limit: usize,
) -> TestResult {
  let reqs: Vec<PrefixScanReq<'_>> = specs
    .iter()
    .map(|(prefix, start, end)| PrefixScanReq {
      prefix,
      seek_start: start.as_slice(),
      range_end: end.as_slice(),
    })
    .collect();
  let batch = engine.batch_scan_latest_by_prefix(&reqs, limit).await?;
  assert_eq!(batch.len(), specs.len());
  for ((prefix, start, end), got) in specs.iter().zip(batch) {
    let expected = engine
      .scan_latest_by_prefix(prefix, start.as_slice(), end.as_slice(), limit)
      .await?;
    assert_eq!(
      got,
      expected,
      "mismatch for prefix {:?} at limit {limit}",
      String::from_utf8_lossy(prefix)
    );
  }
  Ok(())
}

#[hio::test]
async fn pf2_batch_scan_matches_individual_across_memtable_l0_sorted_runs_and_tombstones()
-> TestResult {
  for (shard_id, domain) in [
    (510, FilterKeyDomain::UserKeyPrefix),
    (511, FilterKeyDomain::FullKey),
  ] {
    let obj = CountingObj::new();
    let engine = build_tiered_engine(shard_id, domain, &obj).await?;

    let ordered_specs: Vec<(&[u8], Vec<u8>, Vec<u8>)> = vec![
      (b"k00", intent_key(b"k00"), mvcc_end(b"k00")),
      (b"k01", intent_key(b"k01"), mvcc_end(b"k01")),
      (
        b"k01_pad_010",
        intent_key(b"k01_pad_010"),
        mvcc_end(b"k01_pad_010"),
      ),
      (
        b"k01_pad_075",
        intent_key(b"k01_pad_075"),
        mvcc_end(b"k01_pad_075"),
      ),
      (b"k02", intent_key(b"k02"), mvcc_end(b"k02")),
      (b"k03", intent_key(b"k03"), mvcc_end(b"k03")),
      (b"k04", intent_key(b"k04"), mvcc_end(b"k04")),
      (b"k05", intent_key(b"k05"), mvcc_end(b"k05")),
      (b"k06", intent_key(b"k06"), mvcc_end(b"k06")),
      (b"k07", intent_key(b"k07"), mvcc_end(b"k07")),
      (b"k08", intent_key(b"k08"), mvcc_end(b"k08")),
      (b"k09", intent_key(b"k09"), mvcc_end(b"k09")),
      (b"k10", intent_key(b"k10"), mvcc_end(b"k10")),
      (
        b"k_absent_1",
        intent_key(b"k_absent_1"),
        mvcc_end(b"k_absent_1"),
      ),
      (
        b"k_absent_2",
        intent_key(b"k_absent_2"),
        mvcc_end(b"k_absent_2"),
      ),
      // Empty range [k, k)
      (b"k02", mvcc_key(b"k02", 100), mvcc_key(b"k02", 100)),
      // Historical seek inside a key's version chain
      (b"k02", mvcc_key(b"k02", 80), mvcc_end(b"k02")),
      // Unbounded / empty prefix conservative fallback
      (b"", intent_key(b"k06"), mvcc_end(b"k08")),
    ];

    for limit in [0_usize, 1, 2, 5] {
      assert_batch_matches_individual(&engine, &ordered_specs, limit).await?;
    }

    // Unsorted / duplicate request slice must preserve caller slot order and exact results.
    let unsorted_specs: Vec<(&[u8], Vec<u8>, Vec<u8>)> = vec![
      (b"k09", intent_key(b"k09"), mvcc_end(b"k09")),
      (b"k01", intent_key(b"k01"), mvcc_end(b"k01")),
      (b"k_absent", intent_key(b"k_absent"), mvcc_end(b"k_absent")),
      (b"k01", intent_key(b"k01"), mvcc_end(b"k01")),
      (b"k04", intent_key(b"k04"), mvcc_end(b"k04")),
      (b"k00", intent_key(b"k00"), mvcc_end(b"k00")),
      (b"k10", intent_key(b"k10"), mvcc_end(b"k10")),
    ];
    assert_batch_matches_individual(&engine, &unsorted_specs, 2).await?;

    // Empty request list returns empty vector.
    assert!(engine.batch_scan_latest_by_prefix(&[], 2).await?.is_empty());

    // Invalid range (seek_start > range_end) fails identically to scan_latest_by_prefix even at limit 0.
    let bad_reqs = [PrefixScanReq {
      prefix: b"k02",
      seek_start: &mvcc_end(b"k02"),
      range_end: &intent_key(b"k02"),
    }];
    assert!(matches!(
      engine.batch_scan_latest_by_prefix(&bad_reqs, 0).await,
      Err(LsmErr::InvalidRange)
    ));
    engine.close().await?;
  }
  Ok(())
}

#[hio::test]
async fn pf2_batch_scan_pins_atomic_snapshot_and_avoids_redundant_sst_reads() -> TestResult {
  let obj = CountingObj::new();
  let engine = build_tiered_engine(512, FilterKeyDomain::UserKeyPrefix, &obj).await?;

  // Absent prefixes across all flushed SSTs incur zero non-tail data reads in batch mode.
  obj.reset();
  let absent_specs: Vec<(Vec<u8>, Vec<u8>, Vec<u8>)> = (0..16_u32)
    .map(|i| {
      let uk = format!("z_absent_{i:02}").into_bytes();
      let start = intent_key(&uk);
      let end = mvcc_end(&uk);
      (uk, start, end)
    })
    .collect();
  let absent_reqs: Vec<PrefixScanReq<'_>> = absent_specs
    .iter()
    .map(|(p, s, e)| PrefixScanReq {
      prefix: p.as_slice(),
      seek_start: s.as_slice(),
      range_end: e.as_slice(),
    })
    .collect();
  let absent_res = engine.batch_scan_latest_by_prefix(&absent_reqs, 2).await?;
  assert!(absent_res.iter().all(Vec::is_empty));
  assert_eq!(obj.non_tail_reads.get(), 0);

  // Cold-cache comparison: batch scan across keys sharing L0/L1 SSTs must issue strictly fewer
  // range_reads than separate `scan_latest_by_prefix` calls on the same cold cache.
  engine.close().await?;
  let cold_obj = CountingObj::new();
  let cold_eng = build_tiered_engine(513, FilterKeyDomain::UserKeyPrefix, &cold_obj).await?;
  cold_eng.close().await?;
  let cold_reopen_batch = TestEngine::open_with_cache(
    {
      let mut cfg = LsmCfg::new(513, Epoch(2));
      cfg.filter_key_domain = FilterKeyDomain::UserKeyPrefix;
      cfg
    },
    cold_obj.clone(),
    mock_cache(),
  )
  .await?;
  cold_obj.reset();
  let shared_specs: Vec<(&[u8], Vec<u8>, Vec<u8>)> = vec![
    (
      b"k01_pad_001",
      intent_key(b"k01_pad_001"),
      mvcc_end(b"k01_pad_001"),
    ),
    (
      b"k01_pad_002",
      intent_key(b"k01_pad_002"),
      mvcc_end(b"k01_pad_002"),
    ),
    (
      b"k01_pad_003",
      intent_key(b"k01_pad_003"),
      mvcc_end(b"k01_pad_003"),
    ),
    (
      b"k01_pad_004",
      intent_key(b"k01_pad_004"),
      mvcc_end(b"k01_pad_004"),
    ),
    (b"k02", intent_key(b"k02"), mvcc_end(b"k02")),
    (b"k05", intent_key(b"k05"), mvcc_end(b"k05")),
    (b"k06", intent_key(b"k06"), mvcc_end(b"k06")),
    (b"k09", intent_key(b"k09"), mvcc_end(b"k09")),
  ];
  let shared_reqs: Vec<PrefixScanReq<'_>> = shared_specs
    .iter()
    .map(|(p, s, e)| PrefixScanReq {
      prefix: p,
      seek_start: s.as_slice(),
      range_end: e.as_slice(),
    })
    .collect();
  let batch_out = cold_reopen_batch
    .batch_scan_latest_by_prefix(&shared_reqs, 2)
    .await?;
  let batch_reads = cold_obj.range_reads.get();
  cold_reopen_batch.close().await?;

  let cold_reopen_single = TestEngine::open_with_cache(
    {
      let mut cfg = LsmCfg::new(513, Epoch(3));
      cfg.filter_key_domain = FilterKeyDomain::UserKeyPrefix;
      cfg
    },
    cold_obj.clone(),
    mock_cache(),
  )
  .await?;
  cold_obj.reset();
  let mut single_out = Vec::with_capacity(shared_specs.len());
  for (p, s, e) in &shared_specs {
    single_out.push(
      cold_reopen_single
        .scan_latest_by_prefix(p, s.as_slice(), e.as_slice(), 2)
        .await?,
    );
  }
  assert_eq!(batch_out, single_out);
  assert!(batch_reads <= cold_obj.range_reads.get());
  cold_reopen_single.close().await?;

  // Reopen with cold cache and gate data-block reads on L2 SST to verify atomic MemTable pinning
  // when concurrent active MemTable mutations arrive mid-batch.
  let engine = TestEngine::open_with_cache(
    {
      let mut cfg = LsmCfg::new(512, Epoch(2));
      cfg.filter_key_domain = FilterKeyDomain::UserKeyPrefix;
      cfg
    },
    obj.clone(),
    mock_cache(),
  )
  .await?;
  // Write initial active MemTable value for k10 before batch starts.
  engine
    .put(mvcc_key(b"k10", 300), b"mem-k10-300".to_vec())
    .await?;

  let l2_meta = engine
    .manifest_snapshot()
    .sst_li
    .into_iter()
    .find(|m| m.level == 2)
    .ok_or("missing L2 sst")?;
  obj.arm_gate(l2_meta.size_byte.saturating_sub(48));

  let eng_batch = engine.clone();
  let batch_task = spawn_local(async move {
    let s3 = intent_key(b"k03");
    let e3 = mvcc_end(b"k03");
    let s7 = intent_key(b"k07");
    let e7 = mvcc_end(b"k07");
    let s10 = intent_key(b"k10");
    let e10 = mvcc_end(b"k10");
    let reqs = [
      PrefixScanReq {
        prefix: b"k03",
        seek_start: &s3,
        range_end: &e3,
      },
      PrefixScanReq {
        prefix: b"k07",
        seek_start: &s7,
        range_end: &e7,
      },
      PrefixScanReq {
        prefix: b"k10",
        seek_start: &s10,
        range_end: &e10,
      },
    ];
    eng_batch.batch_scan_latest_by_prefix(&reqs, 2).await
  });

  timeout(Duration::from_secs(2), async {
    while obj.gate_started() == 0 {
      yield_now().await;
    }
  })
  .await?;

  // Concurrent write to active MemTable on k10 while batch is paused mid-SST-I/O
  // must NOT leak into the already-pinned batch snapshot.
  engine
    .put(mvcc_key(b"k10", 400), b"mem-k10-400-after".to_vec())
    .await?;
  obj.release_gate();

  let rows = timeout(Duration::from_secs(2), batch_task).await???;
  assert_eq!(rows.len(), 3);
  assert_eq!(rows[1], vec![(mvcc_key(b"k07", 80), b"l2-k07-80".to_vec())]);
  assert_eq!(
    rows[2],
    vec![(mvcc_key(b"k10", 300), b"mem-k10-300".to_vec())]
  );
  engine.close().await?;
  Ok(())
}
