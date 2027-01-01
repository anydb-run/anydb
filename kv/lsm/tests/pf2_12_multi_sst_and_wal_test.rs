//! PF2_12 T3 tests: L0 multi-SST atomic splitting, single-entry fail-closed bounds,
//! MVCC `UserKeyPrefix` grouping, and WAL large/small segment splitting under 1 MiB `DiskObjStore` limits.

use core::{
  cell::RefCell,
  error::Error,
  future::{Future, pending},
  pin::pin,
  task::{Context, Waker},
};
use std::{collections::BTreeMap, rc::Rc};

use anydb_kv_format::{
  CodecKind, EntryKind, FilterKeyDomain, FormatErr, SstBuilder, SstMeta, WalOp,
  mvcc_user_key_split, shard_sst_key, wal_prefix,
};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjData, ObjErr, ObjKey,
  ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Engine = LsmEngine<SegBoundedObjStore, PlatDriver, MockHybridCache>;

const ONE_MIB_DISK_CAP: u64 = 982_785;

#[derive(Default)]
struct BoundedState {
  stream_cap: Option<u64>,
  sst_stream_calls: usize,
  fail_sst_on_call: Option<usize>,
  pause_next_sst: bool,
  commit_then_fail_wal_idx: Option<usize>,
  wal_put_sizes: Vec<usize>,
  sst_stream_sizes: Vec<u64>,
  manifest_edit_puts: usize,
}

#[derive(Clone)]
struct SegBoundedObjStore {
  inner: MemObjStore,
  state: Rc<RefCell<BoundedState>>,
}

impl SegBoundedObjStore {
  fn with_cap(stream_cap: Option<u64>) -> Self {
    Self {
      inner: MemObjStore::new(),
      state: Rc::new(RefCell::new(BoundedState {
        stream_cap,
        ..BoundedState::default()
      })),
    }
  }
}

impl ObjStore for SegBoundedObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if data.len() > MAX_SMALL_OBJ_BYTE {
      return Err(ObjErr::PayloadTooLarge {
        limit: MAX_SMALL_OBJ_BYTE,
        actual: data.len(),
      });
    }
    let key_str = key.as_str();
    let is_wal = key_str.contains("/wal/");
    let is_manifest = key_str.contains("/manifest");
    if !is_manifest
      && let Some(cap) = self.state.borrow().stream_cap
      && (data.len() as u64) > cap
    {
      return Err(ObjErr::PayloadTooLarge {
        limit: usize::try_from(cap).unwrap_or(usize::MAX),
        actual: data.len(),
      });
    }
    let commit_then_fail = {
      let mut st = self.state.borrow_mut();
      if is_wal {
        st.wal_put_sizes.push(data.len());
        let idx = st.wal_put_sizes.len();
        if st.commit_then_fail_wal_idx == Some(idx) {
          st.commit_then_fail_wal_idx = None;
          true
        } else {
          false
        }
      } else {
        if is_manifest {
          st.manifest_edit_puts = st.manifest_edit_puts.saturating_add(1);
        }
        false
      }
    };
    let meta = self.inner.put(key, data, cond).await?;
    if commit_then_fail {
      return Err(ObjErr::Backend(Box::from("injected post-commit wal error")));
    }
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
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

  async fn prefix_empty(&self, prefix: &str, start_after: Option<&ListCursor>) -> ObjResult<bool> {
    self.inner.prefix_empty(prefix, start_after).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  fn max_stream_obj_bytes(&self) -> Option<u64> {
    self.state.borrow().stream_cap
  }
}

impl ObjStreamStore for SegBoundedObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let is_sst = init.key.as_str().contains("/sst/");
    let (fail_now, pause_now, cap) = {
      let mut st = self.state.borrow_mut();
      let mut fail_now = false;
      let mut pause_now = false;
      if is_sst {
        st.sst_stream_calls = st.sst_stream_calls.saturating_add(1);
        if st.fail_sst_on_call == Some(st.sst_stream_calls) {
          st.fail_sst_on_call = None;
          fail_now = true;
        } else if st.pause_next_sst {
          st.pause_next_sst = false;
          pause_now = true;
        }
      }
      (fail_now, pause_now, st.stream_cap)
    };
    if pause_now {
      pending::<()>().await;
      return Err(ObjErr::Cancelled);
    }
    if fail_now {
      return Err(ObjErr::Backend(Box::from("injected sst stream failure")));
    }

    let streamed_bytes = Rc::new(RefCell::new(0_u64));
    let sb = Rc::clone(&streamed_bytes);
    let meta = self
      .inner
      .put_stream(init, || {
        let fut = next_chunk();
        let sb = Rc::clone(&sb);
        async move {
          let chunk = fut.await?;
          if let Some(ref bytes) = chunk {
            let mut total = sb.borrow_mut();
            *total = total.saturating_add(bytes.len() as u64);
            if let Some(limit) = cap
              && *total > limit
            {
              return Err(ObjErr::PayloadTooLarge {
                limit: usize::try_from(limit).unwrap_or(usize::MAX),
                actual: usize::try_from(*total).unwrap_or(usize::MAX),
              });
            }
          }
          Ok(chunk)
        }
      })
      .await?;

    if is_sst {
      self
        .state
        .borrow_mut()
        .sst_stream_sizes
        .push(meta.size_byte);
    }
    Ok(meta)
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

fn new_cache() -> MockHybridCache {
  MockHybridCache::new(MockCacheCfg {
    mem_cap_byte: 4 * 1024 * 1024,
    ..MockCacheCfg::default()
  })
}

fn random_incompressible(seed: u64, len: usize) -> Vec<u8> {
  let mut state = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
  let mut out = Vec::with_capacity(len);
  while out.len() < len {
    state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    let take = (len - out.len()).min(8);
    out.extend_from_slice(&z.to_le_bytes()[..take]);
  }
  out
}

fn mvcc_key(user_key: &[u8], physical_ms: u64, logical: u32) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.extend_from_slice(&(!physical_ms).to_be_bytes());
  out.extend_from_slice(&(!logical).to_be_bytes());
  out.push(0);
  out
}

#[hio::test]
async fn pf2_12_1m_seg_16mib_incompressible_multi_sst_flush_and_reopen() -> TestResult {
  let obj = SegBoundedObjStore::with_cap(Some(ONE_MIB_DISK_CAP));
  let mut cfg = LsmCfg::new(101, Epoch(1));
  cfg.memtable_max_byte = 32 * 1024 * 1024;
  cfg.wal_group_max_bytes = 4 * 1024 * 1024;
  cfg.l0_compression = Some(CodecKind::Lz4Fast);
  cfg.durability = DurabilityMode::AsyncBatch;

  let eng: Engine = LsmEngine::open_with_cache(cfg.clone(), obj.clone(), new_cache()).await?;

  // 1,152 entries x 16 KiB = 18 MiB (> 16 MiB) of incompressible random KV pairs.
  let entry_cnt = 1152_usize;
  let val_len = 16 * 1024;
  let mut expected = BTreeMap::new();
  for batch_idx in 0..(entry_cnt / 32) {
    let mut ops = Vec::with_capacity(32);
    for inner_idx in 0..32_usize {
      let idx = batch_idx * 32 + inner_idx;
      let key = format!("rk-{idx:05}").into_bytes();
      let val = random_incompressible((idx as u64) + 1, val_len);
      expected.insert(key.clone(), val.clone());
      ops.push(WalOp::put(key, val));
    }
    eng.write_batch(ops, None).await?;
  }
  let _ = eng.flush_wal().await?;

  {
    let st = obj.state.borrow();
    assert!(!st.wal_put_sizes.is_empty());
    for &sz in &st.wal_put_sizes {
      assert!(
        (sz as u64) <= ONE_MIB_DISK_CAP,
        "WAL segment size {sz} exceeded 1 MiB segment limit {ONE_MIB_DISK_CAP}"
      );
    }
  }

  let first_meta = eng
    .flush()
    .await?
    .ok_or("expected multi-SST flush to return first SstMeta")?;
  let snap = eng.manifest_snapshot();
  assert!(
    snap.sst_li.len() > 16,
    "expected >16 SSTs to exercise reservation expansion, got {}",
    snap.sst_li.len()
  );
  assert!(snap.sst_li.iter().any(|m| m.sst_id == first_meta.sst_id));
  for meta in &snap.sst_li {
    assert!(
      meta.size_byte <= ONE_MIB_DISK_CAP,
      "SST {} size {} exceeded 1 MiB segment limit {ONE_MIB_DISK_CAP}",
      meta.sst_id,
      meta.size_byte
    );
  }
  assert_eq!(snap.wal_flushed_seq, (entry_cnt / 32) as u64);

  for probe in [0_usize, 333, 777, 1151] {
    let key = format!("rk-{probe:05}").into_bytes();
    assert_eq!(eng.get(&key).await?, expected.get(&key).cloned());
  }
  let scanned = eng.scan(b"", b"", false, entry_cnt + 16).await?;
  assert_eq!(scanned.len(), entry_cnt);
  for (k, v) in scanned {
    assert_eq!(expected.get(&k), Some(&v));
  }
  eng.close().await?;

  cfg.epoch = Epoch(2);
  let reopened: Engine = LsmEngine::open_with_cache(cfg, obj, new_cache()).await?;
  let reopened_scan = reopened.scan(b"", b"", false, entry_cnt + 16).await?;
  assert_eq!(reopened_scan.len(), entry_cnt);
  for (k, v) in reopened_scan {
    assert_eq!(expected.get(&k), Some(&v));
  }
  reopened.close().await?;
  Ok(())
}

#[hio::test]
async fn pf2_12_mid_multi_sst_flush_interruption_protects_ids_and_resumes() -> TestResult {
  let obj = SegBoundedObjStore::with_cap(Some(ONE_MIB_DISK_CAP));
  let mut cfg = LsmCfg::new(102, Epoch(1));
  cfg.memtable_max_byte = 32 * 1024 * 1024;
  cfg.l0_compression = Some(CodecKind::Raw);
  cfg.durability = DurabilityMode::SyncWal;

  let eng: Engine = LsmEngine::open_with_cache(cfg.clone(), obj.clone(), new_cache()).await?;
  eng.put(b"seed-k".to_vec(), b"seed-v".to_vec()).await?;
  let seed_sst = eng.flush().await?.ok_or("expected seed SST")?;

  // Write ~5 MiB incompressible KV so the second flush spans ~6 SSTs.
  let cnt = 80_usize;
  let val_len = 64 * 1024;
  for i in 0..cnt {
    eng
      .put(
        format!("m-{i:04}").into_bytes(),
        random_incompressible((i as u64) + 500, val_len),
      )
      .await?;
  }

  // Fail on the 3rd SST stream upload of this multi-SST flush (total call #4).
  obj.state.borrow_mut().fail_sst_on_call = Some(4);
  assert!(eng.flush().await.is_err());
  assert_eq!(eng.manifest_snapshot().sst_li.len(), 1);

  // Attempting to publish a compaction reusing any in-flight gen_id (e.g. seed + 2) must conflict.
  let mut b = SstBuilder::new(4096).with_level(1)?;
  b.push(b"seed-k", EntryKind::Put, b"seed-v")?;
  let built = b.finish()?;
  let conflict_id = seed_sst.sst_id + 2;
  obj
    .inner
    .put(
      &ObjKey::parse(&shard_sst_key(102, conflict_id))?,
      &built.bytes,
      PutCond::fence("shard:102", Epoch(1)),
    )
    .await?;
  let bad_out = SstMeta::new(
    conflict_id,
    1,
    (built.min_key, built.max_key),
    built.bytes.len() as u64,
    built.entry_cnt,
    FilterKeyDomain::FullKey,
  );
  let conflict_res = eng
    .publish_compaction(&[seed_sst.sst_id], vec![bad_out])
    .await;
  assert!(
    matches!(conflict_res, Err(LsmErr::ManifestConflict { .. })),
    "expected ManifestConflict for in-flight flush gen_id {conflict_id}, got {conflict_res:?}"
  );

  // Retry flush: resumes cleanly from SST #3 and commits all new SSTs atomically.
  let resumed_first = eng
    .flush()
    .await?
    .ok_or("expected resumed multi-SST flush")?;
  assert!(resumed_first.sst_id > seed_sst.sst_id);
  let snap = eng.manifest_snapshot();
  assert!(snap.sst_li.len() >= 6);
  for meta in &snap.sst_li {
    assert!(meta.size_byte <= ONE_MIB_DISK_CAP);
  }
  eng.close().await?;

  cfg.epoch = Epoch(2);
  let reopened: Engine = LsmEngine::open_with_cache(cfg, obj, new_cache()).await?;
  assert_eq!(reopened.get(b"seed-k").await?, Some(b"seed-v".to_vec()));
  for i in [0_usize, 39, 79] {
    assert_eq!(
      reopened.get(format!("m-{i:04}").as_bytes()).await?,
      Some(random_incompressible((i as u64) + 500, val_len))
    );
  }
  reopened.close().await?;
  Ok(())
}

#[hio::test]
async fn pf2_12_mvcc_user_key_grouping_and_self_exceeding_split() -> TestResult {
  let obj = SegBoundedObjStore::with_cap(Some(ONE_MIB_DISK_CAP));
  let mut cfg = LsmCfg::mvcc(103, Epoch(1));
  cfg.memtable_max_byte = 32 * 1024 * 1024;
  cfg.l0_compression = Some(CodecKind::Raw);
  cfg.durability = DurabilityMode::AsyncBatch;

  let eng: Engine = LsmEngine::open_with_cache(cfg.clone(), obj.clone(), new_cache()).await?;

  // `a_head` (~700 KiB) leaves ~282 KiB in SST 1. `b_grp` has 4 versions totaling 320 KiB,
  // which fits in a single SST so all 4 versions must move together into SST 2 without splitting.
  eng
    .put(
      mvcc_key(b"a_head", 10, 0),
      random_incompressible(1, 700 * 1024),
    )
    .await?;
  for ver in 1_u64..=4 {
    eng
      .put(
        mvcc_key(b"b_grp", ver * 10, 0),
        random_incompressible(100 + ver, 80 * 1024),
      )
      .await?;
  }

  // `c_huge` has 10 versions totaling 1.5 MiB (> ONE_MIB_DISK_CAP), so it self-exceeds and splits cleanly.
  for ver in 1_u64..=10 {
    eng
      .put(
        mvcc_key(b"c_huge", ver * 10, 0),
        random_incompressible(200 + ver, 150 * 1024),
      )
      .await?;
  }

  let _ = eng.flush().await?.ok_or("expected MVCC multi-SST flush")?;
  let snap = eng.manifest_snapshot();
  assert!(snap.sst_li.len() >= 3);
  for meta in &snap.sst_li {
    assert!(meta.size_byte <= ONE_MIB_DISK_CAP);
  }

  let b_sst_cnt = snap
    .sst_li
    .iter()
    .filter(|m| {
      let min_u = &m.min_key[..mvcc_user_key_split(&m.min_key)];
      let max_u = &m.max_key[..mvcc_user_key_split(&m.max_key)];
      min_u <= b"b_grp".as_slice() && b"b_grp".as_slice() <= max_u
    })
    .count();
  assert_eq!(
    b_sst_cnt, 1,
    "non-self-exceeding user_key `b_grp` must stay in 1 SST, spanned {b_sst_cnt}"
  );

  for ver in 1_u64..=4 {
    assert_eq!(
      eng.get(&mvcc_key(b"b_grp", ver * 10, 0)).await?,
      Some(random_incompressible(100 + ver, 80 * 1024))
    );
  }
  for ver in 1_u64..=10 {
    assert_eq!(
      eng.get(&mvcc_key(b"c_huge", ver * 10, 0)).await?,
      Some(random_incompressible(200 + ver, 150 * 1024))
    );
  }
  eng.close().await?;

  cfg.epoch = Epoch(2);
  let reopened: Engine = LsmEngine::open_with_cache(cfg, obj, new_cache()).await?;
  assert_eq!(
    reopened.get(&mvcc_key(b"c_huge", 100, 0)).await?,
    Some(random_incompressible(210, 150 * 1024))
  );
  reopened.close().await?;
  Ok(())
}

#[hio::test]
async fn pf2_12_extreme_single_kv_and_wal_record_fail_closed() -> TestResult {
  // 1 MiB segment store: single KV exceeding empty SstStreamBuilder / WAL limit fails closed.
  let obj_1m = SegBoundedObjStore::with_cap(Some(ONE_MIB_DISK_CAP));
  let eng_1m: Engine =
    LsmEngine::open_with_cache(LsmCfg::new(104, Epoch(1)), obj_1m.clone(), new_cache()).await?;
  let seq_before = eng_1m.next_seq();

  // Incompressible ~982.7 KiB exceeds both WAL frame and empty SST projection.
  let rand_over = random_incompressible(99, ONE_MIB_DISK_CAP as usize);
  let err1 = eng_1m
    .write_batch(vec![WalOp::put(b"big-rand".to_vec(), rand_over)], None)
    .await
    .expect_err("incompressible entry exceeding 1 MiB segment must fail closed");
  assert!(matches!(
    err1,
    LsmErr::Format(FormatErr::PayloadTooLarge { .. })
  ));
  assert_eq!(eng_1m.next_seq(), seq_before);

  // Compressible 982.5 KiB fits compressed WAL, but empty SstStreamBuilder projection > 982,785 -> reject before write!
  let zero_over = vec![0_u8; ONE_MIB_DISK_CAP as usize - 100];
  let err2 = eng_1m
    .write_batch(vec![WalOp::put(b"big-zero".to_vec(), zero_over)], None)
    .await
    .expect_err("entry exceeding empty SstStreamBuilder max_stream_obj_bytes must fail closed");
  assert!(matches!(
    err2,
    LsmErr::Format(FormatErr::PayloadTooLarge { .. })
  ));
  assert_eq!(eng_1m.next_seq(), seq_before);
  assert_eq!(eng_1m.get(b"big-zero").await?, None);
  assert!(obj_1m.prefix_empty(&wal_prefix(104), None).await?);

  // Valid small write still succeeds at original seq.
  assert_eq!(eng_1m.put(b"ok".to_vec(), b"v".to_vec()).await?, seq_before);
  eng_1m.close().await?;

  // Tiny 0-byte stream cap store: any write must fail closed before mutating state.
  let obj_tiny = SegBoundedObjStore::with_cap(Some(0));
  let eng_tiny: Engine =
    LsmEngine::open_with_cache(LsmCfg::new(105, Epoch(1)), obj_tiny, new_cache()).await?;
  let err_tiny = eng_tiny
    .put(b"k".to_vec(), b"v".to_vec())
    .await
    .expect_err("0-byte cap store must reject writes fail-closed");
  assert!(matches!(
    err_tiny,
    LsmErr::Format(FormatErr::PayloadTooLarge { .. })
  ));
  assert_eq!(eng_tiny.next_seq(), 1);

  // Unbounded stream store (PoolCluster-like): single incompressible WalRecord > 4 MiB fails closed.
  let obj_pool = SegBoundedObjStore::with_cap(None);
  let eng_pool: Engine =
    LsmEngine::open_with_cache(LsmCfg::new(106, Epoch(1)), obj_pool.clone(), new_cache()).await?;
  let over_4mib = random_incompressible(777, MAX_SMALL_OBJ_BYTE + 4096);
  let err_wal = eng_pool
    .write_batch(
      vec![WalOp::put(b"wal-over".to_vec(), over_4mib.clone())],
      Some(DurabilityMode::SyncWal),
    )
    .await
    .expect_err("incompressible WalRecord > MAX_SMALL_OBJ_BYTE must fail closed");
  assert!(matches!(
    err_wal,
    LsmErr::Format(FormatErr::PayloadTooLarge { .. })
  ));
  let err_reg = eng_pool
    .write_registered_sync(
      vec![WalOp::put(b"reg-over".to_vec(), over_4mib)],
      None,
      Vec::new(),
    )
    .await
    .expect_err("registered sync > MAX_SMALL_OBJ_BYTE must fail closed");
  assert!(matches!(
    err_reg,
    LsmErr::Format(FormatErr::PayloadTooLarge { .. })
  ));
  assert_eq!(eng_pool.next_seq(), 1);
  assert!(obj_pool.prefix_empty(&wal_prefix(106), None).await?);
  eng_pool.close().await?;
  Ok(())
}

#[hio::test]
async fn pf2_12_wal_large_batch_and_frozen_segment_bounded_split() -> TestResult {
  // Part A: PoolCluster-like store with wal_group_max_bytes = 8 MiB clamps WAL objects to <= 4 MiB.
  let obj_pool = SegBoundedObjStore::with_cap(None);
  let mut cfg_a = LsmCfg::new(107, Epoch(1));
  cfg_a.wal_group_max_bytes = 8 * 1024 * 1024;
  cfg_a.wal_pending_max_bytes = 32 * 1024 * 1024;
  cfg_a.memtable_max_byte = 32 * 1024 * 1024;
  cfg_a.durability = DurabilityMode::AsyncBatch;

  let eng_a: Engine =
    LsmEngine::open_with_cache(cfg_a.clone(), obj_pool.clone(), new_cache()).await?;
  for i in 0..10_u64 {
    let key = format!("wa-{i:02}").into_bytes();
    let val = random_incompressible(1000 + i, 600 * 1024);
    assert_eq!(eng_a.put(key, val).await?, i + 1);
  }
  assert_eq!(eng_a.flush_wal().await?, Some(10));
  {
    let st = obj_pool.state.borrow();
    assert!(
      st.wal_put_sizes.len() >= 2,
      "6 MiB WAL batch must split across >= 2 objects <= 4 MiB, saw {}",
      st.wal_put_sizes.len()
    );
    for &sz in &st.wal_put_sizes {
      assert!(sz <= MAX_SMALL_OBJ_BYTE);
    }
  }
  drop(eng_a);
  cfg_a.epoch = Epoch(2);
  let reopened_a: Engine = LsmEngine::open_with_cache(cfg_a, obj_pool, new_cache()).await?;
  assert_eq!(reopened_a.next_seq(), 11);
  for i in 0..10_u64 {
    assert_eq!(
      reopened_a.get(format!("wa-{i:02}").as_bytes()).await?,
      Some(random_incompressible(1000 + i, 600 * 1024))
    );
  }
  reopened_a.close().await?;

  // Part B: 1 MiB segment store with frozen_wal_segs populated + concurrent flush split_at shift.
  let obj_1m = SegBoundedObjStore::with_cap(Some(ONE_MIB_DISK_CAP));
  let mut cfg_b = LsmCfg::new(108, Epoch(1));
  cfg_b.wal_group_max_bytes = 4 * 1024 * 1024;
  cfg_b.memtable_max_byte = 300 * 1024;
  cfg_b.durability = DurabilityMode::AsyncBatch;

  let eng_b: Engine =
    LsmEngine::open_with_cache(cfg_b.clone(), obj_1m.clone(), new_cache()).await?;
  for i in 0..6_u64 {
    let key = format!("wb-{i:02}").into_bytes();
    let val = random_incompressible(2000 + i, 200 * 1024);
    assert_eq!(eng_b.put(key, val).await?, i + 1);
  }

  // First flush_wal fails after committing seg 1 (preserving frozen_wal_segs).
  obj_1m.state.borrow_mut().commit_then_fail_wal_idx = Some(1);
  assert!(eng_b.flush_wal().await.is_err());

  // Pause flush at SST write so split_at shifts while frozen_wal_segs are present.
  obj_1m.state.borrow_mut().pause_next_sst = true;
  {
    let mut fut = pin!(eng_b.flush());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    assert!(fut.as_mut().poll(&mut cx).is_pending());
  }

  assert_eq!(eng_b.flush_wal().await?, Some(6));
  for &sz in &obj_1m.state.borrow().wal_put_sizes {
    assert!((sz as u64) <= ONE_MIB_DISK_CAP);
  }
  assert!(eng_b.flush().await?.is_some());
  eng_b.close().await?;

  cfg_b.epoch = Epoch(2);
  let reopened_b: Engine = LsmEngine::open_with_cache(cfg_b, obj_1m, new_cache()).await?;
  assert_eq!(reopened_b.next_seq(), 7);
  for i in 0..6_u64 {
    assert_eq!(
      reopened_b.get(format!("wb-{i:02}").as_bytes()).await?,
      Some(random_incompressible(2000 + i, 200 * 1024))
    );
  }
  reopened_b.close().await?;
  Ok(())
}
