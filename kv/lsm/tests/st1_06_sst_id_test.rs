//! Regression tests for `ST1_06` durable pre-flush SST ID reservation across epoch failovers.

use core::{
  cell::RefCell,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{
  collections::{BTreeMap, VecDeque},
  error::Error,
  rc::Rc,
};

use anydb_kv_format::{
  EntryKind, FilterKeyDomain, MIN_BLOCK_SIZE, Manifest, SstBuilder, SstMeta, encode_manifest,
  shard_manifest_key, shard_sst_key,
};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr};
use anydb_mock_cache::MockHybridCache;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Engine = LsmEngine<FaultObj, PlatDriver, MockHybridCache>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TargetKind {
  Sst,
  Manifest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FaultMode {
  Fail,
  Pending,
  CommitThenPending,
}

struct FaultEntry {
  target: TargetKind,
  key_suffix: Option<&'static str>,
  mode: FaultMode,
}

#[derive(Default)]
struct FaultState {
  fault_li: VecDeque<FaultEntry>,
  sst_put_map: BTreeMap<String, usize>,
  manifest_put_cnt: usize,
}

#[derive(Clone, Default)]
struct FaultObj {
  inner: MemObjStore,
  state: Rc<RefCell<FaultState>>,
}

impl FaultObj {
  fn inject(&self, target: TargetKind, mode: FaultMode) {
    self.state.borrow_mut().fault_li.push_back(FaultEntry {
      target,
      key_suffix: None,
      mode,
    });
  }

  fn inject_manifest_suffix(&self, suffix: &'static str, mode: FaultMode) {
    self.state.borrow_mut().fault_li.push_back(FaultEntry {
      target: TargetKind::Manifest,
      key_suffix: Some(suffix),
      mode,
    });
  }

  fn clear_counts(&self) {
    let mut st = self.state.borrow_mut();
    st.manifest_put_cnt = 0;
  }

  fn manifest_put_cnt(&self) -> usize {
    self.state.borrow().manifest_put_cnt
  }

  fn sst_put_cnt(&self, key: &str) -> usize {
    self
      .state
      .borrow()
      .sst_put_map
      .get(key)
      .copied()
      .unwrap_or(0)
  }

  fn take_fault(&self, target: TargetKind, key: &ObjKey) -> Option<FaultMode> {
    let mut st = self.state.borrow_mut();
    let idx = st.fault_li.iter().position(|entry| {
      entry.target == target
        && entry
          .key_suffix
          .is_none_or(|suffix| key.as_str().ends_with(suffix))
    })?;
    st.fault_li.remove(idx).map(|entry| entry.mode)
  }

  fn record_put(&self, target: TargetKind, key: &ObjKey) {
    let mut st = self.state.borrow_mut();
    match target {
      TargetKind::Sst => {
        let entry = st.sst_put_map.entry(key.as_str().to_owned()).or_insert(0);
        *entry = entry.saturating_add(1);
      }
      TargetKind::Manifest => {
        st.manifest_put_cnt = st.manifest_put_cnt.saturating_add(1);
      }
    }
  }
}

fn classify_key(key: &ObjKey) -> Option<TargetKind> {
  let s = key.as_str();
  if s.ends_with("/manifest") || s.contains("/manifest.edit/") {
    Some(TargetKind::Manifest)
  } else if s.contains("/sst/") {
    Some(TargetKind::Sst)
  } else {
    None
  }
}

struct PendingForever;

impl Future for PendingForever {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    Poll::Pending
  }
}

impl ObjStore for FaultObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if let Some(target) = classify_key(key) {
      if let Some(fault) = self.take_fault(target, key) {
        match fault {
          FaultMode::Fail => return Err(ObjErr::Backend(Box::from("injected put failure"))),
          FaultMode::Pending => {
            PendingForever.await;
            return Err(ObjErr::Cancelled);
          }
          FaultMode::CommitThenPending => {
            let _ = self.inner.put(key, data, cond).await?;
            self.record_put(target, key);
            PendingForever.await;
            return Err(ObjErr::Cancelled);
          }
        }
      }
      let meta = self.inner.put(key, data, cond).await?;
      self.record_put(target, key);
      return Ok(meta);
    }
    self.inner.put(key, data, cond).await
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

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  async fn prefix_empty(&self, prefix: &str, start_after: Option<&ListCursor>) -> ObjResult<bool> {
    self.inner.prefix_empty(prefix, start_after).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
}

impl ObjStreamStore for FaultObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let key = init.key.clone();
    if let Some(target) = classify_key(&key) {
      if let Some(fault) = self.take_fault(target, &key) {
        match fault {
          FaultMode::Fail => return Err(ObjErr::Backend(Box::from("injected stream failure"))),
          FaultMode::Pending => {
            PendingForever.await;
            return Err(ObjErr::Cancelled);
          }
          FaultMode::CommitThenPending => {
            let _ = self.inner.put_stream(init, next_chunk).await?;
            self.record_put(target, &key);
            PendingForever.await;
            return Err(ObjErr::Cancelled);
          }
        }
      }
      let meta = self.inner.put_stream(init, next_chunk).await?;
      self.record_put(target, &key);
      return Ok(meta);
    }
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

fn poll_once_and_cancel<F: Future>(fut: F) {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  let poll = pinned.as_mut().poll(&mut cx);
  assert!(poll.is_pending(), "expected future to suspend for cancel");
}

async fn open_engine(shard_id: u64, epoch: u64, obj: FaultObj) -> TestResult<Engine> {
  let mut cfg = LsmCfg::new(shard_id, Epoch(epoch));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.durability = DurabilityMode::SyncWal;
  Ok(LsmEngine::open_with_cache(cfg, obj, MockHybridCache::default()).await?)
}

#[hio::test]
async fn st1_06_interrupted_flush_after_sst_upload_and_double_failover() -> TestResult {
  let shard = 61_u64;
  let obj = FaultObj::default();

  // Epoch 1 writes k1 and uploads SST 1, then cancels before final manifest commit.
  let e1 = open_engine(shard, 1, obj.clone()).await?;
  let reserved_e1 = e1.manifest_snapshot().next_sst_id;
  assert!(reserved_e1 > 1);
  assert_eq!(e1.put(b"k1".to_vec(), b"v1".to_vec()).await?, 1);

  obj.inject(TargetKind::Manifest, FaultMode::Pending);
  poll_once_and_cancel(e1.flush());
  let sst1_key = shard_sst_key(shard, 1);
  assert_eq!(obj.sst_put_cnt(&sst1_key), 1);
  assert_eq!(e1.manifest_snapshot().sst_li.len(), 0);

  // Failover to Epoch 2: skips Epoch 1's reserved range, old writer is fenced.
  let e2 = open_engine(shard, 2, obj.clone()).await?;
  assert!(matches!(
    e1.put(b"stale".to_vec(), b"bad".to_vec()).await,
    Err(LsmErr::Fenced {
      expected: Epoch(2),
      actual: Epoch(1),
    })
  ));
  assert!(matches!(
    e1.flush().await,
    Err(LsmErr::Fenced {
      expected: Epoch(2),
      actual: Epoch(1),
    })
  ));
  assert_eq!(e2.get(b"k1").await?, Some(b"v1".to_vec()));
  let reserved_e2 = e2.manifest_snapshot().next_sst_id;
  assert!(reserved_e2 > reserved_e1);

  // Epoch 2 writes k2, uploads its SST (ID >= reserved_e1), and fails final manifest commit.
  assert_eq!(e2.put(b"k2".to_vec(), b"v2".to_vec()).await?, 2);
  obj.inject(TargetKind::Manifest, FaultMode::Fail);
  assert!(matches!(e2.flush().await, Err(LsmErr::Obj(_))));
  let sst_e2_key = shard_sst_key(shard, reserved_e1);
  assert_eq!(obj.sst_put_cnt(&sst_e2_key), 1);
  assert_eq!(obj.sst_put_cnt(&sst1_key), 1);

  // Failover to Epoch 3: skips Epoch 2's reserved range, old writers rejected, flush & close pass.
  let e3 = open_engine(shard, 3, obj.clone()).await?;
  assert!(matches!(
    e2.put(b"stale2".to_vec(), b"bad".to_vec()).await,
    Err(LsmErr::Fenced {
      expected: Epoch(3),
      actual: Epoch(2),
    })
  ));
  let reserved_e3 = e3.manifest_snapshot().next_sst_id;
  assert!(reserved_e3 > reserved_e2);

  let m3_a = e3.flush().await?.ok_or("expected first Epoch 3 flush")?;
  assert_eq!(m3_a.sst_id, reserved_e2);
  assert!(m3_a.sst_id > reserved_e1);

  assert_eq!(e3.put(b"k3".to_vec(), b"v3".to_vec()).await?, 3);
  let m3_b = e3.flush().await?.ok_or("expected second Epoch 3 flush")?;
  assert_eq!(m3_b.sst_id, reserved_e2 + 1);

  assert_eq!(e3.get(b"k1").await?, Some(b"v1".to_vec()));
  assert_eq!(e3.get(b"k2").await?, Some(b"v2".to_vec()));
  assert_eq!(e3.get(b"k3").await?, Some(b"v3".to_vec()));
  assert_eq!(
    e3.scan(b"", b"", false, 8).await?,
    vec![
      (b"k1".to_vec(), b"v1".to_vec()),
      (b"k2".to_vec(), b"v2".to_vec()),
      (b"k3".to_vec(), b"v3".to_vec()),
    ]
  );

  assert_eq!(e3.put(b"k4".to_vec(), b"v4".to_vec()).await?, 4);
  e3.close().await?;

  let e4 = open_engine(shard, 4, obj).await?;
  assert_eq!(e4.get(b"k1").await?, Some(b"v1".to_vec()));
  assert_eq!(e4.get(b"k4").await?, Some(b"v4".to_vec()));
  e4.close().await?;
  Ok(())
}

#[hio::test]
async fn st1_06_pre_upload_reservation_persists_upper_bound_and_survives_lost_reply() -> TestResult
{
  let shard = 62_u64;
  let obj = FaultObj::default();

  // Seed a same-epoch Manifest at next_sst_id = 10 with no local pre-reserved slice in memory.
  let seed = Manifest {
    shard_id: shard,
    epoch: 1,
    edit_seq: 1,
    next_sst_id: 10,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li: Vec::new(),
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  obj
    .inner
    .put(
      &ObjKey::parse(&shard_manifest_key(shard))?,
      &encode_manifest(&seed)?,
      PutCond::overwrite(),
    )
    .await?;

  let e1 = open_engine(shard, 1, obj.clone()).await?;
  assert_eq!(e1.put(b"a".to_vec(), b"1".to_vec()).await?, 1);

  // Inject lost reply on the pre-flush reservation edit BEFORE any SST object is uploaded.
  obj.inject_manifest_suffix(
    "/manifest.edit/00000000000000000002",
    FaultMode::CommitThenPending,
  );
  poll_once_and_cancel(e1.flush());
  let sst10_key = shard_sst_key(shard, 10);
  assert_eq!(obj.sst_put_cnt(&sst10_key), 0);

  // Next retry adopts edit 2 idempotently (without re-reserving or advancing past SST 10),
  // uploads SST 10, and loses the final manifest reply on edit 3 before Epoch 2 takes over.
  obj.inject_manifest_suffix(
    "/manifest.edit/00000000000000000003",
    FaultMode::CommitThenPending,
  );
  poll_once_and_cancel(e1.flush());
  assert_eq!(obj.sst_put_cnt(&sst10_key), 1);

  let e2 = open_engine(shard, 2, obj.clone()).await?;
  assert_eq!(e2.get(b"a").await?, Some(b"1".to_vec()));
  assert!(e2.manifest_snapshot().next_sst_id > 26);

  // Epoch 2 writes b=2, fails final manifest commit after SST upload, then Epoch 3 takes over.
  assert_eq!(e2.put(b"b".to_vec(), b"2".to_vec()).await?, 2);
  obj.inject(TargetKind::Manifest, FaultMode::Pending);
  poll_once_and_cancel(e2.flush());

  let e3 = open_engine(shard, 3, obj.clone()).await?;
  assert!(matches!(
    e1.flush().await,
    Err(LsmErr::Fenced {
      expected: Epoch(3),
      actual: Epoch(1),
    })
  ));
  assert!(matches!(
    e2.flush().await,
    Err(LsmErr::Fenced {
      expected: Epoch(3),
      actual: Epoch(2),
    })
  ));
  let flushed = e3.flush().await?.ok_or("expected Epoch 3 flush")?;
  assert!(flushed.sst_id > 26);
  assert_eq!(e3.get(b"a").await?, Some(b"1".to_vec()));
  assert_eq!(e3.get(b"b").await?, Some(b"2".to_vec()));
  e3.close().await?;
  Ok(())
}

#[hio::test]
async fn st1_06_batch_reservation_at_most_one_extra_commit_per_batch() -> TestResult {
  let shard = 63_u64;
  let obj = FaultObj::default();
  let e1 = open_engine(shard, 1, obj.clone()).await?;
  let batch_len = e1.manifest_snapshot().next_sst_id.saturating_sub(1);
  assert!(batch_len >= 1);
  obj.clear_counts();

  let flush_cnt = batch_len.saturating_mul(2).saturating_add(3);
  let mut id_li = Vec::with_capacity(flush_cnt as usize);
  for idx in 0..flush_cnt {
    let k = format!("k:{idx:04}").into_bytes();
    let v = format!("v:{idx:04}").into_bytes();
    e1.put(k, v).await?;
    let meta = e1.flush().await?.ok_or("expected flushed SST")?;
    id_li.push(meta.sst_id);
  }

  for pair in id_li.windows(2) {
    assert!(pair[1] > pair[0]);
  }
  for &id in &id_li {
    assert_eq!(obj.sst_put_cnt(&shard_sst_key(shard, id)), 1);
  }
  let extra_batches = flush_cnt.saturating_sub(1) / batch_len;
  let manifest_puts = u64::try_from(obj.manifest_put_cnt())?;
  assert!(
    manifest_puts <= flush_cnt.saturating_add(extra_batches),
    "manifest puts {manifest_puts} exceeded flush_cnt {flush_cnt} + extra_batches {extra_batches}"
  );

  e1.close().await?;
  let e2 = open_engine(shard, 2, obj).await?;
  for idx in 0..flush_cnt {
    let k = format!("k:{idx:04}").into_bytes();
    let v = format!("v:{idx:04}").into_bytes();
    assert_eq!(e2.get(&k).await?, Some(v));
  }
  e2.close().await?;
  Ok(())
}

#[hio::test]
async fn st1_06_empty_or_shrunk_live_set_never_rewinds_reserved_sst_id() -> TestResult {
  let shard = 64_u64;
  let obj = FaultObj::default();
  let e1 = open_engine(shard, 1, obj.clone()).await?;

  e1.put(b"k1".to_vec(), b"v1".to_vec()).await?;
  let s1 = e1.flush().await?.ok_or("expected s1")?;
  e1.put(b"k2".to_vec(), b"v2".to_vec()).await?;
  let s2 = e1.flush().await?.ok_or("expected s2")?;
  let reserved_upper = e1.manifest_snapshot().next_sst_id;
  assert!(reserved_upper > s2.sst_id);

  // Publish compaction using an ID >= reserved_upper, then retire all live SSTs.
  let mut b = SstBuilder::new(MIN_BLOCK_SIZE).with_level(1)?;
  b.push(b"k1", EntryKind::Put, b"v1")?;
  b.push(b"k2", EntryKind::Put, b"v2")?;
  let built = b.finish()?;
  let l1_id = reserved_upper;
  obj
    .inner
    .put(
      &ObjKey::parse(&shard_sst_key(shard, l1_id))?,
      &built.bytes,
      PutCond::fence(format!("shard:{shard}"), Epoch(1)),
    )
    .await?;
  let l1_meta = SstMeta::new(
    l1_id,
    1,
    built.min_key,
    built.max_key,
    built.bytes.len() as u64,
    built.entry_cnt,
    FilterKeyDomain::FullKey,
  );
  e1.publish_compaction(&[s1.sst_id, s2.sst_id], vec![l1_meta])
    .await?;
  assert_eq!(e1.manifest_snapshot().reserved_sst_floor, l1_id + 1);
  e1.publish_compaction(&[l1_id], Vec::new()).await?;
  assert!(e1.manifest_snapshot().sst_li.is_empty());
  assert!(e1.manifest_snapshot().next_sst_id > l1_id);
  e1.close().await?;

  // Reopen across two epochs: next_sst_id must stay strictly above all prior reservations.
  let e2 = open_engine(shard, 2, obj.clone()).await?;
  let e2_upper = e2.manifest_snapshot().next_sst_id;
  assert!(e2_upper > l1_id + 1);
  e2.put(b"k3".to_vec(), b"v3".to_vec()).await?;
  let s3 = e2.flush().await?.ok_or("expected s3")?;
  assert!(s3.sst_id > l1_id);
  e2.close().await?;

  let e3 = open_engine(shard, 3, obj).await?;
  assert!(e3.manifest_snapshot().next_sst_id > e2_upper);
  e3.put(b"k4".to_vec(), b"v4".to_vec()).await?;
  let s4 = e3.flush().await?.ok_or("expected s4")?;
  assert!(s4.sst_id >= e2_upper);
  assert_eq!(e3.get(b"k3").await?, Some(b"v3".to_vec()));
  assert_eq!(e3.get(b"k4").await?, Some(b"v4".to_vec()));
  e3.close().await?;
  Ok(())
}
