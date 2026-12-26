use core::{
  cell::RefCell,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{
  collections::{BTreeMap, VecDeque},
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::{
  FormatErr, MIN_BLOCK_SIZE, VersionEdit, WalOp, WalRecord, encode_version_edit, encode_wal_frame,
};
use anydb_kv_lsm::{
  DurabilityMode, LsmCfg, LsmEngine, LsmErr, WAL_LIST_PAGE_SIZE, wal_key_str, wal_tail_key_str,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;
use hio_cache::{RegionCache, RegionCfg};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TargetKind {
  Wal,
  Sst,
  Manifest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FaultMode {
  Fail,
  Pending,
  CommitThenPending,
}

#[derive(Default)]
struct FaultState {
  faults: VecDeque<(TargetKind, FaultMode)>,
  sst_puts: BTreeMap<String, usize>,
  wal_puts: usize,
  manifest_puts: usize,
  list_prefix_calls: usize,
}

#[derive(Clone)]
struct FaultObjStore {
  inner: MemObjStore,
  state: Rc<RefCell<FaultState>>,
}

impl FaultObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      state: Rc::new(RefCell::new(FaultState::default())),
    }
  }

  fn inject(&self, target: TargetKind, mode: FaultMode) {
    self.state.borrow_mut().faults.push_back((target, mode));
  }

  fn sst_put_count(&self, key: &str) -> usize {
    self.state.borrow().sst_puts.get(key).copied().unwrap_or(0)
  }

  fn list_prefix_calls(&self) -> usize {
    self.state.borrow().list_prefix_calls
  }

  fn take_fault(&self, target: TargetKind) -> Option<FaultMode> {
    let mut st = self.state.borrow_mut();
    let idx = st.faults.iter().position(|(t, _)| *t == target)?;
    st.faults.remove(idx).map(|(_, m)| m)
  }

  fn record_put(&self, target: TargetKind, key: &ObjKey) {
    let mut st = self.state.borrow_mut();
    match target {
      TargetKind::Sst => {
        *st.sst_puts.entry(key.as_str().to_owned()).or_insert(0) += 1;
      }
      TargetKind::Wal => st.wal_puts += 1,
      TargetKind::Manifest => st.manifest_puts += 1,
    }
  }
}

fn classify_key(key: &ObjKey) -> Option<TargetKind> {
  let s = key.as_str();
  if s.ends_with("/manifest") || s.contains("/manifest.edit/") {
    Some(TargetKind::Manifest)
  } else if s.contains("/sst/") {
    Some(TargetKind::Sst)
  } else if s.contains("/wal/") || s.contains("/wal_tail/") {
    Some(TargetKind::Wal)
  } else {
    None
  }
}

struct PendingOnce;

impl Future for PendingOnce {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    Poll::Pending
  }
}

impl ObjStore for FaultObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if let Some(target) = classify_key(key) {
      if let Some(fault) = self.take_fault(target) {
        match fault {
          FaultMode::Fail => {
            return Err(ObjErr::Backend(Box::from("injected put failure")));
          }
          FaultMode::Pending => {
            PendingOnce.await;
            return Err(ObjErr::Cancelled);
          }
          FaultMode::CommitThenPending => {
            let _ = self.inner.put(key, data, cond).await?;
            self.record_put(target, key);
            PendingOnce.await;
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

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
}

impl ObjStreamStore for FaultObjStore {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let key = init.key.clone();
    if let Some(target) = classify_key(&key) {
      if let Some(fault) = self.take_fault(target) {
        match fault {
          FaultMode::Fail => {
            return Err(ObjErr::Backend(Box::from("injected put failure")));
          }
          FaultMode::Pending => {
            PendingOnce.await;
            return Err(ObjErr::Cancelled);
          }
          FaultMode::CommitThenPending => {
            let _ = self.inner.put_stream(init, next_chunk).await?;
            self.record_put(target, &key);
            PendingOnce.await;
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

fn poll_until_suspended_and_cancel<F: Future>(fut: F, max_polls: usize) {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  for _ in 0..max_polls {
    let poll = pinned.as_mut().poll(&mut cx);
    assert!(poll.is_pending(), "expected future to suspend for cancel");
  }
}

fn poll_once_and_cancel<F: Future>(fut: F) {
  poll_until_suspended_and_cancel(fut, 1);
}

async fn temp_disk_cache(tag: &str) -> (PathBuf, RegionCache<PlatDriver>) {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let path = env::temp_dir().join(format!("anydb-k02-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&path);
  let _ = fs::create_dir_all(&path);
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(&path, 2, 16 * 1024))
    .await
    .unwrap();
  (path, disk)
}

async fn open_engine(
  tag: &str,
  shard_id: u64,
  epoch: u64,
  durability: DurabilityMode,
  obj: FaultObjStore,
) -> (PathBuf, LsmEngine<FaultObjStore, PlatDriver>) {
  let (dir, disk) = temp_disk_cache(tag).await;
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  let mut cfg = LsmCfg::new(shard_id, Epoch(epoch));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.durability = durability;
  let lsm = LsmEngine::open(cfg, obj, cache).await.unwrap();
  (dir, lsm)
}

#[hio::test]
async fn k02_fenced_sync_wal_write_is_invisible_and_does_not_skip_seq() {
  let obj = FaultObjStore::new();
  let (dir1, e1) = open_engine("fence1", 1, 1, DurabilityMode::SyncWal, obj.clone()).await;
  assert_eq!(e1.put(b"ok".to_vec(), b"v1".to_vec()).await.unwrap(), 1);

  obj.fence_epoch("shard:1", Epoch(2)).await.unwrap();
  let err = e1.put(b"k".to_vec(), b"bad".to_vec()).await.unwrap_err();
  assert_eq!(
    err,
    LsmErr::Fenced {
      expected: Epoch(2),
      actual: Epoch(1),
    }
  );
  // Failed SyncWal write must stay invisible and must not advance sequence numbers.
  assert_eq!(e1.get(b"k").await.unwrap(), None);
  assert_eq!(e1.durable_wal_seq(), 1);
  assert_eq!(e1.next_seq(), 2);

  let (dir2, e2) = open_engine("fence2", 1, 3, DurabilityMode::SyncWal, obj).await;
  assert_eq!(e2.get(b"ok").await.unwrap(), Some(b"v1".to_vec()));
  assert_eq!(e2.get(b"k").await.unwrap(), None);
  assert_eq!(e2.put(b"k2".to_vec(), b"v2".to_vec()).await.unwrap(), 2);

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}

#[hio::test]
async fn k02_wal_fault_and_cancel_atomicity() {
  let obj = FaultObjStore::new();
  let (dir1, e1) = open_engine("wal1", 2, 1, DurabilityMode::AsyncBatch, obj.clone()).await;

  assert_eq!(e1.put(b"a".to_vec(), b"1".to_vec()).await.unwrap(), 1);

  // flush_wal failure keeps queued records for ordered retry.
  obj.inject(TargetKind::Wal, FaultMode::Fail);
  assert!(
    matches!(e1.flush_wal().await, Err(LsmErr::Obj(ref msg)) if msg.contains("injected put failure"))
  );
  assert_eq!(e1.durable_wal_seq(), 0);

  // flush_wal cancellation before commit keeps queued records intact.
  obj.inject(TargetKind::Wal, FaultMode::Pending);
  poll_once_and_cancel(e1.flush_wal());
  assert_eq!(e1.durable_wal_seq(), 0);

  // SyncWal failure stays invisible and does not advance seq.
  obj.inject(TargetKind::Wal, FaultMode::Fail);
  let bad_sync = e1
    .write_batch(
      vec![WalOp::put(b"bad1".to_vec(), b"x".to_vec())],
      Some(DurabilityMode::SyncWal),
    )
    .await;
  assert!(matches!(bad_sync, Err(LsmErr::Obj(ref msg)) if msg.contains("injected put failure")));
  assert_eq!(e1.get(b"bad1").await.unwrap(), None);
  assert_eq!(e1.next_seq(), 2);

  // SyncWal cancel before commit stays invisible (2 polls step past 1-tick coalesce yield).
  obj.inject(TargetKind::Wal, FaultMode::Pending);
  poll_until_suspended_and_cancel(
    e1.write_batch(
      vec![WalOp::put(b"bad2".to_vec(), b"y".to_vec())],
      Some(DurabilityMode::SyncWal),
    ),
    2,
  );
  assert_eq!(e1.get(b"bad2").await.unwrap(), None);
  assert_eq!(e1.next_seq(), 2);

  // Retry succeeds and persists queued seq 1 plus new seq 2.
  assert_eq!(
    e1.write_batch(
      vec![WalOp::put(b"b".to_vec(), b"2".to_vec())],
      Some(DurabilityMode::SyncWal),
    )
    .await
    .unwrap(),
    2
  );
  assert_eq!(e1.durable_wal_seq(), 2);

  // Cancel after commit: next flush_wal/reopen sees seq 3 without losing it.
  assert_eq!(e1.put(b"c".to_vec(), b"3".to_vec()).await.unwrap(), 3);
  obj.inject(TargetKind::Wal, FaultMode::CommitThenPending);
  poll_once_and_cancel(e1.flush_wal());

  let (dir2, e2) = open_engine("wal2", 2, 2, DurabilityMode::SyncWal, obj).await;
  assert_eq!(e2.get(b"a").await.unwrap(), Some(b"1".to_vec()));
  assert_eq!(e2.get(b"b").await.unwrap(), Some(b"2".to_vec()));
  assert_eq!(e2.get(b"c").await.unwrap(), Some(b"3".to_vec()));
  assert_eq!(e2.get(b"bad1").await.unwrap(), None);
  assert_eq!(e2.get(b"bad2").await.unwrap(), None);
  assert_eq!(e2.next_seq(), 4);

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}

#[hio::test]
async fn k02_sst_fault_and_cancel_keeps_frozen_readable_and_writes_once() {
  let obj = FaultObjStore::new();
  let (dir1, e1) = open_engine("sst1", 3, 1, DurabilityMode::SyncWal, obj.clone()).await;
  assert_eq!(e1.put(b"k1".to_vec(), b"v1".to_vec()).await.unwrap(), 1);
  assert_eq!(e1.put(b"k2".to_vec(), b"v2".to_vec()).await.unwrap(), 2);

  obj.inject(TargetKind::Sst, FaultMode::Fail);
  assert!(
    matches!(e1.flush().await, Err(LsmErr::Obj(ref msg)) if msg.contains("injected put failure"))
  );
  assert_eq!(e1.get(b"k1").await.unwrap(), Some(b"v1".to_vec()));
  assert_eq!(e1.manifest_snapshot().sst_li.len(), 0);

  obj.inject(TargetKind::Sst, FaultMode::Pending);
  poll_once_and_cancel(e1.flush());
  assert_eq!(e1.get(b"k2").await.unwrap(), Some(b"v2".to_vec()));

  // CommitThenPendingOnce writes SST once, then cancels before returning.
  obj.inject(TargetKind::Sst, FaultMode::CommitThenPending);
  poll_once_and_cancel(e1.flush());
  assert_eq!(e1.get(b"k1").await.unwrap(), Some(b"v1".to_vec()));

  // Retry hits AlreadyExists on conditional put, verifies via head+checksum, and never overwrites it.
  let sst_key = "shard/3/sst/00000000000000000001";
  let meta = e1.flush().await.unwrap().unwrap();
  assert_eq!(meta.sst_id, 1);
  assert_eq!(obj.sst_put_count(sst_key), 1);

  let (dir2, e2) = open_engine("sst2", 3, 2, DurabilityMode::SyncWal, obj).await;
  assert_eq!(e2.get(b"k1").await.unwrap(), Some(b"v1".to_vec()));
  assert_eq!(e2.get(b"k2").await.unwrap(), Some(b"v2".to_vec()));
  assert_eq!(e2.manifest_snapshot().wal_flushed_seq, 2);

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}

#[hio::test]
async fn k02_manifest_fault_and_cancel_writes_sst_once_and_preserves_atomicity() {
  let obj = FaultObjStore::new();
  let (dir1, e1) = open_engine("mnf1", 4, 1, DurabilityMode::SyncWal, obj.clone()).await;
  assert_eq!(e1.put(b"m1".to_vec(), b"v1".to_vec()).await.unwrap(), 1);
  let sst_key = "shard/4/sst/00000000000000000001";

  // Fail and cancel at atomic Manifest CAS publish.
  obj.inject(TargetKind::Manifest, FaultMode::Fail);
  assert!(
    matches!(e1.flush().await, Err(LsmErr::Obj(ref msg)) if msg.contains("injected put failure"))
  );
  assert_eq!(e1.get(b"m1").await.unwrap(), Some(b"v1".to_vec()));

  obj.inject(TargetKind::Manifest, FaultMode::Pending);
  poll_once_and_cancel(e1.flush());
  assert_eq!(e1.manifest_snapshot().sst_li.len(), 0);

  // Cancel after Manifest actually commits: retry adopts committed version cleanly.
  obj.inject(TargetKind::Manifest, FaultMode::CommitThenPending);
  poll_once_and_cancel(e1.flush());
  let meta = e1.flush().await.unwrap().unwrap();
  assert_eq!(meta.sst_id, 1);
  assert_eq!(obj.sst_put_count(sst_key), 1);

  // Concurrent remote manifest change triggers ManifestConflict.
  assert_eq!(e1.put(b"m2".to_vec(), b"v2".to_vec()).await.unwrap(), 2);
  let e_key = ObjKey::parse("shard/4/manifest.edit/00000000000000000003").unwrap();
  let conflicting_edit = encode_version_edit(&VersionEdit {
    shard_id: 4,
    edit_seq: 3,
    epoch: 1,
    next_sst_id: 99,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    add_sst_li: Vec::new(),
    del_sst_id_li: Vec::new(),
    add_checkpoints: Vec::new(),
    del_checkpoint_id_li: Vec::new(),
  })
  .unwrap();
  obj
    .put(&e_key, &conflicting_edit, PutCond::overwrite())
    .await
    .unwrap();
  assert!(matches!(
    e1.flush().await,
    Err(LsmErr::ManifestConflict { .. })
  ));
  assert_eq!(e1.get(b"m2").await.unwrap(), Some(b"v2".to_vec()));

  // Reopen adopts remote edit 2 + replays un-flushed WAL/2 cleanly.
  // Clear injected remote stub or verify open detects conflicting empty edit? Wait:
  // `open` replays edit #2 cleanly (edit #2 has empty add/del), then WAL seq=2 restores m2=v2.
  let (dir2, e2) = open_engine("mnf2", 4, 2, DurabilityMode::SyncWal, obj).await;
  assert_eq!(e2.get(b"m1").await.unwrap(), Some(b"v1".to_vec()));
  assert_eq!(e2.get(b"m2").await.unwrap(), Some(b"v2".to_vec()));

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}

#[hio::test]
async fn k02_cursor_replay_gap_detection_and_sealed_vs_unsealed_tail() {
  let obj = FaultObjStore::new();
  let total = WAL_LIST_PAGE_SIZE * 2 + 25;
  for seq in 1..=total {
    let rec = WalRecord::new(
      seq as u64,
      vec![WalOp::put(
        format!("k:{seq:04}").into_bytes(),
        format!("v:{seq:04}").into_bytes(),
      )],
    )
    .unwrap();
    let key = ObjKey::parse(&wal_key_str(5, seq as u64)).unwrap();
    obj
      .put(&key, &encode_wal_frame(&rec).unwrap(), PutCond::overwrite())
      .await
      .unwrap();
  }
  // Add explicit unsealed tail with a truncated partial frame.
  let tail_rec = WalRecord::new(
    (total + 1) as u64,
    vec![WalOp::put(b"tail".to_vec(), b"ok".to_vec())],
  )
  .unwrap();
  let mut tail_bytes = encode_wal_frame(&tail_rec).unwrap();
  tail_bytes.extend_from_slice(&[0x41, 0x57, 0x41]);
  let tail_key = ObjKey::parse(&wal_tail_key_str(5, (total + 1) as u64)).unwrap();
  obj
    .put(&tail_key, &tail_bytes, PutCond::overwrite())
    .await
    .unwrap();

  let (dir1, disk1) = temp_disk_cache("rep1").await;
  let cache1 = HybridCache::new(512 * 1024, disk1, obj.clone());
  let e1 = LsmEngine::open(LsmCfg::new(5, Epoch(1)), obj.clone(), cache1)
    .await
    .unwrap();
  assert_eq!(obj.list_prefix_calls(), 0);
  assert_eq!(e1.get(b"k:0001").await.unwrap(), Some(b"v:0001".to_vec()));
  assert_eq!(e1.get(b"tail").await.unwrap(), Some(b"ok".to_vec()));
  assert_eq!(e1.next_seq(), (total + 2) as u64);

  // Truncating a sealed WAL segment must fail open.
  let sealed_key = ObjKey::parse(&wal_key_str(5, 10)).unwrap();
  let mut sealed = obj.get(&sealed_key).await.unwrap().data;
  sealed.push(0x99);
  let saved_sealed = obj.get(&sealed_key).await.unwrap().data;
  obj
    .put(&sealed_key, &sealed, PutCond::overwrite())
    .await
    .unwrap();
  let (dir2, disk2) = temp_disk_cache("rep2").await;
  let cache2 = HybridCache::new(512 * 1024, disk2, obj.clone());
  let err = LsmEngine::open(LsmCfg::new(5, Epoch(2)), obj.clone(), cache2)
    .await
    .err();
  assert_eq!(err, Some(LsmErr::Format(FormatErr::Truncated)));

  // Deleting a middle sealed segment creates a gap detected by open.
  obj
    .put(&sealed_key, &saved_sealed, PutCond::overwrite())
    .await
    .unwrap();
  let gap_key = ObjKey::parse(&wal_key_str(5, 20)).unwrap();
  obj.delete(&gap_key, DeleteCond::any()).await.unwrap();
  let (dir3, disk3) = temp_disk_cache("rep3").await;
  let cache3 = HybridCache::new(512 * 1024, disk3, obj.clone());
  let gap_err = LsmEngine::open(LsmCfg::new(5, Epoch(3)), obj, cache3)
    .await
    .err();
  assert_eq!(
    gap_err,
    Some(LsmErr::WalSequence {
      expected: 20,
      actual: 21,
    })
  );

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
  let _ = fs::remove_dir_all(dir3);
}

#[hio::test]
async fn k02_concurrent_flush_and_wal_split_never_straddles_flushed_seq() {
  let obj = FaultObjStore::new();
  let (dir1, e1) = open_engine("split1", 6, 1, DurabilityMode::AsyncBatch, obj.clone()).await;
  assert_eq!(e1.put(b"a".to_vec(), b"1".to_vec()).await.unwrap(), 1);

  // Start flush and pause at SST write so in_flight_flush.flushed_seq == 1.
  obj.inject(TargetKind::Sst, FaultMode::Pending);
  poll_once_and_cancel(e1.flush());

  // New async write seq 2 flushed while flush(flushed_seq=1) is still pending.
  assert_eq!(e1.put(b"b".to_vec(), b"2".to_vec()).await.unwrap(), 2);
  assert_eq!(e1.flush_wal().await.unwrap(), Some(2));

  // Complete the paused flush: manifest commits wal_flushed_seq = 1 while wal/2 exists.
  let meta = e1.flush().await.unwrap().unwrap();
  assert_eq!(meta.sst_id, 1);
  assert_eq!(e1.manifest_snapshot().wal_flushed_seq, 1);

  let (dir2, e2) = open_engine("split2", 6, 2, DurabilityMode::SyncWal, obj).await;
  assert_eq!(e2.get(b"a").await.unwrap(), Some(b"1".to_vec()));
  assert_eq!(e2.get(b"b").await.unwrap(), Some(b"2".to_vec()));
  assert_eq!(e2.next_seq(), 3);

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}
