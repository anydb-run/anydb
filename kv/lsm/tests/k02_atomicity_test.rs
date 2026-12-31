use core::{
  cell::RefCell,
  future::{Future, pending, poll_fn},
  pin::pin,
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
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr, WAL_LIST_PAGE_SIZE, wal_key_str};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, buf::io_align};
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
  delay_wal_reply: bool,
  omit_from_list: Option<ObjKey>,
  omitted_cnt: usize,
  manifest_puts: usize,
  wal_tail_reqs: usize,
  wal_list_items: usize,
  wal_gets: usize,
  wal_heads: usize,
  wal_prefix_empty: usize,
  wal_list_cursors: Vec<Option<String>>,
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

  fn reset_wal_obs(&self) {
    let mut st = self.state.borrow_mut();
    st.wal_list_items = 0;
    st.wal_gets = 0;
    st.wal_heads = 0;
    st.wal_prefix_empty = 0;
    st.wal_list_cursors.clear();
  }

  fn wal_tail_reqs(&self) -> usize {
    self.state.borrow().wal_tail_reqs
  }

  fn record_tail_probe(&self, raw: &str) {
    if raw.contains("wal_tail") {
      self.state.borrow_mut().wal_tail_reqs += 1;
    }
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
  } else if s.contains("/wal/") {
    Some(TargetKind::Wal)
  } else {
    None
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
            pending::<()>().await;
            return Err(ObjErr::Cancelled);
          }
          FaultMode::CommitThenPending => {
            let _ = self.inner.put(key, data, cond).await?;
            self.record_put(target, key);
            pending::<()>().await;
            return Err(ObjErr::Cancelled);
          }
        }
      }
      let meta = self.inner.put(key, data, cond).await?;
      self.record_put(target, key);
      if target == TargetKind::Wal {
        // The test manually polls both futures with a noop waker. Only its
        // explicit release after the freeze may let the WAL reply through.
        poll_fn(|_| {
          if self.state.borrow().delay_wal_reply {
            Poll::Pending
          } else {
            Poll::Ready(())
          }
        })
        .await;
      }
      return Ok(meta);
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.record_tail_probe(key.as_str());
    if classify_key(key) == Some(TargetKind::Wal) {
      self.state.borrow_mut().wal_gets += 1;
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }
  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.record_tail_probe(key.as_str());
    if classify_key(key) == Some(TargetKind::Wal) {
      self.state.borrow_mut().wal_heads += 1;
    }
    self.inner.head(key).await
  }
  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }
  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
  async fn prefix_empty(&self, prefix: &str, start_after: Option<&ListCursor>) -> ObjResult<bool> {
    self.record_tail_probe(prefix);
    if prefix.contains("/wal/") {
      self.state.borrow_mut().wal_prefix_empty += 1;
    }
    self.inner.prefix_empty(prefix, start_after).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.record_tail_probe(req.prefix.as_ref());
    let mut page = self.inner.list_page(req).await?;
    let mut state = self.state.borrow_mut();
    if req.prefix.contains("/wal/") {
      state.wal_list_items += page.item_li.len();
      state
        .wal_list_cursors
        .push(req.start_after.as_ref().map(|c| c.as_str().to_owned()));
    }
    if let Some(key) = &state.omit_from_list {
      let before = page.item_li.len();
      page.item_li.retain(|item| item.key != *key);
      state.omitted_cnt += before - page.item_li.len();
    }
    Ok(page)
  }
}

impl ObjStreamStore for FaultObjStore {
  type PinnedFile = UnsupportedPinned;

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
            pending::<()>().await;
            return Err(ObjErr::Cancelled);
          }
          FaultMode::CommitThenPending => {
            let _ = self.inner.put_stream(init, next_chunk).await?;
            self.record_put(target, &key);
            pending::<()>().await;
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
  let disk = open_region_cache(driver, RegionCfg::new(&path, 2, 4 * io_align() as u64))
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
  let cache = HybridCache::new(512 * 1024, disk);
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

  let (dir2, e2) = open_engine("fence2", 1, 3, DurabilityMode::SyncWal, obj.clone()).await;
  assert_eq!(e2.get(b"ok").await.unwrap(), Some(b"v1".to_vec()));
  assert_eq!(e2.get(b"k").await.unwrap(), None);
  assert_eq!(e2.put(b"k2".to_vec(), b"v2".to_vec()).await.unwrap(), 2);
  assert_eq!(obj.wal_tail_reqs(), 0);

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
    ..VersionEdit::default()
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
async fn k02_cursor_replay_gap_detection_and_sealed_wal_truncation() {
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

  let (dir1, disk1) = temp_disk_cache("rep1").await;
  let cache1 = HybridCache::new(512 * 1024, disk1);
  let e1 = LsmEngine::open(LsmCfg::new(5, Epoch(1)), obj.clone(), cache1)
    .await
    .unwrap();
  assert_eq!(obj.wal_tail_reqs(), 0);
  assert_eq!(e1.get(b"k:0001").await.unwrap(), Some(b"v:0001".to_vec()));
  assert_eq!(e1.next_seq(), (total + 1) as u64);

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
  let cache2 = HybridCache::new(512 * 1024, disk2);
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
  let cache3 = HybridCache::new(512 * 1024, disk3);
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

#[hio::test]
async fn st1_01_reverse_flush_must_not_lose_an_acknowledged_straddling_segment() {
  replay_tail::check_reverse_flush(replay_tail::SealedPrefix::Empty).await;
}
#[hio::test]
async fn st1_01_reverse_flush_must_not_skip_a_crossing_segment_after_a_sealed_prefix() {
  replay_tail::check_reverse_flush(replay_tail::SealedPrefix::Kept).await;
}
#[hio::test]
async fn st1_01_reverse_flush_must_not_skip_a_crossing_segment_after_wal_truncation() {
  replay_tail::check_reverse_flush(replay_tail::SealedPrefix::Truncated).await;
}

#[hio::test]
async fn st1_05_cancelled_follower_stays_registered_until_visible() {
  let obj = FaultObjStore::new();
  let (dir, e) = open_engine("follower", 38, 1, DurabilityMode::SyncWal, obj.clone()).await;
  let write = |ts| {
    e.write_registered_sync(
      vec![WalOp::put(vec![ts], vec![ts])],
      Some(e.begin_commit_ts(u64::from(ts), 0)),
      Vec::new(),
    )
  };
  obj.state.borrow_mut().delay_wal_reply = true;
  let mut leader = pin!(e.put(vec![1], vec![1]));
  // The actual executor waker makes the leader yield before taking the batch.
  poll_fn(|cx| {
    assert!(leader.as_mut().poll(cx).is_pending());
    Poll::Ready(())
  })
  .await;
  assert_eq!(obj.state.borrow().wal_puts, 0);
  poll_once_and_cancel(write(2));
  assert_eq!(e.min_in_flight_commit_ts(), None);
  {
    let mut follower = pin!(write(3));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(follower.as_mut().poll(&mut cx).is_pending());
    assert!(leader.as_mut().poll(&mut cx).is_pending());
    assert_eq!(obj.state.borrow().wal_puts, 1);
  }
  assert_eq!(e.min_in_flight_commit_ts(), Some((3, 0)));
  assert_eq!(e.durable_wal_seq(), 0);
  obj.state.borrow_mut().delay_wal_reply = false;
  assert_eq!(leader.await.unwrap(), 1);
  assert_eq!(e.durable_wal_seq(), 2);
  assert_eq!(e.get(&[2]).await.unwrap(), None);
  assert_eq!(e.get(&[3]).await.unwrap(), Some(vec![3]));
  assert_eq!(e.min_in_flight_commit_ts(), None);
  e.mark_closed();
  assert_eq!(write(4).await, Err(LsmErr::Closed));
  assert_eq!(e.min_in_flight_commit_ts(), None);
  fs::remove_dir_all(dir).unwrap();
}

#[hio::test]
async fn st1_05_cancelled_leader_with_lost_reply_requires_replay() {
  let obj = FaultObjStore::new();
  let (dir, e) = open_engine("lost", 39, 1, DurabilityMode::SyncWal, obj.clone()).await;
  obj.inject(TargetKind::Wal, FaultMode::CommitThenPending);
  let ops = vec![WalOp::put(vec![1], vec![2])];
  poll_until_suspended_and_cancel(
    e.write_registered_sync(ops, Some(e.begin_commit_ts(5, 2)), Vec::new()),
    2,
  );
  assert_eq!(obj.state.borrow().wal_puts, 1);
  assert_eq!(e.durable_wal_seq(), 0);
  assert_eq!(e.min_in_flight_commit_ts(), Some((5, 2)));
  drop(e);
  fs::remove_dir_all(dir).unwrap();

  let (dir, e) = open_engine("replay", 39, 2, DurabilityMode::SyncWal, obj).await;
  assert_eq!(e.get(&[1]).await.unwrap(), Some(vec![2]));
  assert_eq!(e.durable_wal_seq(), 1);
  assert_eq!(e.min_in_flight_commit_ts(), None);
  fs::remove_dir_all(dir).unwrap();
}

const FD1_03_HISTORY_LEN: [u64; 5] = [0, 1, 64, 65, 4096];

async fn reopen_fd1(
  tag: &str,
  shard_id: u64,
  epoch: u64,
  obj: &FaultObjStore,
) -> (PathBuf, LsmEngine<FaultObjStore, PlatDriver>) {
  open_engine(tag, shard_id, epoch, DurabilityMode::SyncWal, obj.clone()).await
}

fn assert_wal_obs(
  obj: &FaultObjStore,
  shard_id: u64,
  seg_cnt: u64,
  (items, gets, heads): (usize, usize, usize),
) {
  let st = obj.state.borrow();
  let cursor = (seg_cnt > 0).then(|| wal_key_str(shard_id, seg_cnt));
  assert_eq!(st.wal_list_cursors, vec![cursor], "n={seg_cnt}");
  let obs = (st.wal_list_items, st.wal_gets, st.wal_heads);
  assert_eq!(obs, (items, gets, heads));
  assert_eq!(st.wal_prefix_empty, 0, "n={seg_cnt}");
}

async fn seed_fd1_03_history(shard_id: u64, seg_cnt: u64, obj: &FaultObjStore) {
  let (dir, eng) = reopen_fd1("hist", shard_id, 1, obj).await;
  for seq in 1..=seg_cnt {
    let key = format!("h:{seq}").into_bytes();
    assert_eq!(eng.put(key, b"v".to_vec()).await.unwrap(), seq);
  }
  if seg_cnt > 0 {
    assert!(eng.flush().await.unwrap().is_some());
  }
  let snap = eng.manifest_snapshot();
  assert_eq!(snap.wal_flushed_seq, seg_cnt);
  assert_eq!(snap.wal_replay_start_seq(), seg_cnt + 1);
  drop(eng);
  fs::remove_dir_all(dir).unwrap();
}

async fn flush_straddling_tail(shard_id: u64, seg_cnt: u64, obj: &FaultObjStore) {
  let (dir, eng) = reopen_fd1("straddle", shard_id, 2, obj).await;
  let ops = vec![WalOp::put(b"a".to_vec(), b"1".to_vec())];
  let fut = eng.write_batch(ops, Some(DurabilityMode::AsyncBatch));
  assert_eq!(fut.await.unwrap(), seg_cnt + 1);
  let puts = obj.state.borrow().wal_puts;
  obj.state.borrow_mut().delay_wal_reply = true;
  {
    let mut sync = pin!(eng.put(b"b".to_vec(), b"2".to_vec()));
    let mut flush = pin!(eng.flush());
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..16 {
      assert!(sync.as_mut().poll(&mut cx).is_pending());
      if obj.state.borrow().wal_puts != puts {
        break;
      }
    }
    assert_eq!(obj.state.borrow().wal_puts, puts + 1);
    assert!(flush.as_mut().poll(&mut cx).is_pending());
    obj.state.borrow_mut().delay_wal_reply = false;
    assert_eq!(sync.await.unwrap(), seg_cnt + 2);
    assert!(flush.await.unwrap().is_some());
  }
  let snap = eng.manifest_snapshot();
  assert_eq!(snap.wal_flushed_seq, seg_cnt + 1);
  assert_eq!(snap.wal_replay_start_seq(), seg_cnt + 1);
  drop(eng);
  fs::remove_dir_all(dir).unwrap();
}

#[hio::test]
async fn fd1_03_empty_tail_reopen_request_cnt_is_constant_across_history() {
  for (idx, seg_cnt) in FD1_03_HISTORY_LEN.into_iter().enumerate() {
    let shard_id = 90 + idx as u64;
    let obj = FaultObjStore::new();
    seed_fd1_03_history(shard_id, seg_cnt, &obj).await;
    for round in 0..3_u64 {
      obj.reset_wal_obs();
      let (dir, reader) = reopen_fd1("empty", shard_id, 2 + round, &obj).await;
      assert_wal_obs(&obj, shard_id, seg_cnt, (0, 0, 1));
      assert_eq!(reader.durable_wal_seq(), seg_cnt);
      assert_eq!(reader.next_seq(), seg_cnt + 1);
      drop(reader);
      fs::remove_dir_all(dir).unwrap();
    }
  }
}

#[hio::test]
async fn fd1_03_straddle_reopen_request_cnt_is_constant_across_history() {
  for (idx, seg_cnt) in FD1_03_HISTORY_LEN.into_iter().enumerate() {
    let shard_id = 100 + idx as u64;
    let obj = FaultObjStore::new();
    seed_fd1_03_history(shard_id, seg_cnt, &obj).await;
    flush_straddling_tail(shard_id, seg_cnt, &obj).await;
    for round in 0..3_u64 {
      obj.reset_wal_obs();
      let (dir, reader) = reopen_fd1("cross", shard_id, 3 + round, &obj).await;
      assert_wal_obs(&obj, shard_id, seg_cnt, (1, 1, 1));
      assert_eq!(reader.durable_wal_seq(), seg_cnt + 2);
      assert_eq!(reader.next_seq(), seg_cnt + 3);
      assert_eq!(reader.get(b"b").await.unwrap(), Some(b"2".to_vec()));
      drop(reader);
      fs::remove_dir_all(dir).unwrap();
    }
  }
}

#[path = "k02_atomicity_test/replay_tail.rs"]
mod replay_tail;
#[path = "k02_atomicity_test/uncertain.rs"]
mod uncertain;
