use core::{
  cell::RefCell,
  future::Future,
  pin::Pin,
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
use anydb_kv_format::{FormatErr, MIN_BLOCK_SIZE, WalOp, WalRecord, encode_wal_frame};
use anydb_kv_lsm::{
  DurabilityMode, LsmCfg, LsmEngine, LsmErr, WAL_LIST_PAGE_SIZE, wal_key_str, wal_tail_key_str,
};
use anydb_obj_api::{
  Epoch, ListPage, ListPageReq, MemObjStore, ObjErr, ObjKey, ObjListPaginated, ObjMeta, ObjResult,
  ObjStore, PutMode, RangeSpec,
};
use hio::cache::PlatRegionCache as RegionCache;
use hio_cache::RegionCfg;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TargetKind {
  Wal,
  Sst,
  ManifestCas,
  Manifest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FaultMode {
  FailOnce,
  PendingOnce,
  CommitThenPendingOnce,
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
}

fn classify_key(key: &ObjKey) -> Option<TargetKind> {
  let s = key.as_str();
  if s.contains("/manifest/cas/") {
    Some(TargetKind::ManifestCas)
  } else if s.ends_with("/manifest") {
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
  async fn put(&self, key: &ObjKey, data: &[u8], mode: PutMode) -> ObjResult<ObjMeta> {
    if let Some(target) = classify_key(key) {
      if let Some(fault) = self.take_fault(target) {
        match fault {
          FaultMode::FailOnce => {
            return Err(ObjErr::Backend(Box::from("injected put failure")));
          }
          FaultMode::PendingOnce => {
            PendingOnce.await;
            return Err(ObjErr::Cancelled);
          }
          FaultMode::CommitThenPendingOnce => {
            let mut st = self.state.borrow_mut();
            match target {
              TargetKind::Sst => {
                *st.sst_puts.entry(key.as_str().to_owned()).or_insert(0) += 1;
              }
              TargetKind::Wal => st.wal_puts += 1,
              TargetKind::Manifest => st.manifest_puts += 1,
              TargetKind::ManifestCas => {}
            }
            drop(st);
            let _ = self.inner.put(key, data, mode).await?;
            PendingOnce.await;
            return Err(ObjErr::Cancelled);
          }
        }
      }
      let mut st = self.state.borrow_mut();
      match target {
        TargetKind::Sst => {
          *st.sst_puts.entry(key.as_str().to_owned()).or_insert(0) += 1;
        }
        TargetKind::Wal => st.wal_puts += 1,
        TargetKind::Manifest => st.manifest_puts += 1,
        TargetKind::ManifestCas => {}
      }
    }
    self.inner.put(key, data, mode).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<Vec<u8>> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn list_prefix(&self, prefix: &str, limit: usize) -> ObjResult<Vec<ObjMeta>> {
    self.state.borrow_mut().list_prefix_calls += 1;
    let _ = (prefix, limit);
    Err(ObjErr::Backend(Box::from(
      "list_prefix is forbidden in K02 cursor replay",
    )))
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjListPaginated for FaultObjStore {
  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
}

fn poll_once_and_cancel<F: Future>(fut: F) {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = Box::pin(fut);
  let poll = pinned.as_mut().poll(&mut cx);
  assert!(poll.is_pending(), "expected future to suspend for cancel");
}

async fn temp_disk_cache(tag: &str) -> (PathBuf, RegionCache) {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let path = env::temp_dir().join(format!("anydb-k02-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&path);
  let _ = fs::create_dir_all(&path);
  let disk = open_region_cache(RegionCfg::new(&path, 2, 16 * 1024))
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
) -> (PathBuf, LsmEngine<FaultObjStore>) {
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
  obj.inject(TargetKind::Wal, FaultMode::FailOnce);
  assert!(e1.flush_wal().await.is_err());
  assert_eq!(e1.durable_wal_seq(), 0);

  // flush_wal cancellation before commit keeps queued records intact.
  obj.inject(TargetKind::Wal, FaultMode::PendingOnce);
  poll_once_and_cancel(e1.flush_wal());
  assert_eq!(e1.durable_wal_seq(), 0);

  // SyncWal failure stays invisible and does not advance seq.
  obj.inject(TargetKind::Wal, FaultMode::FailOnce);
  assert!(
    e1.write_batch(
      vec![WalOp::put(b"bad1".to_vec(), b"x".to_vec())],
      Some(DurabilityMode::SyncWal),
    )
    .await
    .is_err()
  );
  assert_eq!(e1.get(b"bad1").await.unwrap(), None);
  assert_eq!(e1.next_seq(), 2);

  // SyncWal cancel before commit stays invisible.
  obj.inject(TargetKind::Wal, FaultMode::PendingOnce);
  poll_once_and_cancel(e1.write_batch(
    vec![WalOp::put(b"bad2".to_vec(), b"y".to_vec())],
    Some(DurabilityMode::SyncWal),
  ));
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
  obj.inject(TargetKind::Wal, FaultMode::CommitThenPendingOnce);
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

  obj.inject(TargetKind::Sst, FaultMode::FailOnce);
  assert!(e1.flush().await.is_err());
  assert_eq!(e1.get(b"k1").await.unwrap(), Some(b"v1".to_vec()));
  assert_eq!(e1.manifest_snapshot().sst_li.len(), 0);

  obj.inject(TargetKind::Sst, FaultMode::PendingOnce);
  poll_once_and_cancel(e1.flush());
  assert_eq!(e1.get(b"k2").await.unwrap(), Some(b"v2".to_vec()));

  // CommitThenPendingOnce writes SST once, then cancels before returning.
  obj.inject(TargetKind::Sst, FaultMode::CommitThenPendingOnce);
  poll_once_and_cancel(e1.flush());
  assert_eq!(e1.get(b"k1").await.unwrap(), Some(b"v1".to_vec()));

  // Retry detects the already-committed SST via head+checksum and never rewrites it.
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

  // Fail and cancel at CAS key and Manifest publish.
  obj.inject(TargetKind::ManifestCas, FaultMode::FailOnce);
  assert!(e1.flush().await.is_err());
  assert_eq!(e1.get(b"m1").await.unwrap(), Some(b"v1".to_vec()));

  obj.inject(TargetKind::ManifestCas, FaultMode::PendingOnce);
  poll_once_and_cancel(e1.flush());

  obj.inject(TargetKind::Manifest, FaultMode::FailOnce);
  assert!(e1.flush().await.is_err());

  obj.inject(TargetKind::Manifest, FaultMode::PendingOnce);
  poll_once_and_cancel(e1.flush());
  assert_eq!(e1.manifest_snapshot().sst_li.len(), 0);

  // Cancel after Manifest actually commits: retry adopts committed version cleanly.
  obj.inject(TargetKind::Manifest, FaultMode::CommitThenPendingOnce);
  poll_once_and_cancel(e1.flush());
  let meta = e1.flush().await.unwrap().unwrap();
  assert_eq!(meta.sst_id, 1);
  assert_eq!(obj.sst_put_count(sst_key), 1);

  // Concurrent remote manifest change triggers ManifestConflict.
  assert_eq!(e1.put(b"m2".to_vec(), b"v2".to_vec()).await.unwrap(), 2);
  let m_key = ObjKey::parse("shard/4/manifest").unwrap();
  let stale_bytes = obj.get(&m_key).await.unwrap();
  obj.put(&m_key, &stale_bytes, PutMode::Overwrite).await.unwrap();
  assert!(matches!(
    e1.flush().await,
    Err(LsmErr::ManifestConflict { .. })
  ));
  assert_eq!(e1.get(b"m2").await.unwrap(), Some(b"v2".to_vec()));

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
    obj.put(&key, &encode_wal_frame(&rec), PutMode::Overwrite)
      .await
      .unwrap();
  }
  // Add explicit unsealed tail with a truncated partial frame.
  let tail_rec = WalRecord::new(
    (total + 1) as u64,
    vec![WalOp::put(b"tail".to_vec(), b"ok".to_vec())],
  )
  .unwrap();
  let mut tail_bytes = encode_wal_frame(&tail_rec);
  tail_bytes.extend_from_slice(&[0x41, 0x57, 0x41]);
  let tail_key = ObjKey::parse(&wal_tail_key_str(5, (total + 1) as u64)).unwrap();
  obj.put(&tail_key, &tail_bytes, PutMode::Overwrite)
    .await
    .unwrap();

  let (dir1, disk1) = temp_disk_cache("rep1").await;
  let cache1 = HybridCache::new(512 * 1024, disk1, obj.clone());
  let e1 = LsmEngine::open_paginated(LsmCfg::new(5, Epoch(1)), obj.clone(), cache1)
    .await
    .unwrap();
  assert_eq!(obj.list_prefix_calls(), 0);
  assert_eq!(e1.get(b"k:0001").await.unwrap(), Some(b"v:0001".to_vec()));
  assert_eq!(e1.get(b"tail").await.unwrap(), Some(b"ok".to_vec()));
  assert_eq!(e1.next_seq(), (total + 2) as u64);

  // Truncating a sealed WAL segment must fail open.
  let sealed_key = ObjKey::parse(&wal_key_str(5, 10)).unwrap();
  let mut sealed = obj.get(&sealed_key).await.unwrap();
  sealed.push(0x99);
  let saved_sealed = obj.get(&sealed_key).await.unwrap();
  obj.put(&sealed_key, &sealed, PutMode::Overwrite).await.unwrap();
  let (dir2, disk2) = temp_disk_cache("rep2").await;
  let cache2 = HybridCache::new(512 * 1024, disk2, obj.clone());
  let err = LsmEngine::open_paginated(LsmCfg::new(5, Epoch(2)), obj.clone(), cache2)
    .await
    .err();
  assert_eq!(err, Some(LsmErr::Format(FormatErr::Truncated)));

  // Deleting a middle sealed segment creates a gap detected by open_paginated.
  obj.put(&sealed_key, &saved_sealed, PutMode::Overwrite).await.unwrap();
  let gap_key = ObjKey::parse(&wal_key_str(5, 20)).unwrap();
  obj.delete(&gap_key).await.unwrap();
  let (dir3, disk3) = temp_disk_cache("rep3").await;
  let cache3 = HybridCache::new(512 * 1024, disk3, obj.clone());
  let gap_err = LsmEngine::open_paginated(LsmCfg::new(5, Epoch(3)), obj, cache3)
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
  obj.inject(TargetKind::Sst, FaultMode::PendingOnce);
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
