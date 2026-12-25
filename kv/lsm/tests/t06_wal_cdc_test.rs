use core::{
  cell::Cell,
  future::{Future, pending},
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{
  env, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::{MIN_BLOCK_SIZE, WalOp, WalRecord};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, WalWindowMeta, wal_key_str};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;
use hio_cache::RegionCfg;

async fn open_lsm<O: ObjStore + Clone + 'static>(
  tag: &str,
  shard_id: u64,
  epoch: u64,
  durability: DurabilityMode,
  obj: O,
) -> (PathBuf, LsmEngine<O, PlatDriver>) {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-lsm-t06-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 16 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  let mut cfg = LsmCfg::new(shard_id, Epoch(epoch));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.durability = durability;
  let lsm = LsmEngine::open(cfg, obj, cache).await.unwrap();
  (dir, lsm)
}

async fn collect_wal_records<O: ObjStore>(
  e: &LsmEngine<O, PlatDriver>,
) -> (WalWindowMeta, Vec<WalRecord>) {
  let meta = e.list_wal_window_meta().await.unwrap();
  let mut records = Vec::new();
  let mut last_seq = None;
  for (first_seq, obj_key) in &meta.sealed_seg_li {
    if let Some(seg) = e.read_wal_segment(*first_seq, obj_key).await.unwrap() {
      for rec in seg.iter() {
        if rec.seq >= meta.min_retained_seq && last_seq.is_none_or(|p| rec.seq > p) {
          last_seq = Some(rec.seq);
          records.push(rec.clone());
        }
      }
    }
  }
  let tail_seq = last_seq.map_or(meta.min_retained_seq, |s| s.saturating_add(1));
  for rec in e.read_wal_tail(tail_seq).await.unwrap() {
    if rec.seq >= meta.min_retained_seq && last_seq.is_none_or(|p| rec.seq > p) {
      last_seq = Some(rec.seq);
      records.push(rec);
    }
  }
  for rec in &meta.pending_li {
    if rec.seq >= meta.min_retained_seq && last_seq.is_none_or(|p| rec.seq > p) {
      last_seq = Some(rec.seq);
      records.push(rec.clone());
    }
  }
  (meta, records)
}

#[hio::test]
async fn t06_wal_read_window_merges_persisted_and_pending_without_dups() {
  let obj = MemObjStore::new();
  let (dir1, e1) = open_lsm("mix", 1, 1, DurabilityMode::AsyncBatch, obj.clone()).await;

  e1.put(b"k1".to_vec(), b"v1".to_vec()).await.unwrap();
  e1.put(b"k2".to_vec(), b"v2".to_vec()).await.unwrap();
  assert!(e1.flush_wal().await.unwrap().is_some());

  // Leave seq 3 in pending_wal without flushing to ObjStore yet.
  e1.put(b"k3".to_vec(), b"v3".to_vec()).await.unwrap();

  let (meta, recs) = collect_wal_records(&e1).await;
  assert!(!meta.has_prefix_gap);
  assert_eq!(meta.min_retained_seq, 1);
  let seqs: Vec<u64> = recs.iter().map(|r| r.seq).collect();
  assert_eq!(seqs, vec![1, 2, 3]);

  // Repeated sealed segment reads share the same Rc<[WalRecord]> with zero deep clone.
  let (first_seq, ref first_key) = meta.sealed_seg_li[0];
  let r1 = e1
    .read_wal_segment(first_seq, first_key)
    .await
    .unwrap()
    .unwrap();
  let r2 = e1
    .read_wal_segment(first_seq, first_key)
    .await
    .unwrap()
    .unwrap();
  assert!(Rc::ptr_eq(&r1, &r2));

  // After close + reopen, all 3 records remain readable cleanly from disk.
  e1.close().await.unwrap();
  let (dir2, e2) = open_lsm("mix2", 1, 2, DurabilityMode::SyncWal, obj).await;
  let (meta2, recs2) = collect_wal_records(&e2).await;
  assert!(!meta2.has_prefix_gap);
  assert_eq!(
    recs2.iter().map(|r| r.seq).collect::<Vec<_>>(),
    vec![1, 2, 3]
  );

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}

#[hio::test]
async fn t06_truncate_wal_before_persists_low_watermark_and_restarts() {
  let obj = MemObjStore::new();
  let (dir1, e1) = open_lsm("wm1", 2, 1, DurabilityMode::SyncWal, obj.clone()).await;
  for i in 1..=6_u32 {
    e1.write_batch(
      vec![WalOp::put(format!("k:{i}").into_bytes(), vec![i as u8])],
      Some(DurabilityMode::SyncWal),
    )
    .await
    .unwrap();
  }

  // Truncate seq < 4: persists Manifest.low_watermark_seq = 4 and removes wal/1..=3.
  let deleted = e1.truncate_wal_before(4).await.unwrap();
  assert_eq!(deleted, 3);
  assert_eq!(e1.low_watermark_seq(), 4);
  assert_eq!(e1.manifest_snapshot().low_watermark_seq, 4);
  for seq in 1..=3 {
    let k = ObjKey::parse(&wal_key_str(2, seq)).unwrap();
    assert!(obj.head(&k).await.is_err(), "wal/{seq} must be deleted");
  }
  for seq in 4..=6 {
    let k = ObjKey::parse(&wal_key_str(2, seq)).unwrap();
    assert!(obj.head(&k).await.is_ok(), "wal/{seq} must be retained");
  }

  e1.close().await.unwrap();
  let (dir2, e2) = open_lsm("wm2", 2, 2, DurabilityMode::SyncWal, obj).await;
  assert_eq!(e2.low_watermark_seq(), 4);
  let (meta, recs) = collect_wal_records(&e2).await;
  assert!(meta.has_prefix_gap);
  assert_eq!(meta.min_retained_seq, 4);
  assert_eq!(
    recs.iter().map(|r| r.seq).collect::<Vec<_>>(),
    vec![4, 5, 6]
  );
  assert_eq!(e2.get(b"k:1").await.unwrap(), Some(vec![1]));

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}

#[hio::test]
async fn t06_in_flight_commit_ts_guard_tracks_min_and_drops_on_cancel() {
  let obj = MemObjStore::new();
  let (dir, e) = open_lsm("guard", 3, 1, DurabilityMode::SyncWal, obj).await;
  assert_eq!(e.min_in_flight_commit_ts(), None);

  let g1 = e.begin_commit_ts(200, 1);
  let g2 = e.begin_commit_ts(100, 5);
  assert_eq!(e.min_in_flight_commit_ts(), Some((100, 5)));
  drop(g2);
  assert_eq!(e.min_in_flight_commit_ts(), Some((200, 1)));

  // Cancelling a future holding a CommitTsGuard never leaks.
  {
    let eng = e.clone();
    let fut = async move {
      let _g3 = eng.begin_commit_ts(50, 0);
      pending::<()>().await;
    };
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut pinned = pin!(fut);
    assert_eq!(pinned.as_mut().poll(&mut cx), Poll::Pending);
    assert_eq!(e.min_in_flight_commit_ts(), Some((50, 0)));
  }
  assert_eq!(e.min_in_flight_commit_ts(), Some((200, 1)));
  drop(g1);
  assert_eq!(e.min_in_flight_commit_ts(), None);

  let _ = fs::remove_dir_all(dir);
}

#[derive(Clone)]
struct CountingObjStore {
  inner: MemObjStore,
  get_cnt: Rc<Cell<usize>>,
  list_cnt: Rc<Cell<usize>>,
}

impl CountingObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      get_cnt: Rc::new(Cell::new(0)),
      list_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStore for CountingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_cnt.set(self.get_cnt.get() + 1);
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

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.list_cnt.set(self.list_cnt.get() + 1);
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[hio::test]
async fn t06_wal_seg_cache_eviction_and_incremental_meta_listing() {
  let obj = CountingObjStore::new();
  let (dir, e) = open_lsm("segcache", 4, 1, DurabilityMode::SyncWal, obj.clone()).await;

  for seq in 1..=68_u64 {
    e.put(
      format!("k:{seq:04}").into_bytes(),
      format!("v:{seq:04}").into_bytes(),
    )
    .await
    .unwrap();
  }

  let list_before = obj.list_cnt.get();
  let meta1 = e.list_wal_window_meta().await.unwrap();
  assert_eq!(meta1.sealed_seg_li.len(), 68);
  let seed_pages = obj.list_cnt.get() - list_before;
  assert_eq!(seed_pages, 2);

  // Subsequent metadata calls must probe incrementally (`start_after = last_key`, 1 page < full scan).
  let list_mid = obj.list_cnt.get();
  let meta2 = e.list_wal_window_meta().await.unwrap();
  assert_eq!(meta2.sealed_seg_li.len(), 68);
  assert_eq!(obj.list_cnt.get() - list_mid, 1);

  obj.get_cnt.set(0);
  let mut first_rcs = Vec::with_capacity(68);
  for (first_seq, obj_key) in &meta2.sealed_seg_li {
    let rec_rc = e
      .read_wal_segment(*first_seq, obj_key)
      .await
      .unwrap()
      .unwrap();
    first_rcs.push((*first_seq, obj_key.clone(), rec_rc));
  }
  assert_eq!(obj.get_cnt.get(), 68);

  // Segments 5..=68 (64 slots) remain cached (`Rc::ptr_eq`, 0 extra gets); older 1..=4 were evicted.
  obj.get_cnt.set(0);
  for (first_seq, obj_key, prev_rc) in &first_rcs[4..] {
    let hit_rc = e
      .read_wal_segment(*first_seq, obj_key)
      .await
      .unwrap()
      .unwrap();
    assert!(Rc::ptr_eq(prev_rc, &hit_rc));
  }
  assert_eq!(obj.get_cnt.get(), 0);

  let (old_seq, ref old_key, ref old_rc) = first_rcs[0];
  let reloaded_rc = e.read_wal_segment(old_seq, old_key).await.unwrap().unwrap();
  assert!(!Rc::ptr_eq(old_rc, &reloaded_rc));
  assert_eq!(obj.get_cnt.get(), 1);

  let _ = fs::remove_dir_all(dir);
}
