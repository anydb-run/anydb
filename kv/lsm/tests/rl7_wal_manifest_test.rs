use core::{
  cell::RefCell,
  future::Future,
  mem,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_kv_format::{
  CodecKind, EntryKind, FilterKeyDomain, FormatErr, Manifest, SstBuilder, SstMeta, WalOp,
  WalRecord, encode_manifest, encode_wal_batch_ref,
};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;

#[derive(Clone, Default)]
struct WalFaultObj {
  inner: MemObjStore,
  commit_then_pending_wal: Rc<RefCell<bool>>,
}

struct PendingOnce;

impl Future for PendingOnce {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    Poll::Pending
  }
}

impl ObjStreamStore for WalFaultObj {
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

impl ObjStore for WalFaultObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let inject = key.as_str().contains("/wal/")
      && mem::replace(&mut *self.commit_then_pending_wal.borrow_mut(), false);
    let meta = self.inner.put(key, data, cond).await?;
    if inject {
      PendingOnce.await;
      return Err(ObjErr::Cancelled);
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

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn poll_once_and_cancel<F: Future>(fut: F) {
  let mut pinned = pin!(fut);
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  assert!(matches!(pinned.as_mut().poll(&mut cx), Poll::Pending));
}

async fn open_eng(
  shard_id: u64,
  epoch: u64,
  obj: WalFaultObj,
  mut cfg: LsmCfg,
) -> LsmEngine<WalFaultObj, PlatDriver, MockHybridCache> {
  cfg.shard_id = shard_id;
  cfg.epoch = Epoch(epoch);
  cfg.scope = format!("shard:{shard_id}").into_boxed_str();
  cfg.durability = DurabilityMode::AsyncBatch;
  let cache = MockHybridCache::new(MockCacheCfg::default());
  LsmEngine::open_with_cache(cfg, obj, cache).await.unwrap()
}

#[hio::test]
async fn rl7_01_wal_overwrite_after_cancel_refreshes_cdc_segment_cache() {
  let obj = WalFaultObj::default();
  let eng = open_eng(51, 1, obj.clone(), LsmCfg::new(51, Epoch(1))).await;

  for i in 1_u64..=5 {
    let k = format!("k_{i}").into_bytes();
    let v = format!("v_{i}").into_bytes();
    assert_eq!(eng.put(k, v).await.unwrap(), i);
  }

  // Persist wal/0001 with seq 1..=5 in ObjStore, then cancel flush_wal before local pending trims.
  *obj.commit_then_pending_wal.borrow_mut() = true;
  poll_once_and_cancel(eng.flush_wal());

  let wal_key_1 = ObjKey::parse("shard/51/wal/00000000000000000001").unwrap();
  let cached_first = eng.read_wal_segment(1, &wal_key_1).await.unwrap().unwrap();
  let seqs_first: Vec<u64> = cached_first.iter().map(|r| r.seq).collect();
  assert_eq!(seqs_first, vec![1, 2, 3, 4, 5]);

  // Append seq 6 and flush_wal. Under LR2_30 frozen segment boundaries, wal/0001 keeps [1..=5]
  // and seq 6 lands in a new segment wal/0006.
  assert_eq!(eng.put(b"k_6".to_vec(), b"v_6".to_vec()).await.unwrap(), 6);
  assert_eq!(eng.flush_wal().await.unwrap(), Some(6));

  let after = eng.read_wal_segment(1, &wal_key_1).await.unwrap().unwrap();
  let seqs_after: Vec<u64> = after.iter().map(|r| r.seq).collect();
  assert_eq!(seqs_after, vec![1, 2, 3, 4, 5]);

  let wal_key_6 = ObjKey::parse("shard/51/wal/00000000000000000006").unwrap();
  let seg_6 = eng.read_wal_segment(6, &wal_key_6).await.unwrap().unwrap();
  let seqs_6: Vec<u64> = seg_6.iter().map(|r| r.seq).collect();
  assert_eq!(seqs_6, vec![6]);
}

#[hio::test]
async fn rl7_01_truncate_wal_before_never_deletes_unflushed_overwritten_wal() {
  let obj = WalFaultObj::default();

  // Seed shard 53 with flushed SST covering seq 1..=5 (`wal_flushed_seq = 5`),
  // while wal/0001 in ObjStore actually holds seq 1..=6 (`seq = 6` only durable in WAL).
  let mut builder = SstBuilder::new(4096);
  for i in 1_u64..=5 {
    builder
      .push(
        format!("k_{i}").as_bytes(),
        EntryKind::Put,
        format!("v_{i}").as_bytes(),
      )
      .unwrap();
  }
  let built = builder.finish().unwrap();
  let sst_key = ObjKey::parse("shard/53/sst/00000000000000000001").unwrap();
  obj
    .inner
    .put(&sst_key, &built.bytes, PutCond::fence("shard:53", Epoch(1)))
    .await
    .unwrap();
  let manifest = Manifest {
    shard_id: 53,
    epoch: 1,
    edit_seq: 1,
    next_sst_id: 2,
    wal_flushed_seq: 5,
    low_watermark_seq: 0,
    sst_li: vec![SstMeta::new(
      1,
      0,
      built.min_key,
      built.max_key,
      built.bytes.len() as u64,
      built.entry_cnt,
      FilterKeyDomain::FullKey,
    )],
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 1,
  };
  let m_bytes = encode_manifest(&manifest).unwrap();
  let m_key = ObjKey::parse("shard/53/manifest").unwrap();
  obj
    .inner
    .put(&m_key, &m_bytes, PutCond::fence("shard:53", Epoch(1)))
    .await
    .unwrap();

  let ops1_5: Vec<Vec<WalOp>> = (1_u64..=5)
    .map(|i| {
      vec![WalOp::put(
        format!("k_{i}").into_bytes(),
        format!("v_{i}").into_bytes(),
      )]
    })
    .collect();
  let recs1_5: Vec<(u64, &[WalOp])> = ops1_5
    .iter()
    .enumerate()
    .map(|(i, op)| (i as u64 + 1, op.as_slice()))
    .collect();
  let payload_1_5 = encode_wal_batch_ref(&recs1_5, CodecKind::Raw).unwrap();
  let wal_key_1 = ObjKey::parse("shard/53/wal/00000000000000000001").unwrap();
  obj
    .inner
    .put(
      &wal_key_1,
      &payload_1_5,
      PutCond::fence("shard:53", Epoch(1)),
    )
    .await
    .unwrap();

  let eng = open_eng(53, 2, obj.clone(), LsmCfg::new(53, Epoch(2))).await;
  // Warm CDC wal_seg_cache with the 1..=5 view.
  let warm = eng.read_wal_segment(1, &wal_key_1).await.unwrap().unwrap();
  assert_eq!(warm.len(), 5);

  // Overwrite wal/0001 directly via a new Record batch (1..=6) simulating a prior cancelled writer.
  let mut ops1_6 = ops1_5;
  ops1_6.push(vec![WalOp::put(b"k_6".to_vec(), b"v_6".to_vec())]);
  let recs1_6: Vec<(u64, &[WalOp])> = ops1_6
    .iter()
    .enumerate()
    .map(|(i, op)| (i as u64 + 1, op.as_slice()))
    .collect();
  let payload_1_6 = encode_wal_batch_ref(&recs1_6, CodecKind::Raw).unwrap();
  obj
    .inner
    .put(
      &wal_key_1,
      &payload_1_6,
      PutCond::fence("shard:53", Epoch(2)),
    )
    .await
    .unwrap();
  let _ = WalRecord::new(6, ops1_6[5].clone()).unwrap();

  // Even when wal_seg_cache still holds 1..=5, truncate_wal_before(6) must inspect real obj and retain wal/0001.
  let deleted = eng.truncate_wal_before(6).await.unwrap();
  assert_eq!(deleted, 0);
  let wal_meta = obj.inner.head(&wal_key_1).await.unwrap();
  assert_eq!(wal_meta.size_byte, payload_1_6.len() as u64);

  let reopened = open_eng(53, 3, obj, LsmCfg::new(53, Epoch(3))).await;
  assert_eq!(reopened.get(b"k_6").await.unwrap(), Some(b"v_6".to_vec()));
}

#[hio::test]
async fn rl7_06_commit_version_edit_rejects_limit_overflow_before_remote_put() {
  let obj = WalFaultObj::default();
  let mut cfg = LsmCfg::new(52, Epoch(1));
  cfg.manifest_checkpoint_interval = 16;
  cfg.manifest_limits.max_sst_cnt = 2;
  let eng = open_eng(52, 1, obj.clone(), cfg).await;

  eng.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
  let s1 = eng.flush().await.unwrap().unwrap();
  eng.put(b"b".to_vec(), b"2".to_vec()).await.unwrap();
  let s2 = eng.flush().await.unwrap().unwrap();
  assert_eq!(eng.manifest_snapshot().edit_seq, 3);

  // Adding a 3rd SST violates manifest_limits.max_sst_cnt=2 BEFORE publishing manifest.edit/0004.
  eng.put(b"c".to_vec(), b"3".to_vec()).await.unwrap();
  let res = eng.flush().await;
  assert!(matches!(
    res,
    Err(LsmErr::Format(FormatErr::PayloadTooLarge {
      len: 3,
      limit: 2
    }))
  ));
  let edit4_key = ObjKey::parse("shard/52/manifest.edit/00000000000000000004").unwrap();
  assert!(matches!(
    obj.inner.head(&edit4_key).await,
    Err(ObjErr::NotFound)
  ));
  assert_eq!(eng.manifest_snapshot().edit_seq, 3);

  // Compaction reducing 2 SSTs -> 1 SST fits max_sst_cnt=2 and reuses edit_seq=4 without ManifestConflict.
  let mut b = SstBuilder::new(4096).with_level(1).unwrap();
  b.push(b"a", EntryKind::Put, b"1").unwrap();
  b.push(b"b", EntryKind::Put, b"2").unwrap();
  let built = b.finish().unwrap();
  let l1_id = eng.manifest_snapshot().next_sst_id;
  let l1_key = ObjKey::parse(&format!("shard/52/sst/{l1_id:020}")).unwrap();
  obj
    .inner
    .put(&l1_key, &built.bytes, PutCond::fence("shard:52", Epoch(1)))
    .await
    .unwrap();
  let l1_meta = SstMeta::new(
    l1_id,
    1,
    built.min_key,
    built.max_key,
    built.bytes.len() as u64,
    built.entry_cnt,
    FilterKeyDomain::FullKey,
  );
  let ver = eng
    .publish_compaction(&[s1.sst_id, s2.sst_id], vec![l1_meta])
    .await
    .unwrap();
  assert_eq!(ver, 4);
  assert_eq!(eng.manifest_snapshot().sst_li.len(), 1);
}
