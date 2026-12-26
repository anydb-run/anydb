//! Regression tests for `SF12` zero-escape MVCC key layout, co-located intents,
//! single-seek point lookups, short value inline intents, and zero-clone commit encoding.

use core::{cell::Cell, future::Future};
use std::{
  env,
  error::Error,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_kv_txn::{
  LsmKvStore, MVCC_KIND_DATA, MVCC_KIND_INTENT, MVCC_KIND_TXN, MVCC_TRAILER_LEN, PrepareItem,
  PrepareReq, decode_intent_key, decode_mvcc_key, decode_mvcc_ts_only, decode_mvcc_val_with_source,
  encode_intent_key, encode_mvcc_key, encode_mvcc_put_owned, encode_mvcc_val_owned, encode_txn_key,
  encode_user_end, encode_user_prefix, is_meta_key, participant_commit_with_gate,
  participant_prepare_with_gate, scan_intents_page,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{KvErr, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::{Epoch, ShardId};
use hio_cache::RegionCfg;
use hlc_clock::{HlcClock, HlcTs, WallClock};

type TestResult = Result<(), Box<dyn Error>>;

#[derive(Clone)]
struct SharedWallClock(Rc<Cell<u64>>);

impl WallClock for SharedWallClock {
  fn now_ms(&self) -> u64 {
    self.0.get()
  }
}

#[derive(Clone)]
struct CountingObjStore {
  inner: MemObjStore,
  range_read_cnt: Rc<Cell<usize>>,
}

impl CountingObjStore {
  fn new(inner: MemObjStore) -> Self {
    Self {
      inner,
      range_read_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn reset_reads(&self) {
    self.range_read_cnt.set(0);
  }
}

impl ObjStreamStore for CountingObjStore {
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

impl ObjStore for CountingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.range_read_cnt.set(self.range_read_cnt.get() + 1);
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

thread_local! {
  static TMP_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_dir(tag: &str) -> PathBuf {
  let seq = TMP_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-sf12-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

async fn open_counting_store(
  tag: &str,
  obj: CountingObjStore,
  epoch: u64,
  now_ms: Rc<Cell<u64>>,
) -> Result<
  (
    PathBuf,
    LsmKvStore<CountingObjStore, SharedWallClock, hio::PlatDriver>,
  ),
  Box<dyn Error>,
> {
  let dir = next_dir(tag);
  let driver = hio::try_current_driver().ok_or("active hio driver")?;
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 16 * 1024)).await?;
  let cache = HybridCache::new(64 * 1024, disk, obj.clone());
  let cfg = LsmCfg::new(1, Epoch::new(epoch));
  let engine = LsmEngine::open_with_cache(cfg, obj, cache).await?;
  let clock = HlcClock::new(SharedWallClock(now_ms), 5_000)?;
  let store = LsmKvStore::new(clock, vec![engine], epoch)?;
  Ok((dir, store))
}

#[test]
fn sf12_row_key_18b_zero_escape_within_31_bytes() {
  // 18-byte relational row key containing 13 zero bytes (previously expanded to 45B).
  let row_key = [
    b't', 0, 0, 0, 1, b'_', b'r', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 42_u8,
  ];
  assert_eq!(row_key.len(), 18);

  let ts = HlcTs::new(987_654, 12);
  let enc = encode_mvcc_key(&row_key, ts);
  assert_eq!(enc.len(), 31);
  assert_eq!(MVCC_TRAILER_LEN, 13);
  assert_eq!(&enc[..18], &row_key);
  assert_eq!(enc[30], MVCC_KIND_DATA);
  assert_eq!(decode_mvcc_key(&enc), Some((row_key.to_vec(), ts)));
  assert_eq!(decode_mvcc_ts_only(&enc), Some(ts));
  assert!(!is_meta_key(&enc));

  // Verify co-located ordering: intent < ts=MAX < ts=new < ts=old < ts=ZERO < end.
  let k_intent = encode_intent_key(&row_key);
  let k_max = encode_mvcc_key(&row_key, HlcTs::new(u64::MAX, u32::MAX));
  let k_zero = encode_mvcc_key(&row_key, HlcTs::ZERO);
  let k_end = encode_user_end(&row_key);
  assert_eq!(k_intent.len(), 31);
  assert_eq!(k_intent[30], MVCC_KIND_INTENT);
  assert!(is_meta_key(&k_intent));
  assert_eq!(decode_intent_key(&k_intent), Some(row_key.to_vec()));
  assert!(k_intent < k_max);
  assert!(k_max < enc);
  assert!(enc < k_zero);
  assert!(k_zero < k_end);
  assert_eq!(encode_user_prefix(&row_key), k_intent);

  // A user key starting with `TXN_KEY_PREFIX` bytes is not misclassified as metadata.
  let tricky_user = [0x00_u8, 0x02, 0x10, 0x20];
  let tricky_data = encode_mvcc_key(&tricky_user, ts);
  assert!(!is_meta_key(&tricky_data));
  let txn_k = encode_txn_key(ts, 99);
  assert_eq!(txn_k.last().copied(), Some(MVCC_KIND_TXN));
  assert!(is_meta_key(&txn_k));
  assert_eq!(decode_mvcc_key(&txn_k), None);

  // Owned value encoding consumes payload buffers directly without cloning.
  let owned_put = encode_mvcc_put_owned(b"hello-zero-clone".to_vec(), 0);
  assert_eq!(
    decode_mvcc_val_with_source(&owned_put),
    Some((Some(b"hello-zero-clone".as_slice()), 0))
  );
  let sourced_put = encode_mvcc_val_owned(WriteOp::Put(b"abc".to_vec()), 7);
  assert_eq!(
    decode_mvcc_val_with_source(&sourced_put),
    Some((Some(b"abc".as_slice()), 7))
  );
  let sourced_del = encode_mvcc_val_owned(WriteOp::Delete, 5);
  assert_eq!(decode_mvcc_val_with_source(&sourced_del), Some((None, 5)));
}

#[hio::test]
async fn sf12_colocated_point_lookup_reads_single_block_and_respects_newer_intent() -> TestResult {
  let mem = MemObjStore::new();
  let obj = CountingObjStore::new(mem.clone());
  let now_ms = Rc::new(Cell::new(10_000));
  let (dir1, store1) =
    open_counting_store("seek-write", obj.clone(), 1, Rc::clone(&now_ms)).await?;
  let shard1 = store1.shard(0).ok_or("missing shard 0")?.clone();
  let fence = store1.shard_fence(b"k/target")?;

  // Populate multiple keys so SST contains >1 data block, then flush to object store.
  let mut items = Vec::with_capacity(120);
  for i in 0..120_u16 {
    items.push(WriteItem {
      key: format!("a/pad/{i:04}").into_bytes(),
      op: WriteOp::Put(vec![0xAB_u8; 256]),
      cond: WriteCond::None,
    });
  }
  items.push(WriteItem {
    key: b"z/target".to_vec(),
    op: WriteOp::Put(b"steady-val".to_vec()),
    cond: WriteCond::None,
  });
  let commit_ts = store1.write_batch(&[fence], &items, None).await?;
  shard1.flush().await?;
  shard1.close().await?;
  drop(shard1);
  drop(store1);

  // Reopen with a cold cache so SST reads issue real `range_read` calls.
  let (dir2, store2) = open_counting_store("seek-cold", obj.clone(), 2, Rc::clone(&now_ms)).await?;
  let shard2 = store2.shard(0).ok_or("missing shard 0")?.clone();
  // Warm SST footer/index/filter via an unrelated key in an earlier block.
  assert!(
    store2
      .get(b"a/pad/0000", Some(commit_ts), None)
      .await?
      .is_some()
  );

  obj.reset_reads();
  assert_eq!(
    store2.get(b"z/target", Some(commit_ts), None).await?,
    Some(b"steady-val".to_vec())
  );
  // Co-located single-seek point lookup only fetches the target data block (1 range read).
  assert_eq!(obj.range_read_cnt.get(), 1);

  // Stage an intent strictly AFTER `commit_ts`: snapshot reads at `commit_ts` ignore it in 1 seek.
  now_ms.set(11_000);
  let clock = HlcClock::new(SharedWallClock(Rc::clone(&now_ms)), 5_000)?;
  let future_start = clock.now()?;
  assert!(future_start > commit_ts);
  participant_prepare_with_gate(
    &shard2,
    &clock,
    PrepareReq {
      txn_id: 501,
      start_ts: future_start,
      primary_key: b"z/target".to_vec(),
      is_primary: true,
      lock_ttl_ms: 5_000,
      item_li: vec![PrepareItem {
        key: b"z/target".to_vec(),
        op: WriteOp::Put(b"v2".to_vec()),
        cond: WriteCond::None,
        txn_source: 0,
        conflict_ts: future_start,
      }],
    },
    store2.key_gates(),
  )
  .await?;
  assert_eq!(
    store2.get(b"z/target", Some(commit_ts), None).await?,
    Some(b"steady-val".to_vec())
  );

  // Reader at `future_start` sees the co-located intent and returns `KeyLocked`.
  assert_eq!(
    store2.get(b"z/target", Some(future_start), None).await,
    Err(KvErr::KeyLocked)
  );

  let next_commit = clock.now()?;
  participant_commit_with_gate(
    &shard2,
    &clock,
    501,
    future_start,
    next_commit,
    store2.key_gates(),
  )
  .await?;
  assert_eq!(
    store2.get(b"z/target", Some(next_commit), None).await?,
    Some(b"v2".to_vec())
  );

  shard2.close().await?;
  drop(shard2);
  drop(store2);
  let _ = fs::remove_dir_all(&dir1);
  let _ = fs::remove_dir_all(&dir2);
  let _ = ShardId(1);
  Ok(())
}

#[hio::test]
async fn sf12_scan_intents_page_skips_colocated_data_versions_and_inlines_short_val() -> TestResult
{
  let obj = CountingObjStore::new(MemObjStore::new());
  let now_ms = Rc::new(Cell::new(1_000));
  let (dir, store) = open_counting_store("scan-intents", obj, 1, Rc::clone(&now_ms)).await?;
  let shard = store.shard(0).ok_or("missing shard 0")?.clone();
  let fence = store.shard_fence(b"k/01")?;

  // Create many committed MVCC versions between two keys that hold intents.
  for round in 0..24_u8 {
    now_ms.set(1_000 + u64::from(round) * 10);
    store
      .write_batch(
        &[fence],
        &[
          WriteItem {
            key: b"k/02_mid".to_vec(),
            op: WriteOp::Put(vec![round; 8]),
            cond: WriteCond::None,
          },
          WriteItem {
            key: b"k/03_mid".to_vec(),
            op: WriteOp::Put(vec![round; 8]),
            cond: WriteCond::None,
          },
        ],
        None,
      )
      .await?;
  }

  let clock = HlcClock::new(SharedWallClock(Rc::clone(&now_ms)), 5_000)?;
  let start_ts = clock.now()?;
  let pk = b"remote_primary_key_for_2pc_routing".to_vec();
  participant_prepare_with_gate(
    &shard,
    &clock,
    PrepareReq {
      txn_id: 88,
      start_ts,
      primary_key: pk.clone(),
      is_primary: false,
      lock_ttl_ms: 5_000,
      item_li: vec![
        PrepareItem {
          key: b"k/01_first".to_vec(),
          op: WriteOp::Put(b"tiny".to_vec()),
          cond: WriteCond::None,
          txn_source: 0,
          conflict_ts: start_ts,
        },
        PrepareItem {
          key: b"k/04_last".to_vec(),
          op: WriteOp::Put(b"longer-payload".to_vec()),
          cond: WriteCond::None,
          txn_source: 0,
          conflict_ts: start_ts,
        },
      ],
    },
    store.key_gates(),
  )
  .await?;

  // Verify 4B inline intent takes exactly 40B in LSM without extra payload tail or primary_key.
  let raw_tiny = shard
    .get(&encode_intent_key(b"k/01_first"))
    .await?
    .ok_or("missing tiny intent")?;
  assert_eq!(raw_tiny.len(), 40);

  // Forward paginated scan skips all 48 co-located MVCC data entries in between.
  let (p1, has_more) = scan_intents_page(&shard, b"k/", b"k0", false, 1).await?;
  assert!(has_more);
  assert_eq!(p1.len(), 1);
  assert_eq!(p1[0].0, b"k/01_first");
  assert_eq!(p1[0].1.primary_key, pk);

  let (p2, has_more2) = scan_intents_page(&shard, b"k/02", b"k0", false, 4).await?;
  assert!(!has_more2);
  assert_eq!(p2.len(), 1);
  assert_eq!(p2[0].0, b"k/04_last");

  // Reverse scan also discovers both intents across co-located data versions.
  let (rev, rev_more) = scan_intents_page(&shard, b"k/", b"k0", true, 1).await?;
  assert!(rev_more);
  assert_eq!(rev.len(), 1);
  assert_eq!(rev[0].0, b"k/04_last");

  shard.close().await?;
  drop(shard);
  drop(store);
  let _ = fs::remove_dir_all(&dir);
  Ok(())
}
