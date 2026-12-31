//! Regression tests for `SF12` zero-escape MVCC key layout, co-located intents,
//! single-seek point lookups, short value inline intents, and zero-clone commit encoding.

use core::{
  cell::Cell,
  cmp::Ordering,
  future::{Future, pending},
  pin::Pin,
  task::{Context, Waker},
};
use std::{
  collections::BTreeMap,
  env,
  error::Error,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::FilterKeyDomain;
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_kv_txn::{
  LsmKvStore, MVCC_KIND_DATA, MVCC_KIND_INTENT, MVCC_KIND_TXN, MVCC_KIND_TXN_FLOOR,
  MVCC_KIND_TXN_TRACK, MVCC_TRAILER_LEN, PrepareItem, PrepareReq, TXN_FLOOR_KEY, decode_intent_key,
  decode_mvcc_key, decode_mvcc_ts_only, decode_mvcc_val, decode_mvcc_val_with_source,
  decode_txn_key, decode_txn_track_key, encode_intent_key, encode_mvcc_key, encode_mvcc_put_owned,
  encode_mvcc_val_owned, encode_txn_key, encode_txn_track_key, encode_user_end, encode_user_prefix,
  is_meta_key, participant_commit_with_gate, participant_prepare_with_gate, scan_intents_page,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{KeyRange, KvBatch, KvErr, KvStore, KvTxn, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId};
use hio::buf::io_align;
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
  hold_reads: Rc<Cell<bool>>,
}

impl CountingObjStore {
  fn new(inner: MemObjStore) -> Self {
    Self {
      inner,
      range_read_cnt: Rc::new(Cell::new(0)),
      hold_reads: Rc::new(Cell::new(false)),
    }
  }

  fn reset_reads(&self) {
    self.range_read_cnt.set(0);
  }
}

impl ObjStreamStore for CountingObjStore {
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

impl ObjStore for CountingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.range_read_cnt.set(self.range_read_cnt.get() + 1);
    if self.hold_reads.get() {
      pending::<()>().await;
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
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64)).await?;
  let cache = HybridCache::new(64 * 1024, disk);
  let cfg = LsmCfg::mvcc(1, Epoch::new(epoch));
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

#[hio::test]
async fn ul1_23_local_transactions_release_read_pins_on_every_exit() -> TestResult {
  let obj = CountingObjStore::new(MemObjStore::new());
  let (dir, store) = open_counting_store("readers", obj, 1, Rc::new(Cell::new(10_000))).await?;
  let clone = store.clone();
  assert_eq!(clone.oldest_local_read_ts(), None);
  let mut reader = store.begin(None).await?;
  let start = reader.start_ts();
  let middle = clone.begin(None).await?;
  let last = clone.begin(None).await?;
  assert_eq!(start.physical_ms, last.start_ts().physical_ms);
  assert!(start < middle.start_ts() && middle.start_ts() < last.start_ts());
  middle.rollback().await?;
  assert_eq!(clone.oldest_local_read_ts(), Some(start));
  let fence = [store.shard_fence(b"k")?];
  let mut writer = clone.begin(None).await?;
  writer.put(b"k".to_vec(), b"new".to_vec())?;
  writer.commit(&fence, None).await?;
  assert_eq!(reader.get(b"k", None).await?, None);
  reader.put(b"k".to_vec(), b"stale".to_vec())?;
  assert_eq!(reader.commit(&fence, None).await, Err(KvErr::Conflict));
  assert_eq!(store.oldest_local_read_ts(), Some(last.start_ts()));
  drop(last);
  assert_eq!(clone.oldest_local_read_ts(), None);

  let abort = store.begin(None).await?;
  let abort_ts = abort.start_ts();
  let commit = abort.commit(&fence, None);
  assert_eq!(clone.oldest_local_read_ts(), Some(abort_ts));
  drop(commit);
  assert_eq!(store.oldest_local_read_ts(), None);
  let completed = store.begin(None).await?;
  completed.commit(&fence, None).await?;
  assert_eq!(store.oldest_local_read_ts(), None);
  store.shard(0).ok_or("missing shard")?.close().await?;
  fs::remove_dir_all(dir)?;
  Ok(())
}

fn poll_blocked<F: Future>(fut: F) -> Pin<Box<F>> {
  let mut fut = Box::pin(fut);
  assert!(
    fut
      .as_mut()
      .poll(&mut Context::from_waker(Waker::noop()))
      .is_pending()
  );
  fut
}

#[hio::test]
async fn ul1_23_overlapping_snapshot_reads_release_only_their_own_pins_on_cancel() -> TestResult {
  let obj = CountingObjStore::new(MemObjStore::new());
  let now = Rc::new(Cell::new(10_000));
  let (dir, store) = open_counting_store("read-pin-write", obj.clone(), 1, Rc::clone(&now)).await?;
  let fence = [store.shard_fence(b"k")?];
  let mut writer = store.begin(None).await?;
  writer.put(b"k".to_vec(), b"v".to_vec())?;
  let ts = writer.commit(&fence, None).await?.commit_ts;
  let shard = store.shard(0).ok_or("missing shard")?;
  shard.flush().await?;
  shard.close().await?;
  drop(store);
  let (dir2, store) = open_counting_store("read-pin-cold", obj.clone(), 2, now).await?;
  obj.hold_reads.set(true);
  let keys = [b"k".as_slice()];
  let range = KeyRange::forward(b"k", b"z", 1);
  let mut batch = KvBatch::new();
  let get = poll_blocked(store.get(b"k", Some(ts), None));
  let versioned = poll_blocked(store.get_versioned(b"k", Some(ts), None));
  assert_eq!(store.oldest_local_read_ts(), Some(ts));
  drop(get);
  assert_eq!(store.oldest_local_read_ts(), Some(ts));
  drop(versioned);
  assert_eq!(store.oldest_local_read_ts(), None);
  let many = poll_blocked(store.batch_get(&keys, Some(ts), None));
  assert_eq!(store.oldest_local_read_ts(), Some(ts));
  let scan = poll_blocked(store.scan(&range, Some(HlcTs::ZERO), None));
  assert_eq!(store.oldest_local_read_ts(), Some(HlcTs::ZERO));
  drop(scan);
  assert_eq!(store.oldest_local_read_ts(), Some(ts));
  drop(many);
  assert_eq!(store.oldest_local_read_ts(), None);
  let into = poll_blocked(store.scan_into(&range, Some(ts), &mut batch, None));
  assert_eq!(store.oldest_local_read_ts(), Some(ts));
  drop(into);
  assert_eq!(store.oldest_local_read_ts(), None);
  obj.hold_reads.set(false);
  assert_eq!(store.get(b"k", Some(ts), None).await?, Some(b"v".to_vec()));
  assert_eq!(store.oldest_local_read_ts(), None);
  store.shard(0).ok_or("missing shard")?.close().await?;
  fs::remove_dir_all(dir)?;
  fs::remove_dir_all(dir2)?;
  Ok(())
}

#[test]
fn sf12_edge_keys_adjacent_kinds_and_corrupt_tail_rejection() {
  let domain = FilterKeyDomain::UserKeyPrefix;
  let ts_hi = HlcTs::new(500_000, 9);
  let ts_lo = HlcTs::new(100_000, 2);
  let big_composite: Vec<u8> = [
    b"z/cmp\x00".as_slice(),
    &[0_u8; 16],
    &[0xFF_u8; 16],
    &[0x5A_u8; 122],
  ]
  .concat();
  assert_eq!(big_composite.len(), 160);
  let sample_keys: Vec<Vec<u8>> = vec![
    vec![],
    vec![0],
    vec![0; 13],
    vec![0x00, 0x02, 0, 0, 0, 0, 0, 0, 0, 1],
    vec![0x00, 0x04, 0, 0, b'T', b'X', b'N', b'F', b'L', b'R'],
    b"a".to_vec(),
    b"a\x00".to_vec(),
    b"a\x00\x00".to_vec(),
    b"ab".to_vec(),
    b"k\x00\x00\x00".to_vec(),
    big_composite.clone(),
  ];

  // Build keys in strict logical oracle order and verify domain cmp_keys matches bit-for-bit.
  type KeyOracle = (Vec<u8>, u8, u64, u32);
  let mut ordered: Vec<(KeyOracle, Vec<u8>)> = Vec::new();
  for uk in &sample_keys {
    let k_int = encode_intent_key(uk);
    let k_hi = encode_mvcc_key(uk, ts_hi);
    let k_lo = encode_mvcc_key(uk, ts_lo);
    let k_zero = encode_mvcc_key(uk, HlcTs::ZERO);
    let k_end = encode_user_end(uk);
    assert_eq!(k_int.len(), uk.len() + MVCC_TRAILER_LEN);
    assert_eq!(k_hi.len(), uk.len() + MVCC_TRAILER_LEN);
    assert_eq!(k_end.len(), uk.len() + MVCC_TRAILER_LEN);
    assert_eq!(decode_intent_key(&k_int).as_deref(), Some(uk.as_slice()));
    assert_eq!(decode_mvcc_key(&k_hi), Some((uk.clone(), ts_hi)));
    assert_eq!(decode_mvcc_ts_only(&k_lo), Some(ts_lo));
    assert!(is_meta_key(&k_int));
    assert!(!is_meta_key(&k_hi));
    assert_eq!(decode_mvcc_key(&k_int), None);
    assert_eq!(decode_intent_key(&k_hi), None);
    ordered.push(((uk.clone(), 0, 0, 0), k_int));
    ordered.push(((uk.clone(), 1, !ts_hi.physical_ms, !ts_hi.logical), k_hi));
    ordered.push(((uk.clone(), 1, !ts_lo.physical_ms, !ts_lo.logical), k_lo));
    ordered.push(((uk.clone(), 1, u64::MAX, u32::MAX), k_zero));
    ordered.push(((uk.clone(), 0xFF, u64::MAX, u32::MAX), k_end));
  }
  assert_eq!(encode_mvcc_key(b"", ts_hi).len(), 13);
  for pair in ordered.windows(2) {
    assert_eq!(pair[0].0.cmp(&pair[1].0), Ordering::Less);
    assert_eq!(domain.cmp_keys(&pair[0].1, &pair[1].1), Ordering::Less);
  }

  // Verify adjacent 2PC decision, track, and floor metadata ordering and cross-kind isolation.
  let (t1, t2, t3) = (HlcTs::new(100, 1), HlcTs::new(100, 2), HlcTs::new(101, 0));
  let meta_seq = [
    encode_txn_key(t1, 1),
    encode_txn_key(t1, 2),
    encode_txn_key(t2, 0),
    encode_txn_key(t3, 0),
    encode_txn_track_key(t1, 1),
    TXN_FLOOR_KEY.to_vec(),
  ];
  for pair in meta_seq.windows(2) {
    assert_eq!(domain.cmp_keys(&pair[0], &pair[1]), Ordering::Less);
  }
  for k in &meta_seq {
    assert!(is_meta_key(k));
    assert_eq!(decode_mvcc_key(k), None);
    assert_eq!(decode_mvcc_ts_only(k), None);
    assert_eq!(decode_intent_key(k), None);
  }
  assert_eq!(decode_txn_key(&meta_seq[0]), Some((t1, 1)));
  assert_eq!(decode_txn_track_key(&meta_seq[0]), None);
  assert_eq!(decode_txn_track_key(&meta_seq[4]), Some((t1, 1)));
  assert_eq!(decode_txn_key(&meta_seq[4]), None);
  assert_eq!(meta_seq[4].last().copied(), Some(MVCC_KIND_TXN_TRACK));
  assert_eq!(TXN_FLOOR_KEY.last().copied(), Some(MVCC_KIND_TXN_FLOOR));

  // Corrupt or truncated trailers and value tags must be rejected.
  for len in 0..MVCC_TRAILER_LEN {
    let short = vec![0_u8; len];
    assert_eq!(decode_mvcc_key(&short), None);
    assert_eq!(decode_mvcc_ts_only(&short), None);
    assert_eq!(decode_intent_key(&short), None);
  }
  let valid_data = encode_mvcc_key(b"a\x00", ts_hi);
  assert_eq!(decode_mvcc_key(&valid_data[..valid_data.len() - 1]), None);
  for bad_kind in [MVCC_KIND_INTENT, MVCC_KIND_TXN, 0xFF] {
    let mut bad = valid_data.clone();
    *bad.last_mut().expect("tail") = bad_kind;
    assert_eq!(decode_mvcc_key(&bad), None);
    assert_eq!(decode_mvcc_ts_only(&bad), None);
  }
  for off in 0..12 {
    let mut bad_int = encode_intent_key(b"k");
    bad_int[off + 1] = 1;
    assert_eq!(decode_intent_key(&bad_int), None);
  }
  let tx_len = meta_seq[0].len();
  assert_eq!(decode_txn_key(&meta_seq[0][..tx_len - 1]), None);
  assert_eq!(decode_txn_track_key(&meta_seq[4][..tx_len - 1]), None);
  let mut bad_tx = meta_seq[0].clone();
  bad_tx[tx_len - 1] = MVCC_KIND_DATA;
  assert_eq!(decode_txn_key(&bad_tx), None);
  for bad_val in [
    &b""[..],
    &[0x04],
    &[0x00, 0x00],
    &[0x02],
    &[1, 2, 0x02],
    &[0x03],
  ] {
    assert_eq!(decode_mvcc_val(bad_val), None);
    assert_eq!(decode_mvcc_val_with_source(bad_val), None);
  }
}

#[hio::test]
async fn sf12_reopen_point_lookup_range_oracle_and_three_round_determinism() -> TestResult {
  let big_comp: Vec<u8> = [
    b"z/cmp\x00".as_slice(),
    &[0_u8; 16],
    &[0xFF_u8; 16],
    &[0x5A_u8; 122],
  ]
  .concat();
  let corpus: Vec<(Vec<u8>, Vec<u8>)> = vec![
    (vec![0], b"v-z1".to_vec()),
    (vec![0; 13], b"v-z13".to_vec()),
    (vec![0x00, 0x02, 0, 0, 0, 0, 0, 0, 0, 1], b"v-pfx2".to_vec()),
    (
      vec![0x00, 0x04, 0, 0, b'T', b'X', b'N', b'F', b'L', b'R'],
      b"v-flr".to_vec(),
    ),
    (b"a".to_vec(), b"v-a-1".to_vec()),
    (b"a\x00".to_vec(), b"v-a0-1".to_vec()),
    (b"a\x00\x00".to_vec(), b"v-a00".to_vec()),
    (b"ab".to_vec(), b"v-ab".to_vec()),
    (b"k\x00\x00\x00".to_vec(), b"v-k000".to_vec()),
    (big_comp.clone(), b"v-comp".to_vec()),
  ];
  let mut baseline: Option<Vec<(Vec<u8>, Vec<u8>)>> = None;
  let mk_put = |key: Vec<u8>, val: Vec<u8>| WriteItem {
    key,
    op: WriteOp::Put(val),
    cond: WriteCond::None,
  };
  for round in 0..3_u8 {
    let mem = MemObjStore::new();
    let obj = CountingObjStore::new(mem.clone());
    let now_ms = Rc::new(Cell::new(20_000));
    let (dir1, store1) =
      open_counting_store(&format!("r{round}-w"), obj.clone(), 1, Rc::clone(&now_ms)).await?;
    let shard1 = store1.shard(0).ok_or("missing shard")?.clone();
    let fence = store1.shard_fence(b"a")?;

    let mut oracle_t1: BTreeMap<Vec<u8>, Vec<u8>> = corpus.iter().cloned().collect();
    for i in 0..80_u16 {
      oracle_t1.insert(format!("m/pad/{i:04}").into_bytes(), vec![0xCD_u8; 256]);
    }
    let batch1: Vec<WriteItem> = oracle_t1
      .iter()
      .map(|(k, v)| mk_put(k.clone(), v.clone()))
      .collect();
    let ts1 = store1.write_batch(&[fence], &batch1, None).await?;

    now_ms.set(20_500);
    let mut oracle_t2 = oracle_t1.clone();
    let updates = [
      (b"a".to_vec(), b"v-a-2".to_vec()),
      (b"a\x00".to_vec(), b"v-a0-2".to_vec()),
    ];
    for (k, v) in &updates {
      oracle_t2.insert(k.clone(), v.clone());
    }
    let batch2: Vec<WriteItem> = updates.into_iter().map(|(k, v)| mk_put(k, v)).collect();
    let ts2 = store1.write_batch(&[fence], &batch2, None).await?;

    // Commit a durable 2PC decision sharing the [0x00, 0x02] prefix before reopen.
    now_ms.set(20_600);
    let clock = HlcClock::new(SharedWallClock(Rc::clone(&now_ms)), 5_000)?;
    let tx_ts = clock.now()?;
    let pfx2_k = corpus[2].0.clone();
    let pfx2_item = PrepareItem {
      key: pfx2_k.clone(),
      op: WriteOp::Put(b"v-pfx2-2pc".to_vec()),
      cond: WriteCond::None,
      txn_source: 0,
      conflict_ts: tx_ts,
    };
    let req = PrepareReq {
      txn_id: 77,
      start_ts: tx_ts,
      primary_key: pfx2_k.clone(),
      is_primary: true,
      lock_ttl_ms: 5_000,
      item_li: vec![pfx2_item],
    };
    participant_prepare_with_gate(&shard1, &clock, req, store1.key_gates()).await?;
    let c_ts = clock.now()?;
    participant_commit_with_gate(&shard1, &clock, 77, tx_ts, c_ts, store1.key_gates()).await?;
    oracle_t2.insert(pfx2_k, b"v-pfx2-2pc".to_vec());

    shard1.flush().await?;
    shard1.close().await?;
    drop(shard1);
    drop(store1);

    let (dir2, store2) =
      open_counting_store(&format!("r{round}-r"), obj.clone(), 2, Rc::clone(&now_ms)).await?;
    assert_eq!(store2.get(b"", None, None).await, Ok(None));
    assert!(store2.get(b"m/pad/0000", Some(c_ts), None).await?.is_some());
    obj.reset_reads();
    assert_eq!(
      store2.get(&big_comp, Some(c_ts), None).await?,
      oracle_t2.get(&big_comp).cloned()
    );
    assert_eq!(obj.range_read_cnt.get(), 1);

    for (k, exp) in &oracle_t1 {
      assert_eq!(store2.get(k, Some(ts1), None).await?.as_ref(), Some(exp));
    }
    for (k, exp) in &oracle_t2 {
      assert_eq!(store2.get(k, Some(c_ts), None).await?.as_ref(), Some(exp));
    }
    assert_eq!(
      store2.get(b"a", Some(ts2), None).await?,
      Some(b"v-a-2".to_vec())
    );

    let full_rows: Vec<(Vec<u8>, Vec<u8>)> = store2
      .scan(&KeyRange::forward(b"", b"\xfe", 256), Some(c_ts), None)
      .await?
      .into_iter()
      .map(|p| (p.key, p.val))
      .collect();
    assert_eq!(full_rows, oracle_t2.into_iter().collect::<Vec<_>>());
    let pfx_rows: Vec<(Vec<u8>, Vec<u8>)> = store2
      .scan(&KeyRange::forward(b"a", b"a\x01", 32), Some(c_ts), None)
      .await?
      .into_iter()
      .map(|p| (p.key, p.val))
      .collect();
    assert_eq!(
      pfx_rows,
      [
        (b"a".to_vec(), b"v-a-2".to_vec()),
        (b"a\x00".to_vec(), b"v-a0-2".to_vec()),
        (b"a\x00\x00".to_vec(), b"v-a00".to_vec()),
      ]
    );
    match &baseline {
      Some(exp) => assert_eq!(&full_rows, exp),
      None => baseline = Some(full_rows),
    }

    store2.shard(0).ok_or("missing shard")?.close().await?;
    drop(store2);
    let _ = fs::remove_dir_all(&dir1);
    let _ = fs::remove_dir_all(&dir2);
  }
  Ok(())
}
