use core::future::Future;
use std::{
  cell::Cell,
  env, fs,
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_kv_txn::{
  LsmKvStore, MVCC_KIND_DATA, MVCC_KIND_INTENT, decode_mvcc_key, encode_intent_key, encode_mvcc_key,
};
use anydb_mock_kv::MockWallClock;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{
  KeyRange, KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, ShardFence, WriteCond,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio::buf::io_align;
use hio_cache::RegionCfg;
use hio_trait::FsExtDriver;
use hlc_clock::{HlcClock, HlcTs, WallClock};

fn all_fences<O: ObjStore + ObjStreamStore, C: WallClock, D: FsExtDriver>(
  store: &LsmKvStore<O, C, D>,
  shards: u64,
) -> Vec<ShardFence> {
  let owner = store.shard_fence(b"row:1").unwrap().owner;
  let epoch = store.epoch();
  (0..shards)
    .map(|sid| ShardFence::new(ShardId::new(sid), owner, epoch))
    .collect()
}

async fn make_store(
  tag: &str,
  shard_cnt: u64,
  epoch: u64,
) -> (
  PathBuf,
  LsmKvStore<MemObjStore, MockWallClock, hio::PlatDriver>,
) {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-txn-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);

  let store = open_store(&dir, shard_cnt, epoch, MemObjStore::new()).await;
  (dir, store)
}

async fn open_store<O: ObjStore + ObjStreamStore + Clone + 'static>(
  dir: &Path,
  shard_cnt: u64,
  epoch: u64,
  obj: O,
) -> LsmKvStore<O, MockWallClock, hio::PlatDriver> {
  let mut shard_li = Vec::with_capacity(shard_cnt as usize);
  let driver = hio::try_current_driver().expect("active hio driver");
  for sid in 0..shard_cnt {
    let cache_dir = dir.join(format!("cache-{sid}"));
    let disk = open_region_cache(
      driver.clone(),
      RegionCfg::new(&cache_dir, 2, 4 * io_align() as u64),
    )
    .await
    .unwrap();
    let cache = HybridCache::new(512 * 1024, disk);
    let lsm = LsmEngine::open(LsmCfg::mvcc(sid, Epoch(epoch)), obj.clone(), cache)
      .await
      .unwrap();
    shard_li.push(lsm);
  }
  let clock = HlcClock::new(MockWallClock::new(10_000), 500).unwrap();
  LsmKvStore::new(clock, shard_li, epoch).unwrap()
}

#[test]
fn mvcc_key_ordering_and_round_trip() {
  let k_old = encode_mvcc_key(b"a\x00b", HlcTs::new(100, 1));
  let k_new = encode_mvcc_key(b"a\x00b", HlcTs::new(100, 2));
  assert!(k_new < k_old, "newer ts must sort before older ts");
  assert_eq!(
    decode_mvcc_key(&k_new),
    Some((b"a\x00b".to_vec(), HlcTs::new(100, 2)))
  );
  let k_next = encode_mvcc_key(b"a\x00c", HlcTs::new(500, 0));
  assert!(k_old < k_next);
}

#[test]
fn mvcc_key_layout_is_frozen_and_corruption_is_rejected() {
  // Raw `user_key` (no escaping) followed by inverted 8B ms + 4B logical + 1B kind flag.
  let key = encode_mvcc_key(b"a\x00b", HlcTs::new(100, 1));
  let mut want = vec![b'a', 0, b'b'];
  want.extend_from_slice(&(!100_u64).to_be_bytes());
  want.extend_from_slice(&(!1_u32).to_be_bytes());
  want.push(MVCC_KIND_DATA);
  assert_eq!(key, want);

  let intent_k = encode_intent_key(b"a\x00b");
  let max_data_k = encode_mvcc_key(b"a\x00b", HlcTs::new(u64::MAX, u32::MAX));
  assert!(intent_k < max_data_k);
  assert_eq!(*intent_k.last().unwrap_or(&0xFF), MVCC_KIND_INTENT);

  let empty = encode_mvcc_key(b"", HlcTs::new(0, 0));
  assert_eq!(empty.len(), 13);
  assert_eq!(
    decode_mvcc_key(&empty),
    Some((Vec::new(), HlcTs::new(0, 0)))
  );

  assert_eq!(decode_mvcc_key(&[0, 0]), None, "trailer is missing");
  assert_eq!(decode_mvcc_key(&key[..key.len() - 1]), None);
  let mut bad_kind = key.clone();
  if let Some(last) = bad_kind.last_mut() {
    *last = 0x7F;
  }
  assert_eq!(
    decode_mvcc_key(&bad_kind),
    None,
    "unknown kind_flags byte must be rejected"
  );
  assert_eq!(
    decode_mvcc_key(&intent_k),
    None,
    "intent key must not decode as data key"
  );
}

#[hio::test]
async fn single_shard_snapshot_isolation_conflict_and_conditions() {
  let (dir, store) = make_store("single", 1, 5).await;

  let f_k1 = [store.shard_fence(b"k1").unwrap()];
  let mut tx0 = store.begin(None).await.unwrap();
  tx0.put(b"k1".to_vec(), b"v1".to_vec()).unwrap();
  let res0 = tx0.commit(&f_k1, None).await.unwrap();
  assert!(res0.commit_ts > HlcTs::ZERO);

  // Two concurrent transactions start at the same snapshot.
  let mut tx_a = store.begin(None).await.unwrap();
  let mut tx_b = store.begin(None).await.unwrap();
  assert_eq!(tx_a.get(b"k1", None).await.unwrap(), Some(b"v1".to_vec()));
  assert_eq!(tx_b.get(b"k1", None).await.unwrap(), Some(b"v1".to_vec()));

  // A commits first; B must still see old snapshot v1 and fail on commit with Conflict.
  tx_a.put(b"k1".to_vec(), b"va".to_vec()).unwrap();
  tx_a.commit(&f_k1, None).await.unwrap();
  assert_eq!(tx_b.get(b"k1", None).await.unwrap(), Some(b"v1".to_vec()));
  tx_b.put(b"k1".to_vec(), b"vb".to_vec()).unwrap();
  assert_eq!(tx_b.commit(&f_k1, None).await.unwrap_err(), KvErr::Conflict);
  assert_eq!(
    store.get(b"k1", None, None).await.unwrap(),
    Some(b"va".to_vec())
  );

  // IfAbsent and exact shard fence guards.
  let mut tx_dup = store.begin(None).await.unwrap();
  tx_dup
    .put_cond(b"k1".to_vec(), b"dup".to_vec(), WriteCond::IfAbsent)
    .unwrap();
  assert_eq!(
    tx_dup.commit(&f_k1, None).await.unwrap_err(),
    KvErr::AlreadyExists
  );

  let fence = store.shard_fence(b"k2").unwrap();
  let mut tx_stale = store.begin(None).await.unwrap();
  tx_stale.put(b"k2".to_vec(), b"x".to_vec()).unwrap();
  assert_eq!(
    tx_stale
      .commit(
        &[ShardFence::new(fence.shard, fence.owner, Epoch::new(4))],
        None
      )
      .await
      .unwrap_err(),
    KvErr::StaleEpoch {
      expected: Epoch::new(5),
      actual: Epoch::new(4),
    }
  );
  let mut tx_wrong_owner = store.begin(None).await.unwrap();
  tx_wrong_owner.put(b"k2".to_vec(), b"x".to_vec()).unwrap();
  assert_eq!(
    tx_wrong_owner
      .commit(
        &[ShardFence::new(fence.shard, NodeId::new(9), Epoch::new(5))],
        None
      )
      .await
      .unwrap_err(),
    KvErr::NotOwner {
      expected: fence.owner,
      actual: NodeId::new(9),
    }
  );

  // Oversized keys must fail with KeyTooLarge cleanly.
  let mut tx_big = store.begin(None).await.unwrap();
  assert_eq!(
    tx_big.put(vec![b'k'; 5000], b"v".to_vec()),
    Err(KvErr::KeyTooLarge)
  );
  tx_big.rollback().await.unwrap();
  assert_eq!(store.active_lock_cnt(), 0);
  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn cross_shard_2pc_commit_and_rollback_atomicity() {
  let (dir, store) = make_store("2pc", 4, 1).await;

  // Find two keys that land on distinct virtual shards.
  let k_a = b"acct:0".to_vec();
  let s_a = store.shard_for(&k_a).unwrap();
  let mut k_b = b"acct:1".to_vec();
  for i in 1..100 {
    let cand = format!("acct:{i}").into_bytes();
    if store.shard_for(&cand).unwrap() != s_a {
      k_b = cand;
      break;
    }
  }
  assert_ne!(
    store.shard_for(&k_a).unwrap(),
    store.shard_for(&k_b).unwrap()
  );

  // Successful cross-shard 2PC commit.
  let fences = [
    store.shard_fence(&k_a).unwrap(),
    store.shard_fence(&k_b).unwrap(),
  ];
  let mut tx = store.begin(None).await.unwrap();
  tx.put(k_a.clone(), b"100".to_vec()).unwrap();
  tx.put(k_b.clone(), b"200".to_vec()).unwrap();
  let res = tx.commit(&fences, None).await.unwrap();
  assert!(res.commit_ts > HlcTs::ZERO);
  assert_eq!(store.active_lock_cnt(), 0);
  assert_eq!(
    store.get(&k_a, None, None).await.unwrap(),
    Some(b"100".to_vec())
  );
  assert_eq!(
    store.get(&k_b, None, None).await.unwrap(),
    Some(b"200".to_vec())
  );

  // Secondary-shard conflict must abort atomically with zero partial write or leaked lock.
  let mut tx_fail = store.begin(None).await.unwrap();
  let mut tx_race = store.begin(None).await.unwrap();
  tx_race.put(k_b.clone(), b"race".to_vec()).unwrap();
  tx_race.commit(&fences[1..2], None).await.unwrap();

  tx_fail.put(k_a.clone(), b"partial".to_vec()).unwrap();
  tx_fail.put(k_b.clone(), b"stale".to_vec()).unwrap();
  assert_eq!(
    tx_fail.commit(&fences, None).await.unwrap_err(),
    KvErr::Conflict
  );
  assert_eq!(store.active_lock_cnt(), 0);
  assert_eq!(
    store.get(&k_a, None, None).await.unwrap(),
    Some(b"100".to_vec())
  );
  assert_eq!(
    store.get(&k_b, None, None).await.unwrap(),
    Some(b"race".to_vec())
  );

  // Bounded forward and reverse scan including read-your-own-writes delete.
  let mut tx_scan = store.begin(None).await.unwrap();
  tx_scan.delete(k_a.clone()).unwrap();
  tx_scan.put(b"acct:zzz".to_vec(), b"end".to_vec()).unwrap();
  let fwd = tx_scan
    .scan(&KeyRange::forward(b"acct:", b"acct:~", 10), None)
    .await
    .unwrap();
  assert_eq!(fwd.len(), 2);
  let rev = tx_scan
    .scan(&KeyRange::reverse(b"acct:", b"acct:~", 1), None)
    .await
    .unwrap();
  assert_eq!(rev[0].key, b"acct:zzz");

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn if_present_delete_range_and_pessimistic_locks() {
  let (dir, store) = make_store("locks", 4, 1).await;

  // IfPresent fails on missing key, succeeds after insert.
  let fences = all_fences(&store, 4);
  let mut tx_miss = store.begin(None).await.unwrap();
  tx_miss
    .put_cond(b"row:1".to_vec(), b"v1".to_vec(), WriteCond::IfPresent)
    .unwrap();
  assert_eq!(
    tx_miss.commit(&fences, None).await.unwrap_err(),
    KvErr::KeyNotFound
  );

  let mut tx_seed = store.begin(None).await.unwrap();
  tx_seed.put(b"row:1".to_vec(), b"v1".to_vec()).unwrap();
  tx_seed.put(b"row:2".to_vec(), b"v2".to_vec()).unwrap();
  tx_seed.put(b"row:3".to_vec(), b"v3".to_vec()).unwrap();
  tx_seed.put(b"keep:1".to_vec(), b"keep".to_vec()).unwrap();
  tx_seed.commit(&fences, None).await.unwrap();

  let mut tx_upd = store.begin(None).await.unwrap();
  tx_upd
    .put_cond(b"row:1".to_vec(), b"v1-new".to_vec(), WriteCond::IfPresent)
    .unwrap();
  tx_upd
    .delete_cond(b"row:3".to_vec(), WriteCond::IfPresent)
    .unwrap();
  tx_upd.commit(&fences, None).await.unwrap();
  assert_eq!(
    store.get(b"row:1", None, None).await.unwrap(),
    Some(b"v1-new".to_vec())
  );
  assert_eq!(store.get(b"row:3", None, None).await.unwrap(), None);

  // Shared locks coexist; exclusive lock and conflicting writes fail with KeyLocked.
  let mut tx_a = store.begin(None).await.unwrap();
  let mut tx_b = store.begin(None).await.unwrap();
  tx_a
    .lock_keys(&[b"row:1"], LockMode::Shared, LockWaitPolicy::NoWait, None)
    .await
    .unwrap();
  tx_b
    .lock_keys(&[b"row:1"], LockMode::Shared, LockWaitPolicy::NoWait, None)
    .await
    .unwrap();
  assert_eq!(
    tx_a
      .lock_keys(
        &[b"row:1"],
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None
      )
      .await,
    Err(KvErr::KeyLocked)
  );
  tx_b.put(b"row:1".to_vec(), b"blocked".to_vec()).unwrap();
  assert_eq!(
    tx_b.commit(&fences, None).await.unwrap_err(),
    KvErr::KeyLocked
  );

  // Exclusive lock + savepoint unlock/downgrade.
  tx_a
    .lock_keys(
      &[b"row:1"],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .unwrap();
  let mut tx_c = store.begin(None).await.unwrap();
  assert_eq!(
    tx_c
      .lock_keys(&[b"row:1"], LockMode::Shared, LockWaitPolicy::NoWait, None)
      .await,
    Err(KvErr::KeyLocked)
  );
  tx_a.unlock_keys(&[b"row:1"]).await.unwrap();
  tx_c
    .lock_keys(&[b"row:1"], LockMode::Shared, LockWaitPolicy::NoWait, None)
    .await
    .unwrap();

  // Expired deadline returns LockTimeout on Block policy.
  assert_eq!(
    tx_a
      .lock_keys(
        &[b"row:1"],
        LockMode::Exclusive,
        LockWaitPolicy::Block,
        Some(DeadlineMs::new(0)),
      )
      .await,
    Err(KvErr::LockTimeout)
  );
  tx_a.rollback().await.unwrap();

  // delete_range rejects locked range, succeeds after unlock/rollback.
  assert_eq!(
    store.delete_range(&fences, b"row:", b"row:~", None).await,
    Err(KvErr::KeyLocked)
  );
  tx_c.rollback().await.unwrap();
  assert_eq!(store.active_lock_cnt(), 0);

  let removed = store
    .delete_range(&fences, b"row:", b"row:~", None)
    .await
    .unwrap();
  assert_eq!(removed, 2);
  assert_eq!(
    store
      .delete_range(&fences, b"row:", b"row:~", None)
      .await
      .unwrap(),
    0
  );
  assert_eq!(
    store.get(b"keep:1", None, None).await.unwrap(),
    Some(b"keep".to_vec())
  );

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn colocated_keys_route_to_same_shard_and_commit_single_shard() {
  let (dir, store) = make_store("coloc", 8, 1).await;

  let k1 = b"s\x07org_100\x01tbl_orders\x001";
  let k2 = b"s\x07org_100\x02idx_items\x00999";
  let k_other = b"s\x07org_101\x01tbl_orders\x001";

  let s_base = store.shard_for(b"org_100").unwrap();
  assert_eq!(store.shard_for(k1).unwrap(), s_base);
  assert_eq!(store.shard_for(k2).unwrap(), s_base);
  let bad_coloc = store.shard_for(b"s\x00bad").unwrap_err();
  assert!(
    matches!(bad_coloc, KvErr::Internal(ref msg) if msg.contains("colocation shard length must be non-zero")),
    "unexpected colocation error: {bad_coloc:?}"
  );
  let _ = store.shard_for(k_other).unwrap();

  let mut tx = store.begin(None).await.unwrap();
  tx.put(k1.to_vec(), b"o1".to_vec()).unwrap();
  tx.put(k2.to_vec(), b"i999".to_vec()).unwrap();
  let res = tx
    .commit(&[store.shard_fence(k1).unwrap()], None)
    .await
    .unwrap();
  assert!(res.commit_ts > HlcTs::ZERO);

  let _ = fs::remove_dir_all(&dir);
}

#[derive(Clone)]
struct FaultWalObjStore {
  inner: MemObjStore,
  wal_puts: Rc<Cell<usize>>,
  fail_on_wal_put: Rc<Cell<Option<usize>>>,
  lose_reply: Rc<Cell<bool>>,
}

impl FaultWalObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      wal_puts: Rc::new(Cell::new(0)),
      fail_on_wal_put: Rc::new(Cell::new(None)),
      lose_reply: Rc::new(Cell::new(false)),
    }
  }
}

impl ObjStreamStore for FaultWalObjStore {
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

impl ObjStore for FaultWalObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().contains("/wal/") {
      let idx = self.wal_puts.get().saturating_add(1);
      self.wal_puts.set(idx);
      if self.lose_reply.replace(false) {
        self.inner.put(key, data, cond).await?;
        return Err(ObjErr::Backend("lost WAL acknowledgement".into()));
      }
      if self.fail_on_wal_put.get() == Some(idx) {
        return Err(ObjErr::Backend(Box::from("injected wal failure")));
      }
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

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[hio::test]
async fn single_commit_with_lost_wal_reply_is_not_a_definite_failure() {
  let dir = env::temp_dir().join(format!(
    "anydb-wal-reply-{}-{:?}",
    process::id(),
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap()
      .as_nanos()
  ));
  let obj = FaultWalObjStore::new();
  let store = open_store(&dir.join("first"), 1, 1, obj.clone()).await;
  let key = b"published";
  let mut txn = store.begin(None).await.unwrap();
  txn.put(key.to_vec(), b"body".to_vec()).unwrap();
  obj.lose_reply.set(true);
  let err = txn
    .commit(&[store.shard_fence(key).unwrap()], None)
    .await
    .unwrap_err();
  assert!(!obj.lose_reply.get());
  drop(store);
  let reopened = open_store(&dir.join("reopen"), 1, 2, obj).await;
  assert_eq!(
    reopened
      .get(key, Some(HlcTs::new(10_001, 0)), None)
      .await
      .unwrap()
      .as_deref(),
    Some(b"body".as_slice())
  );
  assert_eq!(err, KvErr::Undetermined);
  drop(reopened);
  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn if17_commit_inner_ambiguous_primary_reply_converges_via_status() {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-txn-if17-status-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);

  let obj = FaultWalObjStore::new();
  let store = open_store(&dir, 2, 1, obj.clone()).await;

  let k_a = b"acct:0".to_vec();
  let s_a = store.shard_for(&k_a).unwrap();
  let mut k_b = b"acct:1".to_vec();
  for i in 1..64 {
    let cand = format!("acct:{i}").into_bytes();
    if store.shard_for(&cand).unwrap() != s_a {
      k_b = cand;
      break;
    }
  }
  assert_ne!(
    store.shard_for(&k_a).unwrap(),
    store.shard_for(&k_b).unwrap()
  );

  // Inject failure on primary participant_commit WAL write (3rd WAL put after 2 prepares).
  let fences = [
    store.shard_fence(&k_a).unwrap(),
    store.shard_fence(&k_b).unwrap(),
  ];
  obj.wal_puts.set(0);
  obj.fail_on_wal_put.set(Some(3));
  let mut tx = store.begin(None).await.unwrap();
  tx.put(k_a.clone(), b"v_a".to_vec()).unwrap();
  tx.put(k_b.clone(), b"v_b".to_vec()).unwrap();
  let err = tx.commit(&fences, None).await.unwrap_err();
  assert!(matches!(err, KvErr::Internal(_)), "unexpected err: {err:?}");
  obj.fail_on_wal_put.set(None);

  // Primary did not commit -> commit_inner queried status (Pending) and aborted both shards.
  assert_eq!(store.get(&k_a, None, None).await.unwrap(), None);
  assert_eq!(store.get(&k_b, None, None).await.unwrap(), None);

  // Intents must be fully cleaned up so a subsequent write succeeds cleanly.
  let mut tx_ok = store.begin(None).await.unwrap();
  tx_ok.put(k_a.clone(), b"ok_a".to_vec()).unwrap();
  tx_ok.put(k_b.clone(), b"ok_b".to_vec()).unwrap();
  tx_ok.commit(&fences, None).await.unwrap();
  assert_eq!(
    store.get(&k_a, None, None).await.unwrap(),
    Some(b"ok_a".to_vec())
  );
  assert_eq!(
    store.get(&k_b, None, None).await.unwrap(),
    Some(b"ok_b".to_vec())
  );

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn t03_eight_shard_streaming_scan_overlay_early_stop_and_batched_delete() {
  use std::collections::BTreeMap;

  use anydb_spi_kv::KvBatch;
  type KvEntry = (Vec<u8>, Vec<u8>);

  let (dir, store) = make_store("t03-8shard", 8, 1).await;
  let fences = all_fences(&store, 8);

  // Seed 1,200 keys across 8 shards with multi-version overwrites and tombstones.
  let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
  {
    let mut tx = store.begin(None).await.unwrap();
    for i in 0..1_200_u32 {
      let k = format!("t03:{i:04}").into_bytes();
      let v = format!("v1-{i:04}").into_bytes();
      tx.put(k.clone(), v.clone()).unwrap();
      oracle.insert(k, v);
    }
    tx.commit(&fences, None).await.unwrap();
  }
  {
    let mut tx2 = store.begin(None).await.unwrap();
    for i in (0..1_200_u32).step_by(3) {
      let k = format!("t03:{i:04}").into_bytes();
      if i % 6 == 0 {
        tx2.delete(k.clone()).unwrap();
        oracle.remove(&k);
      } else {
        let v = format!("v2-{i:04}").into_bytes();
        tx2.put(k.clone(), v.clone()).unwrap();
        oracle.insert(k, v);
      }
    }
    tx2.commit(&fences, None).await.unwrap();
  }

  // Open an uncommitted txn with local puts, deletes, and put-over-tombstone overlays.
  let mut tx_ov = store.begin(None).await.unwrap();
  let mut ov_oracle = oracle.clone();
  for i in [0_u32, 5, 6, 12, 1195, 1199] {
    let k = format!("t03:{i:04}").into_bytes();
    if i % 2 == 0 {
      let v = format!("ov-{i:04}").into_bytes();
      tx_ov.put(k.clone(), v.clone()).unwrap();
      ov_oracle.insert(k, v);
    } else {
      tx_ov.delete(k.clone()).unwrap();
      ov_oracle.remove(&k);
    }
  }
  tx_ov
    .put(b"t03:0001a".to_vec(), b"ov-new".to_vec())
    .unwrap();
  ov_oracle.insert(b"t03:0001a".to_vec(), b"ov-new".to_vec());

  // Verify forward & reverse scans for limit = 0, 1, 10 match oracle identically.
  for reverse in [false, true] {
    for limit in [0_usize, 1, 10] {
      let range = if reverse {
        KeyRange::reverse(b"t03:", b"t03:~", limit)
      } else {
        KeyRange::forward(b"t03:", b"t03:~", limit)
      };
      let got = tx_ov.scan(&range, None).await.unwrap();
      let want: Vec<KvEntry> = if reverse {
        ov_oracle
          .iter()
          .rev()
          .take(limit)
          .map(|(k, v)| (k.clone(), v.clone()))
          .collect()
      } else {
        ov_oracle
          .iter()
          .take(limit)
          .map(|(k, v)| (k.clone(), v.clone()))
          .collect()
      };
      let got_pairs: Vec<KvEntry> = got.into_iter().map(|p| (p.key, p.val)).collect();
      assert_eq!(got_pairs, want, "mismatch reverse={reverse} limit={limit}");

      let mut batch = KvBatch::with_capacity(64 * 1024, 128);
      let status = tx_ov.scan_into(&range, &mut batch, None).await.unwrap();
      let batch_pairs: Vec<KvEntry> = batch
        .iter()
        .map(|(k, v)| (k.to_vec(), v.to_vec()))
        .collect();
      assert_eq!(batch_pairs, want);
      assert_eq!(status.has_more(), limit > 0 && ov_oracle.len() > limit);
    }
  }
  tx_ov.rollback().await.unwrap();

  // Batched delete_range across > 1024 keys deletes all remaining live keys cleanly.
  let deleted = store
    .delete_range(&fences, b"t03:", b"t03:~", None)
    .await
    .unwrap();
  assert_eq!(deleted, oracle.len() as u64);
  assert!(
    store
      .scan(&KeyRange::forward(b"t03:", b"t03:~", 10), None, None)
      .await
      .unwrap()
      .is_empty()
  );

  let _ = fs::remove_dir_all(&dir);
}
