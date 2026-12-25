use std::{
  env, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_lsm::{LsmCfg, LsmEngine};
use anydb_kv_txn::LsmKvStore;
use anydb_mock_kv::{
  MockWallClock,
  conformance::{verify_kv_scan_into_reuse, verify_kv_store},
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{
  KeyRange, KvBatch, KvErr, KvStore, KvTxn, ScanStatus, ScanStop, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::Epoch;
use hio_cache::RegionCfg;
use hlc_clock::HlcClock;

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
  let dir = env::temp_dir().join(format!("anydb-txn-conf-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);

  let obj = MemObjStore::new();
  let mut shard_li = Vec::with_capacity(shard_cnt as usize);
  let driver = hio::try_current_driver().expect("active hio driver");
  for sid in 0..shard_cnt {
    let cache_dir = dir.join(format!("cache-{sid}"));
    let disk = open_region_cache(driver.clone(), RegionCfg::new(&cache_dir, 2, 16 * 1024))
      .await
      .unwrap();
    let cache = HybridCache::new(512 * 1024, disk, obj.clone());
    let lsm = LsmEngine::open(LsmCfg::new(sid, Epoch(epoch)), obj.clone(), cache)
      .await
      .unwrap();
    shard_li.push(lsm);
  }
  let clock = HlcClock::new(MockWallClock::new(10_000), 500).unwrap();
  (dir, LsmKvStore::new(clock, shard_li, epoch).unwrap())
}

#[hio::test]
async fn lsm_kv_store_passes_spi_conformance() {
  for (tag, shard_cnt) in [("single", 1_u64), ("multi", 4_u64)] {
    let (dir, store) = make_store(tag, shard_cnt, 3).await;
    Box::pin(verify_kv_store(&store)).await.unwrap();
    Box::pin(verify_kv_scan_into_reuse(&store)).await.unwrap();
    let _ = fs::remove_dir_all(&dir);
  }
}

#[hio::test]
async fn lsm_kv_txn_scan_into_overlay_reverse_and_reuse() {
  let (dir, store) = make_store("txn-scan-into", 4, 1).await;
  let seed_li: Vec<WriteItem> = (0..10_u8)
    .map(|i| WriteItem {
      key: format!("txs/{i:02}").into_bytes(),
      op: WriteOp::Put(format!("v{i:02}").into_bytes()),
      cond: WriteCond::None,
    })
    .collect();
  let fences: Vec<_> = seed_li
    .iter()
    .map(|i| store.shard_fence(&i.key).unwrap())
    .collect();
  store.write_batch(&fences, &seed_li, None).await.unwrap();

  let mut tx = store.begin(None).await.unwrap();
  tx.delete(b"txs/02".to_vec()).unwrap();
  tx.put(b"txs/05".to_vec(), b"v05-new".to_vec()).unwrap();
  tx.put(b"txs/09b".to_vec(), b"v09b".to_vec()).unwrap();

  let mut batch = KvBatch::new();
  let invalid = KeyRange::forward(b"z", b"a", 4);
  assert_eq!(
    tx.scan_into(&invalid, &mut batch, None).await,
    Err(KvErr::InvalidRange)
  );

  let zero = KeyRange::forward(b"txs/", b"txs0", 0);
  assert_eq!(
    tx.scan_into(&zero, &mut batch, None).await.unwrap(),
    ScanStatus::Exhausted
  );
  assert!(batch.is_empty());

  let fwd = KeyRange::forward(b"txs/", b"txs0", 6);
  assert_eq!(
    tx.scan_into(&fwd, &mut batch, None).await.unwrap(),
    ScanStatus::More(ScanStop::Limit)
  );
  let fwd_li: Vec<_> = batch.iter().collect();
  assert_eq!(
    fwd_li,
    vec![
      (b"txs/00".as_slice(), b"v00".as_slice()),
      (b"txs/01".as_slice(), b"v01".as_slice()),
      (b"txs/03".as_slice(), b"v03".as_slice()),
      (b"txs/04".as_slice(), b"v04".as_slice()),
      (b"txs/05".as_slice(), b"v05-new".as_slice()),
      (b"txs/06".as_slice(), b"v06".as_slice()),
    ]
  );

  let cap_arena = batch.arena_capacity();
  let cap_entry = batch.entry_capacity();
  batch.clear();
  let rev = KeyRange::reverse(b"txs/", b"txs0", 3);
  assert_eq!(
    tx.scan_into(&rev, &mut batch, None).await.unwrap(),
    ScanStatus::More(ScanStop::Limit)
  );
  assert_eq!(batch.arena_capacity(), cap_arena);
  assert_eq!(batch.entry_capacity(), cap_entry);
  let rev_li: Vec<_> = batch.iter().collect();
  assert_eq!(
    rev_li,
    vec![
      (b"txs/09b".as_slice(), b"v09b".as_slice()),
      (b"txs/09".as_slice(), b"v09".as_slice()),
      (b"txs/08".as_slice(), b"v08".as_slice()),
    ]
  );

  tx.rollback().await.unwrap();
  let _ = fs::remove_dir_all(&dir);
}
