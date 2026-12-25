use core::mem::size_of;
use std::{
  env, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::{FormatErr, MIN_BLOCK_SIZE, WalOp, WalRecord};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr};
use anydb_mock_cache::MockHybridCache;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::Epoch;
use hio::PlatDriver;
use hio_cache::{RegionCache, RegionCfg};

async fn temp_disk_cache(tag: &str) -> (PathBuf, RegionCache<PlatDriver>) {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let path = env::temp_dir().join(format!("anydb-lsm-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&path);
  let _ = fs::create_dir_all(&path);
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(&path, 2, 16 * 1024))
    .await
    .unwrap();
  (path, disk)
}

#[hio::test]
async fn put_get_delete_flush_and_hybrid_cache_hits() {
  assert!(size_of::<LsmErr>() <= 96);

  let (dir, disk) = temp_disk_cache("basic").await;
  let obj = MemObjStore::new();
  let cache = HybridCache::new(1024 * 1024, disk, obj.clone());
  let mut cfg = LsmCfg::new(1, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.memtable_max_byte = 64 * 1024;

  let lsm = LsmEngine::open(cfg, obj.clone(), cache).await.unwrap();
  for i in 0..150_u32 {
    let k = format!("row:{i:05}");
    let v = format!("value-{i:05}-padding-0123456789");
    lsm.put(k.into_bytes(), v.into_bytes()).await.unwrap();
  }
  lsm.delete(b"row:00010".to_vec()).await.unwrap();

  let sst = lsm.flush().await.unwrap().unwrap();
  assert!(sst.entry_cnt == 150);

  // First read coalesces footer + filter + index into 1 tail range_read and loads 1 data block via cache.
  let v1 = lsm.get(b"row:00042").await.unwrap().unwrap();
  assert_eq!(v1, b"value-00042-padding-0123456789");
  let stats1 = lsm.cache_stats();
  assert_eq!(stats1.obj_fetch, 1);
  assert!(stats1.mem_hit >= 2);

  // Second read hits S3Fifo memory cache directly with zero extra object fetches.
  let v2 = lsm.get(b"row:00042").await.unwrap().unwrap();
  assert_eq!(v2, v1);
  let stats2 = lsm.cache_stats();
  assert_eq!(stats2.obj_fetch, stats1.obj_fetch);
  assert!(stats2.mem_hit >= stats1.mem_hit + 4);

  // Tombstone suppresses flushed value.
  assert_eq!(lsm.get(b"row:00010").await.unwrap(), None);

  // Scan respects bounds, reverse flag, and limit.
  let fwd = lsm
    .scan(b"row:00008", b"row:00013", false, 10)
    .await
    .unwrap();
  let fwd_keys: Vec<Vec<u8>> = fwd.into_iter().map(|(k, _)| k).collect();
  assert_eq!(
    fwd_keys,
    vec![
      b"row:00008".to_vec(),
      b"row:00009".to_vec(),
      b"row:00011".to_vec(),
      b"row:00012".to_vec(),
    ]
  );
  let rev = lsm.scan(b"row:00008", b"row:00013", true, 2).await.unwrap();
  assert_eq!(rev[0].0, b"row:00012");
  assert_eq!(rev[1].0, b"row:00011");

  let _ = fs::remove_dir_all(&dir);
}

#[hio::test]
async fn async_wal_sync_wal_recovery_and_epoch_fence() {
  let (dir1, disk1) = temp_disk_cache("rec1").await;
  let obj = MemObjStore::new();
  let cache1 = HybridCache::new(512 * 1024, disk1, obj.clone());
  let mut cfg = LsmCfg::new(7, Epoch(3));
  cfg.durability = DurabilityMode::AsyncBatch;

  let engine1 = LsmEngine::open(cfg, obj.clone(), cache1).await.unwrap();
  engine1.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
  engine1.flush().await.unwrap();

  // Async batch write persisted on explicit flush_wal.
  engine1.put(b"b".to_vec(), b"2".to_vec()).await.unwrap();
  assert!(engine1.flush_wal().await.unwrap().is_some());

  // SyncWal write persisted immediately.
  engine1
    .write_batch(
      vec![anydb_kv_format::WalOp::put(b"c".to_vec(), b"3".to_vec())],
      Some(DurabilityMode::SyncWal),
    )
    .await
    .unwrap();

  // Takeover with higher epoch fences old owner and recovers all committed keys.
  let (dir2, disk2) = temp_disk_cache("rec2").await;
  let cache2 = HybridCache::new(512 * 1024, disk2, obj.clone());
  let cfg2 = LsmCfg::new(7, Epoch(4));
  let engine2 = LsmEngine::open(cfg2, obj.clone(), cache2).await.unwrap();
  assert_eq!(engine2.get(b"a").await.unwrap(), Some(b"1".to_vec()));
  assert_eq!(engine2.get(b"b").await.unwrap(), Some(b"2".to_vec()));
  assert_eq!(engine2.get(b"c").await.unwrap(), Some(b"3".to_vec()));

  // Old owner write must be rejected with LsmErr::Fenced.
  let err = engine1
    .write_batch(
      vec![anydb_kv_format::WalOp::put(b"x".to_vec(), b"bad".to_vec())],
      Some(DurabilityMode::SyncWal),
    )
    .await
    .unwrap_err();
  assert_eq!(
    err,
    LsmErr::Fenced {
      expected: Epoch(4),
      actual: Epoch(3),
    }
  );

  let _ = fs::remove_dir_all(&dir1);
  let _ = fs::remove_dir_all(&dir2);
}

#[hio::test]
async fn unreplayable_batch_is_rejected_before_visibility_or_sequence_allocation() {
  let (dir, disk) = temp_disk_cache("column-limit").await;
  let obj = MemObjStore::new();
  let cache = HybridCache::new(1024, disk, obj.clone());
  let lsm = LsmEngine::open(LsmCfg::new(1, Epoch(1)), obj, cache)
    .await
    .unwrap();
  for mode in [DurabilityMode::AsyncBatch, DurabilityMode::SyncWal] {
    let op_li = vec![
      WalOp::put(vec![1], vec![2]),
      WalOp::put(vec![3], vec![0; WalRecord::COLUMN_LIMIT]),
    ];
    assert_eq!(
      lsm.write_batch(op_li, Some(mode)).await,
      Err(LsmErr::Format(FormatErr::WalTooLarge))
    );
    let mut invalid = WalOp::delete(vec![1]);
    invalid.val.push(2);
    assert_eq!(
      lsm.write_batch(vec![invalid], Some(mode)).await,
      Err(LsmErr::Format(FormatErr::InvalidWalOp))
    );
    assert_eq!(lsm.get(&[1]).await.unwrap(), None);
    assert_eq!(lsm.flush_wal().await.unwrap(), None);
  }
  assert_eq!(lsm.put(vec![1], vec![4]).await.unwrap(), 1);
  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn scan_prefix_upper_bound_and_tombstone_pruning() {
  let (dir, disk) = temp_disk_cache("prefix-prune").await;
  let obj = MemObjStore::new();
  let cache = HybridCache::new(16 * 1024, disk, obj.clone());
  let mut cfg = LsmCfg::new(7, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  let lsm = LsmEngine::open(cfg, obj, cache).await.unwrap();

  lsm.put(b"a/1".to_vec(), b"v1".to_vec()).await.unwrap();
  lsm.put(b"a/2".to_vec(), b"v2".to_vec()).await.unwrap();
  lsm.put(b"b/1".to_vec(), b"vb".to_vec()).await.unwrap();
  lsm.flush().await.unwrap();

  lsm.put(b"a/3".to_vec(), b"v3".to_vec()).await.unwrap();
  lsm.delete(b"a/2".to_vec()).await.unwrap();
  lsm
    .put(b"\xff\xffa".to_vec(), b"vf".to_vec())
    .await
    .unwrap();
  lsm.flush().await.unwrap();

  assert_eq!(
    lsm.scan(b"z", b"a", false, 10).await,
    Err(LsmErr::InvalidRange)
  );
  assert_eq!(lsm.scan(b"a", b"a", false, 10).await.unwrap(), Vec::new());

  let p_a = lsm.scan_prefix(b"a/", false, 10).await.unwrap();
  assert_eq!(
    p_a,
    vec![
      (b"a/1".to_vec(), b"v1".to_vec()),
      (b"a/3".to_vec(), b"v3".to_vec())
    ]
  );
  let p_a_rev = lsm.scan_prefix(b"a/", true, 1).await.unwrap();
  assert_eq!(p_a_rev, vec![(b"a/3".to_vec(), b"v3".to_vec())]);

  let p_ff = lsm.scan_prefix(b"\xff\xff", false, 10).await.unwrap();
  assert_eq!(p_ff, vec![(b"\xff\xffa".to_vec(), b"vf".to_vec())]);

  let _ = fs::remove_dir_all(dir);
}

#[hio::test]
async fn if25_lsm_runs_identically_on_mock_block_cache_spi() {
  let obj = MemObjStore::new();
  let cache = MockHybridCache::default();
  let mut cfg = LsmCfg::new(9, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.memtable_max_byte = 64 * 1024;

  let lsm: LsmEngine<MemObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj, cache).await.unwrap();

  for i in 0..120_u32 {
    let k = format!("k:{i:04}");
    let v = format!("v:{i:04}-payload-padding");
    lsm.put(k.into_bytes(), v.into_bytes()).await.unwrap();
  }
  lsm.delete(b"k:0010".to_vec()).await.unwrap();
  let sst = lsm.flush().await.unwrap().unwrap();
  assert_eq!(sst.entry_cnt, 120);

  let val = lsm.get(b"k:0042").await.unwrap().unwrap();
  assert_eq!(val, b"v:0042-payload-padding");
  let s1 = lsm.cache_stat();
  assert_eq!(s1.misses, 2);
  assert!(s1.hits >= 2);

  let val2 = lsm.get(b"k:0042").await.unwrap().unwrap();
  assert_eq!(val2, val);
  let s2 = lsm.cache_stat();
  assert_eq!(s2.misses, s1.misses);
  assert!(s2.hits >= s1.hits + 4);

  assert_eq!(lsm.get(b"k:0010").await.unwrap(), None);
  let scanned = lsm.scan(b"k:0008", b"k:0013", false, 10).await.unwrap();
  let keys: Vec<Vec<u8>> = scanned.into_iter().map(|(k, _)| k).collect();
  assert_eq!(
    keys,
    vec![
      b"k:0008".to_vec(),
      b"k:0009".to_vec(),
      b"k:0011".to_vec(),
      b"k:0012".to_vec(),
    ]
  );
}

#[hio::test]
async fn multi_block_sst_binary_search_prefetch_and_early_stop() {
  let obj = MemObjStore::new();
  let cache = MockHybridCache::default();
  let mut cfg = LsmCfg::new(11, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.memtable_max_byte = 256 * 1024;

  let lsm: LsmEngine<MemObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj, cache).await.unwrap();

  for i in 0..2_000_u32 {
    let k = format!("k:{i:04}");
    let v = format!("val-{i:04}-0123456789abcdef0123456789abcdef");
    lsm.put(k.into_bytes(), v.into_bytes()).await.unwrap();
  }
  lsm.flush().await.unwrap();

  // Mid-range narrow scan must binary-search directly to the target blocks instead of scanning from block 0.
  let before_mid = lsm.cache_stat().misses;
  let mid = lsm.scan(b"k:1500", b"k:1504", false, 10).await.unwrap();
  let after_mid = lsm.cache_stat().misses;
  assert_eq!(mid.len(), 4);
  assert_eq!(mid[0].0, b"k:1500");
  assert_eq!(mid[3].0, b"k:1503");
  assert!(
    after_mid - before_mid <= 12,
    "narrow scan misses={}",
    after_mid - before_mid
  );

  // Reverse bounded scan across full range must stop early once limit is satisfied.
  let rev = lsm.scan(b"k:0000", b"k:9999", true, 3).await.unwrap();
  assert_eq!(
    rev.into_iter().map(|(k, _)| k).collect::<Vec<_>>(),
    vec![b"k:1999".to_vec(), b"k:1998".to_vec(), b"k:1997".to_vec()]
  );
  let after_rev = lsm.cache_stat().misses;
  assert!(
    after_rev - after_mid <= 12,
    "rev early-stop misses={}",
    after_rev - after_mid
  );

  // Verify full scan covers significantly more blocks than either narrow or early-stopped scan.
  let full = lsm.scan(b"k:0000", b"k:9999", false, 3_000).await.unwrap();
  assert_eq!(full.len(), 2_000);
  let after_full = lsm.cache_stat().misses;
  assert!(
    after_full - after_rev > after_mid - before_mid,
    "full scan misses ({}) should exceed narrow scan misses ({})",
    after_full - after_rev,
    after_mid - before_mid
  );
}

#[hio::test]
async fn m04_publish_compaction_cas_and_stale_baseline_rejection() {
  use anydb_kv_format::{EntryKind, SstBuilder, SstMeta};
  use anydb_spi_obj::{ObjKey, ObjStore, PutCond};

  let obj = MemObjStore::new();
  let cache = MockHybridCache::default();
  let mut cfg = LsmCfg::new(17, Epoch(1));
  cfg.block_size_byte = MIN_BLOCK_SIZE;

  let lsm: LsmEngine<MemObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg.clone(), obj.clone(), cache)
      .await
      .unwrap();

  lsm.put(b"a".to_vec(), b"v1-old".to_vec()).await.unwrap();
  lsm.put(b"b".to_vec(), b"v2".to_vec()).await.unwrap();
  let sst1 = lsm.flush().await.unwrap().unwrap();

  lsm.put(b"a".to_vec(), b"v1-new".to_vec()).await.unwrap();
  lsm.delete(b"b".to_vec()).await.unwrap();
  lsm.put(b"c".to_vec(), b"v3".to_vec()).await.unwrap();
  let sst2 = lsm.flush().await.unwrap().unwrap();
  assert_eq!(lsm.manifest_snapshot().sst_li.len(), 2);

  // Build compacted L1 SST (sst_id = 3) dropping tombstone `b` and keeping `a=v1-new`, `c=v3`.
  let mut builder = SstBuilder::new(MIN_BLOCK_SIZE).with_level(1).unwrap();
  builder.push(b"a", EntryKind::Put, b"v1-new").unwrap();
  builder.push(b"c", EntryKind::Put, b"v3").unwrap();
  let built = builder.finish().unwrap();
  let out_key_str = format!("shard/{}/sst/{:020}", cfg.shard_id, 3_u64);
  obj
    .put(
      &ObjKey::parse(&out_key_str).unwrap(),
      &built.bytes,
      PutCond::fence(cfg.scope.clone(), cfg.epoch),
    )
    .await
    .unwrap();
  let out_meta = SstMeta {
    sst_id: 3,
    level: 1,
    obj_key: out_key_str,
    min_key: built.min_key,
    max_key: built.max_key,
    size_byte: built.bytes.len() as u64,
    entry_cnt: built.entry_cnt,
  };

  let ver_before = lsm.manifest_obj_ver().unwrap();
  let ver_after = lsm
    .publish_compaction(&[sst1.sst_id, sst2.sst_id], vec![out_meta.clone()])
    .await
    .unwrap();
  assert!(ver_after > ver_before);

  let snap = lsm.manifest_snapshot();
  assert_eq!(snap.sst_li, vec![out_meta]);
  assert_eq!(snap.next_sst_id, 4);

  // Re-publishing stale input baseline is rejected with ManifestConflict.
  let stale_err = lsm
    .publish_compaction(&[sst1.sst_id, sst2.sst_id], Vec::new())
    .await
    .unwrap_err();
  assert!(matches!(stale_err, LsmErr::ManifestConflict { .. }));

  // Reopening with a higher epoch sees the compacted manifest and exact merged values.
  let lsm2: LsmEngine<MemObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(LsmCfg::new(17, Epoch(2)), obj, MockHybridCache::default())
      .await
      .unwrap();
  assert_eq!(lsm2.get(b"a").await.unwrap(), Some(b"v1-new".to_vec()));
  assert_eq!(lsm2.get(b"b").await.unwrap(), None);
  assert_eq!(lsm2.get(b"c").await.unwrap(), Some(b"v3".to_vec()));
}
