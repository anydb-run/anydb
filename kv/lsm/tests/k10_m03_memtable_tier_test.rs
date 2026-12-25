use std::collections::BTreeMap;

use anydb_kv_format::{CompressionKind, EntryKind, SstBuilder, SstMeta};
use anydb_kv_lsm::{CompressionKind as LsmCompression, LsmCfg, LsmEngine};
use anydb_mock_cache::MockHybridCache;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_type::Epoch;
use hio::PlatDriver;

#[hio::test]
async fn k10_arena_memtable_compact_memory_and_ordered_parity() {
  let obj = MemObjStore::new();
  let mut cfg = LsmCfg::new(81, Epoch(1));
  cfg.memtable_max_byte = 64 * 1024 * 1024;
  cfg.wal_pending_max_bytes = 64 * 1024 * 1024;

  let lsm: LsmEngine<MemObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj, MockHybridCache::default())
      .await
      .unwrap();

  let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
  // Insert 50,000 short KV pairs in pseudo-random hash order (16B key + 16B val = 32B payload).
  let total_entries = 50_000_usize;
  for i in 0..total_entries {
    let scrambled = (i as u32).wrapping_mul(2_654_435_761);
    let key = format!("k:{scrambled:08x}:{:05}", i % 100_000).into_bytes();
    let val = format!("v:{i:08x}:abcdef").into_bytes();
    lsm.put(key.clone(), val.clone()).await.unwrap();
    oracle.insert(key, val);
  }

  let distinct = oracle.len();
  let mem_bytes = lsm.active_memtable_bytes();
  // Each 16B key + 16B val + 16B ArenaEntry consumes ~48B raw + small Vec growth slack (< 72B/entry),
  // less than half of BTreeMap<Vec<u8>, Option<Vec<u8>>> (~140+ bytes/entry with dual heap allocs).
  assert!(
    mem_bytes < distinct * 72,
    "arena memory bloat: mem_bytes={mem_bytes} for {distinct} entries ({:.1} B/entry)",
    mem_bytes as f64 / distinct as f64
  );

  // Overwrites in place and tombstones stay consistent across active + flushed + imm layers.
  let mut keys_iter = oracle.keys().cloned().collect::<Vec<_>>();
  keys_iter.sort();
  let sample_overwrite = keys_iter[123].clone();
  let sample_delete = keys_iter[456].clone();
  lsm
    .put(sample_overwrite.clone(), b"new-short-val".to_vec())
    .await
    .unwrap();
  oracle.insert(sample_overwrite.clone(), b"new-short-val".to_vec());
  lsm.delete(sample_delete.clone()).await.unwrap();
  oracle.remove(&sample_delete);

  assert_eq!(
    lsm.get(&sample_overwrite).await.unwrap(),
    Some(b"new-short-val".to_vec())
  );
  assert_eq!(lsm.get(&sample_delete).await.unwrap(), None);

  let lo = keys_iter[400].clone();
  let hi = keys_iter[520].clone();
  let expected_fwd: Vec<_> = oracle
    .range(lo.clone()..hi.clone())
    .map(|(k, v)| (k.clone(), v.clone()))
    .collect();
  let mut expected_rev = expected_fwd.clone();
  expected_rev.reverse();

  assert_eq!(
    lsm.scan(&lo, &hi, false, 1_000).await.unwrap(),
    expected_fwd
  );
  assert_eq!(lsm.scan(&lo, &hi, true, 1_000).await.unwrap(), expected_rev);

  let flushed = lsm.flush().await.unwrap().unwrap();
  assert_eq!(flushed.entry_cnt as usize, total_entries);
  assert_eq!(lsm.active_memtable_bytes(), 0);
  assert_eq!(
    lsm.get(&sample_overwrite).await.unwrap(),
    Some(b"new-short-val".to_vec())
  );
  assert_eq!(lsm.get(&sample_delete).await.unwrap(), None);
}

#[hio::test]
async fn m03_tiered_compression_off_hot_cold_and_32k_64k_block_parity() {
  // 1. Disabled compression (CompressionKind::Raw) records off_write / off_read.
  let obj_off = MemObjStore::new();
  let mut cfg_off = LsmCfg::new(82, Epoch(1));
  cfg_off.block_size_byte = 32 * 1024;
  cfg_off.l0_compression = Some(LsmCompression::Raw);
  let lsm_off: LsmEngine<MemObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg_off, obj_off, MockHybridCache::default())
      .await
      .unwrap();
  for i in 0..80_u32 {
    let k = format!("off:{i:04}").into_bytes();
    let v = vec![b'a' + (i % 26) as u8; 512];
    lsm_off.put(k, v).await.unwrap();
  }
  lsm_off.flush().await.unwrap();
  assert_eq!(
    lsm_off.get(b"off:0015").await.unwrap(),
    Some(vec![b'a' + 15; 512])
  );
  let off_stats = lsm_off.tier_stats();
  assert_eq!(off_stats.off_write.ops, 1);
  assert!(off_stats.off_write.bytes > 0);
  assert_eq!(off_stats.off_read.ops, 1);
  assert!(off_stats.off_read.bytes > 0);

  // 2. Hot tier (default L0 Lz4Frame) + Cold tier (level=2 Mzstd) across 32 KiB & 64 KiB blocks.
  for (shard_id, cold_blk) in [(83_u64, 32 * 1024_usize), (84_u64, 64 * 1024_usize)] {
    let obj = MemObjStore::new();
    let mut cfg = LsmCfg::new(shard_id, Epoch(1));
    cfg.block_size_byte = cold_blk;
    let lsm: LsmEngine<MemObjStore, PlatDriver, MockHybridCache> =
      LsmEngine::open_with_cache(cfg.clone(), obj.clone(), MockHybridCache::default())
        .await
        .unwrap();

    let mut expected = Vec::new();
    for i in 0..160_u32 {
      let k = format!("tier:{i:04}").into_bytes();
      let v = format!("payload-{i:04}-{}", "z".repeat(400)).into_bytes();
      expected.push((k.clone(), v.clone()));
      lsm.put(k, v).await.unwrap();
    }
    let hot_sst = lsm.flush().await.unwrap().unwrap();
    assert_eq!(lsm.tier_stats().hot_write.ops, 1);
    assert_eq!(
      lsm.get(&expected[10].0).await.unwrap().as_deref(),
      Some(expected[10].1.as_slice())
    );
    assert!(lsm.tier_stats().hot_read.ops >= 1);

    // Compact into a cold tier (level=2, Mzstd + Ribbon + RangeDigest) SST with 32/64 KiB blocks.
    let mut builder = SstBuilder::new(cold_blk)
      .with_level(2)
      .unwrap()
      .with_compression(CompressionKind::Mzstd);
    for (k, v) in &expected {
      builder.push(k, EntryKind::Put, v).unwrap();
    }
    let built = builder.finish().unwrap();
    let cold_id = 10_u64;
    let cold_key_str = format!("shard/{shard_id}/sst/{cold_id:020}");
    obj
      .put(
        &ObjKey::parse(&cold_key_str).unwrap(),
        &built.bytes,
        PutCond::fence(cfg.scope.clone(), cfg.epoch),
      )
      .await
      .unwrap();
    let cold_meta = SstMeta {
      sst_id: cold_id,
      level: 2,
      obj_key: cold_key_str,
      min_key: built.min_key,
      max_key: built.max_key,
      size_byte: built.bytes.len() as u64,
      entry_cnt: built.entry_cnt,
    };
    lsm
      .publish_compaction(&[hot_sst.sst_id], vec![cold_meta])
      .await
      .unwrap();

    for (k, v) in [&expected[0], &expected[79], &expected[159]] {
      assert_eq!(lsm.get(k).await.unwrap().as_deref(), Some(v.as_slice()));
    }
    let stats = lsm.tier_stats();
    assert_eq!(stats.cold_read.ops, 3);
    assert!(stats.cold_read.bytes > 0);
    assert_eq!(
      lsm
        .scan(b"tier:0000", b"tier:9999", false, 500)
        .await
        .unwrap(),
      expected
    );
  }
}
