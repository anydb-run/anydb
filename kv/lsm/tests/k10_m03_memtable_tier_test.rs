use std::collections::BTreeMap;

use anydb_kv_format::{
  DataBlock, EntryKind, FOOTER_LEN, FilterKeyDomain, SstBuilder, SstFooter, SstIndexRef, SstMeta,
  peek_block_codec,
};
use anydb_kv_lsm::{CodecKind as LsmCodec, LsmCfg, LsmEngine, ScanOpts, TierIoStats};
use anydb_mock_cache::MockHybridCache;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{CodecKind, ObjKey, ObjStore, PutCond, RangeSpec};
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

fn assert_tier_percentiles(stats: &TierIoStats, expected_ops: u64) {
  assert_eq!(stats.ops, expected_ops);
  assert!(stats.bytes > 0);
  let p50 = stats.p50_ns();
  let p95 = stats.p95_ns();
  let p99 = stats.p99_ns();
  assert!(p50 <= p95, "expected p50 ({p50}) <= p95 ({p95})");
  assert!(p95 <= p99, "expected p95 ({p95}) <= p99 ({p99})");
  assert!(
    p99 <= stats.max_ns(),
    "expected p99 ({p99}) <= max ({})",
    stats.max_ns()
  );
}

#[hio::test]
async fn sf18_sst_stream_upload_sets_high_entropy_hint_and_raw_codec() {
  let obj = MemObjStore::new();
  let mut cfg = LsmCfg::new(87, Epoch(1));
  cfg.block_size_byte = 16 * 1024;
  let lsm: LsmEngine<MemObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj.clone(), MockHybridCache::default())
      .await
      .unwrap();
  for i in 0..64_u32 {
    lsm
      .put(format!("hint:{i:04}").into_bytes(), vec![b'x'; 64])
      .await
      .unwrap();
  }
  let meta = lsm.flush().await.unwrap().unwrap();
  let key = ObjKey::parse(&meta.sst_obj_key(87)).unwrap();
  let head = obj.head(&key).await.unwrap();
  assert!(
    head.high_entropy_hint,
    "SST upload must hint already-compressed payloads"
  );
  assert_eq!(head.codec, CodecKind::Raw);
}

async fn run_l0_tier(
  shard_id: u64,
  codec: Option<LsmCodec>,
  rows: &[(Vec<u8>, Vec<u8>)],
) -> anydb_kv_lsm::TierStatSnapshot {
  let obj = MemObjStore::new();
  let mut cfg = LsmCfg::new(shard_id, Epoch(1));
  cfg.block_size_byte = 16 * 1024;
  cfg.l0_compression = codec;
  let lsm: LsmEngine<MemObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj, MockHybridCache::default())
      .await
      .unwrap();
  for (k, v) in rows {
    lsm.put(k.clone(), v.clone()).await.unwrap();
  }
  let _ = lsm.flush().await.unwrap().unwrap();
  for (k, v) in rows {
    assert_eq!(lsm.get(k).await.unwrap().as_deref(), Some(v.as_slice()));
  }
  lsm.tier_stats()
}

#[hio::test]
async fn m03_tiered_compression_off_hot_cold_and_32k_64k_block_parity() {
  // 1. Compare off (Raw), hot (Lz4Fast), and cold (MzstdFrame) flush sizes, reads, and quantiles.
  let mut dataset = Vec::with_capacity(160);
  let rep = "compressible-tier-payload-".repeat(16);
  for i in 0..160_u32 {
    dataset.push((
      format!("tier:{i:04}").into_bytes(),
      format!("val:{i:04}:{rep}").into_bytes(),
    ));
  }

  let off_stats = run_l0_tier(82, Some(LsmCodec::Raw), &dataset).await;
  assert_tier_percentiles(&off_stats.off_write, 1);
  assert_tier_percentiles(&off_stats.off_read, 160);

  let hot_stats = run_l0_tier(83, None, &dataset).await;
  assert_tier_percentiles(&hot_stats.hot_write, 1);
  assert_tier_percentiles(&hot_stats.hot_read, 160);
  assert!(hot_stats.hot_write.bytes < off_stats.off_write.bytes);

  let cold_l0_stats = run_l0_tier(84, Some(LsmCodec::MzstdFrame), &dataset).await;
  assert_tier_percentiles(&cold_l0_stats.cold_write, 1);
  assert_tier_percentiles(&cold_l0_stats.hot_read, 160);
  assert!(cold_l0_stats.cold_write.bytes < off_stats.off_write.bytes);

  // 2. Hot tier (L0 Lz4Fast) -> Cold tier (level=2 MzstdFrame) across 32 KiB & 64 KiB block sizes,
  // verifying per-tier counters/percentiles and byte-exact ObjStore range_read per cold block.
  for (shard_id, cold_blk) in [(85_u64, 32 * 1024_usize), (86_u64, 64 * 1024_usize)] {
    let obj = MemObjStore::new();
    let mut cfg = LsmCfg::new(shard_id, Epoch(1));
    cfg.block_size_byte = cold_blk;
    let lsm: LsmEngine<MemObjStore, PlatDriver, MockHybridCache> =
      LsmEngine::open_with_cache(cfg.clone(), obj.clone(), MockHybridCache::default())
        .await
        .unwrap();

    let mut expected = Vec::with_capacity(320);
    for i in 0..320_u32 {
      let k = format!("tier:{i:04}").into_bytes();
      let v = format!("payload-{i:04}-{}", "z".repeat(440)).into_bytes();
      expected.push((k.clone(), v.clone()));
      lsm.put(k, v).await.unwrap();
    }
    let hot_sst = lsm.flush().await.unwrap().unwrap();
    assert_tier_percentiles(&lsm.tier_stats().hot_write, 1);
    for (k, v) in expected.iter().take(32) {
      assert_eq!(lsm.get(k).await.unwrap().as_deref(), Some(v.as_slice()));
    }
    assert_tier_percentiles(&lsm.tier_stats().hot_read, 32);

    // Compact into a cold tier (level=2, MzstdFrame + Ribbon + RangeDigest) SST with 32/64 KiB blocks.
    let mut builder = SstBuilder::new(cold_blk)
      .with_level(2)
      .unwrap()
      .with_compression(LsmCodec::MzstdFrame);
    for (k, v) in &expected {
      builder.push(k, EntryKind::Put, v).unwrap();
    }
    let built = builder.finish().unwrap();
    let cold_id = 10_u64;
    let cold_key = ObjKey::parse(&format!("shard/{shard_id}/sst/{cold_id:020}")).unwrap();
    obj
      .put(
        &cold_key,
        &built.bytes,
        PutCond::fence(cfg.scope.clone(), cfg.epoch),
      )
      .await
      .unwrap();
    let cold_meta = SstMeta::new(
      cold_id,
      2,
      built.min_key,
      built.max_key,
      built.bytes.len() as u64,
      built.entry_cnt,
      FilterKeyDomain::FullKey,
    );
    lsm
      .publish_compaction(&[hot_sst.sst_id], vec![cold_meta.clone()])
      .await
      .unwrap();

    // Direct byte-exact range reads of every 32 KiB / 64 KiB cold block from ObjStore.
    let footer_raw = obj
      .range_read(
        &cold_key,
        RangeSpec {
          off: cold_meta.size_byte - FOOTER_LEN as u64,
          len: FOOTER_LEN as u32,
        },
      )
      .await
      .unwrap();
    let footer = SstFooter::decode(&footer_raw).unwrap();
    assert_eq!(footer, built.footer);
    let index_raw = obj
      .range_read(
        &cold_key,
        RangeSpec {
          off: footer.index_off,
          len: footer.index_len,
        },
      )
      .await
      .unwrap();
    let index = SstIndexRef::decode_checked(&index_raw).unwrap();
    assert!(
      index.block_cnt() >= 2,
      "expected >= 2 cold blocks for {cold_blk}B target, got {}",
      index.block_cnt()
    );
    let mut range_reconstructed = Vec::with_capacity(expected.len());
    let mut saw_mzstd = false;
    let mut idx_cur = index.cursor();
    while idx_cur.valid() {
      let (_, handle) = idx_cur.entry().unwrap();
      let blk_raw = obj
        .range_read(
          &cold_key,
          RangeSpec {
            off: handle.off,
            len: handle.len,
          },
        )
        .await
        .unwrap();
      if peek_block_codec(&blk_raw).unwrap() == LsmCodec::MzstdFrame {
        saw_mzstd = true;
      }
      let blk = DataBlock::decode(&blk_raw).unwrap();
      for row in blk.entry_li().unwrap() {
        assert_eq!(row.kind, EntryKind::Put);
        range_reconstructed.push((row.key, row.val));
      }
      if !idx_cur.advance() {
        break;
      }
    }
    assert!(saw_mzstd);
    assert_eq!(range_reconstructed, expected);

    for (k, v) in &expected {
      assert_eq!(lsm.get(k).await.unwrap().as_deref(), Some(v.as_slice()));
    }
    let stats = lsm.tier_stats();
    assert_tier_percentiles(&stats.cold_read, expected.len() as u64);
    assert_eq!(
      lsm
        .scan(b"tier:0000", b"tier:9999", false, 500)
        .await
        .unwrap(),
      expected
    );
  }
}

fn assert_tier_stats_zero(stats: &TierIoStats) {
  assert_eq!(stats.ops, 0);
  assert_eq!(stats.bytes, 0);
  assert_eq!(stats.p50_ns(), 0);
  assert_eq!(stats.p95_ns(), 0);
  assert_eq!(stats.p99_ns(), 0);
  assert_eq!(stats.max_ns(), 0);
}

fn assert_scan_tier_recorded(stats: &TierIoStats) {
  assert!(
    stats.ops >= 2,
    "expected >= 2 scan read ops, got {}",
    stats.ops
  );
  assert!(stats.bytes > 0, "expected scan read bytes > 0");
  let p50 = stats.p50_ns();
  let p95 = stats.p95_ns();
  let p99 = stats.p99_ns();
  assert!(p50 <= p95, "expected p50 ({p50}) <= p95 ({p95})");
  assert!(p95 <= p99, "expected p95 ({p95}) <= p99 ({p99})");
  assert!(
    p99 <= stats.max_ns(),
    "expected p99 ({p99}) <= max ({})",
    stats.max_ns()
  );
}

fn tier_scan_dataset() -> Vec<(Vec<u8>, Vec<u8>)> {
  let mut rows = Vec::with_capacity(320);
  for i in 0..320_u32 {
    rows.push((
      format!("tier:{i:04}").into_bytes(),
      format!("payload-{i:04}-{}", "z".repeat(440)).into_bytes(),
    ));
  }
  rows
}

async fn assert_scan_only_roundtrip(
  lsm: &LsmEngine<MemObjStore, PlatDriver, MockHybridCache>,
  expected: &[(Vec<u8>, Vec<u8>)],
) {
  let opts = ScanOpts {
    reverse: false,
    limit: 1_000,
    prefetch_blocks: 4,
    ..ScanOpts::default()
  };
  assert_eq!(
    lsm
      .scan_coalesced(b"tier:0000", b"tier:9999", opts)
      .await
      .unwrap(),
    expected
  );
  assert_eq!(
    lsm
      .scan_with_opts(b"tier:0000", b"tier:9999", opts)
      .await
      .unwrap(),
    expected
  );
}

#[hio::test]
async fn m03_scan_records_off_hot_cold_tier_stats_and_32k_64k_cold_scan() {
  let defaults = anydb_kv_lsm::TierStatSnapshot::default();
  assert_tier_stats_zero(&defaults.off_read);
  assert_tier_stats_zero(&defaults.hot_read);
  assert_tier_stats_zero(&defaults.cold_read);
  assert_tier_stats_zero(&defaults.off_write);
  assert_tier_stats_zero(&defaults.hot_write);
  assert_tier_stats_zero(&defaults.cold_write);

  let expected = tier_scan_dataset();

  // Off tier: Raw-compressed L0 SST read exclusively through scans.
  {
    let obj = MemObjStore::new();
    let mut cfg = LsmCfg::new(91, Epoch(1));
    cfg.block_size_byte = 16 * 1024;
    cfg.l0_compression = Some(LsmCodec::Raw);
    let lsm: LsmEngine<MemObjStore, PlatDriver, MockHybridCache> =
      LsmEngine::open_with_cache(cfg, obj, MockHybridCache::default())
        .await
        .unwrap();
    for (k, v) in &expected {
      lsm.put(k.clone(), v.clone()).await.unwrap();
    }
    let _ = lsm.flush().await.unwrap().unwrap();
    assert_scan_only_roundtrip(&lsm, &expected).await;
    let stats = lsm.tier_stats();
    assert_scan_tier_recorded(&stats.off_read);
  }

  // Hot tier: Lz4Fast-compressed L0 SST read exclusively through scans.
  {
    let obj = MemObjStore::new();
    let mut cfg = LsmCfg::new(92, Epoch(1));
    cfg.block_size_byte = 16 * 1024;
    cfg.l0_compression = None;
    let lsm: LsmEngine<MemObjStore, PlatDriver, MockHybridCache> =
      LsmEngine::open_with_cache(cfg, obj, MockHybridCache::default())
        .await
        .unwrap();
    for (k, v) in &expected {
      lsm.put(k.clone(), v.clone()).await.unwrap();
    }
    let _ = lsm.flush().await.unwrap().unwrap();
    assert_scan_only_roundtrip(&lsm, &expected).await;
    let stats = lsm.tier_stats();
    assert_scan_tier_recorded(&stats.hot_read);
  }

  // Cold tier: level=2 MzstdFrame SST published via compaction at 32 KiB and 64 KiB block sizes.
  for (shard_id, cold_blk) in [(93_u64, 32 * 1024_usize), (94_u64, 64 * 1024_usize)] {
    let obj = MemObjStore::new();
    let mut cfg = LsmCfg::new(shard_id, Epoch(1));
    cfg.block_size_byte = cold_blk;
    let lsm: LsmEngine<MemObjStore, PlatDriver, MockHybridCache> =
      LsmEngine::open_with_cache(cfg.clone(), obj.clone(), MockHybridCache::default())
        .await
        .unwrap();
    for (k, v) in &expected {
      lsm.put(k.clone(), v.clone()).await.unwrap();
    }
    let hot_sst = lsm.flush().await.unwrap().unwrap();

    let mut builder = SstBuilder::new(cold_blk)
      .with_level(2)
      .unwrap()
      .with_compression(LsmCodec::MzstdFrame);
    for (k, v) in &expected {
      builder.push(k, EntryKind::Put, v).unwrap();
    }
    let built = builder.finish().unwrap();
    let cold_id = 10_u64;
    let cold_key = ObjKey::parse(&format!("shard/{shard_id}/sst/{cold_id:020}")).unwrap();
    obj
      .put(
        &cold_key,
        &built.bytes,
        PutCond::fence(cfg.scope.clone(), cfg.epoch),
      )
      .await
      .unwrap();
    let cold_meta = SstMeta::new(
      cold_id,
      2,
      built.min_key,
      built.max_key,
      built.bytes.len() as u64,
      built.entry_cnt,
      FilterKeyDomain::FullKey,
    );
    lsm
      .publish_compaction(&[hot_sst.sst_id], vec![cold_meta])
      .await
      .unwrap();

    assert_scan_only_roundtrip(&lsm, &expected).await;
    let stats = lsm.tier_stats();
    assert_scan_tier_recorded(&stats.cold_read);
  }
}
