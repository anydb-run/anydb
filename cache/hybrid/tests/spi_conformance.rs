use std::{env, fs, path::PathBuf, process};

use anydb_cache_hybrid::{HybridBlockCache, TinyLfuAdmission, open_region_cache};
use anydb_mock_cache::conformance::verify_block_cache;
use anydb_spi_cache::{
  AdmissionPicker, AdmitDecision, BlockCache, BlockKey, BlockKind, CacheHint,
};
use anydb_spi_type::ShardId;
use hio_cache::RegionCfg;

fn temp_dir(tag: &str) -> PathBuf {
  let dir = env::temp_dir().join(format!("anydb-hybrid-spi-{tag}-{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  dir
}

fn make_key(sst_id: u64, block_off: u64, block_len: u32) -> BlockKey {
  BlockKey {
    shard: ShardId::new(1),
    sst_id,
    block_off,
    block_len,
    kind: BlockKind::Data,
  }
}

#[test]
fn hybrid_block_cache_passes_spi_conformance() {
  let rt = hio::Runtime::new().unwrap();
  let dir = temp_dir("conformance");
  rt.block_on(async {
    let disk = open_region_cache(
      RegionCfg::new(&dir, 2, 32_768)
        .with_write_buf_byte(0)
        .with_direct(false),
    )
    .await
    .unwrap();
    let cache = HybridBlockCache::new(16_384, disk);
    let key = make_key(1, 0, 4096);
    let payload: Vec<u8> = (0_usize..4096).map(|i| (i % 251) as u8).collect();
    verify_block_cache(&cache, key, &payload).await.unwrap();
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn hybrid_block_cache_spills_to_disk_and_honors_invalidate() {
  let rt = hio::Runtime::new().unwrap();
  let dir = temp_dir("spill");
  rt.block_on(async {
    let disk = open_region_cache(
      RegionCfg::new(&dir, 2, 32_768)
        .with_write_buf_byte(0)
        .with_direct(false),
    )
    .await
    .unwrap();
    // Memory fits exactly one 4 KiB block, so the second put spills the first to RegionCache.
    let cache = HybridBlockCache::new(4096, disk);
    let k1 = make_key(1, 0, 4096);
    let k2 = make_key(1, 4096, 4096);
    let v1 = vec![0x11_u8; 4096];
    let v2 = vec![0x22_u8; 4096];

    assert_eq!(
      cache.put(k1, &v1, CacheHint::Normal).await.unwrap(),
      AdmitDecision::Admit
    );
    assert_eq!(
      cache.put(k2, &v2, CacheHint::Normal).await.unwrap(),
      AdmitDecision::Admit
    );
    assert_eq!(cache.stat().evict_cnt, 1);
    assert!(cache.stat().disk_byte >= 4096);

    // Spilled block k1 is served transparently from the disk tier.
    assert_eq!(cache.get(k1).await.unwrap().as_deref(), Some(v1.as_slice()));
    assert!(cache.invalidate(k1).await.unwrap());
    assert!(!cache.invalidate(k1).await.unwrap());
    assert!(cache.get(k1).await.unwrap().is_none());

    // Re-inserting k1 after invalidation clears the tombstone and stays visible.
    let v1_new = vec![0x33_u8; 4096];
    assert_eq!(
      cache.put(k1, &v1_new, CacheHint::Normal).await.unwrap(),
      AdmitDecision::Admit
    );
    assert_eq!(
      cache.get(k1).await.unwrap().as_deref(),
      Some(v1_new.as_slice())
    );
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn tinylfu_admission_implements_spi_picker() {
  let picker = TinyLfuAdmission::new(256);
  let bypass_key = make_key(10, 0, 4096);
  assert_eq!(
    AdmissionPicker::admit(&picker, bypass_key, 4096, CacheHint::LowBypass),
    AdmitDecision::Reject
  );
  let meta_key = make_key(11, 0, 4096);
  assert_eq!(
    AdmissionPicker::admit(&picker, meta_key, 4096, CacheHint::MetaHigh),
    AdmitDecision::Admit
  );
  let hot_key = make_key(12, 0, 4096);
  assert_eq!(
    AdmissionPicker::admit(&picker, hot_key, 4096, CacheHint::Normal),
    AdmitDecision::Reject
  );
  assert_eq!(
    AdmissionPicker::admit(&picker, hot_key, 4096, CacheHint::Normal),
    AdmitDecision::Admit
  );
}
