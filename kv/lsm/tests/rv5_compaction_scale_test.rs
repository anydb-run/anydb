use anydb_kv_format::{EntryKind, FilterKeyDomain, Manifest, SstBuilder, SstMeta, encode_manifest};
use anydb_kv_lsm::{LsmCfg, LsmEngine, LsmErr};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_type::Epoch;
use hio::PlatDriver;

#[hio::test]
async fn publish_compaction_large_manifest_linear_set_verification() {
  let obj = MemObjStore::new();
  let cache = MockHybridCache::new(MockCacheCfg::default());

  let mut sst_li = Vec::with_capacity(10_000);
  for id in 1..=10_000_u64 {
    sst_li.push(SstMeta::new(
      id,
      u8::from(id > 1_000),
      (
        format!("k:{id:08}").into_bytes(),
        format!("k:{id:08}").into_bytes(),
      ),
      4096,
      32,
      FilterKeyDomain::FullKey,
    ));
  }
  let seed_manifest = Manifest {
    shard_id: 99,
    epoch: 1,
    edit_seq: 0,
    next_sst_id: 10_001,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li,
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  let encoded = encode_manifest(&seed_manifest).unwrap();
  let m_key = ObjKey::parse("shard/99/manifest").unwrap();
  obj
    .put(&m_key, &encoded, PutCond::fence("shard:99", Epoch(1)))
    .await
    .unwrap();

  let lsm =
    LsmEngine::<_, PlatDriver, _>::open_with_cache(LsmCfg::new(99, Epoch(1)), obj.clone(), cache)
      .await
      .unwrap();

  let input_ids: Vec<u64> = (1..=1_000_u64).collect();
  // External output must carry verifiable physical metadata.
  let mut builder = SstBuilder::default().with_level(1).unwrap();
  for id in 1..=1_000_u64 {
    builder
      .push(format!("k:{id:08}").as_bytes(), EntryKind::Put, b"v")
      .unwrap();
  }
  let built = builder.finish().unwrap();
  let output_meta = SstMeta::new(
    10_001,
    1,
    (built.min_key, built.max_key),
    built.bytes.len() as u64,
    built.entry_cnt,
    FilterKeyDomain::FullKey,
  );
  obj
    .put(
      &ObjKey::parse(&output_meta.sst_obj_key(99)).unwrap(),
      &built.bytes,
      PutCond::if_absent(),
    )
    .await
    .unwrap();

  // Colliding output ID with surviving SST 1001 must be rejected cleanly.
  let mut collide_meta = output_meta.clone();
  collide_meta.sst_id = 1_001;
  assert!(matches!(
    lsm.publish_compaction(&input_ids, vec![collide_meta]).await,
    Err(LsmErr::ManifestConflict { .. })
  ));

  let _new_ver = lsm
    .publish_compaction(&input_ids, vec![output_meta])
    .await
    .unwrap();

  let snap = lsm.manifest_snapshot();
  assert_eq!(snap.sst_li.len(), 9_001);
  assert_eq!(snap.next_sst_id, 10_002);
  assert!(snap.sst_li.iter().any(|m| m.sst_id == 10_001));
  assert!(!snap.sst_li.iter().any(|m| m.sst_id <= 1_000));

  // Stale replay referencing already-compacted SST 500 must be rejected.
  let second_out = SstMeta::new(
    10_002,
    1,
    (b"k:00000500".to_vec(), b"k:00000500".to_vec()),
    1024,
    1,
    FilterKeyDomain::FullKey,
  );
  assert!(matches!(
    lsm.publish_compaction(&[500], vec![second_out]).await,
    Err(LsmErr::ManifestConflict { .. })
  ));
}

#[hio::test]
async fn scan_early_stop_across_flushed_ssts_returns_exact_bounded_prefix() {
  let obj = MemObjStore::new();
  let cache = MockHybridCache::new(MockCacheCfg::default());
  let mut cfg = LsmCfg::new(100, Epoch(1));
  cfg.memtable_max_byte = 64 * 1024;
  let lsm = LsmEngine::<_, PlatDriver, _>::open_with_cache(cfg, obj, cache)
    .await
    .unwrap();

  for round in 0..4_u32 {
    for j in 0..50_u32 {
      let key = format!("p:{:04}", round * 50 + j).into_bytes();
      let val = format!("v:{round}:{j}").into_bytes();
      lsm.put(key, val).await.unwrap();
    }
    lsm.flush().await.unwrap();
  }

  let res = lsm.scan(b"p:0010", b"p:0200", false, 3).await.unwrap();
  assert_eq!(res.len(), 3);
  assert_eq!(res[0].0, b"p:0010");
  assert_eq!(res[1].0, b"p:0011");
  assert_eq!(res[2].0, b"p:0012");
}
