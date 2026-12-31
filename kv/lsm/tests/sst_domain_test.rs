//! Recovery and compaction checks for the MVCC key domain.

use core::error::Error;

use anydb_kv_format::{
  EntryKind, FilterKeyDomain, FilterPolicy, FormatErr, Manifest, SstBuilder, SstFilterRef, SstMeta,
  VersionEdit, WalOp, decode_manifest, encode_version_edit, manifest_edit_key, shard_manifest_key,
  try_encode_manifest,
};
use anydb_kv_lsm::{LsmCfg, LsmEngine, LsmErr};
use anydb_mock_cache::MockHybridCache;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_type::Epoch;
use hio::PlatDriver;

type Engine = LsmEngine<MemObjStore, PlatDriver, MockHybridCache>;
type TestResult = Result<(), Box<dyn Error>>;

fn key() -> Vec<u8> {
  let mut key = b"a".to_vec();
  key.extend_from_slice(&[0xff; 12]);
  key.push(1);
  key
}

#[hio::test]
async fn full_key_upgrade_fails_before_fencing_or_persisting_epoch() -> TestResult {
  for interval in [1, 64] {
    let obj = MemObjStore::new();
    let mut cfg = LsmCfg::new(51, Epoch(1));
    cfg.manifest_checkpoint_interval = interval;
    let old = Engine::open_with_cache(cfg, obj.clone(), MockHybridCache::default()).await?;
    assert_eq!(old.key_domain(), FilterKeyDomain::FullKey);
    old.put(key(), b"old".to_vec()).await?;
    old.flush().await?;
    let before = old.manifest_snapshot();
    old.mark_closed();

    // One entry has identical min/max in both domains, so bounds alone cannot detect this.
    let wrong = Engine::open_with_cache(
      LsmCfg::mvcc(51, Epoch(2)),
      obj.clone(),
      MockHybridCache::default(),
    )
    .await;
    assert!(matches!(wrong, Err(LsmErr::InvalidCfg(_))));
    let reopened =
      Engine::open_with_cache(LsmCfg::new(51, Epoch(2)), obj, MockHybridCache::default()).await?;
    assert_eq!(reopened.manifest_snapshot().edit_seq, before.edit_seq + 1);
    assert_eq!(reopened.get(&key()).await?, Some(b"old".to_vec()));
  }
  Ok(())
}

async fn place_small_table(
  obj: &MemObjStore,
  id: u64,
  domain: FilterKeyDomain,
) -> Result<SstMeta, Box<dyn Error>> {
  place_table(obj, id, domain, &[key()]).await
}

async fn place_table(
  obj: &MemObjStore,
  id: u64,
  domain: FilterKeyDomain,
  key_li: &[Vec<u8>],
) -> Result<SstMeta, Box<dyn Error>> {
  let mut builder = SstBuilder::default()
    .with_key_domain(domain)
    .with_small_sst_omit_filter(true)
    .with_level(2)?
    .with_filter_policy(FilterPolicy::default())?;
  for k in key_li {
    builder.push(k, EntryKind::Put, b"old")?;
  }
  let built = builder.finish()?;
  let start = built.footer.filter_off as usize;
  let filter = SstFilterRef::decode(&built.bytes[start..start + built.footer.filter_len as usize])?;
  assert!(filter.is_omitted());
  assert_eq!(filter.key_domain(), domain);
  let meta = SstMeta::new(
    id,
    2,
    built.min_key,
    built.max_key,
    built.bytes.len() as u64,
    built.entry_cnt,
    domain,
  );
  obj
    .put(
      &ObjKey::parse(&meta.sst_obj_key(52))?,
      &built.bytes,
      PutCond::if_absent(),
    )
    .await?;
  Ok(meta)
}

#[hio::test]
async fn mvcc_omitted_filter_and_compaction_preserve_order() -> TestResult {
  let obj = MemObjStore::new();
  let domain = FilterKeyDomain::UserKeyPrefix;
  let table = place_small_table(&obj, 1, domain).await?;
  let manifest = Manifest {
    shard_id: 52,
    epoch: 1,
    edit_seq: 0,
    next_sst_id: 2,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li: vec![table],
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  obj
    .put(
      &ObjKey::parse(&shard_manifest_key(52))?,
      &try_encode_manifest(&manifest)?,
      PutCond::if_absent(),
    )
    .await?;
  let mut cfg = LsmCfg::mvcc(52, Epoch(2));
  cfg.manifest_checkpoint_interval = 1;
  let engine = Engine::open_with_cache(cfg, obj.clone(), MockHybridCache::default()).await?;
  assert_eq!(engine.get(&key()).await?, Some(b"old".to_vec()));
  let before = engine.manifest_snapshot();
  let mut wrong = place_small_table(&obj, 2, FilterKeyDomain::FullKey).await?;
  wrong.flags = before.sst_li[0].flags;
  assert!(matches!(
    engine.publish_compaction(&[1], vec![wrong]).await,
    Err(LsmErr::InvalidCfg(_))
  ));
  assert_eq!(engine.manifest_snapshot(), before);
  let right = place_small_table(&obj, 3, domain).await?;
  engine.publish_compaction(&[1], vec![right]).await?;
  engine.mark_closed();
  let restarted =
    Engine::open_with_cache(LsmCfg::mvcc(52, Epoch(3)), obj, MockHybridCache::default()).await?;
  assert_eq!(restarted.manifest_snapshot().sst_li[0].sst_id, 3);
  assert_eq!(restarted.get(&key()).await?, Some(b"old".to_vec()));
  Ok(())
}

#[hio::test]
async fn split_memtable_resumes_at_the_next_key_across_two_full_pages() -> TestResult {
  let lsm = Engine::open_with_cache(
    LsmCfg::mvcc(53, Epoch(1)),
    MemObjStore::new(),
    MockHybridCache::default(),
  )
  .await?;
  // The first page ends at a short key. The next page ends at a maximal trailer.
  let mut keys: Vec<_> = (0..511_u16).map(|i| i.to_be_bytes().to_vec()).collect();
  keys.push(b"a".to_vec());
  keys.push(b"a\0".to_vec());
  for i in 0..510_u16 {
    let mut user = i.to_be_bytes().to_vec();
    user.extend_from_slice(&[0xff; 13]);
    keys.push(user);
  }
  keys.push([b"a".as_slice(), &[0xff; 13]].concat());
  keys.push([b"a\0".as_slice(), &[0; 13]].concat());
  let mut rows: Vec<_> = keys.into_iter().map(|k| (k, b"value".to_vec())).collect();
  assert_eq!(rows.len(), 1025);
  let ops = rows
    .iter()
    .map(|(k, v)| WalOp::put(k.clone(), v.clone()))
    .collect();
  lsm.write_batch(ops, None).await?;
  assert_eq!(lsm.scan(&[], &[], false, 1025).await?, rows);
  rows.reverse();
  assert_eq!(lsm.scan(&[], &[], true, 1025).await?, rows);
  Ok(())
}

#[hio::test]
async fn automatic_memtable_rotation_preserves_key_domain_across_flush_and_reopen() -> TestResult {
  let shorter = key();
  let mut longer = shorter.clone();
  longer.insert(1, 0);
  assert!(shorter > longer);
  let mut last = key();
  last[0] = b'z';
  for domain in [FilterKeyDomain::FullKey, FilterKeyDomain::UserKeyPrefix] {
    // Rotate the first batch automatically. Freeze the next one either automatically or by flush.
    for (threshold, frozen) in [(1, 2), (64, 1)] {
      let obj = MemObjStore::new();
      let mut cfg = LsmCfg::new(54, Epoch(1));
      cfg.filter_key_domain = domain;
      cfg.memtable_max_byte = threshold;
      let lsm =
        Engine::open_with_cache(cfg.clone(), obj.clone(), MockHybridCache::default()).await?;
      lsm.put(last.clone(), vec![0; 64]).await?;
      assert_eq!(lsm.async_loss_window().frozen_layers, 1);
      lsm
        .write_batch(
          vec![
            WalOp::put(shorter.clone(), b"first".to_vec()),
            WalOp::put(longer.clone(), b"second".to_vec()),
          ],
          None,
        )
        .await?;
      assert_eq!(lsm.async_loss_window().frozen_layers, frozen);
      let mut expected = vec![
        (shorter.clone(), b"first".to_vec()),
        (longer.clone(), b"second".to_vec()),
        (last.clone(), vec![0; 64]),
      ];
      if domain == FilterKeyDomain::FullKey {
        expected.swap(0, 1);
      }
      let mut flushed = 0_usize;
      let mut entry_cnt = 0;
      while let Some(meta) = lsm.flush().await? {
        flushed += 1;
        entry_cnt += meta.entry_cnt;
        assert_eq!(
          meta.flags & SstMeta::ORDER_MASK,
          match domain {
            FilterKeyDomain::FullKey => SstMeta::SST_FULL_KEY_ORDER,
            FilterKeyDomain::UserKeyPrefix => SstMeta::SST_MVCC_ORDER,
          }
        );
      }
      assert!(flushed > 0, "missing SST after rotation");
      assert_eq!(entry_cnt, 3);
      assert_eq!(lsm.scan(&[], &[], false, 4).await?, expected);
      lsm.mark_closed();
      cfg.epoch = Epoch(2);
      let reopened = Engine::open_with_cache(cfg, obj, MockHybridCache::default()).await?;
      for (k, v) in &expected {
        assert_eq!(reopened.get(k).await?, Some(v.clone()));
      }
      expected.reverse();
      assert_eq!(reopened.scan(&[], &[], true, 4).await?, expected);
      reopened.mark_closed();
    }
  }
  Ok(())
}

async fn seed_declared_order(
  obj: &MemObjStore,
  domain: FilterKeyDomain,
  key_li: &[Vec<u8>],
  edit_only: bool,
) -> TestResult {
  let table = place_table(obj, 1, domain, key_li).await?;
  assert_eq!(
    table.flags & SstMeta::ORDER_MASK,
    match domain {
      FilterKeyDomain::FullKey => SstMeta::SST_FULL_KEY_ORDER,
      FilterKeyDomain::UserKeyPrefix => SstMeta::SST_MVCC_ORDER,
    }
  );
  let (storage_key, raw) = if edit_only {
    let edit = VersionEdit {
      shard_id: 52,
      epoch: 1,
      edit_seq: 1,
      next_sst_id: 2,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      add_sst_li: vec![table],
      del_sst_id_li: Vec::new(),
      add_checkpoints: Vec::new(),
      del_checkpoint_id_li: Vec::new(),
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    };
    (manifest_edit_key(52, 1), encode_version_edit(&edit)?)
  } else {
    let manifest = Manifest {
      shard_id: 52,
      epoch: 1,
      edit_seq: 1,
      next_sst_id: 2,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: vec![table],
      checkpoints: Vec::new(),
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    };
    (shard_manifest_key(52), try_encode_manifest(&manifest)?)
  };
  obj
    .put(&ObjKey::parse(&storage_key)?, &raw, PutCond::if_absent())
    .await?;
  Ok(())
}

#[hio::test]
async fn ul1_17_mvcc_manifest_under_full_key_config_fails_before_fencing() -> TestResult {
  let first = key();
  let mut second = first.clone();
  second.insert(1, 0);
  let mut last = first.clone();
  last[0] = b'z';
  // Both comparators accept the endpoints. Byte order loses the middle key.
  assert!(second < first && first < last);
  let key_li = vec![first, second, last];
  let empty_user = vec![0xff; 13];
  for rows in [
    key_li,
    vec![b"a".to_vec(), empty_user.clone(), key()],
    vec![b"a".to_vec(), empty_user],
    vec![b"a".to_vec(), b"b".to_vec()],
  ] {
    for edit_only in [false, true] {
      let obj = MemObjStore::new();
      seed_declared_order(&obj, FilterKeyDomain::UserKeyPrefix, &rows, edit_only).await?;
      let wrong = Engine::open_with_cache(
        LsmCfg::new(52, Epoch(2)),
        obj.clone(),
        MockHybridCache::default(),
      )
      .await;
      assert!(matches!(wrong, Err(LsmErr::InvalidCfg(_))));
      // Reusing the same epoch proves that the rejected open never fenced it.
      let right =
        Engine::open_with_cache(LsmCfg::mvcc(52, Epoch(2)), obj, MockHybridCache::default())
          .await?;
      for k in &rows {
        assert_eq!(right.get(k).await?, Some(b"old".to_vec()));
      }
      right.mark_closed();
    }
  }
  Ok(())
}

#[hio::test]
async fn ul1_17_full_key_proof_survives_reopen_and_rejects_mixed_output() -> TestResult {
  let obj = MemObjStore::new();
  // Short endpoints can enclose a long byte-ordered key.
  let rows = [b"a".to_vec(), key(), b"z".to_vec()];
  seed_declared_order(&obj, FilterKeyDomain::FullKey, &rows, false).await?;
  let ckpt = ObjKey::parse(&shard_manifest_key(52))?;
  let lsm = Engine::open_with_cache(
    LsmCfg::new(52, Epoch(1)),
    obj.clone(),
    MockHybridCache::default(),
  )
  .await?;
  let stored = obj.get(&ckpt).await?;
  let before = decode_manifest(&stored.data)?;
  assert_eq!(before, lsm.manifest_snapshot());
  assert_eq!(before.edit_seq, 1);
  assert_eq!(
    before.sst_li[0].flags & SstMeta::ORDER_MASK,
    SstMeta::SST_FULL_KEY_ORDER
  );
  let mut bad = before.clone();
  bad.sst_li[0].flags |= SstMeta::SST_MVCC_ORDER;
  assert!(try_encode_manifest(&bad).is_err());
  let mut wrong = place_small_table(&obj, 2, FilterKeyDomain::UserKeyPrefix).await?;
  wrong.flags = before.sst_li[0].flags;
  assert!(matches!(
    lsm.publish_compaction(&[1], vec![wrong]).await,
    Err(LsmErr::InvalidCfg(_))
  ));
  assert_eq!(lsm.manifest_snapshot(), before);
  lsm.mark_closed();
  let wrong = Engine::open_with_cache(
    LsmCfg::mvcc(52, Epoch(2)),
    obj.clone(),
    MockHybridCache::default(),
  )
  .await;
  assert!(matches!(wrong, Err(LsmErr::InvalidCfg(_))));
  let right = Engine::open_with_cache(
    LsmCfg::new(52, Epoch(2)),
    obj.clone(),
    MockHybridCache::default(),
  )
  .await?;
  assert_eq!(obj.head(&ckpt).await?.version, stored.meta.version);
  for k in &rows {
    assert_eq!(right.get(k).await?, Some(b"old".to_vec()));
  }
  right.mark_closed();
  Ok(())
}

#[hio::test]
async fn ul1_17_version_edit_with_ambiguous_order_bits_is_rejected() -> TestResult {
  let domain = FilterKeyDomain::UserKeyPrefix;
  let obj = MemObjStore::new();
  let base = place_small_table(&obj, 1, domain).await?;
  for bad_flags in [0_u32, SstMeta::ORDER_MASK] {
    let mut meta = base.clone();
    meta.flags = bad_flags;
    let edit = VersionEdit {
      shard_id: 52,
      epoch: 1,
      edit_seq: 1,
      next_sst_id: 2,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      add_sst_li: vec![meta],
      del_sst_id_li: Vec::new(),
      add_checkpoints: Vec::new(),
      del_checkpoint_id_li: Vec::new(),
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    };
    assert!(matches!(
      encode_version_edit(&edit),
      Err(FormatErr::InvalidBlock(_))
    ));
  }
  Ok(())
}

#[hio::test]
async fn ul1_17_mvcc_compaction_rejects_forged_output_order_bits() -> TestResult {
  let domain = FilterKeyDomain::UserKeyPrefix;
  let obj = MemObjStore::new();
  let base = place_small_table(&obj, 1, domain).await?;
  let manifest = Manifest {
    shard_id: 52,
    epoch: 1,
    edit_seq: 0,
    next_sst_id: 2,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li: vec![base],
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  obj
    .put(
      &ObjKey::parse(&shard_manifest_key(52))?,
      &try_encode_manifest(&manifest)?,
      PutCond::if_absent(),
    )
    .await?;
  let mut cfg = LsmCfg::mvcc(52, Epoch(2));
  cfg.manifest_checkpoint_interval = 1;
  let engine = Engine::open_with_cache(cfg, obj.clone(), MockHybridCache::default()).await?;
  let before = engine.manifest_snapshot();
  let cases = [
    (FilterKeyDomain::FullKey, SstMeta::SST_FULL_KEY_ORDER, false),
    (
      FilterKeyDomain::UserKeyPrefix,
      SstMeta::SST_FULL_KEY_ORDER,
      false,
    ),
    (FilterKeyDomain::FullKey, SstMeta::ORDER_MASK, true),
    (FilterKeyDomain::UserKeyPrefix, SstMeta::ORDER_MASK, true),
    (FilterKeyDomain::UserKeyPrefix, 0, true),
  ];
  for (idx, (underlying, forged, rejected_as_format)) in cases.into_iter().enumerate() {
    let mut output = place_table(&obj, 2 + idx as u64, underlying, &[key()]).await?;
    output.flags = forged;
    let rejected = engine.publish_compaction(&[1], vec![output]).await;
    if rejected_as_format {
      assert!(matches!(
        rejected,
        Err(LsmErr::Format(FormatErr::InvalidBlock(_)))
      ));
    } else {
      assert!(matches!(rejected, Err(LsmErr::InvalidCfg(_))));
    }
    assert_eq!(engine.manifest_snapshot(), before);
  }
  engine.mark_closed();
  Ok(())
}
