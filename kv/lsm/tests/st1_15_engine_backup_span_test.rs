//! ST1_15: live LSM engine backup span derivation, checkpoint pins, incremental diffs,
//! and fail-closed retention gap rejection.

use core::error::Error;

use anydb_kv_format::{FormatErr, shard_sst_key};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr, wal_key_str};
use anydb_mock_cache::MockHybridCache;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{DeleteCond, ObjKey, ObjStore};
use anydb_spi_type::Epoch;
use hio::PlatDriver;

type Engine = LsmEngine<MemObjStore, PlatDriver, MockHybridCache>;
type TestResult<T = ()> = Result<T, Box<dyn Error>>;

async fn open_engine(shard_id: u64) -> TestResult<(Engine, MemObjStore)> {
  let obj = MemObjStore::new();
  let mut cfg = LsmCfg::new(shard_id, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  let engine = LsmEngine::open_with_cache(cfg, obj.clone(), MockHybridCache::default()).await?;
  Ok((engine, obj))
}

#[hio::test]
async fn st1_15_live_engine_backup_span_pins_checkpoints_and_diffs_incrementals() -> TestResult {
  const SHARD: u64 = 81;
  let (engine, _obj) = open_engine(SHARD).await?;
  engine.put(b"a".to_vec(), b"1".to_vec()).await?;
  engine.put(b"b".to_vec(), b"2".to_vec()).await?;
  let _ = engine.flush_wal().await?;
  let sst = engine.flush().await?.ok_or("flush must emit an SST")?;
  let sst_key = shard_sst_key(SHARD, sst.sst_id);

  let checkpoint = engine.register_checkpoint(10_000, 1_000).await?;
  let span = engine.backup_span_meta(2_000).await?;
  let manifest = engine.manifest_snapshot();
  assert_eq!(span.shard_id, SHARD);
  assert_eq!(span.epoch, 1);
  assert_eq!(span.manifest_seq, manifest.edit_seq);
  assert_eq!(span.wal_flushed_seq, manifest.wal_flushed_seq);
  assert_eq!(span.wal_replay_start_seq, manifest.wal_replay_start_seq());
  assert!(span.sst_obj_li.contains(&sst_key));
  assert!(span.checkpoint_sst_obj_li.contains(&sst_key));
  assert_eq!(checkpoint.sst_id_li, vec![sst.sst_id]);

  // A released checkpoint stops pinning the SST while the live SST stays referenced.
  engine.release_checkpoint(checkpoint.id).await?;
  let released = engine.backup_span_meta(2_000).await?;
  assert!(released.checkpoint_sst_obj_li.is_empty());
  assert!(released.sst_obj_li.contains(&sst_key));

  // A later flush only contributes the newly published SST object.
  engine.put(b"c".to_vec(), b"3".to_vec()).await?;
  let sst2 = engine
    .flush()
    .await?
    .ok_or("second flush must emit an SST")?;
  let span2 = engine.backup_span_meta(2_000).await?;
  assert_eq!(
    span2.incremental_objs(Some(&span)),
    vec![shard_sst_key(SHARD, sst2.sst_id)]
  );
  Ok(())
}

#[hio::test]
async fn st1_15_live_engine_backup_span_rejects_wal_retention_gap() -> TestResult {
  const SHARD: u64 = 82;
  let (engine, _obj) = open_engine(SHARD).await?;
  engine.put(b"k".to_vec(), b"v".to_vec()).await?;
  let _ = engine.flush_wal().await?;
  let sst = engine.flush().await?.ok_or("flush must emit an SST")?;
  let _ = sst;
  let replay_start = engine.manifest_snapshot().wal_replay_start_seq();
  engine.advance_low_watermark(replay_start + 2).await?;

  let err = engine
    .backup_span_meta(2_000)
    .await
    .err()
    .ok_or("retention gap must fail closed")?;
  assert!(matches!(err, LsmErr::Format(FormatErr::InvalidBlock(_))));
  Ok(())
}

#[hio::test]
async fn st1_15_live_engine_backup_span_succeeds_after_valid_truncate_wal_before() -> TestResult {
  const SHARD: u64 = 83;
  let (engine, _obj) = open_engine(SHARD).await?;
  for seq in 1..=3_u8 {
    engine.put(vec![b'k', seq], vec![seq]).await?;
  }
  let _ = engine.flush().await?.ok_or("flush must emit an SST")?;
  for seq in 4..=5_u8 {
    engine.put(vec![b'k', seq], vec![seq]).await?;
  }

  let replay_start = engine.manifest_snapshot().wal_replay_start_seq();
  assert_eq!(replay_start, 4);
  assert_eq!(engine.durable_wal_seq(), 5);

  // Truncating below replay_start retains continuous coverage for [4, 5].
  let deleted_partial = engine.truncate_wal_before(3).await?;
  assert_eq!(deleted_partial, 2);
  assert_eq!(engine.low_watermark_seq(), 3);
  assert!(engine.list_wal_window_meta().await?.has_prefix_gap);
  let partial_span = engine.backup_span_meta(2_000).await?;
  assert_eq!(partial_span.low_watermark_seq, 3);
  assert_eq!(partial_span.wal_retained_min_seq, 3);
  assert_eq!(partial_span.wal_replay_start_seq, 4);

  // Truncating up to replay_start itself (low_watermark_seq == wal_replay_start_seq) stays valid.
  let deleted_exact = engine.truncate_wal_before(replay_start).await?;
  assert_eq!(deleted_exact, 1);
  assert_eq!(engine.low_watermark_seq(), 4);
  let exact_span = engine.backup_span_meta(2_500).await?;
  assert_eq!(exact_span.low_watermark_seq, 4);
  assert_eq!(exact_span.wal_retained_min_seq, 4);
  assert_eq!(exact_span.wal_replay_start_seq, 4);
  assert_eq!(exact_span.wal_flushed_seq, 3);
  Ok(())
}

#[hio::test]
async fn st1_15_live_engine_backup_span_rejects_middle_wal_gap_at_low_watermark() -> TestResult {
  const SHARD: u64 = 84;
  let (engine, obj) = open_engine(SHARD).await?;
  for seq in 1..=2_u8 {
    engine.put(vec![b'k', seq], vec![seq]).await?;
  }
  let _ = engine.flush().await?.ok_or("flush must emit an SST")?;
  for seq in 3..=5_u8 {
    engine.put(vec![b'k', seq], vec![seq]).await?;
  }

  assert!(engine.low_watermark_seq() <= 1);
  assert_eq!(engine.manifest_snapshot().wal_replay_start_seq(), 3);
  assert_eq!(engine.durable_wal_seq(), 5);
  assert!(!engine.list_wal_window_meta().await?.has_prefix_gap);
  let _ = engine.backup_span_meta(2_000).await?;

  // Keep seq=1 and low_watermark_seq<=1 intact, but delete middle sealed segment seq=4.
  let wal_1 = ObjKey::parse(&wal_key_str(SHARD, 1))?;
  assert!(obj.head(&wal_1).await?.size_byte > 0);
  let missing_mid = ObjKey::parse(&wal_key_str(SHARD, 4))?;
  assert!(obj.delete(&missing_mid, DeleteCond::any()).await?);

  let err = engine
    .backup_span_meta(2_500)
    .await
    .err()
    .ok_or("middle sealed WAL gap must fail closed")?;
  assert!(matches!(err, LsmErr::Format(FormatErr::InvalidBlock(_))));
  Ok(())
}
