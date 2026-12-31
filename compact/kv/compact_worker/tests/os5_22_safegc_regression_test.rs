//! Regression tests for OS5_22: checkpoint read-view pinning, flush orphan reclamation,
//! persistent grace across restarts, and 100k-orphan zero-leak SafeGc sweeps.

use std::error::Error;

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{SafeGc, ScopeGcTracker, sst_obj_key};
use anydb_kv_format::{
  EntryKind, FilterKeyDomain, MIN_BLOCK_SIZE, Manifest, ManifestCheckpoint, SstBuilder, SstMeta,
  VersionEdit, encode_manifest, encode_version_edit,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactScheduler, CompactionManifestFence, GcWatermark, PublishedManifestProof, SstId,
};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{Epoch, ShardId};
use hio::Runtime;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn sample_sst(key: &[u8], id: u64) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut builder = SstBuilder::new(MIN_BLOCK_SIZE);
  builder.push(key, EntryKind::Put, format!("val-{id}").as_bytes())?;
  Ok(builder.finish()?.bytes)
}

fn sst_meta(id: u64, level: u8) -> SstMeta {
  SstMeta::new(
    id,
    level,
    b"a".to_vec(),
    b"z".to_vec(),
    64,
    1,
    FilterKeyDomain::FullKey,
  )
}

async fn seed_sst(obj: &MemObjStore, scope: &str, id: u64, bytes: &[u8]) -> TestResult {
  obj
    .put(&sst_obj_key(scope, SstId(id))?, bytes, PutCond::if_absent())
    .await?;
  Ok(())
}

async fn sst_exists(obj: &MemObjStore, scope: &str, id: u64) -> TestResult<bool> {
  match obj.head(&sst_obj_key(scope, SstId(id))?).await {
    Ok(_) => Ok(true),
    Err(ObjErr::NotFound) => Ok(false),
    Err(err) => Err(err.into()),
  }
}

#[test]
fn os5_22_active_checkpoint_protects_replaced_sst_until_expiry() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope = "301";
    let store = CompactionsStore::new(obj.clone(), scope);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 10,
    };
    let job = store
      .plan_jobs(ShardId::new(301), vec![SstId(10)], 1, fence, 10)
      .await?;
    let claimed = store
      .claim_job("w-ckpt", 20)
      .await?
      .ok_or("missing claim")?;
    store
      .mark_compacted(claimed.id, "w-ckpt", claimed.epoch, vec![SstId(20)], 30)
      .await?;
    store
      .commit_job(
        PublishedManifestProof {
          shard: ShardId::new(301),
          job_id: job.id,
          job_epoch: claimed.epoch,
          base_manifest_ver: 1,
          published_manifest_ver: 2,
          output_sst_li: vec![SstId(20)],
        },
        40,
      )
      .await?;
    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 2,
      })
      .await?;

    let b10 = sample_sst(b"k10", 10)?;
    let b20 = sample_sst(b"k20", 20)?;
    seed_sst(&obj, scope, 10, &b10).await?;
    seed_sst(&obj, scope, 20, &b20).await?;

    let ckpt = ManifestCheckpoint {
      id: 1,
      manifest_seq: 1,
      expire_wall_ms: 10_000,
      sst_id_li: vec![10],
    };
    let manifest_bytes = encode_manifest(&Manifest {
      shard_id: 301,
      epoch: 1,
      edit_seq: 2,
      next_sst_id: 30,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: vec![sst_meta(20, 1)],
      checkpoints: vec![ckpt],
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    })?;
    obj
      .put(
        &ObjKey::parse("shard/301/manifest")?,
        &manifest_bytes,
        PutCond::overwrite(),
      )
      .await?;

    let gc = SafeGc::new(store);
    let mut tracker = ScopeGcTracker::default();

    // Well past grace_ms=500 (5000 -> 7000), active checkpoint keeps SST 10 alive.
    let rep1 = gc
      .sweep_scope_if_manifest(5_000, 500, &mut tracker)
      .await?
      .ok_or("missing report 1")?;
    assert!(rep1.deleted_sst_li.is_empty());
    assert!(sst_exists(&obj, scope, 10).await?);

    let rep2 = gc
      .sweep_scope_if_manifest(7_000, 500, &mut tracker)
      .await?
      .ok_or("missing report 2")?;
    assert!(rep2.deleted_sst_li.is_empty());
    assert!(sst_exists(&obj, scope, 10).await?);

    // At t=10_000 checkpoint expires; grace timer begins and deletes SST 10 at t=10_600.
    let rep3 = gc
      .sweep_scope_if_manifest(10_000, 500, &mut tracker)
      .await?
      .ok_or("missing report 3")?;
    assert!(rep3.deleted_sst_li.is_empty());
    assert!(sst_exists(&obj, scope, 10).await?);

    let rep4 = gc
      .sweep_scope_if_manifest(10_600, 500, &mut tracker)
      .await?
      .ok_or("missing report 4")?;
    assert_eq!(rep4.deleted_sst_li, vec![SstId(10)]);
    assert!(!sst_exists(&obj, scope, 10).await?);
    assert!(sst_exists(&obj, scope, 20).await?);
    Ok(())
  }))
}

#[test]
fn os5_22_long_flush_only_reclaims_orphan_past_stale_compactor_next_sst_id() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope = "302";
    let store = CompactionsStore::new(obj.clone(), scope);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 10,
    };
    let job = store
      .plan_jobs(ShardId::new(302), vec![SstId(1)], 1, fence, 10)
      .await?;
    let claimed = store
      .claim_job("w-flush", 20)
      .await?
      .ok_or("missing claim")?;
    let out_id = store
      .alloc_job_output_sst_id(job.id, "w-flush", claimed.epoch, 9)
      .await?;
    assert_eq!(out_id, 9);
    store
      .mark_compacted(claimed.id, "w-flush", claimed.epoch, vec![SstId(9)], 30)
      .await?;
    store
      .commit_job(
        PublishedManifestProof {
          shard: ShardId::new(302),
          job_id: job.id,
          job_epoch: claimed.epoch,
          base_manifest_ver: 1,
          published_manifest_ver: 2,
          output_sst_li: vec![SstId(9)],
        },
        40,
      )
      .await?;
    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 2,
      })
      .await?;
    assert_eq!(store.load_record().await?.next_sst_id, 10);

    let m_bytes = encode_manifest(&Manifest {
      shard_id: 302,
      epoch: 1,
      edit_seq: 2,
      next_sst_id: 10,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: vec![sst_meta(9, 1)],
      checkpoints: Vec::new(),
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    })?;
    obj
      .put(
        &ObjKey::parse("shard/302/manifest")?,
        &m_bytes,
        PutCond::overwrite(),
      )
      .await?;

    // Pure flush advances Manifest.next_sst_id to 50 while rec.next_sst_id remains 10.
    let edit_bytes = encode_version_edit(&VersionEdit {
      shard_id: 302,
      edit_seq: 3,
      epoch: 1,
      next_sst_id: 50,
      wal_flushed_seq: 100,
      low_watermark_seq: 0,
      add_sst_li: vec![sst_meta(49, 0)],
      del_sst_id_li: Vec::new(),
      add_checkpoints: Vec::new(),
      del_checkpoint_id_li: Vec::new(),
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    })?;
    obj
      .put(
        &ObjKey::parse("shard/302/manifest.edit/00000000000000000003")?,
        &edit_bytes,
        PutCond::overwrite(),
      )
      .await?;

    let b9 = sample_sst(b"k9", 9)?;
    let b25 = sample_sst(b"k25", 25)?;
    let b49 = sample_sst(b"k49", 49)?;
    seed_sst(&obj, scope, 9, &b9).await?;
    seed_sst(&obj, scope, 25, &b25).await?;
    seed_sst(&obj, scope, 49, &b49).await?;

    let gc = SafeGc::new(store);
    let mut tracker = ScopeGcTracker::default();
    let rep1 = gc
      .sweep_scope_if_manifest(1_000, 500, &mut tracker)
      .await?
      .ok_or("missing report 1")?;
    assert!(rep1.deleted_sst_li.is_empty());
    assert!(sst_exists(&obj, scope, 25).await?);

    let rep2 = gc
      .sweep_scope_if_manifest(1_600, 500, &mut tracker)
      .await?
      .ok_or("missing report 2")?;
    assert_eq!(rep2.deleted_sst_li, vec![SstId(25)]);
    assert!(!sst_exists(&obj, scope, 25).await?);
    assert!(sst_exists(&obj, scope, 9).await?);
    assert!(sst_exists(&obj, scope, 49).await?);
    Ok(())
  }))
}

#[test]
fn os5_22_restart_preserves_grace_and_100k_orphans_have_zero_permanent_leak() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope = "303";
    let store = CompactionsStore::new(obj.clone(), scope);
    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 1,
      })
      .await?;

    let live_id = 100_001_u64;
    let m_bytes = encode_manifest(&Manifest {
      shard_id: 303,
      epoch: 1,
      edit_seq: 1,
      next_sst_id: 100_002,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: vec![sst_meta(live_id, 1)],
      checkpoints: Vec::new(),
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    })?;
    obj
      .put(
        &ObjKey::parse("shard/303/manifest")?,
        &m_bytes,
        PutCond::overwrite(),
      )
      .await?;

    let stub = b"orphan-sst-stub";
    for id in 1..=100_000_u64 {
      seed_sst(&obj, scope, id, stub).await?;
    }
    seed_sst(&obj, scope, live_id, &sample_sst(b"live", live_id)?).await?;

    let gc1 = SafeGc::new(store.clone());
    let mut tracker_before = ScopeGcTracker::default();
    assert_eq!(tracker_before.max_entries(), 65_536);
    assert_eq!(tracker_before.scope_quota(), 4_096);
    let rep1 = gc1
      .sweep_scope_if_manifest(1_000, 500, &mut tracker_before)
      .await?
      .ok_or("missing report 1")?;
    assert!(rep1.deleted_sst_li.is_empty());
    assert!(rep1.saturated_cnt > 0);
    assert!(tracker_before.tracked_cnt() <= 4_096);
    drop(tracker_before);

    // Simulate worker process restart with fresh in-memory ScopeGcTracker at t=1_600.
    let gc2 = SafeGc::new(store);
    let mut tracker_after = ScopeGcTracker::default();
    let mut now_ms = 1_600_u64;
    let mut deleted_total = 0_usize;
    for _ in 0..40 {
      let rep = gc2
        .sweep_scope_if_manifest(now_ms, 500, &mut tracker_after)
        .await?
        .ok_or("missing bounded report")?;
      assert!(rep.deleted_sst_li.len() <= 4_096);
      assert!(tracker_after.tracked_cnt() <= 65_536);
      deleted_total = deleted_total.saturating_add(rep.deleted_sst_li.len());
      assert!(sst_exists(&obj, scope, live_id).await?);
      if deleted_total == 100_000 {
        break;
      }
      now_ms = now_ms.saturating_add(600);
    }
    assert_eq!(deleted_total, 100_000);
    assert!(!sst_exists(&obj, scope, 1).await?);
    assert!(!sst_exists(&obj, scope, 65_537).await?);
    assert!(!sst_exists(&obj, scope, 100_000).await?);
    assert!(sst_exists(&obj, scope, live_id).await?);
    Ok(())
  }))
}
