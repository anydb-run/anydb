//! Regressions for `ST1_06` `SafeGc` active reservation protection vs retired/fenced reclamation.

use std::error::Error;

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{SafeGc, ScopeGcTracker, sst_obj_key};
use anydb_kv_format::{
  EntryKind, FilterKeyDomain, MIN_BLOCK_SIZE, Manifest, SstBuilder, SstMeta, VersionEdit,
  encode_manifest, encode_version_edit, manifest_edit_key, shard_manifest_key,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactScheduler, CompactionManifestFence, GcWatermark, PublishedManifestProof, SstId,
};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond, PutMatch};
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

async fn put_fenced_sst(obj: &MemObjStore, scope: &str, id: u64, epoch: Epoch) -> TestResult {
  let bytes = sample_sst(format!("k-{id}").as_bytes(), id)?;
  obj
    .put(
      &sst_obj_key(scope, SstId(id))?,
      &bytes,
      PutCond::fence(format!("shard:{scope}"), epoch).with_match(PutMatch::IfAbsent),
    )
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
fn st1_06_gc_protects_active_epoch_inflight_reservation_and_collects_after_failover() -> TestResult
{
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let shard_id = 701_u64;
    let scope = "701";
    let store = CompactionsStore::new(obj.clone(), scope);
    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 10,
      })
      .await?;

    // Active Epoch(1) holds reservation window [17..33), uploads SST 17 (not yet committed),
    // and compaction advances next_sst_id to 50 while keeping reserved_sst_floor = 17.
    put_fenced_sst(&obj, scope, 16, Epoch(1)).await?;
    put_fenced_sst(&obj, scope, 17, Epoch(1)).await?;
    let m1 = Manifest {
      shard_id,
      epoch: 1,
      edit_seq: 5,
      next_sst_id: 50,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: vec![sst_meta(16, 0)],
      checkpoints: Vec::new(),
      reserved_sst_floor: 17,
      wal_replay_seq: 0,
    };
    obj
      .put(
        &ObjKey::parse(&shard_manifest_key(shard_id))?,
        &encode_manifest(&m1)?,
        PutCond::overwrite(),
      )
      .await?;

    let gc = SafeGc::new(store);
    let mut tracker = ScopeGcTracker::default();

    // Well past grace_ms=500, active Epoch(1) uncommitted SST 17 stays protected and untracked.
    let rep1 = gc
      .sweep_scope_if_manifest(1_000, 500, &mut tracker)
      .await?
      .ok_or("missing report 1")?;
    assert!(rep1.deleted_sst_li.is_empty());
    assert!(sst_exists(&obj, scope, 17).await?);

    let rep2 = gc
      .sweep_scope_if_manifest(100_000, 500, &mut tracker)
      .await?
      .ok_or("missing report 2")?;
    assert!(rep2.deleted_sst_li.is_empty());
    assert!(sst_exists(&obj, scope, 17).await?);

    // Failover to Epoch(2): fences Epoch(1) and advances reserved_sst_floor past 33.
    let e_takeover = VersionEdit {
      shard_id,
      edit_seq: 6,
      epoch: 2,
      next_sst_id: 66,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      add_sst_li: Vec::new(),
      del_sst_id_li: Vec::new(),
      add_checkpoints: Vec::new(),
      del_checkpoint_id_li: Vec::new(),
      reserved_sst_floor: 50,
      wal_replay_seq: 0,
    };
    obj
      .put(
        &ObjKey::parse(&manifest_edit_key(shard_id, 6))?,
        &encode_version_edit(&e_takeover)?,
        PutCond::if_absent(),
      )
      .await?;

    // First sweep after failover starts grace timer; second sweep past grace_ms reclaims SST 17.
    let rep3 = gc
      .sweep_scope_if_manifest(200_000, 500, &mut tracker)
      .await?
      .ok_or("missing report 3")?;
    assert!(rep3.deleted_sst_li.is_empty());
    assert!(sst_exists(&obj, scope, 17).await?);

    let rep4 = gc
      .sweep_scope_if_manifest(200_600, 500, &mut tracker)
      .await?
      .ok_or("missing report 4")?;
    assert_eq!(rep4.deleted_sst_li, vec![SstId(17)]);
    assert!(!sst_exists(&obj, scope, 17).await?);
    assert!(sst_exists(&obj, scope, 16).await?);
    Ok(())
  }))
}

#[test]
fn st1_06_gc_reclaims_same_epoch_retired_ssts_past_terminal_audit_window() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let shard_id = 702_u64;
    let scope = "702";
    let store = CompactionsStore::new(obj.clone(), scope);

    // Run 70 Committed compactions (> TERMINAL_AUDIT_WINDOW = 64) in the same Epoch(1) so
    // early retired SSTs (1..=6) are evicted from CompactionsRecord's job_li history.
    for step in 1..=70_u64 {
      let fence = CompactionManifestFence {
        compactor_epoch: Epoch(1),
        manifest_ver: step,
        min_l0_ulid_ms: step,
      };
      let job = store
        .plan_jobs(ShardId::new(shard_id), vec![SstId(step)], 1, fence, step)
        .await?;
      let claimed = store
        .claim_job("w-702", step * 10)
        .await?
        .ok_or("missing claim")?;
      let out_id = SstId(100 + step);
      store
        .mark_compacted(claimed.id, "w-702", claimed.epoch, vec![out_id], step * 10)
        .await?;
      store
        .commit_job(
          PublishedManifestProof {
            shard: ShardId::new(shard_id),
            job_id: job.id,
            job_epoch: claimed.epoch,
            base_manifest_ver: step,
            published_manifest_ver: step + 1,
            output_sst_li: vec![out_id],
          },
          step * 10,
        )
        .await?;
    }
    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 71,
      })
      .await?;

    // Seed retired SSTs 1 and 6 (written in Epoch(1), evicted from job_li) plus live SST 170.
    put_fenced_sst(&obj, scope, 1, Epoch(1)).await?;
    put_fenced_sst(&obj, scope, 6, Epoch(1)).await?;
    put_fenced_sst(&obj, scope, 170, Epoch(1)).await?;

    // Checkpointed Manifest at same Epoch(1) has reserved_sst_floor = 171 (past all retired SSTs).
    let manifest = Manifest {
      shard_id,
      epoch: 1,
      edit_seq: 71,
      next_sst_id: 187,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: vec![sst_meta(170, 1)],
      checkpoints: Vec::new(),
      reserved_sst_floor: 171,
      wal_replay_seq: 0,
    };
    obj
      .put(
        &ObjKey::parse(&shard_manifest_key(shard_id))?,
        &encode_manifest(&manifest)?,
        PutCond::overwrite(),
      )
      .await?;

    let gc = SafeGc::new(store);
    let mut tracker = ScopeGcTracker::default();
    let rep1 = gc
      .sweep_scope_if_manifest(1_000, 500, &mut tracker)
      .await?
      .ok_or("missing report 1")?;
    assert!(rep1.deleted_sst_li.is_empty());

    let mut rep2 = gc
      .sweep_scope_if_manifest(1_600, 500, &mut tracker)
      .await?
      .ok_or("missing report 2")?;
    rep2.deleted_sst_li.sort_unstable();
    assert_eq!(rep2.deleted_sst_li, vec![SstId(1), SstId(6)]);
    assert!(!sst_exists(&obj, scope, 1).await?);
    assert!(!sst_exists(&obj, scope, 6).await?);
    assert!(sst_exists(&obj, scope, 170).await?);
    Ok(())
  }))
}

#[test]
fn st1_06_gc_reclaims_direct_publish_compaction_retired_sst_in_same_epoch() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let shard_id = 703_u64;
    let scope = "703";
    let store = CompactionsStore::new(obj.clone(), scope);
    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 5,
      })
      .await?;

    // SST 5 was written by Epoch(1) and retired directly via LsmEngine::publish_compaction
    // (no .compactions job record), with manifest checkpoint already folded.
    put_fenced_sst(&obj, scope, 5, Epoch(1)).await?;
    put_fenced_sst(&obj, scope, 17, Epoch(1)).await?;
    let manifest = Manifest {
      shard_id,
      epoch: 1,
      edit_seq: 5,
      next_sst_id: 26,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: vec![sst_meta(17, 1)],
      checkpoints: Vec::new(),
      reserved_sst_floor: 10,
      wal_replay_seq: 0,
    };
    obj
      .put(
        &ObjKey::parse(&shard_manifest_key(shard_id))?,
        &encode_manifest(&manifest)?,
        PutCond::overwrite(),
      )
      .await?;

    let gc = SafeGc::new(store);
    let mut tracker = ScopeGcTracker::default();
    let rep1 = gc
      .sweep_scope_if_manifest(1_000, 500, &mut tracker)
      .await?
      .ok_or("missing report 1")?;
    assert!(rep1.deleted_sst_li.is_empty());

    let rep2 = gc
      .sweep_scope_if_manifest(1_600, 500, &mut tracker)
      .await?
      .ok_or("missing report 2")?;
    assert_eq!(rep2.deleted_sst_li, vec![SstId(5)]);
    assert!(!sst_exists(&obj, scope, 5).await?);
    assert!(sst_exists(&obj, scope, 17).await?);
    Ok(())
  }))
}
