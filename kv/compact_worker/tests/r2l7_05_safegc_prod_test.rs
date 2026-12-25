//! R2L7_05 regressions: Manifest-backed `SafeGc` production sweep, orphan first-seen
//! grace-window tracking, fail-closed edit-gap protection, and `run_worker_and_gc_loop`.

#[path = "support/sst_encode.rs"]
mod sst_encode;

use core::time::Duration;
use std::rc::Rc;

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  GcLoopCfg, LoopCfg, SafeGc, ScopeGcTracker, load_live_sst_snapshot_from_obj,
  run_worker_and_gc_loop, sst_obj_key, sweep_discovered_scopes,
};
use anydb_kv_format::{Manifest, SstMeta, VersionEdit, encode_manifest, encode_version_edit};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactScheduler, CompactionManifestFence, GcWatermark, PublishedManifestProof, SstId,
};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{Epoch, ShardId};
use hio::{
  Runtime, spawn_local,
  time::{sleep, timeout},
};
use hio_sync::Notify;
use sst_encode::{SstEntry, encode_sst};

fn sample_sst(key: &[u8], seq: u64) -> Vec<u8> {
  encode_sst(&[SstEntry {
    key: key.to_vec(),
    seq,
    value: Some(b"val".to_vec()),
  }])
  .unwrap()
}

fn meta(id: u64, level: u8) -> SstMeta {
  SstMeta::new(id, level, b"a".to_vec(), b"z".to_vec(), 64, 1)
}

async fn seed_sst(obj: &MemObjStore, scope: &str, id: u64) {
  obj
    .put(
      &sst_obj_key(scope, SstId(id)).unwrap(),
      &sample_sst(b"k", id),
      PutCond::if_absent(),
    )
    .await
    .unwrap();
}

async fn put_manifest(obj: &MemObjStore, manifest: &Manifest) {
  let key = ObjKey::parse(&format!("shard/{}/manifest", manifest.shard_id)).unwrap();
  let bytes = encode_manifest(manifest).unwrap();
  obj.put(&key, &bytes, PutCond::overwrite()).await.unwrap();
}

async fn put_edit(obj: &MemObjStore, edit: &VersionEdit) {
  let key = ObjKey::parse(&format!(
    "shard/{}/manifest.edit/{:020}",
    edit.shard_id, edit.edit_seq
  ))
  .unwrap();
  let bytes = encode_version_edit(edit).unwrap();
  obj.put(&key, &bytes, PutCond::overwrite()).await.unwrap();
}

async fn sst_exists(obj: &MemObjStore, scope: &str, id: u64) -> bool {
  let key = sst_obj_key(scope, SstId(id)).unwrap();
  match obj.head(&key).await {
    Ok(_) => true,
    Err(ObjErr::NotFound) => false,
    Err(err) => panic!("unexpected head error for {key}: {err}"),
  }
}

#[test]
fn r2l7_05_load_manifest_replays_checkpoint_and_edits() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(async {
    let obj = MemObjStore::new();
    let mut backing_meta = meta(9, 1);
    backing_meta.backing = Some((42, 3));

    put_manifest(
      &obj,
      &Manifest {
        shard_id: 42,
        epoch: 4,
        edit_seq: 2,
        next_sst_id: 20,
        wal_flushed_seq: 100,
        low_watermark_seq: 50,
        sst_li: vec![meta(2, 0), meta(5, 1), backing_meta],
      },
    )
    .await;

    // Historical edit <= checkpoint edit_seq must be skipped without failing sequence checks.
    put_edit(
      &obj,
      &VersionEdit {
        shard_id: 42,
        edit_seq: 2,
        epoch: 4,
        next_sst_id: 19,
        wal_flushed_seq: 90,
        low_watermark_seq: 40,
        add_sst_li: vec![meta(5, 1)],
        del_sst_id_li: Vec::new(),
      },
    )
    .await;

    // Incremental edit 3 adds sst 11 and retires sst 2.
    put_edit(
      &obj,
      &VersionEdit {
        shard_id: 42,
        edit_seq: 3,
        epoch: 4,
        next_sst_id: 21,
        wal_flushed_seq: 110,
        low_watermark_seq: 60,
        add_sst_li: vec![meta(11, 0)],
        del_sst_id_li: vec![2],
      },
    )
    .await;

    let snap = load_live_sst_snapshot_from_obj(&obj, "42")
      .await
      .unwrap()
      .expect("manifest snapshot must resolve for shard 42");
    let mut live_ids: Vec<u64> = snap.live_sst_li.iter().map(|id| id.0).collect();
    live_ids.sort_unstable();
    assert_eq!(live_ids, vec![3, 5, 9, 11]);
    assert_eq!(snap.manifest_ver, 3);
    assert_eq!(snap.next_sst_id, 21);

    let prefixed = load_live_sst_snapshot_from_obj(&obj, "shard/42")
      .await
      .unwrap()
      .expect("shard/-prefixed scope must resolve identically");
    assert_eq!(prefixed.manifest_ver, 3);

    assert_eq!(
      load_live_sst_snapshot_from_obj(&obj, "43").await.unwrap(),
      None
    );
    assert_eq!(
      load_live_sst_snapshot_from_obj(&obj, "non-numeric")
        .await
        .unwrap(),
      None
    );
  });
}

#[test]
fn r2l7_05_manifest_edit_gap_fails_closed_without_deleting_ssts() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(async {
    let obj = MemObjStore::new();
    let scope = "7";
    let store = CompactionsStore::new(obj.clone(), scope);
    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 10,
      })
      .await
      .unwrap();

    seed_sst(&obj, scope, 1).await;
    put_manifest(
      &obj,
      &Manifest {
        shard_id: 7,
        epoch: 1,
        edit_seq: 1,
        next_sst_id: 10,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: vec![meta(2, 0)],
      },
    )
    .await;
    // Deliberate gap: edit_seq 2 is missing before edit_seq 3.
    put_edit(
      &obj,
      &VersionEdit {
        shard_id: 7,
        edit_seq: 3,
        epoch: 1,
        next_sst_id: 11,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        add_sst_li: Vec::new(),
        del_sst_id_li: Vec::new(),
      },
    )
    .await;

    let err = load_live_sst_snapshot_from_obj(&obj, scope)
      .await
      .unwrap_err();
    assert!(matches!(err, CompactErr::CorruptFormat));

    let mut tracker = ScopeGcTracker::default();
    let batch = sweep_discovered_scopes(&obj, 100_000, 0, &mut tracker)
      .await
      .unwrap();
    assert_eq!(batch.failed_scope_cnt, 1);
    assert_eq!(batch.deleted_cnt, 0);
    assert!(sst_exists(&obj, scope, 1).await);
  });
}

#[test]
fn r2l7_05_sweep_respects_grace_window_after_sst_becomes_unreferenced() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(async {
    let obj = MemObjStore::new();
    let scope = "77";
    let store = CompactionsStore::new(obj.clone(), scope);
    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 20,
      })
      .await
      .unwrap();

    // Seed an initial orphan (5) and two live SSTs (10, 20).
    for id in [5_u64, 10, 20] {
      seed_sst(&obj, scope, id).await;
    }
    put_manifest(
      &obj,
      &Manifest {
        shard_id: 77,
        epoch: 1,
        edit_seq: 10,
        next_sst_id: 100,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: vec![meta(10, 0), meta(20, 1)],
      },
    )
    .await;

    let gc = SafeGc::new(store);
    let mut tracker = ScopeGcTracker::default();

    // t=1_000: orphan 5 is observed for the first time (kept for grace=500). Live 10/20 stay untracked.
    let rep1 = gc
      .sweep_scope_if_manifest(1_000, 500, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    assert!(rep1.deleted_sst_li.is_empty());
    assert_eq!(rep1.kept_cnt, 3);
    assert_eq!(tracker.tracked_cnt(), 1);

    // t=1_400: age 400 < 500 -> orphan 5 still retained.
    let rep2 = gc
      .sweep_scope_if_manifest(1_400, 500, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    assert!(rep2.deleted_sst_li.is_empty());
    assert!(sst_exists(&obj, scope, 5).await);

    // Retire sst 10 after t=1_400 via incremental edit 11.
    put_edit(
      &obj,
      &VersionEdit {
        shard_id: 77,
        edit_seq: 11,
        epoch: 1,
        next_sst_id: 100,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        add_sst_li: Vec::new(),
        del_sst_id_li: vec![10],
      },
    )
    .await;

    // t=1_550: orphan 5 is deleted (age 550 >= 500), while newly unreferenced sst 10 must get a
    // full 500ms grace window starting at t=1_550 and NOT inherit t=1_000.
    let rep3 = gc
      .sweep_scope_if_manifest(1_550, 500, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(rep3.deleted_sst_li, vec![SstId(5)]);
    assert_eq!(rep3.kept_cnt, 2);
    assert!(!sst_exists(&obj, scope, 5).await);
    assert!(sst_exists(&obj, scope, 10).await);
    assert!(sst_exists(&obj, scope, 20).await);
    assert_eq!(tracker.tracked_cnt(), 1);

    // t=2_100: sst 10 now expired (age 550 >= 500) -> deleted; live sst 20 stays intact.
    let rep4 = gc
      .sweep_scope_if_manifest(2_100, 500, &mut tracker)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(rep4.deleted_sst_li, vec![SstId(10)]);
    assert!(!sst_exists(&obj, scope, 10).await);
    assert!(sst_exists(&obj, scope, 20).await);
    assert_eq!(tracker.tracked_cnt(), 0);
  });
}

#[test]
fn r2l7_05_run_worker_and_gc_loop_sweeps_manifest_scope_and_skips_uninitialized() {
  let rt = Runtime::new().expect("create hio runtime");
  rt.block_on(async {
    let obj = MemObjStore::new();
    let scope = "88";
    let store = CompactionsStore::new(obj.clone(), scope);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 10,
    };
    let job = store
      .plan_jobs(ShardId::new(88), vec![SstId(1)], 1, fence, 10)
      .await
      .unwrap();
    let claimed = store.claim_job("seed-w", 20).await.unwrap().unwrap();
    store
      .mark_compacted(claimed.id, "seed-w", claimed.epoch, vec![SstId(2)], 30)
      .await
      .unwrap();
    store
      .commit_job(
        PublishedManifestProof {
          shard: ShardId::new(88),
          job_id: job.id,
          job_epoch: claimed.epoch,
          base_manifest_ver: 1,
          published_manifest_ver: 2,
          output_sst_li: vec![SstId(2)],
        },
        40,
      )
      .await
      .unwrap();
    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 2,
      })
      .await
      .unwrap();

    seed_sst(&obj, scope, 1).await;
    seed_sst(&obj, scope, 2).await;
    put_manifest(
      &obj,
      &Manifest {
        shard_id: 88,
        epoch: 1,
        edit_seq: 2,
        next_sst_id: 10,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: vec![meta(2, 1)],
      },
    )
    .await;

    // Non-manifest scope with .compactions head must remain completely untouched.
    let raw_scope = "no-manifest";
    CompactionsStore::new(obj.clone(), raw_scope)
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 1,
      })
      .await
      .unwrap();
    seed_sst(&obj, raw_scope, 1).await;

    let stop = Rc::new(Notify::new());
    let stop_wait = Rc::clone(&stop);
    let obj_c = obj.clone();
    let worker_handle = spawn_local(async move {
      let loop_cfg = LoopCfg {
        worker_id: Box::from("gc-loop-w"),
        poll_ms: 10,
        heartbeat_ms: 20,
        lease_timeout_ms: 200,
        shutdown_grace_ms: 200,
        max_job_cnt: 1,
        bottommost_level: 6,
      };
      let gc_cfg = GcLoopCfg {
        grace_ms: 20,
        sweep_interval_ms: 10,
      };
      run_worker_and_gc_loop(obj_c, &loop_cfg, gc_cfg, async move {
        stop_wait.notified().await;
      })
      .await
    });

    let mut deleted_orphan = false;
    for _ in 0..80 {
      if !sst_exists(&obj, scope, 1).await {
        deleted_orphan = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      deleted_orphan,
      "run_worker_and_gc_loop must sweep unreferenced manifest SST after grace window"
    );
    assert!(sst_exists(&obj, scope, 2).await);
    assert!(sst_exists(&obj, raw_scope, 1).await);

    stop.notify_one();
    timeout(Duration::from_secs(2), worker_handle)
      .await
      .expect("worker loop must stop promptly")
      .expect("worker join must succeed")
      .expect("run_worker_and_gc_loop must return Ok");
  });
}
