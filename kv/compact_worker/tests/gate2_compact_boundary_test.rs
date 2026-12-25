#[path = "support/sst_encode.rs"]
mod sst_encode;

use core::cell::Cell;
use std::rc::Rc;

use anydb_kv_compact_sched::{CompactionScheduler, SchedPolicy};
use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{LiveSstSnapshot, SafeGc, sst_obj_key};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactScheduler, CompactionJobState, CompactionManifestFence, PublishedManifestProof, SstId,
};
use anydb_spi_obj::{ObjStore, PutCond};
use anydb_spi_type::{Epoch, ShardId};
use sst_encode::{SstEntry, encode_sst};

#[test]
fn gate2_safegc_grace_and_job_state_boundaries() {
  let rt = hio::Runtime::new().unwrap();
  rt.block_on(async {
    let obj = MemObjStore::new();
    let scope = "shard-gate2-gc";
    let empty_sst = encode_sst(&[SstEntry {
      key: b"k".to_vec(),
      seq: 1,
      value: Some(b"v".to_vec()),
    }])
    .unwrap();
    for id in [1_u64, 2, 3, 4, 5, 6, 7, 8, 9, 10] {
      obj
        .put(
          &sst_obj_key(scope, SstId(id)).unwrap(),
          &empty_sst,
          PutCond::if_absent(),
        )
        .await
        .unwrap();
    }

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let fence1 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 100,
    };

    // Job 1: Submitted (input=1)
    let _job_sub = store
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 1, fence1, 10)
      .await
      .unwrap();
    // Job 2: Running (input=2, progress output=3)
    let _job_run = store
      .plan_jobs(ShardId::new(1), vec![SstId(2)], 1, fence1, 11)
      .await
      .unwrap();
    // Job 3: Failed (input=4, output=5)
    let _job_fail = store
      .plan_jobs(ShardId::new(1), vec![SstId(4)], 1, fence1, 12)
      .await
      .unwrap();

    // Skip job_sub in claim order? claim_job picks first Submitted (job_sub), so claim all 3.
    let c1 = store.claim_job("w1", 20).await.unwrap().unwrap();
    let c2 = store.claim_job("w2", 21).await.unwrap().unwrap();
    let c3 = store.claim_job("w3", 22).await.unwrap().unwrap();
    // Keep c1 Running with partial output 3; release c1? Better: make c1 Failed, c2 Running, and plan a new Submitted job.
    store
      .mark_failed(c1.id, "w1", c1.epoch, "boom", 30)
      .await
      .unwrap();
    let _ = store
      .heartbeat_job(
        c2.id,
        "w2",
        c2.epoch,
        anydb_spi_compact::CompactProgress {
          job_id: c2.id,
          processed_byte: 1,
          total_byte: 2,
          output_sst_li: vec![SstId(3)],
          updated_ms: 31,
        },
      )
      .await
      .unwrap();
    store
      .mark_compacted(c3.id, "w3", c3.epoch, vec![SstId(6)], 32)
      .await
      .unwrap();
    let _job_sub2 = store
      .plan_jobs(ShardId::new(1), vec![SstId(7)], 1, fence1, 33)
      .await
      .unwrap();
    // Advance coordinator allocator floor past candidate orphans 8 and 10.
    let _ = store.alloc_output_sst_id(10).await.unwrap();

    let gc = SafeGc::new(store.clone());

    // Exact grace window boundary: last_seen_ms=100, grace_ms=500 -> now_ms=599 keeps orphan 8; now_ms=600 deletes orphan 8.
    // Also now_ms < last_seen_ms (clock skew) must keep orphan 9 when grace_ms > 0.
    let before_grace = gc
      .sweep_sst(
        &[(SstId(8), 100), (SstId(9), 900)],
        || async {
          Ok(LiveSstSnapshot {
            live_sst_li: Vec::new(),
            manifest_ver: 1,
            next_sst_id: 11,
          })
        },
        599,
        500,
      )
      .await
      .unwrap();
    assert!(before_grace.deleted_sst_li.is_empty());
    assert_eq!(before_grace.kept_cnt, 2);

    // At exact grace_ms boundary (600 - 100 == 500): orphan 8 deleted, clock-skewed 9 kept.
    // Failed job's input 1 is NOT protected by Failed state, while live_sst_li=[1] keeps it;
    // Running job protects input 2 + partial output 3; Compacted protects input 4 + output 6; Submitted protects input 7.
    let exact_grace = gc
      .sweep_sst(
        &[
          (SstId(1), 100),
          (SstId(2), 100),
          (SstId(3), 100),
          (SstId(4), 100),
          (SstId(6), 100),
          (SstId(7), 100),
          (SstId(8), 100),
          (SstId(9), 900),
          (SstId(10), 100),
        ],
        || async {
          Ok(LiveSstSnapshot {
            live_sst_li: vec![SstId(1)],
            manifest_ver: 1,
            next_sst_id: 11,
          })
        },
        600,
        500,
      )
      .await
      .unwrap();
    assert_eq!(exact_grace.deleted_sst_li, vec![SstId(8), SstId(10)]);
    assert_eq!(exact_grace.kept_cnt, 7);
    assert!(
      obj
        .head(&sst_obj_key(scope, SstId(2)).unwrap())
        .await
        .is_ok()
    );
    assert!(
      obj
        .head(&sst_obj_key(scope, SstId(3)).unwrap())
        .await
        .is_ok()
    );
    assert!(
      obj
        .head(&sst_obj_key(scope, SstId(6)).unwrap())
        .await
        .is_ok()
    );
    assert!(
      obj
        .head(&sst_obj_key(scope, SstId(7)).unwrap())
        .await
        .is_ok()
    );
  });
}

#[test]
fn gate2_if104_catchup_after_newer_job_already_committed() {
  let rt = hio::Runtime::new().unwrap();
  rt.block_on(async {
    let obj = MemObjStore::new();
    let scope = "shard-gate2-catchup";
    let store = CompactionsStore::new(obj, scope).with_manifest_fence(7, 100);
    let sched = CompactionScheduler::new(store.clone(), SchedPolicy::default());
    let fence7 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 7,
      min_l0_ulid_ms: 100,
    };

    // Job P (base=7) compacts output 20, externally publishes 7->8, but writeback is deferred/skipped.
    let job_p = store
      .plan_jobs(ShardId::new(1), vec![SstId(1)], 1, fence7, 10)
      .await
      .unwrap();
    let cp = store.claim_job("w-p", 20).await.unwrap().unwrap();
    store
      .mark_compacted(cp.id, "w-p", cp.epoch, vec![SstId(20)], 30)
      .await
      .unwrap();

    // Newer Job Q (base=8) plans, compacts output 21, and commits 8->9 BEFORE Job P writes back!
    let fence8 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 8,
      min_l0_ulid_ms: 100,
    };
    let job_q = store
      .plan_jobs(ShardId::new(1), vec![SstId(2)], 1, fence8, 40)
      .await
      .unwrap();
    let cq = store.claim_job("w-q", 41).await.unwrap().unwrap();
    store
      .mark_compacted(cq.id, "w-q", cq.epoch, vec![SstId(21)], 42)
      .await
      .unwrap();
    let committed_q = store
      .commit_job(
        PublishedManifestProof {
          shard: cq.shard,
          job_id: cq.id,
          job_epoch: cq.epoch,
          base_manifest_ver: 8,
          published_manifest_ver: 9,
          output_sst_li: vec![SstId(21)],
        },
        45,
      )
      .await
      .unwrap();
    assert_eq!(committed_q.published_manifest_ver, Some(9));

    // Now Job P catches up via commit_ready with its real external proof (7 -> 8).
    let ext_calls = Rc::new(Cell::new(0_usize));
    let calls_ref = Rc::clone(&ext_calls);
    let res = sched
      .commit_ready(
        move |job, base_ver| {
          calls_ref.set(calls_ref.get() + 1);
          async move {
            assert_eq!(job.id, job_p.id);
            assert_eq!(base_ver, 7);
            Ok(PublishedManifestProof {
              shard: job.shard,
              job_id: job.id,
              job_epoch: job.epoch,
              base_manifest_ver: 7,
              published_manifest_ver: 8,
              output_sst_li: job.output_sst_li,
            })
          }
        },
        50,
      )
      .await
      .unwrap();
    assert_eq!(ext_calls.get(), 1);
    assert_eq!(res.len(), 1);
    assert_eq!(res[0].id, job_p.id);
    assert_eq!(res[0].state, CompactionJobState::Committed);
    assert_eq!(res[0].published_manifest_ver, Some(8));

    let final_state = store.load_state().await.unwrap();
    assert_eq!(final_state.manifest_fence.manifest_ver, 9);
    let _ = job_q;
  });
}

#[test]
fn gate2_m04_safegc_watermark_pins_committed_inputs_and_converges_after_release() {
  use anydb_spi_compact::GcWatermark;

  let rt = hio::Runtime::new().unwrap();
  rt.block_on(async {
    let obj = MemObjStore::new();
    let scope = "shard-gate2-m04-wm";
    let empty_sst = encode_sst(&[SstEntry {
      key: b"k".to_vec(),
      seq: 1,
      value: Some(b"v".to_vec()),
    }])
    .unwrap();
    for id in [1_u64, 2, 10] {
      obj
        .put(
          &sst_obj_key(scope, SstId(id)).unwrap(),
          &empty_sst,
          PutCond::if_absent(),
        )
        .await
        .unwrap();
    }

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(4, 100);
    let fence4 = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 4,
      min_l0_ulid_ms: 100,
    };
    let job = store
      .plan_jobs(ShardId::new(1), vec![SstId(1), SstId(2)], 1, fence4, 10)
      .await
      .unwrap();
    let claimed = store.claim_job("w1", 20).await.unwrap().unwrap();
    store
      .mark_compacted(claimed.id, "w1", claimed.epoch, vec![SstId(10)], 30)
      .await
      .unwrap();
    store
      .commit_job(
        PublishedManifestProof {
          shard: job.shard,
          job_id: job.id,
          job_epoch: claimed.epoch,
          base_manifest_ver: 4,
          published_manifest_ver: 5,
          output_sst_li: vec![SstId(10)],
        },
        40,
      )
      .await
      .unwrap();

    let gc = SafeGc::new(store.clone());
    let candidates = [(SstId(1), 100), (SstId(2), 100), (SstId(10), 100)];
    let live = [SstId(10)];

    // Uninitialized GcWatermark (min_manifest_ver=0) must protect pre-compaction input SSTs 1 & 2.
    let sweep0 = gc
      .sweep_sst(
        &candidates,
        || async {
          Ok(LiveSstSnapshot {
            live_sst_li: live.to_vec(),
            manifest_ver: 5,
            next_sst_id: 11,
          })
        },
        5_000,
        1_000,
      )
      .await
      .unwrap();
    assert!(sweep0.deleted_sst_li.is_empty());
    assert_eq!(sweep0.kept_cnt, 3);

    // Reader pinned at manifest_ver=4 (< published_manifest_ver=5) still protects inputs 1 & 2.
    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 4,
      })
      .await
      .unwrap();
    let sweep1 = gc
      .sweep_sst(
        &candidates,
        || async {
          Ok(LiveSstSnapshot {
            live_sst_li: live.to_vec(),
            manifest_ver: 5,
            next_sst_id: 11,
          })
        },
        5_000,
        1_000,
      )
      .await
      .unwrap();
    assert!(sweep1.deleted_sst_li.is_empty());
    assert_eq!(sweep1.kept_cnt, 3);

    // Releasing reader pin to manifest_ver=5 converges within 1 GC sweep while keeping live 10.
    store
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 5,
      })
      .await
      .unwrap();
    let sweep2 = gc
      .sweep_sst(
        &candidates,
        || async {
          Ok(LiveSstSnapshot {
            live_sst_li: live.to_vec(),
            manifest_ver: 5,
            next_sst_id: 11,
          })
        },
        5_000,
        1_000,
      )
      .await
      .unwrap();
    assert_eq!(sweep2.deleted_sst_li, vec![SstId(1), SstId(2)]);
    assert_eq!(sweep2.kept_cnt, 1);
    assert!(
      obj
        .head(&sst_obj_key(scope, SstId(10)).unwrap())
        .await
        .is_ok()
    );
  });
}

#[test]
fn gate2_m04_scheduler_skips_in_flight_ssts_and_resumes_after_completion() {
  use anydb_kv_compact_sched::{LevelSnapshot, SstMeta};

  let rt = hio::Runtime::new().unwrap();
  rt.block_on(async {
    let obj = MemObjStore::new();
    let store = CompactionsStore::new(obj, "shard-gate2-m04-sched").with_manifest_fence(1, 100);
    let sched = CompactionScheduler::new(
      store.clone(),
      SchedPolicy {
        l0_trigger_cnt: 2,
        ..SchedPolicy::default()
      },
    );
    let snap = LevelSnapshot {
      sst_li: vec![
        SstMeta {
          id: SstId(1),
          level: 0,
          size_byte: 64,
          entry_cnt: 4,
          tombstone_cnt: 0,
          min_key: b"a".to_vec(),
          max_key: b"m".to_vec(),
        },
        SstMeta {
          id: SstId(2),
          level: 0,
          size_byte: 64,
          entry_cnt: 4,
          tombstone_cnt: 0,
          min_key: b"n".to_vec(),
          max_key: b"z".to_vec(),
        },
      ],
    };

    let job1 = sched.maybe_schedule(&snap, 10).await.unwrap().unwrap();
    assert_eq!(job1.input_sst_li, vec![SstId(1), SstId(2)]);

    // While job1 is Submitted / Running, repeated ticks do not duplicate it.
    assert!(sched.maybe_schedule(&snap, 11).await.unwrap().is_none());
    let c1 = store.claim_job("w1", 12).await.unwrap().unwrap();
    assert!(sched.maybe_schedule(&snap, 13).await.unwrap().is_none());

    // After job1 fails, remaining eligible SSTs can be scheduled again.
    store
      .mark_failed(c1.id, "w1", c1.epoch, "retry", 14)
      .await
      .unwrap();
    let job2 = sched.maybe_schedule(&snap, 15).await.unwrap().unwrap();
    assert_eq!(job2.input_sst_li, vec![SstId(1), SstId(2)]);

    // While job2 is Compacted, it also stays protected from duplicate scheduling until committed.
    let c2 = store.claim_job("w2", 16).await.unwrap().unwrap();
    store
      .mark_compacted(c2.id, "w2", c2.epoch, vec![SstId(10)], 17)
      .await
      .unwrap();
    assert!(sched.maybe_schedule(&snap, 18).await.unwrap().is_none());
  });
}
