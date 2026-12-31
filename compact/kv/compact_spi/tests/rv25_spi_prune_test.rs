use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::thread::yield_now;

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactScheduler, CompactionJobState, CompactionManifestFence, GcWatermark,
  PublishedManifestProof, SstId,
};
use anydb_spi_type::{Epoch, JobId, ShardId};

fn block_on<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  loop {
    match pinned.as_mut().poll(&mut cx) {
      Poll::Ready(val) => return val,
      Poll::Pending => yield_now(),
    }
  }
}

#[test]
fn rv25_compactions_record_bounds_terminal_history_and_cascades_ext() {
  block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let store = CompactionsStore::new(obj.clone(), "prune-5000");

    // Seed 5000 sequential committed jobs advancing manifest_ver & GC watermark periodically.
    for i in 1..=5_000_u64 {
      let fence = CompactionManifestFence {
        compactor_epoch: Epoch(1),
        manifest_ver: i,
        min_l0_ulid_ms: i,
      };
      let job = store
        .plan_job_with_meta(PlanJobOpts {
          shard: ShardId::new(1),
          input_sst_li: vec![SstId(i * 2)],
          target_level: 6,
          fence,
          tier_spec: None,
          key_range: CompactionRange::full(),
          max_output_bytes: 0,
          can_drop_tombstones: false,
          input_level_li: Vec::new(),
          now_ms: 1_000 + i,
        })
        .await
        .unwrap();
      let claimed = store
        .claim_job("w-prune", 1_000 + i)
        .await
        .unwrap()
        .unwrap();
      assert_eq!(claimed.id, job.id);
      let out_id = SstId(i * 2 + 1);
      store
        .mark_compacted(job.id, "w-prune", claimed.epoch, vec![out_id], 1_000 + i)
        .await
        .unwrap();
      store
        .commit_job(
          PublishedManifestProof {
            shard: ShardId::new(1),
            job_id: job.id,
            job_epoch: claimed.epoch,
            base_manifest_ver: i,
            published_manifest_ver: i + 1,
            output_sst_li: vec![out_id],
          },
          1_000 + i,
        )
        .await
        .unwrap();
      if i % 100 == 0 {
        store
          .update_gc_watermark(GcWatermark {
            min_wal_seq: i,
            min_manifest_ver: i + 1,
          })
          .await
          .unwrap();
      }
    }

    let rec = store.load_record().await.unwrap();
    assert!(
      rec.state.job_li.len() <= 64,
      "expected bounded terminal history <= 64, got {}",
      rec.state.job_li.len()
    );
    assert!(rec.job_ext_li.len() <= rec.state.job_li.len());
    assert_eq!(rec.job_ext_li.len(), rec.state.job_li.len());
    assert!(rec.next_sst_id >= 10_002);

    // A Committed job whose `published_manifest_ver > watermark.min_manifest_ver` stays pinned
    // even if 100 newer unpinned jobs commit afterward? No, watermark monotonically covers prior versions,
    // so add a Submitted job + verify active & pinned jobs never get pruned by newer Failed/Committed jobs.
    let active_fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 5_001,
      min_l0_ulid_ms: 5_001,
    };
    let active = store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(1),
        input_sst_li: vec![SstId(20_000)],
        target_level: 6,
        fence: active_fence,
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: Vec::new(),
        now_ms: 10_000,
      })
      .await
      .unwrap();
    // Claim `active` immediately so it remains `Running` across 80 subsequent `Failed` jobs.
    let active_claimed = store.claim_job("w-pin", 10_000).await.unwrap().unwrap();
    assert_eq!(active_claimed.id, active.id);
    for k in 0..80_u64 {
      let f = CompactionManifestFence {
        compactor_epoch: Epoch(1),
        manifest_ver: 5_002 + k,
        min_l0_ulid_ms: 5_002 + k,
      };
      let j = store
        .plan_job_with_meta(PlanJobOpts {
          shard: ShardId::new(1),
          input_sst_li: vec![SstId(30_000 + k)],
          target_level: 6,
          fence: f,
          tier_spec: None,
          key_range: CompactionRange::full(),
          max_output_bytes: 0,
          can_drop_tombstones: false,
          input_level_li: Vec::new(),
          now_ms: 10_001 + k,
        })
        .await
        .unwrap();
      let c = store
        .claim_job("w-audit", 10_001 + k)
        .await
        .unwrap()
        .unwrap();
      assert_eq!(c.id, j.id);
      store
        .mark_failed(c.id, "w-audit", c.epoch, "test fail", 10_001 + k)
        .await
        .unwrap();
    }

    let rec_after = store.load_record().await.unwrap();
    assert_eq!(rec_after.job_ext_li.len(), rec_after.state.job_li.len());
    assert!(
      rec_after
        .state
        .job_li
        .iter()
        .any(|j| j.id == active.id && j.state == CompactionJobState::Running),
      "active Running job must survive terminal audit pruning"
    );
    let terminal_cnt = rec_after
      .state
      .job_li
      .iter()
      .filter(|j| {
        matches!(
          j.state,
          CompactionJobState::Committed | CompactionJobState::Failed
        )
      })
      .count();
    assert_eq!(terminal_cnt, 64);
    assert!(
      rec_after
        .state
        .job_li
        .iter()
        .any(|j| j.id > JobId::new(4990).unwrap())
    );
  }));
}
