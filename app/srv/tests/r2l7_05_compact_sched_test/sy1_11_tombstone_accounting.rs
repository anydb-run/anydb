//! End-to-end SY1_11 MVCC `0x00`/`0x02` tombstone accounting from flush -> worker -> codec -> scheduler.

use anydb_kv_txn::{encode_mvcc_key, encode_mvcc_put_owned, encode_mvcc_val};
use anydb_spi_kv::WriteOp;
use anydb_srv::server::node_kv::drive_shard_compaction_once_with_gc_floor;

use super::*;

#[test]
fn sy1_11_mvcc_tombstones_propagate_flush_to_l1_to_bottommost_reclaim() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let shard_id = ShardId(111);
    let scope = scope_for_shard(shard_id);
    let mut cfg = LsmCfg::mvcc(shard_id.0, Epoch(1));
    cfg.block_size_byte = 4 * 1024;
    let engine: LsmEngine<_, hio::PlatDriver, _> =
      LsmEngine::open_with_cache(cfg, obj.clone(), PassThroughCache).await?;

    // Write > 100 KiB across 200 keys: 120 MVCC 0x00/0x02 tombstones (60%) + 80 live versions (40%).
    let live_ts = HlcTs::new(700, 0);
    let del_ts = HlcTs::new(200, 0);
    for idx in 0..200_u32 {
      let uk = format!("sy11-{idx:04}");
      if idx % 5 < 3 {
        let val = if idx % 2 == 0 {
          encode_mvcc_val(&WriteOp::Delete)
        } else {
          vec![0x07, 0x02]
        };
        engine
          .put(encode_mvcc_key(uk.as_bytes(), del_ts), val)
          .await?;
      } else {
        let payload = vec![b'v'; 1_200];
        engine
          .put(
            encode_mvcc_key(uk.as_bytes(), live_ts),
            encode_mvcc_put_owned(payload, u8::try_from(idx % 3).unwrap_or(0)),
          )
          .await?;
      }
    }
    let l0_meta = engine.flush().await?.ok_or("expected flushed L0 SST")?;
    assert_eq!(l0_meta.entry_cnt, 200);
    assert_eq!(l0_meta.tombstone_cnt, 120);

    // Even with a single L0 SST (< l0_trigger_cnt = 4), tombstone pressure must trigger L0 -> L1.
    // Keep `max_level = 1` during the L0->L1 stage so `commit_l1` (with `gc_floor = None`) does not
    // immediately enqueue an L1->L2 job before the MVCC safe-point is armed below.
    let l1_policy = ShardCompactPolicy {
      poll_ms: 50,
      lease_timeout_ms: 500,
      sched: SchedPolicy {
        l0_trigger_cnt: 4,
        level_base_byte: 64 * 1024 * 1024,
        level_ratio: 10,
        tombstone_pct: 30,
        max_level: 1,
      },
      tier: TierPolicy::default(),
    };
    let mut policy = l1_policy;
    policy.sched.max_level = 2;
    let sched_l1 =
      drive_shard_compaction_once_with_gc_floor(&obj, shard_id, &engine, l1_policy, 1_000, None)
        .await?;
    assert!(
      sched_l1.scheduled_job,
      "expected tombstone-driven L0->L1 job"
    );

    let store = CompactionsStore::new(obj.clone(), scope.as_str())
      .with_shard(shard_id)
      .with_epoch(Epoch(1));
    let mut worker = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: Box::from("sy1-11-e2e"),
        bottommost_level: 2,
        next_output_sst_id: 100,
      },
    );
    let WorkerOutcome::Compacted {
      output_sst_id: l1_id,
      entry_cnt: l1_entries,
      ..
    } = worker.run_once(1_010).await?
    else {
      return Err("expected L1 compaction output".into());
    };
    assert_eq!(l1_entries, 200);
    assert_eq!(
      store.load_output_sst_stats(l1_id).await?,
      Some((200, 120, 120))
    );

    let commit_l1 =
      drive_shard_compaction_once_with_gc_floor(&obj, shard_id, &engine, l1_policy, 1_020, None)
        .await?;
    assert_eq!(commit_l1.committed_jobs, 1);
    assert!(!commit_l1.scheduled_job);
    // Committed out_meta must be cleaned up after Manifest publish.
    assert_eq!(store.load_output_sst_stats(l1_id).await?, None);

    // L1 SST in Manifest must retain exact 120/200 tombstones across all blocks.
    let snap_l1 = engine.manifest_snapshot();
    assert_eq!(snap_l1.sst_li.len(), 1);
    assert_eq!(snap_l1.sst_li[0].level, 1);
    assert_eq!(snap_l1.sst_li[0].entry_cnt, 200);
    assert_eq!(snap_l1.sst_li[0].tombstone_cnt, 120);

    // Advancing authorized_gc_floor = 500ms triggers L1->L2 bottommost reclaim
    // using the preserved L1 tombstone pressure and drops all 120 tombstones.
    let safe_point = 500_u64 << TSO_LOGICAL_BIT;
    let sched_l2 = drive_shard_compaction_once_with_gc_floor(
      &obj,
      shard_id,
      &engine,
      policy,
      2_000,
      Some(safe_point),
    )
    .await?;
    assert!(sched_l2.scheduled_job, "expected L1->L2 reclaim job");

    let WorkerOutcome::Compacted {
      output_sst_id: l2_id,
      entry_cnt: l2_entries,
      ..
    } = worker.run_once(2_010).await?
    else {
      return Err("expected L2 compaction output".into());
    };
    assert_eq!(l2_entries, 80);
    assert_eq!(store.load_output_sst_stats(l2_id).await?, Some((80, 0, 0)));

    let commit_l2 = drive_shard_compaction_once_with_gc_floor(
      &obj,
      shard_id,
      &engine,
      policy,
      2_020,
      Some(safe_point),
    )
    .await?;
    assert_eq!(commit_l2.committed_jobs, 1);
    assert_eq!(store.load_output_sst_stats(l2_id).await?, None);

    let snap_l2 = engine.manifest_snapshot();
    assert_eq!(snap_l2.sst_li.len(), 1);
    assert_eq!(snap_l2.sst_li[0].level, 2);
    assert_eq!(snap_l2.sst_li[0].entry_cnt, 80);
    assert_eq!(snap_l2.sst_li[0].tombstone_cnt, 0);
    Ok(())
  }))
}
