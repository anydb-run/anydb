//! Regression tests for SY1_11 MVCC `0x00`/`0x02` tombstone accounting in `compact_worker`.

use std::error::Error;

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{
  CompactStreamCfg, CompactionWorker, SpaceEntryKind, SpaceKey, SpaceKeyClassifier, TierCompactCfg,
  WorkerCfg, WorkerOutcome, sst_obj_key, stream_compact_with_tier_and_usage,
};
use anydb_kv_format::{EntryKind, FilterKeyDomain, MIN_BLOCK_SIZE, SstBuilder};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactScheduler, CompactionManifestFence, SstId};
use anydb_spi_obj::{ObjStore, PutCond};
use anydb_spi_type::{Epoch, ShardId, TSO_LOGICAL_BIT, tso_to_hlc_u64};
use hio::Runtime;

type TestResult = Result<(), Box<dyn Error>>;

struct NoopClassifier;
impl SpaceKeyClassifier for NoopClassifier {
  fn classify(&self, _key: &[u8], _val: &[u8]) -> Option<(SpaceKey, SpaceEntryKind)> {
    None
  }
}

const fn ts_ms(ms: u64) -> u64 {
  ms << TSO_LOGICAL_BIT
}

fn encode_mvcc_key(user_key: &[u8], ts: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  let hlc = tso_to_hlc_u64(ts);
  out.extend_from_slice(&(!hlc.physical_ms).to_be_bytes());
  out.extend_from_slice(&(!hlc.logical).to_be_bytes());
  out.push(0x01);
  out
}

fn encode_intent_key(user_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  out.resize(user_key.len() + 13, 0);
  out
}

fn build_mixed_mvcc_sst() -> Result<Vec<u8>, Box<dyn Error>> {
  let mut entries: Vec<(Vec<u8>, EntryKind, Vec<u8>)> = Vec::new();
  // 2PC intent delete (physical) + 2PC intent Put with [0x00] payload (not an MVCC data key).
  entries.push((
    encode_intent_key(b"aa_intent_del"),
    EntryKind::Delete,
    Vec::new(),
  ));
  entries.push((
    encode_intent_key(b"ab_intent_put"),
    EntryKind::Put,
    vec![0x00],
  ));

  // Live MVCC puts (0x01 and 0x03) + 0x00 and 0x02 tombstones across multiple blocks.
  for idx in 0..80_u32 {
    let uk = format!("k{idx:04}");
    let (ts, val) = match idx % 4 {
      0 => (ts_ms(700), [vec![b'a'; 128], vec![0x01]].concat()),
      1 => (ts_ms(700), [vec![b'b'; 128], vec![0x05, 0x03]].concat()),
      2 => (ts_ms(200), vec![0x00]),
      _ => (ts_ms(200), vec![0x09, 0x02]),
    };
    entries.push((encode_mvcc_key(uk.as_bytes(), ts), EntryKind::Put, val));
  }
  // Above-safe-point 0x02 tombstone that survives even after safe_point = 500ms.
  entries.push((
    encode_mvcc_key(b"z_above_sp", ts_ms(600)),
    EntryKind::Put,
    vec![0x03, 0x02],
  ));

  entries.sort_by(|a, b| FilterKeyDomain::UserKeyPrefix.cmp_keys(&a.0, &b.0));
  let mut builder = SstBuilder::new(MIN_BLOCK_SIZE)
    .with_level(0)?
    .with_key_domain(FilterKeyDomain::UserKeyPrefix);
  for (k, kind, v) in &entries {
    builder.push(k, *kind, v)?;
  }
  let built = builder.finish()?;
  assert!(
    built.block_cnt >= 2,
    "expected multi-block SST, got {}",
    built.block_cnt
  );
  Ok(built.bytes)
}

#[test]
fn worker_and_stream_account_0x00_and_0x02_tombstones_across_blocks() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope = "sy1-11-worker-acct";
    let in_bytes = build_mixed_mvcc_sst()?;
    obj
      .put(
        &sst_obj_key(scope, SstId(10))?,
        &in_bytes,
        PutCond::if_absent(),
      )
      .await?;

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 100,
      min_l0_ulid_ms: 100,
    };

    // 1. Non-bottommost L0->L1 stream compaction preserves all 41 MVCC + 1 physical tombstones.
    let job1 = store
      .plan_job_at_safe_point(
        PlanJobOpts {
          shard: ShardId::new(1),
          input_sst_li: vec![SstId(10)],
          target_level: 1,
          fence,
          tier_spec: None,
          key_range: CompactionRange::full(),
          max_output_bytes: 0,
          can_drop_tombstones: false,
          input_level_li: vec![(0, SstId(10))],
          now_ms: 100,
        },
        Some(ts_ms(500)),
      )
      .await?;
    let claimed1 = store.claim_job("w-stream", 110).await?.ok_or("job1")?;
    assert_eq!(claimed1.id, job1.id);
    let tier_cfg = TierCompactCfg::default();
    let (_, rep1) = stream_compact_with_tier_and_usage(
      &store,
      &claimed1,
      CompactStreamCfg {
        worker_id: "w-stream",
        bottommost_level: 2,
        tier_cfg: Some(&tier_cfg),
        key_range: None,
      },
      &NoopClassifier,
      |_| {},
    )
    .await?
    .ok_or("expected stream output")?;
    // 83 entries: 1 intent_del + 1 intent_put + 80 keys (40 live, 20 0x00, 20 0x02) + 1 z_above_sp (0x02).
    assert_eq!(rep1.entry_cnt, 83);
    assert_eq!(rep1.tombstone_cnt, 42);
    assert_eq!(rep1.mvcc_tombstone_cnt, 41);

    // 2. Non-bottommost via CompactionWorker persists exact stats in compact_spi head.acmp.
    let job2 = store
      .plan_job_at_safe_point(
        PlanJobOpts {
          shard: ShardId::new(1),
          input_sst_li: vec![SstId(10)],
          target_level: 1,
          fence,
          tier_spec: None,
          key_range: CompactionRange::full(),
          max_output_bytes: 0,
          can_drop_tombstones: false,
          input_level_li: vec![(0, SstId(10))],
          now_ms: 120,
        },
        Some(ts_ms(500)),
      )
      .await?;
    store
      .mark_failed(job1.id, "w-stream", claimed1.epoch, "done", 125)
      .await?;
    let mut w = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: "w-acct".into(),
        bottommost_level: 2,
        next_output_sst_id: 200,
      },
    );
    let WorkerOutcome::Compacted {
      job_id,
      output_sst_id: l1_id,
      entry_cnt,
    } = w.run_once(130).await?
    else {
      return Err("expected L1 output".into());
    };
    assert_eq!(job_id, job2.id);
    assert_eq!(entry_cnt, 83);
    assert_eq!(
      store.load_output_sst_stats(l1_id).await?,
      Some((83, 42, 41))
    );

    // 3. Bottommost L1->L2 with safe_point=500ms folds sub-watermark 0x00/0x02 & physical delete,
    // leaving 40 live + 1 intent_put + 1 z_above_sp (0x02) = 42 entries, 1 tombstone.
    store
      .plan_job_at_safe_point(
        PlanJobOpts {
          shard: ShardId::new(1),
          input_sst_li: vec![l1_id],
          target_level: 2,
          fence,
          tier_spec: None,
          key_range: CompactionRange::full(),
          max_output_bytes: 0,
          can_drop_tombstones: true,
          input_level_li: vec![(1, l1_id)],
          now_ms: 140,
        },
        Some(ts_ms(500)),
      )
      .await?;
    let WorkerOutcome::Compacted {
      output_sst_id: l2_id,
      entry_cnt: l2_cnt,
      ..
    } = w.run_once(150).await?
    else {
      return Err("expected L2 output".into());
    };
    assert_eq!(l2_cnt, 42);
    assert_eq!(store.load_output_sst_stats(l2_id).await?, Some((42, 1, 1)));
    Ok(())
  }))
}
