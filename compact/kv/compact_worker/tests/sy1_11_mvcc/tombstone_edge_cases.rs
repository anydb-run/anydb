//! Edge-case regressions for SY1_11 MVCC `0x00` tombstone folding.
//!
//! Covers multi-input merges, the exact safe-point boundary, and the all-dropped
//! `PartPrepare::EmptyDone` path shared by streaming and worker execution.

use std::{cell::Cell, error::Error};

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{
  CompactStreamCfg, TierCompactCfg, WorkerOutcome, bottommost_usage_key, sst_obj_key,
  stream_compact_with_tier_and_usage,
};
use anydb_kv_format::FilterKeyDomain;
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactScheduler, CompactionJobState, CompactionManifestFence, SstId};
use anydb_spi_obj::{ObjErr, ObjStore};
use anydb_spi_type::{Epoch, ShardId};
use hio::Runtime;

use super::{
  DecodedMvccEntry, FixtureRow, NoopSpaceClassifier, TestResult, build_mvcc_sst, decode_mvcc_sst,
  mvc, put_input, stream_claimed_job, ts_ms, worker,
};

#[path = "waterline_edges.rs"]
mod waterline_edges;

fn plan_job_opts(
  input_sst_li: Vec<SstId>,
  input_level_li: Vec<(u8, SstId)>,
  can_drop_tombstones: bool,
) -> PlanJobOpts {
  PlanJobOpts {
    shard: ShardId::new(74),
    input_sst_li,
    target_level: 2,
    fence: CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 100,
      min_l0_ulid_ms: 100,
    },
    tier_spec: None,
    key_range: CompactionRange::full(),
    max_output_bytes: 0,
    can_drop_tombstones,
    input_level_li,
    now_ms: 100,
  }
}

async fn run_multi_input(
  scope: &str,
  level1_rows: &[FixtureRow],
  level2_rows: &[FixtureRow],
  safe_point_ts: u64,
  can_drop: bool,
) -> Result<Vec<DecodedMvccEntry>, Box<dyn Error>> {
  let obj = MemObjStore::new();
  let sst61 = build_mvcc_sst(FilterKeyDomain::UserKeyPrefix, 1, level1_rows)?;
  let sst62 = build_mvcc_sst(FilterKeyDomain::UserKeyPrefix, 2, level2_rows)?;
  put_input(&obj, scope, SstId(61), &sst61).await?;
  put_input(&obj, scope, SstId(62), &sst62).await?;
  let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
  assert_eq!(
    store.publish_mvcc_safe_point(safe_point_ts).await?,
    safe_point_ts
  );
  let job = store
    .plan_job_at_safe_point(
      plan_job_opts(
        vec![SstId(61), SstId(62)],
        vec![(1, SstId(61)), (2, SstId(62))],
        can_drop,
      ),
      Some(safe_point_ts),
    )
    .await?;
  let ext = store
    .load_job_ext(job.id)
    .await?
    .ok_or("missing job metadata")?;
  assert_eq!(
    ext.mvcc_safe_point(store.epoch()),
    can_drop.then_some(safe_point_ts)
  );
  let mut w = worker(store, "w-sy1-11-multi", 261);
  let WorkerOutcome::Compacted { output_sst_id, .. } = w.run_once(200).await? else {
    return Err("expected compacted output SST".into());
  };
  let out_raw = obj.get(&sst_obj_key(scope, output_sst_id)?).await?;
  decode_mvcc_sst(&out_raw.data)
}

#[test]
fn multi_input_merge_folds_deep_versions_only_at_bottommost() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let safe_point = ts_ms(500);
    let level1_rows: Vec<FixtureRow> = vec![
      (b"dead".to_vec(), ts_ms(300), vec![0]),
      (b"dead".to_vec(), ts_ms(200), vec![0]),
      (b"live".to_vec(), ts_ms(700), b"live700\x01".to_vec()),
    ];
    let level2_rows: Vec<FixtureRow> = vec![
      (b"dead".to_vec(), ts_ms(100), b"dead100\x01".to_vec()),
      (b"live".to_vec(), ts_ms(100), b"live100\x01".to_vec()),
    ];

    // Non-bottommost must preserve every tombstone and every deeper version.
    let preserved = run_multi_input(
      "sy1-11-multi-non-bottommost",
      &level1_rows,
      &level2_rows,
      safe_point,
      false,
    )
    .await?;
    assert_eq!(
      preserved,
      mvc(&[
        ("dead", 300, b"\x00"),
        ("dead", 200, b"\x00"),
        ("dead", 100, b"dead100\x01"),
        ("live", 700, b"live700\x01"),
        ("live", 100, b"live100\x01"),
      ])
    );

    // Bottommost drops sub-safe-point tombstones and their shadowed deep versions,
    // but keeps the newer live version and its sub-safe-point read anchor.
    let folded = run_multi_input(
      "sy1-11-multi-bottommost",
      &level1_rows,
      &level2_rows,
      safe_point,
      true,
    )
    .await?;
    assert_eq!(
      folded,
      mvc(&[("live", 700, b"live700\x01"), ("live", 100, b"live100\x01"),])
    );
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn exact_safe_point_tombstone_is_preserved_as_read_anchor() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let safe_point = ts_ms(500);
    let rows: Vec<FixtureRow> = vec![
      (b"above".to_vec(), ts_ms(600), vec![0]),
      (b"above".to_vec(), ts_ms(500), vec![0]),
      (b"above".to_vec(), ts_ms(200), b"above200\x01".to_vec()),
      (b"boundary".to_vec(), ts_ms(500), vec![0]),
      (
        b"boundary".to_vec(),
        ts_ms(300),
        b"boundary300\x01".to_vec(),
      ),
    ];
    let obj = MemObjStore::new();
    let scope = "sy1-11-boundary";
    let bytes_in = build_mvcc_sst(FilterKeyDomain::UserKeyPrefix, 1, &rows)?;
    put_input(&obj, scope, SstId(71), &bytes_in).await?;
    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    assert_eq!(store.publish_mvcc_safe_point(safe_point).await?, safe_point);
    let job = store
      .plan_job_at_safe_point(
        plan_job_opts(vec![SstId(71)], vec![(1, SstId(71))], true),
        Some(safe_point),
      )
      .await?;
    let ext = store
      .load_job_ext(job.id)
      .await?
      .ok_or("missing job metadata")?;
    assert_eq!(ext.mvcc_safe_point(store.epoch()), Some(safe_point));

    let (out, entry_cnt) = stream_claimed_job(&store, "w-sy1-11-boundary").await?;
    assert_eq!(entry_cnt, 3);
    assert_eq!(
      decode_mvcc_sst(&out)?,
      mvc(&[
        ("above", 600, b"\x00"),
        ("above", 500, b"\x00"),
        ("boundary", 500, b"\x00"),
      ])
    );
    Ok::<(), Box<dyn Error>>(())
  }))
}

fn empty_fold_rows() -> Vec<FixtureRow> {
  vec![
    (b"gone".to_vec(), ts_ms(300), vec![0]),
    (b"gone".to_vec(), ts_ms(200), b"gone200\x01".to_vec()),
    (b"gone".to_vec(), ts_ms(100), b"gone100\x01".to_vec()),
  ]
}

#[test]
fn all_folded_tombstones_empty_done_emits_no_output_or_usage() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let safe_point = ts_ms(500);

    // (a) Streaming entrypoint reports `EmptyDone` as `Ok(None)` with zero usage deltas.
    let stream_scope = "sy1-11-empty-stream";
    let obj = MemObjStore::new();
    let bytes_in = build_mvcc_sst(FilterKeyDomain::UserKeyPrefix, 1, &empty_fold_rows())?;
    put_input(&obj, stream_scope, SstId(81), &bytes_in).await?;
    let store = CompactionsStore::new(obj.clone(), stream_scope).with_manifest_fence(1, 100);
    assert_eq!(store.publish_mvcc_safe_point(safe_point).await?, safe_point);
    store
      .plan_job_at_safe_point(
        plan_job_opts(vec![SstId(81)], vec![(1, SstId(81))], true),
        Some(safe_point),
      )
      .await?;
    let job = store
      .claim_job("w-sy1-11-empty-stream", 110)
      .await?
      .ok_or("no job")?;
    let tier_cfg = TierCompactCfg::default();
    let cfg = CompactStreamCfg {
      worker_id: "w-sy1-11-empty-stream",
      bottommost_level: 2,
      tier_cfg: Some(&tier_cfg),
      key_range: None,
    };
    let emitted_bytes = Cell::new(0_u64);
    let out =
      stream_compact_with_tier_and_usage(&store, &job, cfg, &NoopSpaceClassifier, |delta| {
        let total = delta.data_byte.saturating_add(delta.meta_byte);
        emitted_bytes.set(emitted_bytes.get().saturating_add(total));
      })
      .await?;
    assert!(out.is_none(), "EmptyDone must yield no output SST bytes");
    assert_eq!(emitted_bytes.get(), 0);

    // (b) Worker reports `Compacted` with sentinel SST 0 and an empty output list.
    let worker_scope = "sy1-11-empty-worker";
    let obj = MemObjStore::new();
    let bytes_in = build_mvcc_sst(FilterKeyDomain::UserKeyPrefix, 1, &empty_fold_rows())?;
    put_input(&obj, worker_scope, SstId(82), &bytes_in).await?;
    let store = CompactionsStore::new(obj.clone(), worker_scope).with_manifest_fence(1, 100);
    assert_eq!(store.publish_mvcc_safe_point(safe_point).await?, safe_point);
    let job = store
      .plan_job_at_safe_point(
        plan_job_opts(vec![SstId(82)], vec![(1, SstId(82))], true),
        Some(safe_point),
      )
      .await?;
    let mut w = worker(store.clone(), "w-sy1-11-empty-worker", 20);
    assert_eq!(
      w.run_once(200).await?,
      WorkerOutcome::Compacted {
        job_id: job.id,
        output_sst_id: SstId(0),
        entry_cnt: 0,
      }
    );
    let state = store.load_state().await?;
    let done = state
      .job_li
      .iter()
      .find(|j| j.id == job.id)
      .ok_or("missing job")?;
    assert_eq!(done.state, CompactionJobState::Compacted);
    assert!(done.output_sst_li.is_empty());
    assert!(matches!(
      obj.get(&bottommost_usage_key(worker_scope, job.id)?).await,
      Err(ObjErr::NotFound)
    ));
    Ok::<(), Box<dyn Error>>(())
  }))
}
