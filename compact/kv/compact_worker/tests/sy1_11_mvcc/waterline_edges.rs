//! SY1_11 MVCC waterline boundary tests for logical HLC ties, sub-watermark
//! floor anchors, and safe-point advancement across compaction rounds.

use std::error::Error;

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{WorkerOutcome, sst_obj_key};
use anydb_kv_format::FilterKeyDomain;
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactionManifestFence, SstId};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{Epoch, ShardId, TSO_LOGICAL_BIT};
use hio::Runtime;

use crate::{
  DecodedMvccEntry, FixtureRow, TestResult, build_mvcc_sst, decode_mvcc_sst, mvc, put_input,
  sst_decode, ts_ms, worker,
};

type DecodedLogicalEntry = (String, u64, u32, Vec<u8>);

fn logical_ts(ms: u64, logical: u64) -> u64 {
  (ms << TSO_LOGICAL_BIT) | logical
}

fn fold_opts(input: SstId, input_level: u8, manifest_ver: u64) -> PlanJobOpts {
  PlanJobOpts {
    shard: ShardId::new(74),
    input_sst_li: vec![input],
    target_level: 2,
    fence: CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver,
      min_l0_ulid_ms: 100,
    },
    tier_spec: None,
    key_range: CompactionRange::full(),
    max_output_bytes: 0,
    can_drop_tombstones: true,
    input_level_li: vec![(input_level, input)],
    now_ms: 100,
  }
}

fn decode_logical_mvcc_sst(raw: &[u8]) -> Result<Vec<DecodedLogicalEntry>, Box<dyn Error>> {
  let entry_li = sst_decode::decode_sst(raw)?;
  let mut out = Vec::with_capacity(entry_li.len());
  for entry in &entry_li {
    let split = entry
      .key
      .len()
      .checked_sub(13)
      .ok_or("mvcc key shorter than 13B MVCC trailer")?;
    if entry.key[split + 12] != 0x01 {
      return Err("unexpected mvcc kind flag".into());
    }
    let ms_arr = <[u8; 8]>::try_from(entry.key.get(split..split + 8).ok_or("missing ms bytes")?)?;
    let log_arr = <[u8; 4]>::try_from(
      entry
        .key
        .get(split + 8..split + 12)
        .ok_or("missing logical bytes")?,
    )?;
    let ms = !u64::from_be_bytes(ms_arr);
    let logical = !u32::from_be_bytes(log_arr);
    let val = entry.value.clone().ok_or("unexpected raw tombstone")?;
    out.push((
      String::from_utf8(entry.key[..split].to_vec())?,
      ms,
      logical,
      val,
    ));
  }
  Ok(out)
}

fn logical_mvc(rows: &[(&str, u64, u32, &[u8])]) -> Vec<DecodedLogicalEntry> {
  rows
    .iter()
    .map(|&(user_key, ms, logical, val)| (user_key.to_owned(), ms, logical, val.to_vec()))
    .collect()
}

#[test]
fn logical_hlc_tie_breaker_enforces_exact_tombstone_and_fold_boundary() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let safe_point = logical_ts(500, 2);
    let rows: Vec<FixtureRow> = vec![
      // Above the watermark at the same millisecond: kept as a tombstone.
      (b"a_gt_tomb".to_vec(), logical_ts(500, 3), vec![0]),
      // A sub-watermark tombstone behind it drops and sets the floor anchor.
      (b"a_gt_tomb".to_vec(), logical_ts(500, 1), vec![0]),
      // Exact watermark tombstone is preserved as the read anchor.
      (b"b_eq_anchor".to_vec(), logical_ts(500, 2), vec![0]),
      // Deeper versions behind the exact anchor fold regardless of liveness.
      (
        b"b_eq_anchor".to_vec(),
        logical_ts(500, 1),
        b"folded_b\x01".to_vec(),
      ),
      (
        b"b_eq_anchor".to_vec(),
        logical_ts(499, 0),
        b"deeper_b\x01".to_vec(),
      ),
      // A first sub-watermark tombstone drops and anchors deeper versions.
      (b"c_below_tomb".to_vec(), logical_ts(500, 1), vec![0]),
      (
        b"c_below_tomb".to_vec(),
        logical_ts(499, 0),
        b"folded_c\x01".to_vec(),
      ),
      // A first sub-watermark live version survives as the read anchor.
      (
        b"d_below_anchor".to_vec(),
        logical_ts(500, 1),
        b"anchor_d\x01".to_vec(),
      ),
      (
        b"d_below_anchor".to_vec(),
        logical_ts(499, 0),
        b"folded_d\x01".to_vec(),
      ),
    ];

    let obj = MemObjStore::new();
    let scope = "sy1-11-waterline-logical";
    let bytes_in = build_mvcc_sst(FilterKeyDomain::UserKeyPrefix, 1, &rows)?;
    put_input(&obj, scope, SstId(91), &bytes_in).await?;
    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    assert_eq!(store.publish_mvcc_safe_point(safe_point).await?, safe_point);
    let job = store
      .plan_job_at_safe_point(fold_opts(SstId(91), 1, 100), Some(safe_point))
      .await?;
    let ext = store
      .load_job_ext(job.id)
      .await?
      .ok_or("missing job metadata")?;
    assert_eq!(ext.mvcc_safe_point(store.epoch()), Some(safe_point));

    let mut w = worker(store, "w-sy1-11-waterline-logical", 291);
    let WorkerOutcome::Compacted { output_sst_id, .. } = w.run_once(200).await? else {
      return Err("expected compacted output SST".into());
    };
    let out_raw = obj.get(&sst_obj_key(scope, output_sst_id)?).await?;
    assert_eq!(
      decode_logical_mvcc_sst(&out_raw.data)?,
      logical_mvc(&[
        ("a_gt_tomb", 500, 3, b"\x00"),
        ("b_eq_anchor", 500, 2, b"\x00"),
        ("d_below_anchor", 500, 1, b"anchor_d\x01"),
      ])
    );
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn live_above_safe_point_drops_sub_watermark_tombstone_and_deeper_puts() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let safe_point = ts_ms(500);
    let rows: Vec<FixtureRow> = vec![
      (b"k".to_vec(), ts_ms(700), b"live700\x01".to_vec()),
      (b"k".to_vec(), ts_ms(400), vec![0]),
      (b"k".to_vec(), ts_ms(300), b"live300\x01".to_vec()),
      (b"tag2".to_vec(), ts_ms(800), b"live800\x01".to_vec()),
      // Two-byte tag-2 delete must be treated as a tombstone as well.
      (b"tag2".to_vec(), ts_ms(400), vec![0x99, 2]),
      (b"tag2".to_vec(), ts_ms(200), b"live200\x01".to_vec()),
    ];

    let obj = MemObjStore::new();
    let scope = "sy1-11-waterline-live";
    let bytes_in = build_mvcc_sst(FilterKeyDomain::UserKeyPrefix, 1, &rows)?;
    put_input(&obj, scope, SstId(92), &bytes_in).await?;
    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    assert_eq!(store.publish_mvcc_safe_point(safe_point).await?, safe_point);
    let job = store
      .plan_job_at_safe_point(fold_opts(SstId(92), 1, 100), Some(safe_point))
      .await?;
    let ext = store
      .load_job_ext(job.id)
      .await?
      .ok_or("missing job metadata")?;
    assert_eq!(ext.mvcc_safe_point(store.epoch()), Some(safe_point));

    let mut w = worker(store, "w-sy1-11-waterline-live", 292);
    let WorkerOutcome::Compacted { output_sst_id, .. } = w.run_once(200).await? else {
      return Err("expected compacted output SST".into());
    };
    let out_raw = obj.get(&sst_obj_key(scope, output_sst_id)?).await?;
    let expected: Vec<DecodedMvccEntry> =
      mvc(&[("k", 700, b"live700\x01"), ("tag2", 800, b"live800\x01")]);
    assert_eq!(decode_mvcc_sst(&out_raw.data)?, expected);
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn advancing_safe_point_across_rounds_releases_held_tombstone() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let round1_sp = ts_ms(300);
    let round2_sp = ts_ms(500);
    let rows: Vec<FixtureRow> = vec![
      (b"k".to_vec(), ts_ms(700), b"live700\x01".to_vec()),
      (b"k".to_vec(), ts_ms(400), vec![0]),
      // The 200 tombstone is the first sub-watermark entry; it drops, sets
      // the floor anchor, and folds the deeper live(100) version.
      (b"k".to_vec(), ts_ms(200), vec![0]),
      (b"k".to_vec(), ts_ms(100), b"live100\x01".to_vec()),
    ];

    let obj = MemObjStore::new();
    let scope = "sy1-11-waterline-rounds";
    let bytes_in = build_mvcc_sst(FilterKeyDomain::UserKeyPrefix, 1, &rows)?;
    put_input(&obj, scope, SstId(93), &bytes_in).await?;
    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    assert_eq!(store.publish_mvcc_safe_point(round1_sp).await?, round1_sp);
    let job1 = store
      .plan_job_at_safe_point(fold_opts(SstId(93), 1, 100), Some(round1_sp))
      .await?;
    let ext1 = store
      .load_job_ext(job1.id)
      .await?
      .ok_or("missing round-1 job metadata")?;
    assert_eq!(ext1.mvcc_safe_point(store.epoch()), Some(round1_sp));

    let mut w = worker(store.clone(), "w-sy1-11-waterline-rounds", 301);
    let WorkerOutcome::Compacted {
      output_sst_id: out1,
      ..
    } = w.run_once(200).await?
    else {
      return Err("expected round-1 compacted output SST".into());
    };
    let out1_raw = obj.get(&sst_obj_key(scope, out1)?).await?;
    assert_eq!(
      decode_mvcc_sst(&out1_raw.data)?,
      mvc(&[("k", 700, b"live700\x01"), ("k", 400, b"\x00")])
    );

    assert_eq!(store.publish_mvcc_safe_point(round2_sp).await?, round2_sp);
    let job2 = store
      .plan_job_at_safe_point(fold_opts(out1, 2, 101), Some(round2_sp))
      .await?;
    let ext2 = store
      .load_job_ext(job2.id)
      .await?
      .ok_or("missing round-2 job metadata")?;
    assert_eq!(ext2.mvcc_safe_point(store.epoch()), Some(round2_sp));

    let WorkerOutcome::Compacted {
      output_sst_id: out2,
      ..
    } = w.run_once(200).await?
    else {
      return Err("expected round-2 compacted output SST".into());
    };
    let out2_raw = obj.get(&sst_obj_key(scope, out2)?).await?;
    assert_eq!(
      decode_mvcc_sst(&out2_raw.data)?,
      mvc(&[("k", 700, b"live700\x01")])
    );
    Ok::<(), Box<dyn Error>>(())
  }))
}
