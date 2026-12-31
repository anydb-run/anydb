//! Regression tests for SY1_11 MVCC safe-point version folding and tombstone reclamation.

#[path = "support/sst_decode.rs"]
mod sst_decode;
#[path = "sy1_11_mvcc/tombstone_edge_cases.rs"]
mod tombstone_edge_cases;

use std::{cell::Cell, error::Error, rc::Rc};

use anydb_kv_compact_sched::{CompactionScheduler, LevelSnapshot, SchedPolicy, SstMeta};
use anydb_kv_compact_spi::{
  CompactionRange, CompactionsStore, JobTierSpec, PlanJobOpts, SubcompactionPlanSpec,
};
use anydb_kv_compact_worker::{
  CompactStreamCfg, CompactionWorker, SpaceEntryKind, SpaceKey, SpaceKeyClassifier, TierCompactCfg,
  WorkerCfg, WorkerOutcome, sst_obj_key, stream_compact_with_tier_and_usage,
};
use anydb_kv_format::{EntryKind, FilterKeyDomain, MIN_BLOCK_SIZE, SstBuilder};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactScheduler, CompactionJobState, CompactionManifestFence, SstId,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId, TSO_LOGICAL_BIT, tso_to_hlc_u64};
use hio::Runtime;
use sst_decode::decode_sst;

pub(crate) type TestResult = Result<(), Box<dyn Error>>;

pub(crate) fn encode_mvcc_key(user_key: &[u8], ts: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  let hlc = tso_to_hlc_u64(ts);
  out.extend_from_slice(&(!hlc.physical_ms).to_be_bytes());
  out.extend_from_slice(&(!hlc.logical).to_be_bytes());
  out.push(0x01);
  out
}

pub(crate) const fn ts_ms(ms: u64) -> u64 {
  ms << TSO_LOGICAL_BIT
}

type DecodedMvccKey = (Vec<u8>, u64);
type FixtureSst = (Vec<u8>, Vec<u8>, Vec<u8>);
type FixtureEntry<'a> = (&'a [u8], u64, Vec<u8>);

fn decode_mvcc_key(raw: &[u8]) -> Result<DecodedMvccKey, Box<dyn Error>> {
  let split = raw
    .len()
    .checked_sub(13)
    .ok_or("mvcc key shorter than 13B MVCC trailer")?;
  if raw[split + 12] != 0x01 {
    return Err("unexpected mvcc kind flag".into());
  }
  let ms_arr = <[u8; 8]>::try_from(raw.get(split..split + 8).ok_or("missing ms bytes")?)?;
  let ms = !u64::from_be_bytes(ms_arr);
  Ok((raw[..split].to_vec(), ms))
}

fn build_fixture_sst(domain: FilterKeyDomain) -> Result<FixtureSst, Box<dyn Error>> {
  let entries: Vec<FixtureEntry<'_>> = vec![
    (b"alpha", ts_ms(700), b"v700\x01".to_vec()),
    (b"alpha", ts_ms(500), b"v500\x01".to_vec()),
    (b"alpha", ts_ms(400), b"v400\x01".to_vec()),
    (b"alpha", ts_ms(300), b"v300\x01".to_vec()),
    (b"beta", ts_ms(600), b"v600\x01".to_vec()),
    (b"beta", ts_ms(450), b"v450\x01".to_vec()),
    (b"beta", ts_ms(250), b"v250\x01".to_vec()),
    (b"delta", ts_ms(400), vec![b'r', 2]),
    (b"delta", ts_ms(100), vec![b'v', b'r', 3]),
    (b"epsilon", ts_ms(600), vec![0]),
    (b"epsilon", ts_ms(400), b"keep_for_550\x01".to_vec()),
    (b"gamma", ts_ms(450), vec![0]),
    (b"gamma", ts_ms(200), b"v200\x01".to_vec()),
  ];

  let mut builder = SstBuilder::new(MIN_BLOCK_SIZE)
    .with_level(1)?
    .with_key_domain(domain);
  let mut min_k = Vec::new();
  let mut max_k = Vec::new();
  for (idx, (uk, ts, val)) in entries.iter().enumerate() {
    let key = encode_mvcc_key(uk, *ts);
    if idx == 0 {
      min_k = key.clone();
    }
    max_k = key.clone();
    builder.push(&key, EntryKind::Put, val)?;
  }
  let built = builder.finish()?;
  Ok((built.bytes, min_k, max_k))
}

#[test]
fn sy1_11_mvcc_compaction_folds_old_versions_and_reclaims_tombstones() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let scope = "shard/73";
    let obj = MemObjStore::new();
    let (bytes_in, min_k, max_k) = build_fixture_sst(FilterKeyDomain::UserKeyPrefix)?;

    obj
      .put(
        &sst_obj_key(scope, SstId(11))?,
        &bytes_in,
        PutCond::if_absent(),
      )
      .await?;

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    let safe_point_ts = ts_ms(500);
    // Coordinator publishes mvcc_safe_point automatically during bottommost scheduling.
    let sched = CompactionScheduler::new(
      store.clone(),
      SchedPolicy {
        l0_trigger_cnt: 4,
        level_base_byte: 1_000_000,
        level_ratio: 10,
        tombstone_pct: 10,
        max_level: 2,
      },
      FilterKeyDomain::UserKeyPrefix,
    )
    .with_gc_safe_point(safe_point_ts);
    let snap = LevelSnapshot {
      sst_li: vec![SstMeta {
        id: SstId(11),
        level: 1,
        size_byte: bytes_in.len() as u64,
        entry_cnt: 13,
        tombstone_cnt: 3,
        min_key: min_k,
        max_key: max_k,
      }],
    };
    let job = sched
      .maybe_schedule(&snap, 100)
      .await?
      .ok_or("expected scheduled compaction job")?;
    assert_eq!(job.target_level, 2);
    assert_eq!(store.load_mvcc_safe_point().await?, Some(safe_point_ts));
    // Publishing an older safe point must never regress the monotonic watermark.
    assert_eq!(
      store.publish_mvcc_safe_point(ts_ms(300)).await?,
      safe_point_ts
    );

    let mut worker = CompactionWorker::new(
      store,
      WorkerCfg {
        worker_id: "w-sy1-11-mvcc".into(),
        bottommost_level: 2,
        next_output_sst_id: 211,
      },
    );
    let WorkerOutcome::Compacted { output_sst_id, .. } = worker.run_once(200).await? else {
      return Err("expected compacted output SST".into());
    };
    let out_raw = obj.get(&sst_obj_key(scope, output_sst_id)?).await?;
    assert_eq!(
      decode_mvcc_sst(&out_raw.data)?,
      mvc(&[
        ("alpha", 700, b"v700\x01"),
        ("alpha", 500, b"v500\x01"),
        ("beta", 600, b"v600\x01"),
        ("beta", 450, b"v450\x01"),
        ("epsilon", 600, b"\x00"),
        ("epsilon", 400, b"keep_for_550\x01"),
      ])
    );
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn sy1_11_mvcc_non_bottommost_preserves_tombstones_and_all_versions() -> TestResult {
  let out = verify_preserved(
    FilterKeyDomain::UserKeyPrefix,
    false,
    Some(ts_ms(500)),
    Some(Epoch(1)),
  )?;
  assert_eq!(out, (13, None, Some(ts_ms(500)), None));
  Ok(())
}

#[test]
fn ul1_18_full_keys_keep_all_puts_even_when_a_safe_point_was_published() -> TestResult {
  let sp = Some(ts_ms(500));
  let out = verify_preserved(FilterKeyDomain::FullKey, true, sp, Some(Epoch(1)))?;
  assert_eq!(out, (13, sp, sp, sp));
  Ok(())
}

#[test]
fn ul1_18_mvcc_keys_keep_all_versions_without_a_safe_point() -> TestResult {
  let out = verify_preserved(FilterKeyDomain::UserKeyPrefix, true, None, None)?;
  assert_eq!(out, (13, None, None, None));
  Ok(())
}

#[test]
fn ul1_19_scope_high_water_mark_cannot_grant_or_raise_a_job_safe_point() -> TestResult {
  // Both plans must preserve every version. The oldest record is exactly at 100.
  for bound in [None, Some(ts_ms(100))] {
    let out = verify_preserved(FilterKeyDomain::UserKeyPrefix, true, bound, Some(Epoch(1)))?;
    assert_eq!(out, (13, bound, Some(ts_ms(500)), bound));
  }
  Ok(())
}

#[test]
fn ul1_19_compactor_takeover_cannot_reuse_the_old_job_authorization() -> TestResult {
  let sp = Some(ts_ms(500));
  let out = verify_preserved(FilterKeyDomain::UserKeyPrefix, true, sp, Some(Epoch(2)))?;
  assert_eq!(out, (13, sp, sp, None));
  Ok(())
}

type PreservedSummary = (usize, Option<u64>, Option<u64>, Option<u64>);

fn verify_preserved(
  domain: FilterKeyDomain,
  can_drop_tombstones: bool,
  safe_point: Option<u64>,
  history_epoch: Option<Epoch>,
) -> Result<PreservedSummary, Box<dyn Error>> {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let scope = "shard/74";
    let obj = MemObjStore::new();
    let (bytes_in, ..) = build_fixture_sst(domain)?;

    obj
      .put(
        &sst_obj_key(scope, SstId(12))?,
        &bytes_in,
        PutCond::if_absent(),
      )
      .await?;

    let mut store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    if history_epoch.is_some() {
      store.publish_mvcc_safe_point(ts_ms(500)).await?;
    }
    let opts = plan_opts(SstId(12), 1, can_drop_tombstones);
    let job = store.plan_job_at_safe_point(opts, safe_point).await?;
    let ext = store
      .load_job_ext(job.id)
      .await?
      .ok_or("missing job metadata")?;
    let job_sp = ext.mvcc_safe_point(store.epoch());
    let scope_sp = store.load_mvcc_safe_point().await?;
    assert_eq!(job_sp, safe_point.filter(|_| can_drop_tombstones));
    assert_eq!(scope_sp, history_epoch.map(|_| ts_ms(500)));
    if let Some(epoch) = history_epoch
      && epoch != store.epoch()
    {
      store.advance_epoch(epoch).await?;
      assert_eq!(ext.mvcc_safe_point(store.epoch()), None);
    }
    let after_sp = ext.mvcc_safe_point(store.epoch());

    let mut w = worker(store, "w-sy1-11-preserve", 212);
    let WorkerOutcome::Compacted { output_sst_id, .. } = w.run_once(200).await? else {
      return Err("expected compacted output SST".into());
    };
    let out_raw = obj.get(&sst_obj_key(scope, output_sst_id)?).await?;
    let decoded = decode_sst(&out_raw.data)?;
    assert_eq!(decoded.len(), 13);
    assert_eq!(decoded, decode_sst(&bytes_in)?);
    Ok::<PreservedSummary, Box<dyn Error>>((decoded.len(), job_sp, scope_sp, after_sp))
  }))
}

pub(crate) type FixtureRow = (Vec<u8>, u64, Vec<u8>);
pub(crate) type DecodedMvccEntry = (String, u64, Vec<u8>);

/// Classifier stub: MVCC folding regressions never account tenant space usage.
pub(crate) struct NoopSpaceClassifier;

impl SpaceKeyClassifier for NoopSpaceClassifier {
  #[inline]
  fn classify(&self, _key: &[u8], _val: &[u8]) -> Option<(SpaceKey, SpaceEntryKind)> {
    None
  }
}

/// Encodes `rows` into one SST ordered by encoded key (user key ASC, timestamp DESC).
pub(crate) fn build_mvcc_sst(
  domain: FilterKeyDomain,
  level: u8,
  rows: &[FixtureRow],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut encoded: Vec<(Vec<u8>, Vec<u8>)> = rows
    .iter()
    .map(|(user_key, ts, val)| (encode_mvcc_key(user_key, *ts), val.clone()))
    .collect();
  encoded.sort_by(|a, b| a.0.cmp(&b.0));
  let mut builder = SstBuilder::new(MIN_BLOCK_SIZE)
    .with_level(level)?
    .with_key_domain(domain);
  for (key, val) in &encoded {
    builder.push(key, EntryKind::Put, val)?;
  }
  Ok(builder.finish()?.bytes)
}

pub(crate) async fn put_input<B: ObjStore>(
  obj: &B,
  scope: &str,
  id: SstId,
  bytes: &[u8],
) -> Result<(), Box<dyn Error>> {
  let key = sst_obj_key(scope, id)?;
  obj.put(&key, bytes, PutCond::if_absent()).await?;
  Ok(())
}

pub(crate) fn decode_mvcc_sst(raw: &[u8]) -> Result<Vec<DecodedMvccEntry>, Box<dyn Error>> {
  let mut out = Vec::new();
  for entry in &decode_sst(raw)? {
    let (user_key, ms) = decode_mvcc_key(&entry.key)?;
    let val = entry.value.clone().ok_or("unexpected raw tombstone")?;
    out.push((String::from_utf8(user_key)?, ms, val));
  }
  Ok(out)
}

pub(crate) fn mvc(rows: &[(&str, u64, &[u8])]) -> Vec<DecodedMvccEntry> {
  rows
    .iter()
    .map(|(user_key, ms, val)| ((*user_key).to_owned(), *ms, val.to_vec()))
    .collect()
}

/// Three readable versions (400/80/50) for each of `users`.
fn version_rows(users: &[&[u8]]) -> Vec<FixtureRow> {
  let mut rows = Vec::new();
  for user in users {
    rows.push((user.to_vec(), ts_ms(400), b"v400\x01".to_vec()));
    rows.push((user.to_vec(), ts_ms(80), b"v80\x01".to_vec()));
    rows.push((user.to_vec(), ts_ms(50), b"v50\x01".to_vec()));
  }
  rows
}

/// Five-entry anchor fixture: readable versions 400/80/50 plus logical tombstones at 80/50.
fn anchor_fixture_rows() -> Vec<FixtureRow> {
  let mut rows = version_rows(&[&b"anchor"[..]]);
  rows.push((b"dead".to_vec(), ts_ms(80), vec![0]));
  rows.push((b"dead".to_vec(), ts_ms(50), vec![0]));
  rows
}

fn anchor_expected_all() -> Vec<DecodedMvccEntry> {
  mvc(&[
    ("anchor", 400, b"v400\x01"),
    ("anchor", 80, b"v80\x01"),
    ("anchor", 50, b"v50\x01"),
    ("dead", 80, b"\x00"),
    ("dead", 50, b"\x00"),
  ])
}

fn plan_opts(input_id: SstId, input_level: u8, can_drop_tombstones: bool) -> PlanJobOpts {
  PlanJobOpts {
    shard: ShardId::new(74),
    input_sst_li: vec![input_id],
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
    input_level_li: vec![(input_level, input_id)],
    now_ms: 100,
  }
}

pub(crate) fn worker<B: ObjStore + ObjStreamStore>(
  store: CompactionsStore<B>,
  worker_id: &str,
  next_output_sst_id: u64,
) -> CompactionWorker<B> {
  let cfg = WorkerCfg {
    worker_id: worker_id.into(),
    bottommost_level: 2,
    next_output_sst_id,
  };
  CompactionWorker::new(store, cfg)
}

enum RunMode {
  Worker,
  Stream,
}

#[test]
fn ul1_18_anchor_versions_survive_only_within_their_authorized_bound() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let rows = anchor_fixture_rows();
    let all = anchor_expected_all();
    // Unbound job: the published 500ms scope watermark grants no folding authority.
    let got = run_anchor_job("ul1-18-anchor-unbound", &rows, None, None, RunMode::Worker).await?;
    assert_eq!(got, all);
    // 100ms bound: keeps 400 and the 80 read anchor, folds 50 and both tombstones.
    let bound = Some(ts_ms(100));
    let got = run_anchor_job("ul1-18-anchor-100", &rows, bound, None, RunMode::Worker).await?;
    assert_eq!(got, all[..2].to_vec());
    // 500ms bound: only the newest version at or below the bound survives.
    let bound = Some(ts_ms(500));
    let got = run_anchor_job("ul1-18-anchor-500", &rows, bound, None, RunMode::Worker).await?;
    assert_eq!(got, all[..1].to_vec());
    // Cross-epoch takeover voids the previous epoch authorization entirely.
    let got = run_anchor_job(
      "ul1-18-anchor-takeover",
      &rows,
      bound,
      Some(Epoch(2)),
      RunMode::Worker,
    )
    .await?;
    assert_eq!(got, all);
    Ok::<(), Box<dyn Error>>(())
  }))
}

async fn run_anchor_job(
  scope: &str,
  rows: &[FixtureRow],
  job_bound: Option<u64>,
  takeover: Option<Epoch>,
  mode: RunMode,
) -> Result<Vec<DecodedMvccEntry>, Box<dyn Error>> {
  let obj = MemObjStore::new();
  let bytes_in = build_mvcc_sst(FilterKeyDomain::UserKeyPrefix, 1, rows)?;
  put_input(&obj, scope, SstId(31), &bytes_in).await?;
  let mut store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
  // The scope watermark is a diagnostic high-water mark, never a job authorization.
  assert_eq!(store.publish_mvcc_safe_point(ts_ms(500)).await?, ts_ms(500));
  let opts = plan_opts(SstId(31), 1, true);
  let job = store.plan_job_at_safe_point(opts, job_bound).await?;
  let ext = store
    .load_job_ext(job.id)
    .await?
    .ok_or("missing job metadata")?;
  assert_eq!(ext.mvcc_safe_point(store.epoch()), job_bound);
  if let Some(epoch) = takeover {
    store.advance_epoch(epoch).await?;
    assert_eq!(ext.mvcc_safe_point(store.epoch()), None);
  }
  let out = match mode {
    RunMode::Worker => {
      let mut w = worker(store, "w-ul1-18-anchor", 231);
      let WorkerOutcome::Compacted { output_sst_id, .. } = w.run_once(200).await? else {
        return Err("expected compacted output SST".into());
      };
      obj.get(&sst_obj_key(scope, output_sst_id)?).await?.data
    }
    RunMode::Stream => stream_claimed_job(&store, "w-ul1-19-stream").await?.0,
  };
  decode_mvcc_sst(&out)
}

#[test]
fn ul1_19_full_key_streaming_entrypoint_preserves_every_entry() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope = "ul1-19-stream-full-key";
    let (bytes_in, ..) = build_fixture_sst(FilterKeyDomain::FullKey)?;
    put_input(&obj, scope, SstId(41), &bytes_in).await?;
    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    assert_eq!(store.publish_mvcc_safe_point(ts_ms(500)).await?, ts_ms(500));
    let opts = plan_opts(SstId(41), 1, true);
    store.plan_job_at_safe_point(opts, Some(ts_ms(500))).await?;
    let (out, entry_cnt) = stream_claimed_job(&store, "w-ul1-19-stream-full").await?;
    assert_eq!(entry_cnt, 13);
    assert_eq!(decode_sst(&out)?, decode_sst(&bytes_in)?);
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn ul1_19_user_key_prefix_streaming_entrypoint_honors_only_bound_safe_points() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let rows = anchor_fixture_rows();
    let all = anchor_expected_all();
    // Unbound streaming keeps all five entries despite the 500ms scope watermark.
    let got = run_anchor_job("ul1-19-stream-unbound", &rows, None, None, RunMode::Stream).await?;
    assert_eq!(got, all);
    let bound = Some(ts_ms(100));
    let got = run_anchor_job("ul1-19-stream-100", &rows, bound, None, RunMode::Stream).await?;
    assert_eq!(got, all[..2].to_vec());
    let bound = Some(ts_ms(500));
    let got = run_anchor_job("ul1-19-stream-500", &rows, bound, None, RunMode::Stream).await?;
    assert_eq!(got, all[..1].to_vec());
    let got = run_anchor_job(
      "ul1-19-stream-takeover",
      &rows,
      bound,
      Some(Epoch(2)),
      RunMode::Stream,
    )
    .await?;
    assert_eq!(got, all);
    Ok::<(), Box<dyn Error>>(())
  }))
}

pub(crate) async fn stream_claimed_job(
  store: &CompactionsStore<MemObjStore>,
  worker_id: &str,
) -> Result<(Vec<u8>, usize), Box<dyn Error>> {
  let job = store.claim_job(worker_id, 110).await?.ok_or("no job")?;
  let tier_cfg = TierCompactCfg::default();
  let cfg = CompactStreamCfg {
    worker_id,
    bottommost_level: 2,
    tier_cfg: Some(&tier_cfg),
    key_range: None,
  };
  let (out, report) =
    stream_compact_with_tier_and_usage(store, &job, cfg, &NoopSpaceClassifier, |_| {})
      .await?
      .ok_or("expected streamed compaction output")?;
  Ok((out, report.entry_cnt))
}

fn range(start_key: Option<Vec<u8>>, end_key: Option<Vec<u8>>) -> CompactionRange {
  CompactionRange { start_key, end_key }
}

fn part_spec(part_idx: u32, key_range: CompactionRange, drop: bool) -> SubcompactionPlanSpec {
  SubcompactionPlanSpec {
    input_sst_li: vec![SstId(51)],
    target_level: 2,
    part_idx,
    part_cnt: 2,
    key_range,
    // MVCC-ordered inputs require a tier spec declaring the same key domain.
    tier_spec: Some(JobTierSpec::for_level(2).with_key_domain(FilterKeyDomain::UserKeyPrefix)),
    max_output_bytes: 0,
    can_drop_tombstones: drop,
    input_level_li: vec![(1, SstId(51))],
  }
}

#[test]
fn ul1_19_partitioned_subcompactions_fold_only_their_own_authorized_bounds() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope = "ul1-19-partitions";
    let rows = version_rows(&[&b"a_anchor"[..], &b"z_anchor"[..]]);
    let bytes_in = build_mvcc_sst(FilterKeyDomain::UserKeyPrefix, 1, &rows)?;
    put_input(&obj, scope, SstId(51), &bytes_in).await?;
    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    assert_eq!(store.publish_mvcc_safe_point(ts_ms(500)).await?, ts_ms(500));
    // MVCC-ordered partitions must split on an encoded MVCC boundary key.
    let split_key = [b"m".as_slice(), &[0_u8; 13]].concat();
    let specs = vec![
      part_spec(0, range(None, Some(split_key.clone())), true),
      part_spec(1, range(Some(split_key), None), false),
    ];
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 100,
      min_l0_ulid_ms: 100,
    };
    let (group_id, jobs) = store
      .plan_subcompactions_at_safe_point(ShardId::new(74), specs, fence, 100, Some(ts_ms(100)))
      .await?;
    assert_eq!((group_id, jobs.len()), (1, 2));
    // Binding the 100ms job bound must never regress the 500ms scope watermark.
    assert_eq!(store.load_mvcc_safe_point().await?, Some(ts_ms(500)));

    let mut part0 = worker(store.clone(), "w-ul1-19-part0", 300);
    let WorkerOutcome::Compacted {
      job_id: id0,
      output_sst_id: out0,
      ..
    } = part0.run_once(110).await?
    else {
      return Err("expected authorized partition output".into());
    };
    let mut part1 = worker(store, "w-ul1-19-part1", 310);
    let WorkerOutcome::Compacted {
      job_id: id1,
      output_sst_id: out1,
      ..
    } = part1.run_once(120).await?
    else {
      return Err("expected unauthorized partition output".into());
    };
    assert_eq!((id0, id1), (jobs[0].id, jobs[1].id));

    let raw0 = obj.get(&sst_obj_key(scope, out0)?).await?;
    let want0 = mvc(&[("a_anchor", 400, b"v400\x01"), ("a_anchor", 80, b"v80\x01")]);
    assert_eq!(decode_mvcc_sst(&raw0.data)?, want0);
    let raw1 = obj.get(&sst_obj_key(scope, out1)?).await?;
    let want1 = mvc(&[
      ("z_anchor", 400, b"v400\x01"),
      ("z_anchor", 80, b"v80\x01"),
      ("z_anchor", 50, b"v50\x01"),
    ]);
    assert_eq!(decode_mvcc_sst(&raw1.data)?, want1);
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[derive(Clone, Default)]
struct FailNthSstStreamObj {
  inner: MemObjStore,
  sst_stream_cnt: Rc<Cell<usize>>,
  fail_on_stream: Rc<Cell<Option<usize>>>,
}

impl ObjStore for FailNthSstStreamObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for FailNthSstStreamObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    if init.key.as_str().contains("/sst/") {
      let next = self.sst_stream_cnt.get() + 1;
      self.sst_stream_cnt.set(next);
      if self.fail_on_stream.get() == Some(next) {
        // Armed once so the resumed worker may upload the same part afterwards.
        self.fail_on_stream.set(None);
        return Err(ObjErr::Backend("injected mid-subcompaction drop".into()));
      }
    }
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

/// Prefix rows sized so `max_output_bytes` splits after the whole `z_anchor` group.
fn resumable_rows() -> Vec<FixtureRow> {
  let mut rows = Vec::with_capacity(23);
  for idx in 0..20_u32 {
    let mut val = vec![b'p'; 199];
    val.push(0x01);
    rows.push((format!("a{idx:04}").into_bytes(), ts_ms(700), val));
  }
  rows.extend(version_rows(&[&b"z_anchor"[..]]));
  rows.push((b"zz_tail".to_vec(), ts_ms(700), b"tail\x01".to_vec()));
  rows
}

#[test]
fn ul1_19_checkpoint_resume_keeps_the_user_key_group_across_the_part_boundary() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let obj = FailNthSstStreamObj::default();
    let scope = "ul1-19-checkpoint-resume";
    let bytes_in = build_mvcc_sst(FilterKeyDomain::UserKeyPrefix, 1, &resumable_rows())?;
    put_input(&obj, scope, SstId(1), &bytes_in).await?;
    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    assert_eq!(store.publish_mvcc_safe_point(ts_ms(500)).await?, ts_ms(500));
    let mut opts = plan_opts(SstId(1), 1, true);
    // Projected SST bytes: 4,824 at `z_anchor@400`, 4,866 at `zz_tail@700`.
    opts.max_output_bytes = 4_845;
    let job = store.plan_job_at_safe_point(opts, Some(ts_ms(100))).await?;

    // Worker 1 checkpoints part 1 after the whole z_anchor group then fails on part 2.
    obj.fail_on_stream.set(Some(2));
    let mut worker1 = worker(store.clone(), "w-ul1-19-crash", 20);
    let err = worker1
      .run_once(110)
      .await
      .err()
      .ok_or("expected part 2 failure")?;
    assert!(matches!(err, CompactErr::Unavailable(_)), "part 2: {err}");

    let ext = store
      .load_job_ext(job.id)
      .await?
      .ok_or("missing job metadata")?;
    let ckpt = ext.checkpoint.ok_or("missing part 1 checkpoint")?;
    assert_eq!(ckpt.flushed_output_sst_li, vec![SstId(20)]);
    assert_eq!(ckpt.processed_entry_cnt, 22);
    let resume_key = ckpt.resume_after_key.ok_or("missing resume_after_key")?;
    // The resume cursor advances past the whole user key group, including folded tail versions.
    assert_eq!(resume_key, encode_mvcc_key(b"z_anchor", ts_ms(50)));
    assert_eq!(store.reclaim_stale_jobs(2_000, 500).await?, vec![job.id]);

    let mut worker2 = worker(store.clone(), "w-ul1-19-resume", 30);
    let WorkerOutcome::Compacted { job_id, .. } = worker2.run_once(2_100).await? else {
      return Err("expected resumed compaction output".into());
    };
    assert_eq!(job_id, job.id);

    let state = store.load_state().await?;
    let done = state
      .job_li
      .iter()
      .find(|j| j.id == job.id)
      .ok_or("missing job")?;
    assert_eq!(done.state, CompactionJobState::Compacted);
    assert_eq!(done.output_sst_li.len(), 2);
    assert_eq!(done.output_sst_li[0], SstId(20));

    // Part 1 keeps the complete z_anchor chain, so part 2 only contains zz_tail.
    let part1_raw = obj.get(&sst_obj_key(scope, SstId(20))?).await?;
    let part1 = decode_sst(&part1_raw.data)?;
    assert_eq!(part1.len(), 22);
    assert_eq!(
      part1.last().map(|e| e.key.clone()),
      Some(encode_mvcc_key(b"z_anchor", ts_ms(80)))
    );
    assert!(part1.iter().all(|e| !e.key.starts_with(b"zz_tail")));

    let mut resumed = Vec::new();
    for &out_id in &done.output_sst_li {
      let raw = obj.get(&sst_obj_key(scope, out_id)?).await?;
      resumed.extend(decode_mvcc_sst(&raw.data)?);
    }
    assert_eq!(resumed.len(), 23);
    let tail = resumed
      .iter()
      .filter(|(user_key, ..)| user_key.as_str() == "zz_tail")
      .count();
    assert_eq!(tail, 1);
    let z_kept: Vec<DecodedMvccEntry> = resumed
      .into_iter()
      .filter(|(user_key, ..)| user_key.as_str() == "z_anchor")
      .collect();
    let want = mvc(&[("z_anchor", 400, b"v400\x01"), ("z_anchor", 80, b"v80\x01")]);
    assert_eq!(z_kept, want);
    Ok::<(), Box<dyn Error>>(())
  }))
}
