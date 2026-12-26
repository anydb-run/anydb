//! Regression tests for SY1_11 MVCC safe-point version folding and tombstone reclamation.

#[path = "support/sst_decode.rs"]
mod sst_decode;

use std::error::Error;

use anydb_kv_compact_sched::{CompactionScheduler, LevelSnapshot, SchedPolicy, SstMeta};
use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{CompactionWorker, WorkerCfg, WorkerOutcome, sst_obj_key};
use anydb_kv_format::{EntryKind, MIN_BLOCK_SIZE, SstBuilder};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactionManifestFence, SstId};
use anydb_spi_obj::{ObjStore, PutCond};
use anydb_spi_type::{Epoch, ShardId, TSO_LOGICAL_BIT, tso_to_hlc_u64};
use hio::Runtime;
use sst_decode::decode_sst;

type TestResult = Result<(), Box<dyn Error>>;

fn encode_mvcc_key(user_key: &[u8], ts: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  let hlc = tso_to_hlc_u64(ts);
  out.extend_from_slice(&(!hlc.physical_ms).to_be_bytes());
  out.extend_from_slice(&(!hlc.logical).to_be_bytes());
  out.push(0x01);
  out
}

const fn ts_ms(ms: u64) -> u64 {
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

fn build_fixture_sst() -> Result<FixtureSst, Box<dyn Error>> {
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

  let mut builder = SstBuilder::new(MIN_BLOCK_SIZE).with_level(1)?;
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
  rt.block_on(async {
    let scope = "shard/73";
    let obj = MemObjStore::new();
    let (bytes_in, min_k, max_k) = build_fixture_sst()?;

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
    let decoded = decode_sst(&out_raw.data)?;
    let mut got = Vec::with_capacity(decoded.len());
    for entry in &decoded {
      let (user, ms) = decode_mvcc_key(&entry.key)?;
      got.push((
        String::from_utf8(user)?,
        ms,
        entry.value.clone().ok_or("unexpected raw tombstone")?,
      ));
    }

    let expected = vec![
      ("alpha".to_owned(), 700, b"v700\x01".to_vec()),
      ("alpha".to_owned(), 500, b"v500\x01".to_vec()),
      ("beta".to_owned(), 600, b"v600\x01".to_vec()),
      ("beta".to_owned(), 450, b"v450\x01".to_vec()),
      ("epsilon".to_owned(), 600, vec![0]),
      ("epsilon".to_owned(), 400, b"keep_for_550\x01".to_vec()),
    ];
    assert_eq!(got, expected);
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn sy1_11_mvcc_non_bottommost_preserves_tombstones_and_all_versions() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let scope = "shard/74";
    let obj = MemObjStore::new();
    let (bytes_in, min_k, max_k) = build_fixture_sst()?;

    obj
      .put(
        &sst_obj_key(scope, SstId(12))?,
        &bytes_in,
        PutCond::if_absent(),
      )
      .await?;

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
    store.publish_mvcc_safe_point(ts_ms(500)).await?;
    store
      .plan_job_with_meta(PlanJobOpts {
        shard: ShardId::new(74),
        input_sst_li: vec![SstId(12)],
        target_level: 2,
        fence: CompactionManifestFence {
          compactor_epoch: Epoch(1),
          manifest_ver: 100,
          min_l0_ulid_ms: 100,
        },
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(1, SstId(12))],
        now_ms: 100,
      })
      .await?;
    let _ = (min_k, max_k);

    let mut worker = CompactionWorker::new(
      store,
      WorkerCfg {
        worker_id: "w-sy1-11-preserve".into(),
        bottommost_level: 2,
        next_output_sst_id: 212,
      },
    );
    let WorkerOutcome::Compacted { output_sst_id, .. } = worker.run_once(200).await? else {
      return Err("expected compacted output SST".into());
    };
    let out_raw = obj.get(&sst_obj_key(scope, output_sst_id)?).await?;
    let decoded = decode_sst(&out_raw.data)?;
    assert_eq!(decoded.len(), 13);
    Ok::<(), Box<dyn Error>>(())
  })
}
