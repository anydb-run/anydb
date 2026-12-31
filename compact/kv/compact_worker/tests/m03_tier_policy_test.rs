//! Independent M03 tier-policy quantification and cold-block range-read validation.
//!
//! Compares encoded SST byte sizes and read/write latencies across disabled compression,
//! hot-tier light compression, and cold-tier high compression, and verifies byte-exact
//! range reconstruction for 32 KiB and 64 KiB cold blocks.

#[path = "support/sst_decode.rs"]
mod sst_decode;

use std::{collections::BTreeMap, error::Error, time::Instant};

use anydb_kv_compact_sched::TierPolicy;
use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{CompactionWorker, WorkerCfg, WorkerOutcome, sst_obj_key};
use anydb_kv_format::{
  CodecKind, DataBlock, EntryKind, FOOTER_LEN, FilterKind, SstBuilder, SstFilterRef, SstFooter,
  SstIndexRef, peek_block_codec,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactionManifestFence, SstId};
use anydb_spi_obj::{ObjStore, PutCond, RangeSpec};
use anydb_spi_type::{Epoch, ShardId};
use hio::Runtime;
use sst_decode::decode_sst;

type TestResult<T> = Result<T, Box<dyn Error>>;

struct CaseMetrics {
  name: &'static str,
  encoded_bytes: usize,
  write_ns: u64,
  read_p50_ns: u64,
  read_p95_ns: u64,
}

fn quantile_ns(samples: &mut [u64], num: usize, den: usize) -> u64 {
  samples.sort_unstable();
  if samples.is_empty() {
    return 0;
  }
  let idx = ((samples.len() - 1) * num) / den;
  samples[idx]
}

fn verify_cold_block_range_reads(
  rt: &Runtime,
  obj: &MemObjStore,
  scope: &str,
  out_id: SstId,
  expected_block_min_bytes: usize,
  oracle: &BTreeMap<Vec<u8>, Vec<u8>>,
) -> TestResult<(Vec<u64>, Vec<CodecKind>, FilterKind)> {
  let key = sst_obj_key(scope, out_id)?;
  let meta = rt.block_on(Box::pin(obj.head(&key)))?;
  let tail_off = meta.size_byte.saturating_sub(FOOTER_LEN as u64);
  let footer_raw = rt.block_on(Box::pin(obj.range_read(
    &key,
    RangeSpec {
      off: tail_off,
      len: u32::try_from(FOOTER_LEN)?,
    },
  )))?;
  let footer = SstFooter::decode(&footer_raw)?;

  let filter_raw = rt.block_on(Box::pin(obj.range_read(
    &key,
    RangeSpec {
      off: footer.filter_off,
      len: footer.filter_len,
    },
  )))?;
  let filter = SstFilterRef::decode(&filter_raw)?;
  let filter_kind = filter.kind();
  if !filter.is_omitted() {
    assert!(filter.may_contain(b"tier:00010"));
    assert!(!filter.may_contain_prefix(b"zzzz:"));
    let digest = filter
      .chunk_range_digest(0)
      .ok_or("chunk 0 range digest must exist")?;
    assert!(digest.contains_prefix(b"tier:"));
    assert!(!digest.contains_prefix(b"zzzz:"));
  }

  let index_raw = rt.block_on(Box::pin(obj.range_read(
    &key,
    RangeSpec {
      off: footer.index_off,
      len: footer.index_len,
    },
  )))?;
  let index = SstIndexRef::decode_checked(&index_raw)?;
  assert!(
    index.block_cnt() >= 2,
    "expected multiple blocks for range-read check"
  );

  let mut block_read_ns = Vec::with_capacity(index.block_cnt());
  let mut codecs = Vec::with_capacity(index.block_cnt());
  let mut reconstructed = Vec::with_capacity(oracle.len());

  let mut idx_cur = index.cursor();
  let mut idx = 0_usize;
  while idx_cur.valid() {
    let (_, handle) = idx_cur.entry()?;
    let t0 = Instant::now();
    let blk_raw = rt.block_on(Box::pin(obj.range_read(
      &key,
      RangeSpec {
        off: handle.off,
        len: handle.len,
      },
    )))?;
    block_read_ns.push(u64::try_from(t0.elapsed().as_nanos())?);
    codecs.push(peek_block_codec(&blk_raw)?);
    let blk = DataBlock::decode(&blk_raw)?;
    let rows = blk.entry_li()?;
    if idx + 1 < index.block_cnt() {
      let approx_raw: usize = rows.iter().map(|r| r.key.len() + r.val.len()).sum();
      assert!(approx_raw >= expected_block_min_bytes / 2);
    }
    for row in rows {
      assert_eq!(row.kind, EntryKind::Put);
      reconstructed.push((row.key, row.val));
    }
    idx += 1;
    if !idx_cur.advance() {
      break;
    }
  }

  type KvPair = (Vec<u8>, Vec<u8>);
  let expected_rows: Vec<KvPair> = oracle.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
  assert_eq!(reconstructed, expected_rows);
  Ok((block_read_ns, codecs, filter_kind))
}

#[test]
fn m03_tier_policy_quantifies_disabled_hot_cold_and_cold_block_range_reads() -> TestResult<()> {
  let rt = Runtime::new()?;
  let obj = MemObjStore::default();
  let scope = "m03-tier-policy";
  let rep_payload = b"compressible-tier-policy-payload-".repeat(12);

  let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
  for way in 1..=2_u64 {
    let mut builder = SstBuilder::new(16 * 1024).with_level(0)?;
    for i in 0..600_u32 {
      let key = format!("tier:{i:05}").into_bytes();
      let mut val = format!("w{way}-").into_bytes();
      val.extend_from_slice(&rep_payload);
      oracle.insert(key.clone(), val.clone());
      builder.push(&key, EntryKind::Put, &val)?;
    }
    let built = builder.finish()?;
    let key = sst_obj_key(scope, SstId(way))?;
    rt.block_on(Box::pin(obj.put(&key, &built.bytes, PutCond::if_absent())))?;
  }

  let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
  let fence = CompactionManifestFence {
    compactor_epoch: Epoch(1),
    manifest_ver: 1,
    min_l0_ulid_ms: 100,
  };

  let default_policy = TierPolicy::default();
  let cases = [
    (
      "disabled-raw-32k",
      5_u8,
      TierPolicy::disabled(32 * 1024),
      32 * 1024,
      SstId(10),
    ),
    (
      "hot-l0-bloom-lz4-16k",
      0_u8,
      default_policy,
      16 * 1024,
      SstId(11),
    ),
    (
      "cold-l2-ribbon-mzstd-32k",
      2_u8,
      default_policy.with_cold_block_byte(32 * 1024),
      32 * 1024,
      SstId(12),
    ),
    (
      "cold-l3-ribbon-mzstd-64k",
      3_u8,
      default_policy.with_cold_block_byte(64 * 1024),
      64 * 1024,
      SstId(13),
    ),
  ];

  let mut worker = CompactionWorker::new(
    store.clone(),
    WorkerCfg {
      worker_id: "w-m03-policy".into(),
      bottommost_level: 6,
      next_output_sst_id: 10,
    },
  );

  let mut results = Vec::with_capacity(cases.len());
  for (name, target_level, policy, block_bytes, expected_id) in cases {
    let tier_spec = policy.resolve(target_level);
    rt.block_on(Box::pin(store.plan_job_with_meta(PlanJobOpts {
      shard: ShardId::new(1),
      input_sst_li: vec![SstId(1), SstId(2)],
      target_level,
      fence,
      tier_spec: Some(tier_spec),
      key_range: CompactionRange::full(),
      max_output_bytes: 0,
      can_drop_tombstones: false,
      input_level_li: vec![(0, SstId(1)), (0, SstId(2))],
      now_ms: 200,
    })))?;

    let t0 = Instant::now();
    let outcome = rt.block_on(Box::pin(worker.run_once(210)))?;
    let write_ns = u64::try_from(t0.elapsed().as_nanos())?;
    let WorkerOutcome::Compacted {
      output_sst_id,
      entry_cnt,
      ..
    } = outcome
    else {
      return Err(format!("{name}: expected Compacted outcome").into());
    };
    assert_eq!(output_sst_id, expected_id);
    assert_eq!(entry_cnt, oracle.len());

    let key = sst_obj_key(scope, output_sst_id)?;
    let raw_obj = rt.block_on(Box::pin(obj.get(&key)))?;
    let decoded = decode_sst(&raw_obj.data)?;
    assert_eq!(decoded.len(), oracle.len());

    let (mut read_samples, codecs, filter_kind) =
      verify_cold_block_range_reads(&rt, &obj, scope, output_sst_id, block_bytes, &oracle)?;
    let read_p50_ns = quantile_ns(&mut read_samples, 50, 100);
    let read_p95_ns = quantile_ns(&mut read_samples, 95, 100);

    match target_level {
      5 => {
        assert_eq!(filter_kind, FilterKind::Empty);
        assert!(codecs.iter().all(|c| *c == CodecKind::Raw));
      }
      0 => {
        assert_eq!(filter_kind, FilterKind::FastLocalBloom);
        assert!(codecs.contains(&CodecKind::Lz4Fast));
      }
      _ => {
        assert_eq!(filter_kind, FilterKind::Ribbon);
        assert!(codecs.contains(&CodecKind::MzstdFrame));
      }
    }

    results.push(CaseMetrics {
      name,
      encoded_bytes: raw_obj.data.len(),
      write_ns,
      read_p50_ns,
      read_p95_ns,
    });
  }

  for case in &results {
    eprintln!(
      "m03-tier-policy {}: encoded_bytes={} write_ns={} read_p50_ns={} read_p95_ns={}",
      case.name, case.encoded_bytes, case.write_ns, case.read_p50_ns, case.read_p95_ns
    );
  }

  let disabled = &results[0];
  let hot = &results[1];
  let cold32 = &results[2];
  let cold64 = &results[3];
  assert!(hot.encoded_bytes < disabled.encoded_bytes);
  assert!(cold32.encoded_bytes < disabled.encoded_bytes);
  assert!(cold64.encoded_bytes < disabled.encoded_bytes);
  for case in &results {
    assert!(case.read_p50_ns <= case.read_p95_ns);
  }
  Ok(())
}
