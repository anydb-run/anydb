#[path = "support/sst_decode.rs"]
mod sst_decode;

use std::{collections::BTreeMap, time::Instant};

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
) -> (Vec<u64>, Vec<CodecKind>, FilterKind) {
  let key = sst_obj_key(scope, out_id).unwrap();
  let meta = rt.block_on(Box::pin(obj.head(&key))).unwrap();
  let tail_off = meta.size_byte.saturating_sub(FOOTER_LEN as u64);
  let footer_raw = rt
    .block_on(Box::pin(obj.range_read(
      &key,
      RangeSpec {
        off: tail_off,
        len: FOOTER_LEN as u32,
      },
    )))
    .unwrap();
  let footer = SstFooter::decode(&footer_raw).unwrap();

  let filter_raw = rt
    .block_on(Box::pin(obj.range_read(
      &key,
      RangeSpec {
        off: footer.filter_off,
        len: footer.filter_len,
      },
    )))
    .unwrap();
  let filter = SstFilterRef::decode(&filter_raw).unwrap();
  let filter_kind = filter.kind();
  if !filter.is_omitted() {
    assert!(filter.may_contain(b"tier:00010"));
    assert!(!filter.may_contain_prefix(b"zzzz:"));
    let digest = filter
      .chunk_range_digest(0)
      .expect("chunk 0 range digest must exist");
    assert!(digest.contains_prefix(b"tier:"));
    assert!(!digest.contains_prefix(b"zzzz:"));
  }

  let index_raw = rt
    .block_on(Box::pin(obj.range_read(
      &key,
      RangeSpec {
        off: footer.index_off,
        len: footer.index_len,
      },
    )))
    .unwrap();
  let index = SstIndexRef::decode_checked(&index_raw).unwrap();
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
    let (_, handle) = idx_cur.entry().unwrap();
    let t0 = Instant::now();
    let blk_raw = rt
      .block_on(Box::pin(obj.range_read(
        &key,
        RangeSpec {
          off: handle.off,
          len: handle.len,
        },
      )))
      .unwrap();
    let elapsed_ns = u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX);
    block_read_ns.push(elapsed_ns);
    codecs.push(peek_block_codec(&blk_raw).unwrap());
    let blk = DataBlock::decode(&blk_raw).unwrap();
    let rows = blk.entry_li().unwrap();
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
  (block_read_ns, codecs, filter_kind)
}

#[test]
fn m03_tiered_disabled_hot_cold_32k_64k_metrics_and_byte_exact_range_reads() {
  let rt = Runtime::new().expect("create hio runtime");
  let obj = MemObjStore::default();
  let scope = "m03-tier";

  let mut oracle: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
  let rep_payload = b"compressible-tiered-block-payload-".repeat(12); // ~408 bytes per entry

  // Seed 2 large overlapping input SSTs (~480 KiB total uncompressed -> spans multiple 64 KiB blocks).
  for way in 1..=2_u64 {
    let mut b = SstBuilder::new(16 * 1024).with_level(0).unwrap();
    for i in 0..600_u32 {
      let k = format!("tier:{i:05}").into_bytes();
      let mut v = format!("w{way}-").into_bytes();
      v.extend_from_slice(&rep_payload);
      oracle.insert(k.clone(), v.clone());
      b.push(&k, EntryKind::Put, &v).unwrap();
    }
    let built = b.finish().unwrap();
    rt.block_on(Box::pin(obj.put(
      &sst_obj_key(scope, SstId(way)).unwrap(),
      &built.bytes,
      PutCond::if_absent(),
    )))
    .unwrap();
  }

  let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 100);
  let fence = CompactionManifestFence {
    compactor_epoch: Epoch(1),
    manifest_ver: 1,
    min_l0_ulid_ms: 100,
  };

  struct CaseResult {
    name: &'static str,
    encoded_bytes: usize,
    write_ns: u64,
    read_p50_ns: u64,
    read_p95_ns: u64,
  }
  let mut results = Vec::new();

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
      TierPolicy::default(),
      16 * 1024,
      SstId(11),
    ),
    (
      "mid-l1-bf8-lz4-16k",
      1_u8,
      TierPolicy::default(),
      16 * 1024,
      SstId(12),
    ),
    (
      "cold-l2-ribbon-mzstd-32k",
      2_u8,
      TierPolicy::default().with_cold_block_byte(32 * 1024),
      32 * 1024,
      SstId(13),
    ),
    (
      "cold-l3-ribbon-mzstd-64k",
      3_u8,
      TierPolicy::default().with_cold_block_byte(64 * 1024),
      64 * 1024,
      SstId(14),
    ),
  ];

  let mut worker = CompactionWorker::new(
    store.clone(),
    WorkerCfg {
      worker_id: "w-m03".into(),
      bottommost_level: 6,
      next_output_sst_id: 10,
    },
  );

  for (name, target_level, policy, blk_bytes, expected_id) in cases {
    let spec = policy.resolve(target_level);
    rt.block_on(Box::pin(store.plan_job_with_meta(PlanJobOpts {
      shard: ShardId::new(1),
      input_sst_li: vec![SstId(1), SstId(2)],
      target_level,
      fence,
      tier_spec: Some(spec),
      key_range: CompactionRange::full(),
      max_output_bytes: 0,
      can_drop_tombstones: false,
      input_level_li: vec![(0, SstId(1)), (0, SstId(2))],
      now_ms: 200,
    })))
    .unwrap();

    let t0 = Instant::now();
    let outcome = rt.block_on(Box::pin(worker.run_once(210))).unwrap();
    let write_ns = u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX);
    let WorkerOutcome::Compacted {
      output_sst_id,
      entry_cnt,
      ..
    } = outcome
    else {
      panic!("{name}: expected Compacted");
    };
    assert_eq!(output_sst_id, expected_id);
    assert_eq!(entry_cnt, oracle.len());

    let raw_obj = rt
      .block_on(Box::pin(
        obj.get(&sst_obj_key(scope, output_sst_id).unwrap()),
      ))
      .unwrap();
    let decoded = decode_sst(&raw_obj.data).unwrap();
    assert_eq!(decoded.len(), oracle.len());

    let (mut read_samples, codecs, filter_kind) =
      verify_cold_block_range_reads(&rt, &obj, scope, output_sst_id, blk_bytes, &oracle);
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
      1 => {
        assert_eq!(filter_kind, FilterKind::Bf8);
        assert!(codecs.contains(&CodecKind::Lz4Fast));
      }
      _ => {
        assert_eq!(filter_kind, FilterKind::Ribbon);
        assert!(codecs.contains(&CodecKind::MzstdFrame));
      }
    }

    results.push(CaseResult {
      name,
      encoded_bytes: raw_obj.data.len(),
      write_ns,
      read_p50_ns,
      read_p95_ns,
    });
  }

  let disabled = &results[0];
  let hot = &results[1];
  let cold32 = &results[3];
  let cold64 = &results[4];
  assert!(hot.encoded_bytes < disabled.encoded_bytes);
  assert!(cold32.encoded_bytes < disabled.encoded_bytes);
  assert!(cold64.encoded_bytes <= cold32.encoded_bytes);
  for r in &results {
    assert!(!r.name.is_empty());
    assert!(r.write_ns > 0);
    assert!(r.read_p50_ns <= r.read_p95_ns);
  }
}
