//! r2l1_09: UltraLogLog promotion, merge guards and SYS_STATS round-trip.

use core::{num::NonZeroUsize, ops::Range};
use std::{error, slice};

use anydb_base::ColId;
use anydb_plan::{
  Error,
  stats::{
    AnalyzeColumnResp, AnalyzeResp, Distribution, FORMAT_VERSION, MAGIC, NDV_EXACT_LIMIT,
    NdvSketch, TableSample, decode_analyze_resp, decode_analyze_resp_for, try_encode_sample,
    try_encode_sample_in,
  },
};
use anydb_spi_type::{KeyspaceId, RowKeyAad, row_frame_crc32};
use anyframe::{ANYFRAME_HDR_LEN, FrameSpec, INCOMPAT_CANONICAL_STRICT, encode_frame};
use equi_depth::Histogram;
use ihash::hash64;
use sampled_ndv::Sketch;

type TestResult = Result<(), Box<dyn error::Error>>;

fn hashed_range(range: Range<u64>) -> NdvSketch {
  let mut sketch = NdvSketch::default();
  for id in range {
    sketch.insert(hash64(&id.to_le_bytes()));
  }
  sketch
}

fn thinned_sample() -> Result<NdvSketch, Box<dyn error::Error>> {
  Ok(NdvSketch::Sample(Sketch::restore(3, [4_u64, 8, 12])?))
}

fn roundtrip_sketch(sketch: &NdvSketch) -> Result<NdvSketch, Box<dyn error::Error>> {
  let ndv = sketch.ndv();
  let column = AnalyzeColumnResp {
    column_id: 1,
    row_cnt: ndv,
    null_cnt: 0,
    ndv,
    histogram: None,
    sketch: Some(sketch.clone()),
    distribution: Distribution::None,
    mcv_li: Vec::new(),
  };
  let raw = try_encode_sample(1, ndv, slice::from_ref(&column))?;
  let mut columns = decode_analyze_resp(&raw)?.column_li;
  if columns.len() != 1 {
    return Err("expected one decoded column".into());
  }
  columns
    .remove(0)
    .sketch
    .ok_or_else(|| "missing decoded sketch".into())
}

#[test]
fn ndv_sketch_keeps_small_samples_exact_and_promotes_high_cardinality() {
  let small = hashed_range(0..NDV_EXACT_LIMIT as u64);
  assert!(matches!(&small, NdvSketch::Sample(_)));
  assert_eq!(small.ndv(), NDV_EXACT_LIMIT as u64);

  let high = hashed_range(0..4_000);
  assert!(matches!(&high, NdvSketch::Ultra(_)));
  assert!(
    high.ndv().abs_diff(4_000) <= 800,
    "expected NDV near 4000, got {}",
    high.ndv()
  );
}

#[test]
fn ndv_sketch_merge_stays_exact_small_and_promotes_large() -> TestResult {
  let mut left = hashed_range(0..100);
  let right = hashed_range(50..150);
  left.merge(&right)?;
  assert!(matches!(&left, NdvSketch::Sample(_)));
  assert_eq!(left.ndv(), 150);

  let mut left = hashed_range(0..400);
  let right = hashed_range(300..700);
  left.merge(&right)?;
  assert!(matches!(&left, NdvSketch::Ultra(_)));
  assert!(
    left.ndv().abs_diff(700) <= 200,
    "expected NDV near 700, got {}",
    left.ndv()
  );

  let mut left = hashed_range(0..100);
  let right = hashed_range(100..3_000);
  left.merge(&right)?;
  assert!(matches!(&left, NdvSketch::Ultra(_)));
  assert!(
    left.ndv().abs_diff(3_000) <= 600,
    "expected NDV near 3000, got {}",
    left.ndv()
  );
  Ok(())
}

#[test]
fn ndv_sketch_merge_promotes_on_deduplicated_union() -> TestResult {
  // Identical 257 hashes on both sides stay an exact 257-value sample.
  let left = hashed_range(0..257);
  let right = hashed_range(0..257);
  let mut merged = left.clone();
  merged.merge(&right)?;
  assert!(matches!(&merged, NdvSketch::Sample(_)));
  assert_eq!(merged.ndv(), 257);
  assert_eq!(roundtrip_sketch(&merged)?, merged);
  let mut swapped = right.clone();
  swapped.merge(&left)?;
  assert_eq!(swapped, merged);

  // A union of exactly NDV_EXACT_LIMIT distinct hashes stays exact.
  let left = hashed_range(0..300);
  let right = hashed_range(212..NDV_EXACT_LIMIT as u64);
  let mut merged = left.clone();
  merged.merge(&right)?;
  assert!(matches!(&merged, NdvSketch::Sample(_)));
  assert_eq!(merged.ndv(), NDV_EXACT_LIMIT as u64);
  assert_eq!(roundtrip_sketch(&merged)?, merged);
  let mut swapped = right.clone();
  swapped.merge(&left)?;
  assert_eq!(swapped, merged);

  // One further distinct hash promotes on the deduplicated union.
  let right = hashed_range(212..NDV_EXACT_LIMIT as u64 + 1);
  let expected = hashed_range(0..NDV_EXACT_LIMIT as u64 + 1);
  assert!(matches!(&expected, NdvSketch::Ultra(_)));
  let mut merged = left.clone();
  merged.merge(&right)?;
  assert!(matches!(&merged, NdvSketch::Ultra(_)));
  assert_eq!(merged, expected);
  let mut swapped = right.clone();
  swapped.merge(&left)?;
  assert_eq!(swapped, expected);

  // Two disjoint full samples promote only once the union crosses the limit,
  // so neither side is thinned before promotion.
  let left = hashed_range(0..NDV_EXACT_LIMIT as u64);
  let right = hashed_range(NDV_EXACT_LIMIT as u64..2 * NDV_EXACT_LIMIT as u64);
  let expected = hashed_range(0..2 * NDV_EXACT_LIMIT as u64);
  assert!(matches!(&expected, NdvSketch::Ultra(_)));
  let mut merged = left.clone();
  merged.merge(&right)?;
  assert!(matches!(&merged, NdvSketch::Ultra(_)));
  assert_eq!(merged, expected);
  let mut swapped = right.clone();
  swapped.merge(&left)?;
  assert_eq!(swapped, expected);
  Ok(())
}

#[test]
fn ndv_sketch_rejects_thinned_sample_merge_into_ultra() -> TestResult {
  let sample = thinned_sample()?;
  let ultra = hashed_range(0..2_000);
  assert!(matches!(&ultra, NdvSketch::Ultra(_)));

  let mut left = sample.clone();
  assert!(matches!(
    left.merge(&ultra),
    Err(Error::InvalidPlan(
      "thinned distinct sample cannot merge into ultra loglog"
    ))
  ));

  let mut right = ultra;
  assert!(matches!(
    right.merge(&sample),
    Err(Error::InvalidPlan(
      "thinned distinct sample cannot merge into ultra loglog"
    ))
  ));
  Ok(())
}

#[test]
fn stats_roundtrip_preserves_sample_and_ultra_sketches() -> TestResult {
  let sample = hashed_range(0..8);
  let sample_ndv = sample.ndv();
  let ultra = hashed_range(0..2_000);
  let ultra_ndv = ultra.ndv();
  let histogram = Histogram::from_sorted(
    &[1.0, 2.0, 3.0, 4.0],
    NonZeroUsize::new(2).ok_or("bucket count must be non-zero")?,
  );
  let resp = AnalyzeResp {
    table_id: 7,
    row_cnt: 2_000,
    column_li: vec![
      AnalyzeColumnResp {
        column_id: 1,
        row_cnt: 2_000,
        null_cnt: 0,
        ndv: sample_ndv,
        histogram: None,
        sketch: Some(sample),
        distribution: Distribution::None,
        mcv_li: Vec::new(),
      },
      AnalyzeColumnResp {
        column_id: 2,
        row_cnt: 2_000,
        null_cnt: 0,
        ndv: ultra_ndv,
        histogram: Some(histogram),
        sketch: Some(ultra),
        distribution: Distribution::None,
        mcv_li: Vec::new(),
      },
    ],
  };

  let raw = try_encode_sample(resp.table_id, resp.row_cnt, &resp.column_li)?;
  assert_eq!(decode_analyze_resp(&raw)?, resp);
  assert_eq!(TableSample::decode(&raw)?.column_cnt(), 2);
  Ok(())
}

#[test]
fn decode_rejects_previous_stats_format_version_incompat_and_bad_crc() -> TestResult {
  let base = try_encode_sample(1, 0, &[])?;
  assert_eq!(&base[..4], MAGIC);
  assert_eq!(u16::from_le_bytes([base[4], base[5]]), FORMAT_VERSION);
  let legacy = encode_frame(
    FrameSpec::raw(*MAGIC, FORMAT_VERSION - 1),
    &base[ANYFRAME_HDR_LEN..],
  )?;
  assert!(matches!(
    decode_analyze_resp(&legacy),
    Err(Error::InvalidPlan("unsupported SYS_STATS format"))
  ));

  // Corrupting header CRC fails immediately.
  let mut bad_hdr = try_encode_sample(1, 0, &[])?;
  bad_hdr[23] ^= 0x01;
  assert!(matches!(
    decode_analyze_resp(&bad_hdr),
    Err(Error::InvalidPlan("corrupt SYS_STATS header checksum"))
  ));

  // Valid header CRC with unknown incompat_flags fails closed.
  let mut incompat_spec = FrameSpec::raw(*MAGIC, FORMAT_VERSION);
  incompat_spec.incompat_flags = INCOMPAT_CANONICAL_STRICT;
  let bad_incompat = encode_frame(incompat_spec, &base[ANYFRAME_HDR_LEN..])?;
  assert!(matches!(
    decode_analyze_resp(&bad_incompat),
    Err(Error::InvalidPlan("unsupported SYS_STATS incompat flags"))
  ));

  // Corrupting payload fails body CRC check.
  let mut bad_body = try_encode_sample(1, 0, &[])?;
  let last = bad_body.len() - 1;
  bad_body[last] ^= 0x01;
  assert!(matches!(
    decode_analyze_resp(&bad_body),
    Err(Error::InvalidPlan("corrupt SYS_STATS payload checksum"))
  ));
  Ok(())
}

#[test]
fn gv10_16_and_gv10_17_aad_binding_uniqueness_and_non_restore_sketch_checks() -> TestResult {
  let ks1 = KeyspaceId::new(11)?;
  let ks2 = KeyspaceId::new(22)?;
  let col = AnalyzeColumnResp {
    column_id: 1,
    row_cnt: 10,
    null_cnt: 0,
    ndv: 2,
    histogram: None,
    sketch: Some(hashed_range(0..4)),
    distribution: Distribution::None,
    mcv_li: vec![(b"a".to_vec(), 5), (b"b".to_vec(), 3)],
  };
  let bound = try_encode_sample_in(ks1, 77, 10, slice::from_ref(&col))?;
  assert_eq!(decode_analyze_resp_for(ks1, 77, &bound)?.table_id, 77);
  assert_eq!(TableSample::decode_for(ks1, 77, &bound)?.column_cnt(), 1);
  assert!(decode_analyze_resp_for(ks1, 88, &bound).is_err());
  assert!(decode_analyze_resp_for(ks2, 77, &bound).is_err());
  assert!(TableSample::decode_for(ks1, 88, &bound).is_err());
  assert!(TableSample::decode_for(ks2, 77, &bound).is_err());

  // Corrupting hdr_crc or payload_crc on bound frames fails closed.
  let mut bad_bound_hdr = bound.clone();
  bad_bound_hdr[23] ^= 0x01;
  assert!(decode_analyze_resp_for(ks1, 77, &bad_bound_hdr).is_err());
  assert!(TableSample::decode_for(ks1, 77, &bad_bound_hdr).is_err());
  let mut bad_bound_crc = bound.clone();
  bad_bound_crc[16] ^= 0x01;
  assert!(decode_analyze_resp_for(ks1, 77, &bad_bound_crc).is_err());
  assert!(TableSample::decode_for(ks1, 77, &bad_bound_crc).is_err());

  // Column merge_column_for enforces both keyspace and physical table AAD.
  let mut col2 = col.clone();
  col2.column_id = 2;
  let col2_ks1 = try_encode_sample_in(ks1, 77, 10, slice::from_ref(&col2))?;
  let col2_ks2 = try_encode_sample_in(ks2, 77, 10, slice::from_ref(&col2))?;
  let col2_other_tbl = try_encode_sample_in(ks1, 88, 10, slice::from_ref(&col2))?;
  let mut sample = TableSample::decode_for(ks1, 77, &bound)?;
  assert!(
    sample
      .merge_column_for(ks2, ColId::new(2), &col2_ks1)
      .is_err()
  );
  assert!(
    sample
      .merge_column_for(ks1, ColId::new(2), &col2_ks2)
      .is_err()
  );
  assert!(
    sample
      .merge_column_for(ks1, ColId::new(2), &col2_other_tbl)
      .is_err()
  );
  sample.merge_column_for(ks1, ColId::new(2), &col2_ks1)?;
  assert_eq!(sample.column_cnt(), 2);

  // Duplicate mcv_li keys must fail decoding.
  let mut dup_mcv = col.clone();
  dup_mcv.mcv_li = vec![(b"dup".to_vec(), 2), (b"dup".to_vec(), 2)];
  let dup_mcv_raw = try_encode_sample(1, 10, &[dup_mcv])?;
  assert!(decode_analyze_resp(&dup_mcv_raw).is_err());
  assert!(TableSample::decode(&dup_mcv_raw).is_err());

  // Negative or duplicate column_id must fail decode_analyze_resp too.
  let mut neg_col = col.clone();
  neg_col.column_id = -1;
  let neg_raw = try_encode_sample(1, 10, &[neg_col])?;
  assert!(decode_analyze_resp(&neg_raw).is_err());

  let dup_col_raw = try_encode_sample(1, 10, &[col.clone(), col.clone()])?;
  assert!(decode_analyze_resp(&dup_col_raw).is_err());

  // Non-restore path (TableSample::decode) must still validate Sketch structure.
  let bad_sketch_col = AnalyzeColumnResp {
    column_id: 1,
    row_cnt: 10,
    null_cnt: 0,
    ndv: 2,
    histogram: None,
    sketch: Some(thinned_sample()?),
    distribution: Distribution::None,
    mcv_li: Vec::new(),
  };
  let bad_sketch_raw = try_encode_sample(1, 10, &[bad_sketch_col])?;
  assert_eq!(TableSample::decode(&bad_sketch_raw)?.column_cnt(), 1);
  // Flip reserved header byte inside serialized UltraLogLog sketch and re-pack frame+AAD.
  let mut ultra_col = col;
  let ultra_sketch = hashed_range(0..600);
  let NdvSketch::Ultra(ref u) = ultra_sketch else {
    return Err("expected UltraLogLog sketch".into());
  };
  let magic = u.to_bytes()[..4].to_vec();
  ultra_col.sketch = Some(ultra_sketch);
  let ultra_raw = try_encode_sample(1, 600, &[ultra_col])?;
  let mut body = ultra_raw[ANYFRAME_HDR_LEN..].to_vec();
  if let Some(pos) = body.windows(4).position(|w| w == magic.as_slice()) {
    body[pos + 5] = 0xFF;
    let tag_pos = body.len() - 4;
    let table_bytes = 1_i64.to_le_bytes();
    let aad = RowKeyAad::new(KeyspaceId::DEFAULT, &table_bytes);
    let aad_crc = row_frame_crc32(&body, tag_pos, aad).map_err(|err| format!("{err:?}"))?;
    body[tag_pos..].copy_from_slice(&aad_crc.to_le_bytes());
    let forged = encode_frame(FrameSpec::raw(*MAGIC, FORMAT_VERSION), &body)?;
    assert!(
      TableSample::decode(&forged).is_err(),
      "non-restore TableSample::decode must reject corrupt UltraLogLog sketch"
    );
  } else {
    return Err("failed to locate UltraLogLog header in test".into());
  }
  Ok(())
}
