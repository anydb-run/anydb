//! r2l1_09: UltraLogLog promotion, merge guards and SYS_STATS round-trip.

use core::{num::NonZeroUsize, ops::Range};
use std::{error, slice};

use anydb_plan::{
  Error,
  stats::{
    AnalyzeColumnResp, AnalyzeResp, Distribution, FORMAT_VERSION, MAGIC, NDV_EXACT_LIMIT,
    NdvSketch, TableSample, decode_analyze_resp, try_encode_sample,
  },
};
use anydb_spi_type::{KeyspaceId, RowKeyAad, row_frame_crc32};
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
  let mut legacy = try_encode_sample(1, 0, &[])?;
  assert_eq!(&legacy[..4], MAGIC);
  assert_eq!(u16::from_le_bytes([legacy[4], legacy[5]]), FORMAT_VERSION);
  legacy[4..6].copy_from_slice(&(FORMAT_VERSION - 1).to_le_bytes());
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
  let mut bad_incompat = try_encode_sample(1, 0, &[])?;
  bad_incompat[8..10].copy_from_slice(&1_u16.to_le_bytes());
  let aad = RowKeyAad::new(KeyspaceId::DEFAULT, b"");
  let hdr_crc = row_frame_crc32(&bad_incompat[..24], 20, aad).expect("crc");
  bad_incompat[20..24].copy_from_slice(&hdr_crc.to_le_bytes());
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
