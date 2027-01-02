//! Analyze response merging, adaptive NDV estimation, and serialization.

use core::{
  num::{NonZeroU32, NonZeroUsize},
  ops::Range,
};
use std::error::Error;

use anydb_base::ColId;
use anydb_exec::merge_analyze_responses;
use anydb_plan::{
  opt::AnalyzePlan,
  stats::{AnalyzeColumnResp, AnalyzeResp, NdvSketch, decode_analyze_resp, try_encode_sample},
};
use crc32c_simd::crc32c;
use equi_depth::Histogram;
use ihash::hash64;
use sampled_ndv::Sketch;

type TestResult = Result<(), Box<dyn Error>>;

fn col_resp(
  column_id: i64,
  count: u64,
  mask: u64,
  hashset_li: &[u64],
  mcv: &[(&str, u64)],
  histogram: Option<Histogram>,
) -> AnalyzeColumnResp {
  let sketch = Sketch::restore(mask, hashset_li.iter().copied()).unwrap();
  let ndv = sketch.ndv();
  AnalyzeColumnResp {
    column_id,
    row_cnt: count,
    null_cnt: 0,
    ndv,
    histogram,
    sketch: Some(NdvSketch::Sample(sketch)),
    distribution: Default::default(),
    mcv_li: mcv
      .iter()
      .map(|(text, cnt)| (text.as_bytes().to_vec(), *cnt))
      .collect(),
  }
}

fn index_resp(
  count: u64,
  mask: u64,
  hashset_li: &[u64],
  mcv: &[(&str, u64)],
  lower: f64,
  bound: f64,
) -> AnalyzeResp {
  AnalyzeResp {
    table_id: 1024,
    row_cnt: count,
    column_li: vec![col_resp(
      2,
      count,
      mask,
      hashset_li,
      mcv,
      Some(Histogram::restore(lower, vec![(bound, count)]).unwrap()),
    )],
  }
}

#[test]
fn round_trip_preserves_minimum_hashes_and_binary_keys() -> TestResult {
  let mut payload = index_resp(10, 3, &[4, 8], &[], -5.0, 7.0);
  payload.column_li[0].mcv_li.push((vec![0xff, 0, 1], 4));
  let mut bytes = try_encode_sample(payload.table_id, payload.row_cnt, &payload.column_li)?;
  for n in 0..bytes.len() {
    assert!(matches!(
      decode_analyze_resp(&bytes[..n]),
      Err(anydb_plan::Error::InvalidPlan(_))
    ));
  }
  assert_eq!(decode_analyze_resp(&bytes)?, payload);
  bytes.push(0);
  assert!(matches!(
    decode_analyze_resp(&bytes),
    Err(anydb_plan::Error::InvalidPlan("trailing SYS_STATS bytes"))
  ));
  Ok(())
}

#[test]
fn wrong_schema_or_partial_sketch_fails() {
  let plan = AnalyzePlan::index(1024, 1, vec![ColId::new(2)], NonZeroU32::new(100).unwrap());
  let a = index_resp(4, 0, &[1], &[], 1., 2.);
  let mut b = a.clone();
  b.column_li[0].column_id = 3;
  assert!(matches!(
    merge_analyze_responses(&plan, vec![a.clone(), b]),
    Err(anydb_exec::Error::Analyze("inconsistent partition column"))
  ));
  let mut b = a.clone();
  b.column_li[0].sketch = None;
  assert!(matches!(
    merge_analyze_responses(&plan, vec![a, b]),
    Err(anydb_exec::Error::Analyze("inconsistent partition sketch"))
  ));
}

#[test]
fn candidates_survive_until_last_partition() -> TestResult {
  let plan = AnalyzePlan::index(1024, 1, vec![ColId::new(2)], NonZeroU32::new(100).unwrap());
  let a = index_resp(
    80,
    0,
    &[1],
    &[
      ("a", 10),
      ("b", 10),
      ("c", 10),
      ("d", 10),
      ("e", 10),
      ("f", 10),
      ("g", 10),
      ("h", 10),
    ],
    1.,
    2.,
  );
  let b = index_resp(9, 0, &[2], &[("later", 9)], 1., 2.);
  let merged = merge_analyze_responses(&plan, vec![a, b.clone(), b])?;
  assert_eq!(merged.column_li[0].mcv_li[0], (b"later".to_vec(), 18));
  Ok(())
}

#[test]
fn responses_merge_histograms_and_heavy_hitters() -> TestResult {
  let plan = AnalyzePlan::index(1024, 1, vec![ColId::new(2)], NonZeroU32::new(100).unwrap());
  let resp_li = vec![
    index_resp(10, 0, &[10, 20, 30], &[("x", 3), ("y", 1)], 5.0, 5.0),
    index_resp(20, 0b1, &[20, 40, 60], &[("x", 4), ("z", 2)], 9.0, 9.0),
  ];
  let resp = merge_analyze_responses(&plan, resp_li)?;
  assert_eq!(resp.row_cnt, 30);
  let column = &resp.column_li[0];
  assert_eq!(column.row_cnt, 30);
  let histogram = column.histogram.as_ref().ok_or("missing histogram")?;
  assert_eq!(histogram.bucket_li().len(), 2);
  assert_eq!(histogram.bucket_li()[0].0, 5.0);
  assert_eq!(histogram.bucket_li()[1].0, 9.0);
  assert_eq!(histogram.total(), 30);
  assert_eq!(column.mcv_li[0], (b"x".to_vec(), 7));
  let sketch = column.sketch.as_ref().ok_or("missing sketch")?;
  // Mask advances to 0b1, retaining even hashes {10, 20, 30, 40, 60} => 5 * 2 = 10.
  assert_eq!(sketch.ndv(), 10);
  assert_eq!(column.ndv, 10);
  Ok(())
}

#[test]
fn column_sketch_sets_a_non_zero_ndv() -> TestResult {
  let plan = AnalyzePlan::column(1024, vec![ColId::new(2)], NonZeroU32::new(100).unwrap());
  let resp = merge_analyze_responses(
    &plan,
    vec![AnalyzeResp {
      table_id: 1024,
      row_cnt: 8,
      column_li: vec![col_resp(2, 8, 0b11, &[0, 4], &[("a", 8)], None)],
    }],
  )?;
  assert_eq!(resp.column_li[0].row_cnt, 8);
  assert_eq!(resp.column_li[0].ndv, 8);
  assert_eq!(resp.column_li[0].mcv_li[0].0, b"a");
  Ok(())
}

#[test]
fn column_responses_merge_histograms_and_ndv_across_partitions() -> TestResult {
  let plan = AnalyzePlan::column(
    1024,
    vec![ColId::new(1), ColId::new(2)],
    NonZeroU32::new(100).unwrap(),
  );
  let part_a = AnalyzeResp {
    table_id: 1024,
    row_cnt: 8,
    column_li: vec![
      AnalyzeColumnResp {
        column_id: 1,
        row_cnt: 8,
        null_cnt: 0,
        ndv: 8,
        histogram: Some(Histogram::restore(1.0, vec![(7.0, 8)]).unwrap()),
        sketch: Some(NdvSketch::Sample(Sketch::restore(0, 0..8).unwrap())),
        distribution: Default::default(),
        mcv_li: Vec::new(),
      },
      col_resp(2, 8, 0, &[1, 2], &[("a", 8)], None),
    ],
  };
  let part_b = AnalyzeResp {
    table_id: 1024,
    row_cnt: 5,
    column_li: vec![
      AnalyzeColumnResp {
        column_id: 1,
        row_cnt: 5,
        null_cnt: 0,
        ndv: 5,
        histogram: Some(Histogram::restore(8.0, vec![(12.0, 5)]).unwrap()),
        sketch: Some(NdvSketch::Sample(Sketch::restore(0, 8..13).unwrap())),
        distribution: Default::default(),
        mcv_li: Vec::new(),
      },
      col_resp(2, 5, 0, &[2, 3], &[("b", 5)], None),
    ],
  };
  let resp = merge_analyze_responses(&plan, vec![part_a, part_b])?;
  assert_eq!(resp.column_li.len(), 2);
  assert_eq!(resp.column_li[0].column_id, 1);
  assert_eq!(resp.column_li[0].row_cnt, 13);
  assert_eq!(resp.column_li[0].ndv, 13);
  let hist = resp.column_li[0]
    .histogram
    .as_ref()
    .ok_or("missing col 1 histogram")?;
  assert_eq!(hist.total(), 13);
  assert!(!hist.bucket_li().is_empty());
  assert_eq!(resp.column_li[1].column_id, 2);
  assert_eq!(resp.column_li[1].ndv, 3);
  assert_eq!(resp.column_li[1].mcv_li[0].0, b"a");
  Ok(())
}

#[test]
fn merge_rejects_empty_response_list() {
  let plan = AnalyzePlan::column(1024, vec![ColId::new(1)], NonZeroU32::new(100).unwrap());
  assert!(matches!(
    merge_analyze_responses(&plan, Vec::new()),
    Err(anydb_exec::Error::Analyze("empty partition list"))
  ));
}

#[test]
fn old_formats_are_rejected() -> TestResult {
  let mut raw = try_encode_sample(1, 0, &[])?;
  for version in 1_u16..=7 {
    raw[4..6].copy_from_slice(&version.to_le_bytes());
    let hdr_crc = crc32c(&raw[..20]);
    raw[20..24].copy_from_slice(&hdr_crc.to_le_bytes());
    assert!(matches!(
      decode_analyze_resp(&raw),
      Err(anydb_plan::Error::InvalidPlan(
        "unsupported SYS_STATS format"
      ))
    ));
  }
  Ok(())
}

fn high_card_sketch(range: Range<u64>) -> NdvSketch {
  let mut sketch = NdvSketch::default();
  for id in range {
    sketch.insert(hash64(&id.to_le_bytes()));
  }
  sketch
}

#[test]
fn high_cardinality_sketches_merge_histograms_and_roundtrip() -> TestResult {
  let plan = AnalyzePlan::index(1024, 1, vec![ColId::new(2)], NonZeroU32::new(100).unwrap());
  let sketch_a = high_card_sketch(0..2_000);
  assert!(matches!(&sketch_a, NdvSketch::Ultra(_)));
  let sketch_b = high_card_sketch(1_000..3_000);
  let part_a = AnalyzeResp {
    table_id: 1024,
    row_cnt: 2_000,
    column_li: vec![AnalyzeColumnResp {
      column_id: 2,
      row_cnt: 2_000,
      null_cnt: 0,
      ndv: sketch_a.ndv(),
      histogram: Some(Histogram::restore(0.0, vec![(100.0, 2_000)]).unwrap()),
      sketch: Some(sketch_a),
      distribution: Default::default(),
      mcv_li: Vec::new(),
    }],
  };
  let part_b = AnalyzeResp {
    table_id: 1024,
    row_cnt: 2_000,
    column_li: vec![AnalyzeColumnResp {
      column_id: 2,
      row_cnt: 2_000,
      null_cnt: 0,
      ndv: sketch_b.ndv(),
      histogram: Some(Histogram::restore(200.0, vec![(300.0, 2_000)]).unwrap()),
      sketch: Some(sketch_b),
      distribution: Default::default(),
      mcv_li: Vec::new(),
    }],
  };

  let merged = merge_analyze_responses(&plan, vec![part_a, part_b])?;
  assert_eq!(merged.row_cnt, 4_000);
  let column = &merged.column_li[0];
  assert!(matches!(column.sketch.as_ref(), Some(NdvSketch::Ultra(_))));
  assert!(
    column.ndv.abs_diff(3_000) <= 600,
    "expected NDV near 3000, got {}",
    column.ndv
  );
  let histogram = column.histogram.as_ref().ok_or("missing histogram")?;
  assert_eq!(histogram.total(), 4_000);
  assert_eq!(histogram.bucket_li().len(), 2);

  let raw = try_encode_sample(merged.table_id, merged.row_cnt, &merged.column_li)?;
  assert_eq!(decode_analyze_resp(&raw)?, merged);
  Ok(())
}

#[test]
fn merged_distributions_use_all_weights_and_reject_wrong_totals() -> TestResult {
  use anydb_base::Datum;
  use anydb_plan::{
    opt::stat::numeric_frequencies,
    stats::{Distribution, frequency_key},
  };
  use anydb_spi_type::SqlType;
  let plan = AnalyzePlan::column(1024, vec![ColId::new(2)], NonZeroU32::new(200).unwrap());
  let mut a = index_resp(100, 0, &[1], &[], 1., 1.);
  let key = frequency_key(Datum::Int4(1), SqlType::Int4)?.into_vec();
  a.column_li[0].mcv_li.push((key, 100));
  let mut b = index_resp(10, 0, &[2], &[], 1., 2.);
  b.column_li[0].distribution =
    Distribution::Numeric(numeric_frequencies(&[1., 1., 1., 1., 1., 1., 1., 1., 1., 2.]).1);
  for order in [vec![a.clone(), b.clone()], vec![b.clone(), a.clone()]] {
    let mut merged = merge_analyze_responses(&plan, order)?;
    let raw = try_encode_sample(1024, 110, &merged.column_li)?;
    assert_eq!(decode_analyze_resp(&raw)?, merged);
    let col = &mut merged.column_li[0];
    assert!(col.mcv_li.is_empty());
    let Distribution::Numeric(sketch) = &col.distribution else {
      panic!("missing frequency")
    };
    assert_eq!(sketch.total(), 110);
    assert_eq!(sketch.estimate(&1_f64.to_be_bytes()), 109);
    col.null_cnt = 1;
    assert!(matches!(
      decode_analyze_resp(&try_encode_sample(1024, 110, &merged.column_li)?),
      Err(anydb_plan::Error::InvalidPlan(
        "invalid numeric frequency snapshot"
      ))
    ));
  }
  Ok(())
}

#[test]
fn merge_ordered_samples_before_top_selection_and_compaction() -> TestResult {
  use anydb_plan::stats::Distribution;
  let mut plan = AnalyzePlan::column(1024, vec![ColId::new(2)], NonZeroU32::new(200).unwrap());
  plan.bucket_cnt = NonZeroUsize::new(2).unwrap();
  let mut a = index_resp(100, 0, &[1], &[("x", 100)], 1., 1.);
  a.column_li[0].histogram = None;
  let mut b = index_resp(30, 0, &[2], &[("a", 11)], 1., 2.);
  b.column_li[0].histogram = None;
  b.column_li[0].distribution = Distribution::Ordered {
    counts: vec![(b"a".to_vec(), 11), (b"b".to_vec(), 10), (b"x".to_vec(), 9)],
    error: 0,
  };
  let merged = merge_analyze_responses(&plan, vec![a, b])?;
  let col = &merged.column_li[0];
  assert_eq!(col.mcv_li[0], (b"x".to_vec(), 109));
  let Distribution::Ordered { counts, error } = &col.distribution else {
    panic!("missing ordered distribution")
  };
  assert_eq!(*error, 10);
  assert_eq!(counts, &[(b"a".to_vec(), 11), (b"x".to_vec(), 119)]);
  let raw = try_encode_sample(1024, 130, &merged.column_li)?;
  assert_eq!(decode_analyze_resp(&raw)?, merged);
  let mut bad = merged;
  bad.column_li[0].distribution = Distribution::Ordered {
    counts: vec![(b"z".to_vec(), 10), (b"a".to_vec(), 120)],
    error: 0,
  };
  assert!(matches!(
    decode_analyze_resp(&try_encode_sample(1024, 130, &bad.column_li)?),
    Err(anydb_plan::Error::InvalidPlan(
      "invalid SYS_STATS frequencies"
    ))
  ));
  Ok(())
}
