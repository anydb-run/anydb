//! Native `ANALYZE` response decoding and statistics merging.

use std::error::Error;

use anydb_base::{ColId, SqlType};
use anydb_exec::{FmSketch, decode_analyze_resp, decode_native_analyze_response};
use anydb_kv_proto::tipb;
use anydb_plan::opt::AnalyzePlan;
use anydb_tuple::{KeyDatum, encode_key};
use prost::Message;

type TestResult = Result<(), Box<dyn Error>>;

fn encode_varint(mut value: u64) -> Vec<u8> {
  let mut out = Vec::new();
  loop {
    let byte = (value & 0x7f) as u8;
    value >>= 7;
    if value == 0 {
      out.push(byte);
      return out;
    }
    out.push(byte | 0x80);
  }
}

/// Encodes one `tipb::Datum` byte cell.
fn datum_bytes(value: &[u8]) -> Vec<u8> {
  let mut out = vec![(4 << 3) | 2];
  out.extend_from_slice(&encode_varint(value.len() as u64));
  out.extend_from_slice(value);
  out
}

/// Encodes one memcomparable key datum as a `tipb::Datum` byte cell.
fn datum_key(value: i64) -> Vec<u8> {
  let mut raw = Vec::new();
  encode_key(&KeyDatum::Int(value), &mut raw).expect("key datum is encodable");
  datum_bytes(&raw)
}

fn collector(count: i64, mask: u64, mcv: &[(&str, u64)]) -> tipb::SampleCollector {
  tipb::SampleCollector {
    sample_li: Vec::new(),
    null_count: 0,
    count,
    fm_sketch: Some(Box::new(tipb::FmSketch {
      mask,
      hashset_li: Vec::new(),
    })),
    cm_sketch: Some(Box::new(tipb::CmSketch {
      row_li: Vec::new(),
      top_n_li: mcv
        .iter()
        .map(|(text, count)| tipb::CmSketchTopN {
          data: datum_bytes(text.as_bytes()),
          count: *count,
        })
        .collect(),
      default_value: 0,
    })),
    total_size: None,
  }
}

fn index_resp(count: i64, mask: u64, mcv: &[(&str, u64)], bound: i64) -> Vec<u8> {
  let histogram = tipb::Histogram {
    ndv: 0,
    bucket_li: vec![tipb::Bucket {
      count,
      lower_bound: datum_key(bound),
      upper_bound: datum_key(bound),
      repeat: 0,
      ndv: None,
    }],
  };
  tipb::AnalyzeIndexResp {
    hist: Some(Box::new(histogram)),
    cms: None,
    collector: Some(Box::new(collector(count, mask, mcv))),
  }
  .encode_to_vec()
}

#[test]
fn fm_sketch_estimates_ndv_from_the_rank_mask() -> TestResult {
  assert_eq!(FmSketch::from_mask(0).ndv(), 0);
  let one = FmSketch::from_mask(1 << 1).ndv();
  let many = FmSketch::from_mask(1 << 6).ndv();
  assert!(many > one);
  // The estimate tracks the highest rank, not the population of the mask.
  assert_eq!(FmSketch::from_mask((1 << 6) | 0b1).ndv(), many);
  assert_ne!(FmSketch::from_mask(0b1010).ndv(), 2);
  Ok(())
}

#[test]
fn fm_sketch_from_mask_ranks_the_lowest_set_bit() {
  // Bit 0 is an observed rank, not an empty sketch: the local sketch stores
  // the rank one past the hash's trailing zeros, so `from_mask(1)` must keep a
  // non-zero estimate.
  let lowest = FmSketch::from_mask(1).ndv();
  assert!(
    lowest >= 1,
    "single-bit mask must estimate at least one value"
  );
  assert!(
    FmSketch::from_mask(0b11).ndv() > lowest,
    "a higher set bit must raise the estimate"
  );
  // Additional lower bits do not change the highest rank the mask represents.
  assert_eq!(
    FmSketch::from_mask(0b1010).ndv(),
    FmSketch::from_mask(0b1010 | 0b1).ndv()
  );
  assert!(FmSketch::from_mask(0b1010).ndv() > lowest);
}

#[test]
fn native_responses_merge_histograms_and_heavy_hitters() -> TestResult {
  let plan = AnalyzePlan::index(1024, 1, vec![ColId::new(2)], 100, vec![SqlType::Text]);
  let raw_li = vec![
    index_resp(10, 1 << 2, &[("x", 3), ("y", 1)], 5),
    index_resp(20, 1 << 3, &[("x", 4), ("z", 2)], 9),
  ];
  let resp = decode_native_analyze_response(&plan, &raw_li)?;
  assert_eq!(resp.row_cnt, 30);
  let column = &resp.column_li[0];
  assert_eq!(column.row_cnt, 30);
  let histogram = column.histogram.as_ref().ok_or("missing histogram")?;
  assert_eq!(histogram.bound_li.len(), 2);
  assert_eq!(histogram.bound_li[0], 5.0);
  assert_eq!(histogram.bound_li[1], 9.0);
  assert_eq!(histogram.total, 30);
  assert_eq!(column.mcv_li[0], (String::from("x"), 7));
  assert!(
    column
      .sketch
      .as_ref()
      .is_some_and(|sketch| sketch.ndv() > 0)
  );
  Ok(())
}

#[test]
fn native_column_sketch_sets_a_non_zero_ndv() -> TestResult {
  let plan = AnalyzePlan::column(
    1024,
    vec![ColId::new(2)],
    ColId::new(1),
    100,
    vec![SqlType::Text],
  );
  let raw = tipb::AnalyzeColumnsResp {
    collector_li: vec![collector(8, 1 << 4, &[("a", 8)])],
    pk_hist: None,
    row_collector: None,
  }
  .encode_to_vec();
  let resp = decode_native_analyze_response(&plan, &[raw])?;
  assert_eq!(resp.column_li[0].row_cnt, 8);
  assert!(resp.column_li[0].ndv > 0);
  assert_eq!(resp.column_li[0].mcv_li[0].0, "a");
  Ok(())
}

#[test]
fn native_column_response_skips_the_handle_collector() -> TestResult {
  let plan = AnalyzePlan::column(
    1024,
    vec![ColId::new(1), ColId::new(2)],
    ColId::new(1),
    100,
    vec![SqlType::Int8, SqlType::Text],
  );
  let raw = tipb::AnalyzeColumnsResp {
    collector_li: vec![collector(8, 1 << 4, &[("a", 8)])],
    pk_hist: Some(Box::new(tipb::Histogram {
      ndv: 0,
      bucket_li: vec![tipb::Bucket {
        count: 8,
        lower_bound: datum_key(1),
        upper_bound: datum_key(7),
        repeat: 0,
        ndv: None,
      }],
    })),
    row_collector: None,
  }
  .encode_to_vec();
  let resp = decode_native_analyze_response(&plan, &[raw])?;
  assert_eq!(resp.column_li.len(), 2);
  assert_eq!(resp.column_li[0].column_id, 1);
  assert_eq!(resp.column_li[0].row_cnt, 8);
  assert_eq!(resp.column_li[0].ndv, 8);
  assert!(resp.column_li[0].histogram.is_some());
  assert_eq!(resp.column_li[1].column_id, 2);
  assert_eq!(resp.column_li[1].mcv_li[0].0, "a");
  Ok(())
}

#[test]
fn native_column_response_rejects_a_short_collector_list() {
  let plan = AnalyzePlan::column(
    1024,
    vec![ColId::new(1), ColId::new(2), ColId::new(3)],
    ColId::new(1),
    100,
    vec![SqlType::Int8, SqlType::Text, SqlType::Text],
  );
  let raw = tipb::AnalyzeColumnsResp {
    collector_li: vec![collector(8, 1 << 4, &[])],
    pk_hist: None,
    row_collector: None,
  }
  .encode_to_vec();
  assert!(decode_native_analyze_response(&plan, &[raw]).is_err());
}

#[test]
fn persisted_statistics_reject_the_removed_v1_payload() -> TestResult {
  let raw = b"PST0\x01";
  assert!(decode_analyze_resp(raw).is_err());
  Ok(())
}

#[test]
fn primary_key_histogram_bounds_decode_from_memcomparable_bytes() -> TestResult {
  let plan = AnalyzePlan::column(
    1024,
    vec![ColId::new(1)],
    ColId::new(1),
    100,
    vec![SqlType::Int8],
  );
  let raw = tipb::AnalyzeColumnsResp {
    collector_li: vec![collector(3, 1 << 1, &[])],
    pk_hist: Some(Box::new(tipb::Histogram {
      ndv: 0,
      bucket_li: vec![tipb::Bucket {
        count: 3,
        lower_bound: datum_key(1),
        upper_bound: datum_key(7),
        repeat: 0,
        ndv: None,
      }],
    })),
    row_collector: None,
  }
  .encode_to_vec();
  let resp = decode_native_analyze_response(&plan, &[raw])?;
  let histogram = resp.column_li[0]
    .histogram
    .as_ref()
    .ok_or("missing histogram")?;
  assert_eq!(histogram.bound_li, vec![7.0]);
  assert_eq!(histogram.total, 3);
  Ok(())
}
