//! Native `ANALYZE` response decoding and statistics merging.

use std::error::Error;

use anydb_base::{ColId, SqlType};
use anydb_exec::{
  AnalyzeColumnResp, AnalyzeResp, FmSketch, decode_analyze_resp, decode_native_analyze_response,
  encode_analyze_resp,
};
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

fn collector(count: i64, mask: u64, hashset_li: &[u64], mcv: &[(&str, u64)]) -> tipb::SampleCollector {
  tipb::SampleCollector {
    sample_li: Vec::new(),
    null_count: 0,
    count,
    fm_sketch: Some(Box::new(tipb::FmSketch {
      mask,
      hashset_li: hashset_li.to_vec(),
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

fn index_resp(count: i64, mask: u64, hashset_li: &[u64], mcv: &[(&str, u64)], bound: i64) -> Vec<u8> {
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
    collector: Some(Box::new(collector(count, mask, hashset_li, mcv))),
  }
  .encode_to_vec()
}

#[test]
fn fm_sketch_estimates_ndv_from_mask_and_hashset() -> TestResult {
  assert_eq!(FmSketch::from_proto(0, &[]).ndv(), 0);
  // Mask without any retained hashes reports zero NDV.
  assert_eq!(FmSketch::from_proto(0b111, &[]).ndv(), 0);
  // `(mask + 1) * hashset.len()` matches the TiDB/TiKV model.
  assert_eq!(FmSketch::from_proto(0, &[1, 2, 3]).ndv(), 3);
  // Hashes that fail `(h & mask) == 0` are ignored.
  assert_eq!(FmSketch::from_proto(0b1, &[0, 1, 2, 3, 4]).ndv(), 6);
  // Duplicate hashes are deduplicated.
  assert_eq!(FmSketch::from_proto(0b11, &[0, 4, 4, 8]).ndv(), 12);
  Ok(())
}

#[test]
fn fm_sketch_cross_region_merge_tracks_200k_distinct() -> TestResult {
  let mut merged = FmSketch::new(1_000);
  let region_cnt = 4_u64;
  let total = 200_000_u64;
  let per_region = total / region_cnt;
  for region in 0..region_cnt {
    let mut local = FmSketch::new(1_000);
    let start = region * per_region;
    for value in start..start + per_region {
      local.add(&value.to_le_bytes());
    }
    let hashset_li: Vec<u64> = local.hashset.iter().copied().collect();
    let wire = FmSketch::from_proto(local.mask, &hashset_li);
    merged.merge(wire);
  }
  let estimate = merged.ndv();
  let error_ratio = (estimate as f64 - total as f64).abs() / total as f64;
  assert!(
    error_ratio < 0.15,
    "expected NDV near {total}, got {estimate} (err={error_ratio:.4})"
  );
  // Round-trip through RESP_VERSION = 3.
  let payload = AnalyzeResp {
    table_id: 1024,
    row_cnt: total,
    column_li: vec![AnalyzeColumnResp {
      column_id: 2,
      row_cnt: total,
      null_cnt: 0,
      ndv: estimate,
      histogram: None,
      sketch: Some(merged.clone()),
      mcv_li: Vec::new(),
    }],
  };
  let decoded = decode_analyze_resp(&encode_analyze_resp(&payload))?;
  let roundtrip = decoded.column_li[0]
    .sketch
    .as_ref()
    .ok_or("missing sketch")?;
  assert_eq!(roundtrip.mask, merged.mask);
  assert_eq!(roundtrip.hashset, merged.hashset);
  assert_eq!(roundtrip.ndv(), estimate);
  Ok(())
}

#[test]
fn fm_sketch_from_proto_advances_mask_over_max_size() {
  let hash_li: Vec<u64> = (0..5_000_u64).collect();
  let sketch = FmSketch::from_proto(0, &hash_li);
  assert!(sketch.mask > 0);
  assert!(sketch.hashset.len() <= sketch.max_size);
  assert!(sketch.ndv() > 0);
}

#[test]
fn native_responses_merge_histograms_and_heavy_hitters() -> TestResult {
  let plan = AnalyzePlan::index(1024, 1, vec![ColId::new(2)], 100, vec![SqlType::Text]);
  let raw_li = vec![
    index_resp(10, 0, &[10, 20, 30], &[("x", 3), ("y", 1)], 5),
    index_resp(20, 0b1, &[20, 40, 60], &[("x", 4), ("z", 2)], 9),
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
  let sketch = column.sketch.as_ref().ok_or("missing sketch")?;
  // Mask advances to 0b1, retaining even hashes {10, 20, 30, 40, 60} => 5 * 2 = 10.
  assert_eq!(sketch.ndv(), 10);
  assert_eq!(column.ndv, 10);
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
    collector_li: vec![collector(8, 0b11, &[0, 4], &[("a", 8)])],
    pk_hist: None,
    row_collector: None,
  }
  .encode_to_vec();
  let resp = decode_native_analyze_response(&plan, &[raw])?;
  assert_eq!(resp.column_li[0].row_cnt, 8);
  assert_eq!(resp.column_li[0].ndv, 8);
  assert_eq!(resp.column_li[0].mcv_li[0].0, "a");
  Ok(())
}

#[test]
fn native_column_response_skips_the_handle_collector_and_merges_ndv() -> TestResult {
  let plan = AnalyzePlan::column(
    1024,
    vec![ColId::new(1), ColId::new(2)],
    ColId::new(1),
    100,
    vec![SqlType::Int8, SqlType::Text],
  );
  let raw_a = tipb::AnalyzeColumnsResp {
    collector_li: vec![collector(8, 0, &[1, 2], &[("a", 8)])],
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
  let raw_b = tipb::AnalyzeColumnsResp {
    collector_li: vec![collector(5, 0, &[2, 3], &[("b", 5)])],
    pk_hist: Some(Box::new(tipb::Histogram {
      ndv: 0,
      bucket_li: vec![tipb::Bucket {
        count: 5,
        lower_bound: datum_key(8),
        upper_bound: datum_key(12),
        repeat: 0,
        ndv: None,
      }],
    })),
    row_collector: None,
  }
  .encode_to_vec();
  let resp = decode_native_analyze_response(&plan, &[raw_a, raw_b])?;
  assert_eq!(resp.column_li.len(), 2);
  assert_eq!(resp.column_li[0].column_id, 1);
  assert_eq!(resp.column_li[0].row_cnt, 13);
  assert_eq!(resp.column_li[0].ndv, 13);
  assert!(resp.column_li[0].histogram.is_some());
  assert_eq!(resp.column_li[1].column_id, 2);
  assert_eq!(resp.column_li[1].ndv, 3);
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
    collector_li: vec![collector(8, 0, &[1], &[])],
    pk_hist: None,
    row_collector: None,
  }
  .encode_to_vec();
  assert!(decode_native_analyze_response(&plan, &[raw]).is_err());
}

#[test]
fn persisted_statistics_reject_removed_v1_and_v2_payloads() -> TestResult {
  assert!(decode_analyze_resp(b"PST0\x01").is_err());
  assert!(decode_analyze_resp(b"PST0\x02").is_err());
  // Truncated v3 header declaring a column with no remaining bytes.
  let mut bad_col = Vec::from(*b"PST0\x03");
  bad_col.extend_from_slice(&1024_i64.to_le_bytes());
  bad_col.extend_from_slice(&10_u64.to_le_bytes());
  bad_col.extend_from_slice(&1_u32.to_le_bytes());
  assert!(decode_analyze_resp(&bad_col).is_err());
  // Truncated sketch claiming more hashes than remaining bytes.
  let mut bad_sketch = Vec::from(*b"PST0\x03");
  bad_sketch.extend_from_slice(&1024_i64.to_le_bytes());
  bad_sketch.extend_from_slice(&10_u64.to_le_bytes());
  bad_sketch.extend_from_slice(&1_u32.to_le_bytes());
  bad_sketch.extend_from_slice(&2_i64.to_le_bytes());
  bad_sketch.extend_from_slice(&10_u64.to_le_bytes());
  bad_sketch.extend_from_slice(&0_u64.to_le_bytes());
  bad_sketch.extend_from_slice(&10_u64.to_le_bytes());
  bad_sketch.push(0); // no histogram
  bad_sketch.push(1); // sketch present
  bad_sketch.extend_from_slice(&0_u64.to_le_bytes()); // mask
  bad_sketch.extend_from_slice(&5_u32.to_le_bytes()); // claims 5 * 8 = 40 bytes
  bad_sketch.extend_from_slice(&1_u64.to_le_bytes()); // only 8 bytes left
  assert!(decode_analyze_resp(&bad_sketch).is_err());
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
    collector_li: vec![collector(3, 0, &[1, 2, 3], &[])],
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
