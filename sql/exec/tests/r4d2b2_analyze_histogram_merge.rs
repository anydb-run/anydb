//! Multi-region histogram merge and extreme-bound regressions.
//!
//! Covers the three r4d2b2 classes: interleaved unequal-width buckets across
//! regions, empty regions, and missing extremes that must not collapse onto 0.

use core::slice::from_ref;
use std::error::Error;

use anydb_base::{ColId, SqlType};
use anydb_exec::decode_native_analyze_response;
use anydb_kv_proto::tipb;
use anydb_plan::opt::{AnalyzePlan, Histogram};
use anydb_tuple::{KeyDatum, encode_key};
use prost::Message;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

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

fn bucket(count: i64, lower: Option<i64>, upper: Option<i64>) -> tipb::Bucket {
  tipb::Bucket {
    count,
    lower_bound: lower.map(datum_key).unwrap_or_default(),
    upper_bound: upper.map(datum_key).unwrap_or_default(),
    repeat: 0,
    ndv: None,
  }
}

fn histogram(bucket_li: Vec<tipb::Bucket>) -> Option<Box<tipb::Histogram>> {
  Some(Box::new(tipb::Histogram { ndv: 0, bucket_li }))
}

fn collector(count: i64) -> tipb::SampleCollector {
  tipb::SampleCollector {
    sample_li: Vec::new(),
    null_count: 0,
    count,
    fm_sketch: Some(Box::new(tipb::FmSketch {
      mask: 0,
      hashset_li: Vec::new(),
    })),
    cm_sketch: None,
    total_size: None,
  }
}

fn index_resp(hist: Option<Box<tipb::Histogram>>) -> Vec<u8> {
  tipb::AnalyzeIndexResp {
    hist,
    cms: None,
    collector: Some(Box::new(collector(0))),
  }
  .encode_to_vec()
}

fn plan() -> AnalyzePlan {
  AnalyzePlan::index(1024, 1, vec![ColId::new(2)], 100, vec![SqlType::Text])
}

fn merged_histogram(raw_li: &[Vec<u8>]) -> TestResult<Histogram> {
  let resp = decode_native_analyze_response(&plan(), raw_li)?;
  let histogram = resp.column_li[0]
    .histogram
    .clone()
    .ok_or("missing histogram")?;
  Ok(histogram)
}

#[test]
fn interleaved_region_buckets_merge_into_monotonic_conserved_histogram() -> TestResult {
  // Region A holds one wide bucket (0,40] with 40 rows; region B splits the
  // same range into an unequal narrow head (0,10] and wide tail (10,40].
  // The merged counts follow the shared interval grid instead of interleaving
  // the region buckets.
  let region_a = index_resp(histogram(vec![bucket(40, Some(0), Some(40))]));
  let region_b = index_resp(histogram(vec![
    bucket(10, Some(0), Some(10)),
    bucket(30, Some(10), Some(40)),
  ]));
  let hist = merged_histogram(&[region_a, region_b])?;
  assert_eq!(hist.bound_li, vec![10.0, 40.0]);
  assert_eq!(hist.count_li, vec![20, 60]);
  assert_eq!(hist.lower, Some(0.0));
  assert_eq!(hist.total, 80);
  assert_eq!(hist.count_li.iter().sum::<u64>(), hist.total);
  assert!(hist.bound_li.windows(2).all(|pair| pair[0] < pair[1]));
  Ok(())
}

#[test]
fn disjoint_region_buckets_keep_ascending_bounds_and_counts() -> TestResult {
  // Regions covering disjoint ranges merge into one histogram whose bounds
  // stay strictly ascending and whose counts conserve both region totals.
  let region_a = index_resp(histogram(vec![
    bucket(10, Some(0), Some(10)),
    bucket(10, Some(10), Some(20)),
  ]));
  let region_b = index_resp(histogram(vec![
    bucket(5, Some(25), Some(30)),
    bucket(15, Some(30), Some(40)),
  ]));
  let hist = merged_histogram(&[region_a, region_b])?;
  assert_eq!(hist.bound_li, vec![10.0, 20.0, 30.0, 40.0]);
  assert_eq!(hist.count_li, vec![10, 10, 5, 15]);
  assert_eq!(hist.lower, Some(0.0));
  assert_eq!(hist.total, 40);
  assert_eq!(hist.count_li.iter().sum::<u64>(), hist.total);
  Ok(())
}

#[test]
fn empty_region_leaves_the_present_histogram_untouched() -> TestResult {
  let plan = plan();
  let with_hist = index_resp(histogram(vec![bucket(10, Some(3), Some(7))]));
  let single = decode_native_analyze_response(&plan, from_ref(&with_hist))?;
  // A region without a histogram must not disturb the present one.
  let merged = decode_native_analyze_response(&plan, &[with_hist.clone(), index_resp(None)])?;
  assert_eq!(merged.column_li[0].histogram, single.column_li[0].histogram);
  assert_eq!(
    merged.column_li[0].histogram.as_ref().map(|h| h.total),
    Some(10)
  );
  // A histogram with no decodable bucket is equally inert.
  let merged_empty =
    decode_native_analyze_response(&plan, &[with_hist, index_resp(histogram(Vec::new()))])?;
  assert_eq!(
    merged_empty.column_li[0].histogram,
    single.column_li[0].histogram
  );
  // Two histogram-free regions produce no histogram at all.
  let none = decode_native_analyze_response(&plan, &[index_resp(None), index_resp(None)])?;
  assert!(none.column_li[0].histogram.is_none());
  Ok(())
}

#[test]
fn undecodable_bucket_bounds_do_not_collapse_onto_zero() -> TestResult {
  // The middle bucket carries no decodable bound: it must be dropped from the
  // axis instead of planting a 0.0 bound that corrupts the extremes.
  let raw = index_resp(histogram(vec![
    bucket(7, Some(3), Some(3)),
    bucket(9, None, None),
    bucket(4, None, Some(9)),
  ]));
  let hist = merged_histogram(&[raw])?;
  assert_eq!(hist.bound_li, vec![3.0, 9.0]);
  assert_eq!(hist.count_li, vec![7, 4]);
  assert_eq!(hist.total, 11);
  assert_eq!(hist.lower, Some(3.0));
  assert!(!hist.bound_li.contains(&0.0));
  Ok(())
}

#[test]
fn merged_lower_takes_the_smaller_effective_minimum() -> TestResult {
  // Two real minima: the smaller one wins.
  let region_a = index_resp(histogram(vec![bucket(10, Some(1), Some(5))]));
  let region_b = index_resp(histogram(vec![bucket(20, Some(9), Some(12))]));
  let hist = merged_histogram(&[region_a, region_b])?;
  assert_eq!(hist.lower, Some(1.0));
  assert_eq!(hist.bound_li, vec![5.0, 12.0]);
  assert_eq!(hist.count_li, vec![10, 20]);
  // A missing minimum falls back to that side's first bound, so the merged
  // lower never exceeds bucket zero's bound instead of collapsing onto 0.
  let region_low_missing = index_resp(histogram(vec![bucket(3, None, Some(2))]));
  let region_real = index_resp(histogram(vec![bucket(20, Some(9), Some(12))]));
  let hist = merged_histogram(&[region_low_missing, region_real])?;
  assert_eq!(hist.lower, Some(2.0));
  assert!(hist.lower <= hist.bound_li.first().copied());
  assert_eq!(hist.bound_li, vec![2.0, 12.0]);
  assert_eq!(hist.count_li, vec![3, 20]);
  assert!(!hist.bound_li.contains(&0.0));
  Ok(())
}
