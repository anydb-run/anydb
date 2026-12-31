//! Multi-partition histogram merge and extreme-bound regressions.
//!
//! Covers the three r4d2b2 classes: interleaved unequal-width buckets across
//! partitions, empty partitions, and missing extremes that must not collapse onto 0.

use core::{num::NonZeroU32, slice::from_ref};
use std::error::Error;

use anydb_base::ColId;
use anydb_exec::merge_analyze_responses;
use anydb_plan::{
  opt::AnalyzePlan,
  stats::{AnalyzeColumnResp, AnalyzeResp, NdvSketch},
};
use equi_depth::Histogram;
use sampled_ndv::Sketch;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type BucketSlice = (Option<f64>, Option<f64>, u64);

fn histogram_from_slices(slice_li: Vec<BucketSlice>) -> Option<Histogram> {
  let mut valid = slice_li
    .into_iter()
    .filter_map(|(low, high, n)| Some((low, high?, n)))
    .peekable();
  let &(low, high, _) = valid.peek()?;
  Some(Histogram::restore(low.unwrap_or(high), valid.map(|(_, v, n)| (v, n)).collect()).unwrap())
}

fn index_resp(hist: Option<Histogram>) -> AnalyzeResp {
  AnalyzeResp {
    table_id: 1024,
    row_cnt: hist.as_ref().map_or(0, |h| h.total()),
    column_li: vec![AnalyzeColumnResp {
      column_id: 2,
      row_cnt: hist.as_ref().map_or(0, |h| h.total()),
      null_cnt: 0,
      ndv: 0,
      histogram: hist,
      sketch: Some(NdvSketch::Sample(Sketch::default())),
      distribution: Default::default(),
      mcv_li: Vec::new(),
    }],
  }
}

fn plan() -> AnalyzePlan {
  AnalyzePlan::index(1024, 1, vec![ColId::new(2)], NonZeroU32::new(100).unwrap())
}

fn merged_histogram(resp_li: Vec<AnalyzeResp>) -> TestResult<Histogram> {
  let resp = merge_analyze_responses(&plan(), resp_li)?;
  let histogram = resp.column_li[0]
    .histogram
    .clone()
    .ok_or("missing histogram")?;
  Ok(histogram)
}

#[test]
fn interleaved_partition_buckets_merge_into_monotonic_conserved_histogram() -> TestResult {
  let part_a = index_resp(histogram_from_slices(vec![(Some(0.0), Some(40.0), 40)]));
  let part_b = index_resp(histogram_from_slices(vec![
    (Some(0.0), Some(10.0), 10),
    (Some(10.0), Some(40.0), 30),
  ]));
  let hist = merged_histogram(vec![part_a, part_b])?;
  assert_eq!(
    hist.bucket_li().iter().map(|b| b.0).collect::<Vec<_>>(),
    vec![10.0, 40.0]
  );
  assert_eq!(
    hist.bucket_li().iter().map(|b| b.1).collect::<Vec<_>>(),
    vec![20, 60]
  );
  assert_eq!(hist.lower(), Some(0.0));
  assert_eq!(hist.total(), 80);
  assert_eq!(
    hist.bucket_li().iter().map(|b| b.1).sum::<u64>(),
    hist.total()
  );
  assert!(
    hist
      .bucket_li()
      .windows(2)
      .all(|pair| pair[0].0 < pair[1].0)
  );
  Ok(())
}

#[test]
fn disjoint_partition_buckets_keep_ascending_bounds_and_counts() -> TestResult {
  let part_a = index_resp(histogram_from_slices(vec![
    (Some(0.0), Some(10.0), 10),
    (Some(10.0), Some(20.0), 10),
  ]));
  let part_b = index_resp(histogram_from_slices(vec![
    (Some(25.0), Some(30.0), 5),
    (Some(30.0), Some(40.0), 15),
  ]));
  let hist = merged_histogram(vec![part_a, part_b])?;
  assert_eq!(
    hist.bucket_li().iter().map(|b| b.0).collect::<Vec<_>>(),
    vec![10.0, 20.0, 30.0, 40.0]
  );
  assert_eq!(
    hist.bucket_li().iter().map(|b| b.1).collect::<Vec<_>>(),
    vec![10, 10, 5, 15]
  );
  assert_eq!(hist.lower(), Some(0.0));
  assert_eq!(hist.total(), 40);
  assert_eq!(
    hist.bucket_li().iter().map(|b| b.1).sum::<u64>(),
    hist.total()
  );
  Ok(())
}

#[test]
fn empty_partition_leaves_the_present_histogram_untouched() -> TestResult {
  let plan = plan();
  let with_hist = index_resp(histogram_from_slices(vec![(Some(3.0), Some(7.0), 10)]));
  let single = merge_analyze_responses(&plan, from_ref(&with_hist).to_vec())?;
  // A partition without a histogram must not disturb the present one.
  let merged = merge_analyze_responses(&plan, vec![with_hist.clone(), index_resp(None)])?;
  assert_eq!(merged.column_li[0].histogram, single.column_li[0].histogram);
  assert_eq!(
    merged.column_li[0].histogram.as_ref().map(|h| h.total()),
    Some(10)
  );
  // A histogram with no valid buckets is equally inert.
  let merged_empty = merge_analyze_responses(
    &plan,
    vec![with_hist, index_resp(histogram_from_slices(Vec::new()))],
  )?;
  assert_eq!(
    merged_empty.column_li[0].histogram,
    single.column_li[0].histogram
  );
  // Two histogram-free partitions produce no histogram at all.
  let none = merge_analyze_responses(&plan, vec![index_resp(None), index_resp(None)])?;
  assert!(none.column_li[0].histogram.is_none());
  Ok(())
}

#[test]
fn missing_middle_bounds_preserve_true_extremes() -> TestResult {
  let resp = index_resp(histogram_from_slices(vec![
    (Some(3.0), Some(3.0), 7),
    (None, None, 9),
    (None, Some(9.0), 4),
  ]));
  let hist = merged_histogram(vec![resp])?;
  assert_eq!(
    hist.bucket_li().iter().map(|b| b.0).collect::<Vec<_>>(),
    vec![3.0, 9.0]
  );
  assert_eq!(
    hist.bucket_li().iter().map(|b| b.1).collect::<Vec<_>>(),
    vec![7, 4]
  );
  assert_eq!(hist.total(), 11);
  assert_eq!(hist.lower(), Some(3.0));
  assert!(!hist.bucket_li().iter().any(|b| b.0 == 0.0));
  Ok(())
}

#[test]
fn merged_lower_takes_the_smaller_effective_minimum() -> TestResult {
  // Two real minima: the smaller one wins.
  let part_a = index_resp(histogram_from_slices(vec![(Some(1.0), Some(5.0), 10)]));
  let part_b = index_resp(histogram_from_slices(vec![(Some(9.0), Some(12.0), 20)]));
  let hist = merged_histogram(vec![part_a, part_b])?;
  assert_eq!(hist.lower(), Some(1.0));
  assert_eq!(
    hist.bucket_li().iter().map(|b| b.0).collect::<Vec<_>>(),
    vec![5.0, 12.0]
  );
  assert_eq!(
    hist.bucket_li().iter().map(|b| b.1).collect::<Vec<_>>(),
    vec![10, 20]
  );
  // A missing minimum falls back to that side's first bound, so the merged
  // lower never exceeds bucket zero's bound instead of collapsing onto 0.
  let part_low_missing = index_resp(histogram_from_slices(vec![(None, Some(2.0), 3)]));
  let part_real = index_resp(histogram_from_slices(vec![(Some(9.0), Some(12.0), 20)]));
  let hist = merged_histogram(vec![part_low_missing, part_real])?;
  assert_eq!(hist.lower(), Some(2.0));
  assert!(hist.lower() <= hist.bucket_li().first().map(|b| b.0));
  assert_eq!(
    hist.bucket_li().iter().map(|b| b.0).collect::<Vec<_>>(),
    vec![2.0, 12.0]
  );
  assert_eq!(
    hist.bucket_li().iter().map(|b| b.1).collect::<Vec<_>>(),
    vec![3, 20]
  );
  assert!(!hist.bucket_li().iter().any(|b| b.0 == 0.0));
  Ok(())
}
