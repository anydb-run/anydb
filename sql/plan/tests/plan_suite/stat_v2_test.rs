//! Byte-bound histograms, TopN heavy hitters and column correlation.

use core::{
  num::NonZeroUsize,
  ops::Bound::{Included, Unbounded},
};

use anydb_plan::opt::{ColumnStat, TOP_N_K, TopN};
use anydb_spi_type::SqlType;
use ord_histogram::Ranked;

#[test]
fn top_n_reports_exact_frequencies_for_skewed_keys() {
  let total = 100;
  let top_n = TopN::from_count_li(
    vec![
      (b"hot".to_vec(), 60),
      (b"warm".to_vec(), 30),
      (b"cold".to_vec(), 10),
      (b"zero".to_vec(), 0),
    ],
    TOP_N_K,
    total,
  );
  assert_eq!(top_n.count(b"cold"), Some(10));
  assert_eq!(top_n.count(b"hot"), Some(60));
  assert_eq!(top_n.count(b"zero"), None);
  assert!((top_n.selectivity_eq(b"hot").unwrap_or_default() - 0.6).abs() < 1e-9);
}

#[test]
fn byte_histogram_uses_explicit_bounds_and_bucket_ndv() {
  let keys: Vec<Vec<u8>> = (0..10u8).map(|value| vec![value]).collect();
  let histogram = Ranked::new(keys).histogram(NonZeroUsize::new(2).unwrap());
  assert_eq!(histogram.total(), 10);
  assert_eq!(histogram.buckets().len(), 2);
  assert_eq!(histogram.buckets()[0].lower, vec![0]);
  assert_eq!(histogram.buckets()[0].upper, vec![4]);
  assert_eq!(histogram.buckets()[0].count, 5);
  assert_eq!(histogram.buckets()[0].ndv, 5);
  // A key past the last upper bound has no rows.
  assert_eq!(histogram.selectivity_eq(&[u8::MAX][..]), 0.0);
  // Every row lies inside the full range.
  assert!((histogram.selectivity_range::<[u8]>(Unbounded, Unbounded) - 1.0).abs() < 1e-9);
  // One bucket of two covers half the rows.
  let half = histogram.selectivity_range::<[u8]>(Included(&[0]), Included(&[4]));
  assert!((half - 0.5).abs() < 1e-9);
}

#[test]
fn column_statistics_prefer_top_n_and_expose_correlation() {
  let ordered: Vec<Vec<u8>> = (0..100u8).map(|value| vec![value]).collect();
  let stat = ColumnStat::from_byte_sample(SqlType::Text, ordered.clone(), 100, 4);
  // A physically sorted sample is fully correlated with its key order.
  assert!((stat.correlation - 1.0).abs() < 1e-9);
  let byte_hist = stat
    .byte_histogram
    .as_ref()
    .expect("byte histogram for text column");
  assert_eq!(byte_hist.buckets().len(), 4);
  let estimate = stat.selectivity_eq_bytes(&[0]);
  assert!((estimate - 0.01).abs() < 1e-9);

  let mut shuffled = ordered;
  shuffled.reverse();
  let stat = ColumnStat::from_byte_sample(SqlType::Text, shuffled, 100, 4);
  assert!(
    stat.correlation < 0.0,
    "reversed order is negatively correlated"
  );
}

#[test]
fn a_heavy_hitter_beats_the_uniform_estimate() {
  let mut sample: Vec<Vec<u8>> = vec![b"hot".to_vec(); 90];
  sample.extend(vec![b"rare".to_vec(); 10]);
  let stat = ColumnStat::from_byte_sample(SqlType::Text, sample, 100, 2);
  let hot = stat.selectivity_eq_bytes(b"hot");
  let rare = stat.selectivity_eq_bytes(b"rare");
  assert!(hot > rare, "TopN must keep the skew visible");
  assert!(hot >= 0.1);
}

#[test]
fn signed_zeros_share_one_weighted_frequency() {
  let stat =
    ColumnStat::from_sample_with_null(SqlType::Float8, &[-0., 1., 0., 0., f64::INFINITY], 1, 5, 0);
  assert_eq!(stat.ndv, 2);
  assert_eq!(stat.sketch.as_ref().unwrap().total(), 4);
  assert_eq!(stat.selectivity_eq(-0.), stat.selectivity_eq(0.));
  assert!((stat.selectivity_eq(0.) - 0.6).abs() < 1e-9);
  let empty = ColumnStat::from_sample(SqlType::Float8, &[f64::NAN], 1, 0);
  assert!(empty.sketch.is_none());
}

#[test]
fn no_buckets_keeps_the_sample_denominator() {
  let stat = ColumnStat::from_sample(SqlType::Float8, &[1., 1., 1., 2.], 4, 0);
  assert!(stat.histogram.is_none());
  assert_eq!(stat.selectivity_eq(1.), 0.75);
}

#[test]
fn missing_histograms_only_estimate_non_null_rows() {
  let stat = ColumnStat::from_sample_with_null(SqlType::Float8, &[], 7, 7, 0);
  assert_eq!(stat.selectivity_range(Unbounded, Unbounded), 0.0);
  assert_eq!(stat.selectivity_eq(0.0), 0.0);
  let bytes = ColumnStat::from_byte_sample_with_null(SqlType::Text, vec![], 7, 7, 0);
  assert_eq!(bytes.selectivity_range_bytes(Unbounded, Unbounded), 0.0);
}
