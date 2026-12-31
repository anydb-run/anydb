//! r4d1c regressions: null fraction from real null counts, byte histogram
//! fractional overlap shares and histogram equality at the edge buckets.

use core::{
  num::NonZeroUsize,
  ops::Bound::{Excluded, Included, Unbounded},
};

use anydb_plan::opt::ColumnStat;
use anydb_spi_type::SqlType;
use equi_depth::Histogram;
use ord_histogram::Ranked;

#[test]
fn non_null_sample_keeps_null_frac_zero() {
  // Three sampled rows over a ten-row table: the dropped rows are sampler
  // bookkeeping, not nulls.
  let stat = ColumnStat::from_sample_with_null(SqlType::Float8, &[1.0, 2.0, 3.0], 0, 10, 2);
  assert_eq!(stat.null_frac, 0.0);

  let keys: Vec<Vec<u8>> = vec![b"a".to_vec(), b"b".to_vec()];
  let byte_stat = ColumnStat::from_byte_sample_with_null(SqlType::Text, keys, 0, 1_000, 2);
  assert_eq!(byte_stat.null_frac, 0.0);
}

#[test]
fn explicit_null_count_sets_the_true_null_fraction() {
  let stat = ColumnStat::from_sample_with_null(SqlType::Int8, &[1.0, 2.0, 3.0], 4, 10, 2);
  assert!((stat.null_frac - 0.4).abs() < 1e-9);
  // Equality on a sampled value is discounted by the non-null share only.
  let eq = stat.selectivity_eq(1.0);
  assert!(eq > 0.0 && eq < 0.6, "eq={eq}");

  let keys: Vec<Vec<u8>> = vec![b"hot".to_vec(); 8];
  let byte_stat = ColumnStat::from_byte_sample_with_null(SqlType::Text, keys, 2, 10, 1);
  assert!((byte_stat.null_frac - 0.2).abs() < 1e-9);
  assert!((byte_stat.selectivity_eq_bytes(b"hot") - 0.8).abs() < 1e-9);
}

#[test]
fn repeated_lower_bound_and_upper_endpoint_keep_exact_mass() {
  let histogram =
    Ranked::new(vec![b"a".to_vec(), b"a".to_vec(), b"b".to_vec()]).histogram(NonZeroUsize::MIN);
  let key = b"b".as_slice();
  assert_eq!(
    histogram.selectivity_range(Included(key), Unbounded),
    1.0 / 3.0
  );
  assert_eq!(
    histogram.selectivity_range(Unbounded, Excluded(key)),
    2.0 / 3.0
  );
  assert_eq!(histogram.selectivity_range(Excluded(key), Unbounded), 0.0);
}

#[test]
fn equality_below_the_sampled_minimum_no_longer_hijacks_bucket_zero() {
  // Bucket zero holds the repeated minimum `1.0`: values strictly below the
  // sampled minimum must not inherit the bucket as a point mass.
  let degenerate = Histogram::from_sorted(&[1.0, 1.0, 2.0, 3.0], NonZeroUsize::new(2).unwrap());
  assert_eq!(degenerate.lower(), Some(1.0));
  assert_eq!(degenerate.selectivity_eq(0.5), 0.0);
  assert!((degenerate.selectivity_eq(1.0) - 0.5).abs() < 1e-9);

  // A wide bucket zero spreads its rows over its true span instead.
  let wide = Histogram::from_sorted(&[1.0, 5.0, 5.0, 6.0], NonZeroUsize::new(2).unwrap());
  let density = (2.0 / (5.0 - 1.0)) / 4.0;
  assert!(
    (wide.selectivity_eq(0.5) - density).abs() < 1e-9,
    "eq={}",
    wide.selectivity_eq(0.5)
  );
  assert!((wide.selectivity_eq(3.0) - density).abs() < 1e-9);
}

#[test]
fn equality_above_the_last_bound_reuses_the_last_bucket_density() {
  let histogram = Histogram::from_sorted(
    &[1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0],
    NonZeroUsize::new(3).unwrap(),
  );
  let inside = histogram.selectivity_eq(6.5);
  let past = histogram.selectivity_eq(10.0);
  assert!(
    past > 0.0,
    "fresh keys above the histogram need a non-zero estimate"
  );
  assert!((inside - past).abs() < 1e-9, "inside={inside} past={past}");

  // A last bucket that is one repeated value has no density to reuse: the
  // exact value stays exact and anything above it stays empty.
  let degenerate = Histogram::from_sorted(&[5.0, 5.0, 5.0], NonZeroUsize::new(1).unwrap());
  assert!((degenerate.selectivity_eq(5.0) - 1.0).abs() < 1e-9);
  assert_eq!(degenerate.selectivity_eq(6.0), 0.0);
}

#[test]
fn extreme_key_samples_keep_their_estimates() {
  // Mirrors the memcomparable encodings keyrange emits at the extremes: the
  // lowest byte string and an all-`0xFF` tail as `u128::MAX` would encode.
  let low = vec![0_u8];
  let max = vec![0xFF_u8; 16];
  let mut sample = vec![max.clone(), max.clone()];
  sample.push(low.clone());
  let stat = ColumnStat::from_byte_sample_with_null(SqlType::Text, sample, 1, 4, 2);
  assert!((stat.null_frac - 0.25).abs() < 1e-9);
  assert!((stat.selectivity_eq_bytes(&max) - 0.5).abs() < 1e-9);
  assert!((stat.selectivity_eq_bytes(&low) - 0.25).abs() < 1e-9);
  // Every non-null row lies inside `[0x00, +inf)`, nulls stay out.
  let all = stat.selectivity_range_bytes(Included(&low), Unbounded);
  assert!((all - 0.75).abs() < 1e-9, "range={all}");
}
