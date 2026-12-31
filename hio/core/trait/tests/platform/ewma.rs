//! Integer EWMA water mark: smoothing and reclaim target.

use hio_trait::{AuxDrain, EwmaWatermark};

#[test]
fn observe_captures_a_burst_peak_between_ticks() {
  let mut mark = EwmaWatermark::new();
  mark.note(20);
  // The drain before the tick must not hide the peak.
  let target = mark.observe(2, 10);
  assert_eq!(target, 6);
}

#[test]
fn slow_window_halves_the_estimate() {
  let mut mark = EwmaWatermark::new();
  assert_eq!(mark.observe(100, 1), 106);
  // A sample at least one window later halves the old estimate before folding.
  let target = mark.observe(100, 1 + 1_000_000_000);
  assert_eq!(target, 115);
  assert_eq!(mark.target(100), 115);
}

#[test]
fn zero_origin_first_sample_is_not_treated_as_missing() {
  let mut mark = EwmaWatermark::new();
  assert_eq!(
    mark.observe(100, 0),
    106,
    "the first sample folds with the fast step"
  );
  // A sample one window after the zero-origin observation must take the slow
  // step instead of mistaking `last_ns == 0` for "never observed".
  assert_eq!(mark.observe(100, 1_000_000_000), 115);
}

#[test]
fn arithmetic_saturates_at_usize_max() {
  let mut mark = EwmaWatermark::new();
  // Repeated fast steps drive the estimate past `usize::MAX / 3`, where the
  // old `ewma * 3 + sample` intermediate overflowed.
  for _ in 0..8 {
    mark.observe(usize::MAX, 0);
  }
  assert_eq!(mark.target(usize::MAX), usize::MAX);
  // The slow step adds two near-maximum values and must stay exact.
  assert_eq!(mark.observe(usize::MAX, 1_000_000_000), usize::MAX);
}

struct OnlyDrain(usize);

impl AuxDrain for OnlyDrain {
  fn drain(&self) -> usize {
    self.0
  }
}

#[test]
fn aux_drain_release_defaults_to_a_noop() {
  let hook = OnlyDrain(3);
  assert_eq!(hook.drain(), 3);
  hook.release();
}
