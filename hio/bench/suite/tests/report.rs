//! Statistics behavior of the measurement framework reported through [`measure`].

use std::hint::black_box;

use hio_bench::{
  CaseEntry, Registry,
  base::{SyncCase, Work},
  measure,
};

/// Odd multiplier of the per-round mixing step.
const MIX: u64 = 0x9E37_79B9_7F4A_7C15;

/// Secondary work amount one iteration reports for throughput rows.
const WORK_UNIT: u64 = 64;

/// Case doing real, non-optimizable work so a short sample window stays above
/// the platform clock tick on hosts with a coarse clock.
struct Mix(u64);

impl SyncCase for Mix {
  const NAME: &'static str = "mix";

  fn run(&mut self, iter: u64) -> u64 {
    let mut acc = self.0;
    for i in 0..iter {
      acc = black_box(acc.wrapping_mul(MIX).wrapping_add(i));
    }
    self.0 = acc;
    WORK_UNIT * iter
  }
}

/// Pops the single case registered by a test into a measurable entry.
fn entry(reg: &mut Registry) -> Result<CaseEntry, String> {
  reg
    .entry_li
    .pop()
    .ok_or_else(|| String::from("registered case entry missing"))
}

#[test]
fn percentiles_bracket_the_median() -> Result<(), String> {
  let mut reg = Registry::new();
  reg.sync("report/mix", Work::Op, Vec::new(), || Mix(0));
  let row = measure(entry(&mut reg)?, 0.002);
  assert!(row.ns_med.is_finite() && row.ns_med > 0.0);
  assert!(row.ns_p05.is_finite() && row.ns_p05 <= row.ns_med);
  assert!(row.ns_p95.is_finite() && row.ns_med <= row.ns_p95);
  assert!(row.ns_mad.is_finite() && row.ns_mad >= 0.0);
  // Throughput is derived from the median of the retained samples.
  assert_eq!(row.ops_s, 1e9 / row.ns_med);
  Ok(())
}

#[test]
fn op_rows_report_no_secondary_throughput() -> Result<(), String> {
  let mut reg = Registry::new();
  reg.sync("report/mix", Work::Op, Vec::new(), || Mix(0));
  let row = measure(entry(&mut reg)?, 0.002);
  assert_eq!(row.work, "op");
  assert_eq!(row.thr_s, 0.0);
  Ok(())
}

#[test]
fn byte_rows_scale_throughput_by_reported_work() -> Result<(), String> {
  let mut reg = Registry::new();
  reg.sync("report/mix", Work::Byte, Vec::new(), || Mix(0));
  let row = measure(entry(&mut reg)?, 0.002);
  assert_eq!(row.work, "byte");
  let expected = row.ops_s * WORK_UNIT as f64;
  assert!(
    (row.thr_s - expected).abs() <= expected * 1e-9,
    "thr_s {} does not match ops_s {} times {}",
    row.thr_s,
    row.ops_s,
    WORK_UNIT
  );
  Ok(())
}

#[test]
fn fixed_work_row_tails_report_the_worst_batch() -> Result<(), String> {
  let mut reg = Registry::new();
  reg.sync_once("report/fixed", Work::Op, Vec::new(), || Mix(0));
  let row = measure(entry(&mut reg)?, 0.002);
  assert_eq!(row.iter, 1);
  assert_eq!(row.lat_iter, 0);
  assert_eq!(row.ns_p50, row.ns_med);
  assert_eq!(row.ns_p99, row.ns_p999);
  assert!(row.ns_p99 >= row.ns_med);
  Ok(())
}

#[test]
fn scalable_row_probes_per_operation_tails() -> Result<(), String> {
  let mut reg = Registry::new();
  reg.sync("report/mix", Work::Op, Vec::new(), || Mix(0));
  let row = measure(entry(&mut reg)?, 0.002);
  assert!(row.iter >= 1);
  assert!(row.lat_iter >= 1);
  assert!(row.ns_p50 <= row.ns_p99);
  assert!(row.ns_p99 <= row.ns_p999);
  Ok(())
}
