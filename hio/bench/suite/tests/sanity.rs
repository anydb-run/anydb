//! Sanity checks of the measurement framework itself.

use std::{cell::RefCell, hint::black_box, rc::Rc};

use hio_bench::{
  Registry, SAMPLE_SEC,
  base::{SyncCase, Work},
  measure, opt_parse, registry,
};

/// Odd multiplier of the per-round mixing step of [`CountUp`].
const MIX: u64 = 0x9E37_79B9_7F4A_7C15;

/// Trivial case used to validate the harness arithmetic.
///
/// Each round does a little real, non-optimizable work: a case that finishes in
/// less than one platform clock tick would let the per-iteration median of a
/// short sample window round to zero on hosts with a coarse clock.
struct CountUp(u64);

impl SyncCase for CountUp {
  const NAME: &'static str = "sanity";
  fn run(&mut self, iter: u64) -> u64 {
    let mut acc = self.0;
    for i in 0..iter {
      acc = black_box(acc.wrapping_mul(MIX).wrapping_add(i));
    }
    self.0 = acc;
    iter
  }
}

/// Case whose very first batch fails the way a host-only error does, such as a
/// socket the kernel refuses or a device that is not present.
struct Boom;

impl SyncCase for Boom {
  const NAME: &'static str = "boom";
  fn run(&mut self, _iter: u64) -> u64 {
    panic!("socket exploded");
  }
}

#[test]
fn parity_is_stable_per_registry() {
  let a = registry();
  let b = registry();
  assert_eq!(a.parity(), b.parity());
  assert!(!a.parity().is_empty());
  let c = Registry::new();
  assert_ne!(a.parity(), c.parity());
}

#[test]
fn parity_covers_the_measurement_semantics() {
  // The row identity is unchanged in every pair, so only the stamped work
  // semantics can separate them; a merge across such a change would compare
  // numbers that no longer mean the same thing.
  let mut base = Registry::new();
  base.sync("sanity/count", Work::Op, Vec::new(), || CountUp(0));
  let mut other_work = Registry::new();
  other_work.sync("sanity/count", Work::Byte, Vec::new(), || CountUp(0));
  let mut other_unit = Registry::new();
  other_unit.sync("sanity/count", Work::Op, vec![("batch", 32)], || CountUp(0));
  assert_ne!(base.parity(), other_work.parity());
  assert_ne!(base.parity(), other_unit.parity());
  // The iteration cap and the unit values are host- or capability-dependent,
  // so they must not separate two hosts of the same build.
  let mut other_cap = Registry::new();
  other_cap.sync_once("sanity/count", Work::Op, Vec::new(), || CountUp(0));
  assert_eq!(base.parity(), other_cap.parity());
}

#[test]
fn measure_reports_sane_row() {
  let mut reg = Registry::new();
  reg.sync("sanity/count", Work::Op, Vec::new(), || CountUp(0));
  let mut entry = reg.entry_li.pop().unwrap();
  let batch_li = Rc::new(RefCell::new(Vec::new()));
  let record = Rc::clone(&batch_li);
  let mut run = entry.run;
  entry.run = Box::new(move |iter| {
    record.borrow_mut().push(iter);
    run(iter)
  });
  let row = measure(entry, 0.001);
  // Skip the warm-up. The first batch of the final size ends calibration.
  let batch_li = batch_li.borrow();
  let cal = &batch_li[1..];
  let last = cal.iter().position(|&iter| iter == row.iter).unwrap();
  assert_eq!(row.cal_iter, cal[..=last].iter().sum::<u64>());
  assert_eq!(row.scene, "sanity/count");
  assert_eq!(row.imp, "sanity");
  assert_eq!(row.id, "sanity/count/sanity");
  assert!(row.ns_med.is_finite() && row.ns_med >= 0.0);
  assert!(row.ns_p05 <= row.ns_med && row.ns_med <= row.ns_p95);
  assert!(row.ns_p50 <= row.ns_p99 && row.ns_p99 <= row.ns_p999);
  assert!(row.iter >= 1);
}

#[test]
fn panicking_case_costs_one_row_only() {
  // A case the host cannot run must cost one row, not the run: the row is
  // reported with every measurement at zero and the panic as reason, while its
  // identity, work amount and units stay intact, and the next case still
  // measures.
  let mut reg = Registry::new();
  reg.sync("sanity/boom", Work::Op, vec![("batch", 32)], || Boom);
  reg.sync("sanity/count", Work::Op, Vec::new(), || CountUp(0));
  let boom = reg.entry_li.remove(0);
  let count = reg.entry_li.remove(0);
  let boom_row = measure(boom, 0.001);
  let count_row = measure(count, 0.001);
  assert_eq!(boom_row.scene, "sanity/boom");
  assert_eq!(boom_row.imp, "boom");
  assert_eq!(boom_row.work, "op");
  assert_eq!(boom_row.iter, 0);
  assert_eq!(boom_row.cal_iter, 0);
  assert_eq!(boom_row.ns_med, 0.0);
  assert_eq!(boom_row.lat_iter, 0);
  assert_eq!(boom_row.unit_li, vec![("batch", 32)]);
  assert_eq!(boom_row.meta.skip_reason, "panicked: socket exploded");
  // The zero row is what keeps the driver from counting a failed case as
  // measured; the healthy case that follows is untouched.
  assert_eq!(count_row.meta.skip_reason, "");
  assert!(count_row.iter >= 1);
  assert!(count_row.ns_med > 0.0);
}

#[test]
fn opt_parse_takes_known_flag() {
  let arg_li = [
    "--json".to_string(),
    "--filter".to_string(),
    "buf".to_string(),
  ];
  let opt = opt_parse(&arg_li);
  assert!(opt.json);
  assert_eq!(opt.filter, "buf");
  assert!((opt.sec - SAMPLE_SEC).abs() < f64::EPSILON);
}
