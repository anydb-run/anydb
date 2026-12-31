//! Regression coverage for explicit-only process-heap trimming.

#![cfg(all(feature = "std", feature = "test-support"))]

use hio_queue::{
  __test_heap::trim_call_count, MpmcSeg, MpscSeg, RawQueue, SpscSeg, trim_process_heap,
};

fn t_pop<Q: RawQueue>(q: &Q) -> Option<Q::Item> {
  // SAFETY: this single-threaded test is the sole consumer of each queue.
  unsafe { q.try_pop() }
}

#[test]
fn drop_burst_never_trims_process_heap_implicitly() {
  let before = trim_call_count();
  for round in 0..64usize {
    let spsc = SpscSeg::new();
    let mpsc = MpscSeg::new();
    let mpmc = MpmcSeg::new();
    for val in 0..1_024_usize {
      // SAFETY: this single-threaded loop is the sole producer.
      unsafe { spsc.push(round ^ val) };
      mpsc.push(round ^ val);
      mpmc.push(round ^ val);
    }
    assert_eq!(t_pop(&spsc), Some(round));
    assert_eq!(t_pop(&mpsc), Some(round));
    assert_eq!(t_pop(&mpmc), Some(round));
    drop((spsc, mpsc, mpmc));
  }
  assert_eq!(
    trim_call_count(),
    before,
    "segmented queue teardown must not request a process heap trim"
  );
  let _ = trim_process_heap();
  assert_eq!(trim_call_count(), before + 1);
}
