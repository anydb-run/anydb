//! Regression coverage for trimming the `RetireSlot` retire list.

use hio_queue::RetireSlot;

#[test]
fn trim_retired_releases_boxes_and_recycles_nodes() {
  let slot = RetireSlot::new(Box::new(0_u64));
  for round in 1..=8_u64 {
    let fresh = slot.replace(Box::new(round));
    assert!(!fresh.is_null());
  }
  assert_eq!(slot.retired_len(), 8);

  // Trimming frees every retired box while the current one stays published.
  assert_eq!(slot.trim_retired(), 8);
  assert_eq!(slot.retired_len(), 0);
  assert_eq!(slot.trim_retired(), 0);
  assert!(!slot.load().is_null());

  // Replacements after a trim retire cleanly without reusing stale shells.
  for round in 9..=12_u64 {
    let fresh = slot.replace(Box::new(round));
    assert!(!fresh.is_null());
  }
  assert_eq!(slot.retired_len(), 4);

  let mut out_li = slot.close();
  assert_eq!(slot.retired_len(), 0);
  let mut value_li: Vec<u64> = out_li.iter_mut().map(|boxed| **boxed).collect();
  value_li.sort_unstable();
  assert_eq!(value_li, vec![8, 9, 10, 11, 12]);
  assert!(slot.load().is_null());
}

#[test]
fn swap_out_retires_the_current_box_for_trim() {
  let slot: RetireSlot<u32> = RetireSlot::empty();
  assert!(slot.load().is_null());
  assert_eq!(slot.retired_len(), 0);
  assert_eq!(slot.trim_retired(), 0);

  let fresh = slot.replace(Box::new(3_u32));
  assert_eq!(slot.load(), fresh);
  let old = slot.swap_out();
  assert_eq!(old, fresh);
  assert!(slot.load().is_null());
  assert_eq!(slot.retired_len(), 1);
  assert_eq!(slot.trim_retired(), 1);
  assert_eq!(slot.retired_len(), 0);
}

#[test]
fn concurrent_replace_and_trim_retired_never_underflow_or_corrupt() {
  use core::sync::atomic::{AtomicUsize, Ordering};
  use std::thread;

  let slot = RetireSlot::new(Box::new(0_usize));
  let replacer_cnt = if cfg!(miri) { 2_usize } else { 4_usize };
  let trimmer_cnt = if cfg!(miri) { 1_usize } else { 2_usize };
  let rounds = if cfg!(miri) { 32_usize } else { 10_000_usize };
  let total_replaces = replacer_cnt * rounds;

  let active_replacers = AtomicUsize::new(replacer_cnt);
  let trimmed = AtomicUsize::new(0);

  thread::scope(|scope| {
    let slot_ref = &slot;
    let active_ref = &active_replacers;
    for tid in 0..replacer_cnt {
      scope.spawn(move || {
        for idx in 0..rounds {
          let ptr = slot_ref.replace(Box::new(tid * rounds + idx + 1));
          assert!(!ptr.is_null());
          let obs = slot_ref.retired_len();
          assert!(
            obs <= total_replaces,
            "retired_len underflowed or exceeded total replaces: {obs} > {total_replaces}"
          );
        }
        active_ref.fetch_sub(1, Ordering::AcqRel);
      });
    }
    for _ in 0..trimmer_cnt {
      scope.spawn(|| {
        while active_replacers.load(Ordering::Acquire) > 0 {
          let freed = slot.trim_retired();
          trimmed.fetch_add(freed, Ordering::AcqRel);
          let obs = slot.retired_len();
          assert!(
            obs <= total_replaces,
            "retired_len underflowed during concurrent trim: {obs} > {total_replaces}"
          );
          thread::yield_now();
        }
        let tail = slot.trim_retired();
        trimmed.fetch_add(tail, Ordering::AcqRel);
      });
    }
  });
  let leftover = slot.close();
  assert_eq!(slot.retired_len(), 0);
  assert_eq!(
    trimmed.load(Ordering::Acquire) + leftover.len(),
    total_replaces + 1
  );
}
