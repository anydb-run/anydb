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

  // Replacements after a trim reuse the recycled node shells.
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
