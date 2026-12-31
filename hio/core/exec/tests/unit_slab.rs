//! Block reuse, class bounds and idle reclaim of the task slab.

#![cfg(feature = "std")]

use hio_exec::{
  __test_slab::{
    __BLOCK_ALIGN as BLOCK_ALIGN, __CLASS_CNT as CLASS_CNT, __CLASS_SIZE_LI as CLASS_SIZE_LI,
    alloc, block_cnt_of, class_of, free, has_cached, reclaim_idle,
  },
  CoreContext, RECLAIM_INTERVAL_NS,
};

#[test]
fn reuses_the_same_class_block_address() {
  reclaim_idle();
  reclaim_idle();
  let first = alloc(0);
  free(0, first);
  let second = alloc(0);
  assert_eq!(first, second);
  free(0, second);
}

#[test]
fn idle_reclaim_keeps_recent_and_releases_stale() {
  reclaim_idle();
  reclaim_idle();
  let block = alloc(0);
  free(0, block);
  assert!(has_cached());

  reclaim_idle();
  assert!(has_cached());

  reclaim_idle();
  assert!(!has_cached());
}

#[test]
fn class_of_bounds_the_pooled_cell() {
  assert_eq!(class_of(1, 1), Some(0));
  assert_eq!(
    class_of(CLASS_SIZE_LI[CLASS_CNT - 1], BLOCK_ALIGN),
    Some(CLASS_CNT - 1)
  );
  assert_eq!(class_of(CLASS_SIZE_LI[CLASS_CNT - 1] + 1, 8), None);
  assert_eq!(class_of(8, BLOCK_ALIGN + 1), None);
}

#[test]
fn page_reclaims_when_every_block_is_free() {
  reclaim_idle();
  reclaim_idle();
  let block_li: Vec<_> = (0..block_cnt_of(0)).map(|_| alloc(0)).collect();
  for block in block_li {
    free(0, block);
  }
  reclaim_idle();
  reclaim_idle();
  let fresh = alloc(0);
  assert_eq!(fresh.as_ptr().addr() % BLOCK_ALIGN, 0);
  free(0, fresh);
}

#[test]
fn saturated_clock_slab_reclaim_has_no_deadline() {
  reclaim_idle();
  let block = alloc(0);
  free(0, block);
  assert!(has_cached());

  let ctx = CoreContext::with_now_ns(u64::MAX);
  assert_eq!(ctx.next_slab_reclaim_ns(), None);
  assert_eq!(ctx.next_wakeup_ns(), None);

  let ctx = CoreContext::with_now_ns(u64::MAX - RECLAIM_INTERVAL_NS);
  assert_eq!(ctx.next_slab_reclaim_ns(), Some(u64::MAX));
}
