#![cfg(target_os = "linux")]
#![cfg(all(feature = "uring", not(miri)))]

//! Linux idle-reclaim integration test for the `has_dirty_reclaim` boundary.
//!
//! The executor only keeps its 1 Hz reclaim timer armed while this predicate
//! reports dirty state, so a wrongly dirty answer costs an idle wake-up and a
//! wrongly clean one leaks an empty slab page until the loop grows again.

pub mod support;

use std::time::Instant;

use hio_linux::LinuxDriver;
use hio_slab::SlotKey;
use hio_trait::{DriverCfg, IoDriver};
use support::{OP_TIMEOUT, WAIT_SLICE, try_uring, uring};

/// Waits until `key` reports its completion.
fn take_until(driver: &LinuxDriver, key: SlotKey) {
  let deadline = Instant::now() + OP_TIMEOUT;
  loop {
    if uring(driver).take_slot_res(key).is_some() {
      return;
    }
    assert!(Instant::now() < deadline, "operation did not complete");
    driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
  }
}

#[test]
fn clean_driver_reports_no_dirty_reclaim() {
  let Some(driver) = try_uring(DriverCfg::new()) else {
    return;
  };
  assert!(
    !driver.has_dirty_reclaim(),
    "a fresh driver holds no reclaimable state"
  );
  assert_eq!(driver.live_slot_cnt(), 0);
  assert_eq!(uring(&driver).live_page_cnt(), 0);
}

#[test]
fn dirty_reclaim_follows_slab_page_lifecycle() {
  let Some(driver) = try_uring(DriverCfg::new()) else {
    return;
  };
  let key = uring(&driver).submit_nop().expect("submit failed");
  // One in-flight slot on a single page is active work, not idle garbage, so
  // no periodic reclaim is due while the page still owns a live slot.
  assert_eq!(driver.live_slot_cnt(), 1);
  assert_eq!(uring(&driver).live_page_cnt(), 1);
  assert!(
    !driver.has_dirty_reclaim(),
    "a single page with a live slot is not dirty"
  );

  take_until(&driver, key);
  // The page is now fully free but still open, which is exactly the idle
  // garbage a periodic reclaim has to release.
  assert_eq!(driver.live_slot_cnt(), 0);
  assert_eq!(uring(&driver).live_page_cnt(), 1);
  assert!(
    driver.has_dirty_reclaim(),
    "an empty live page must report dirty"
  );

  driver.reclaim_idle();
  assert_eq!(uring(&driver).live_page_cnt(), 0);
  assert!(
    !driver.has_dirty_reclaim(),
    "reclaim must drain the idle page"
  );
}
