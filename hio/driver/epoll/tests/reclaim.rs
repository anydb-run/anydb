#![cfg(target_os = "linux")]

//! Idle-reclaim boundary of the `epoll` backend.
//!
//! The executor keeps its 1 Hz reclaim timer armed only while
//! `has_dirty_reclaim` reports work. A fresh loop preallocates its event batch
//! and owns no hook or slot, so the predicate must stay clean until something
//! is actually reclaimable.

use std::rc::Rc;

use hio_epoll::{EpollDriver, EpollPlatform};
use hio_trait::{DriverCfg, IoDriver, Platform};

/// Creates one driver with the default geometry.
fn new_driver() -> Rc<EpollDriver> {
  EpollPlatform::new_driver(&DriverCfg::new())
    .expect("create the epoll driver")
    .0
}

/// A fresh readiness loop has nothing to reclaim.
#[test]
fn a_fresh_loop_reports_no_dirty_reclaim() {
  let driver = new_driver();
  assert!(
    !driver.has_dirty_reclaim(),
    "the preallocated event batch is not reclaimable state"
  );
}
