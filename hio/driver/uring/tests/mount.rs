#![cfg(all(target_os = "linux", feature = "watch"))]
#![cfg(not(miri))]

//! Integration tests of [`MountWatchDriver`] on the `io_uring` completion loop.
//!
//! The snapshot and lifecycle cases run in the test process. A wait that a
//! different loop submits, or a close that it issues, must be rejected instead
//! of polling or releasing a descriptor the owning loop prepared.

#[path = "support/drive.rs"]
mod drive;

use std::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use drive::block_on;
use hio_trait::{DriverCfg, ErrorKind, IoDriver, MountEventKind, MountWatchDriver};
use hio_uring::UringDriver;

/// Wall-clock bound of one asynchronous operation.
const OP_TIMEOUT: Duration = Duration::from_secs(10);

/// Sleep slice used between completion polls.
const WAIT_SLICE: Duration = Duration::from_millis(20);

#[test]
fn mount_list_reports_a_mount_point() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  let event_li = block_on(&driver, driver.mount_list()).expect("snapshot the mount table");
  assert!(
    !event_li.is_empty(),
    "a Linux host always mounts at least its root filesystem"
  );
  for event in &event_li {
    assert_eq!(
      event.kind,
      MountEventKind::Mounted,
      "a snapshot entry is a mount: {event:?}"
    );
    assert!(
      !event.mount_point.is_empty(),
      "a mount point is never empty: {event:?}"
    );
    assert!(
      !event.fs_type.is_empty(),
      "a mount names its filesystem type: {event:?}"
    );
  }
  // A synthetic mount such as `nsfs` refuses `statfs` and keeps the default
  // geometry, so at least one real filesystem must still report a block size.
  assert!(
    event_li.iter().any(|event| event.vol_info.block_size > 0),
    "no mounted volume reported a transfer block size: {event_li:?}"
  );
  // The snapshot is ordered by raw mount-point bytes, which also makes its
  // mount points unique.
  for pair in event_li.windows(2) {
    assert!(
      pair[0].mount_point.as_bytes() < pair[1].mount_point.as_bytes(),
      "the snapshot is not strictly sorted: {pair:?}"
    );
  }
}

#[test]
fn mount_watch_open_close_and_drop_is_idempotent() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  let first = driver
    .mount_watch_open()
    .expect("open the first mount watch");
  let second = driver
    .mount_watch_open()
    .expect("open the second mount watch");
  driver
    .mount_watch_close(first)
    .expect("close the first mount watch");
  // Dropping a watch must release its descriptor exactly like a close.
  drop(second);
  let third = driver.mount_watch_open().expect("reopen the mount watch");
  driver
    .mount_watch_close(third)
    .expect("close the reopened watch");
  // The loop stays usable for a full snapshot after every watch is gone.
  let event_li = block_on(&driver, driver.mount_list()).expect("snapshot after closing");
  assert!(!event_li.is_empty());
}

#[test]
fn cancelled_wait_leaves_the_driver_usable() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  let watch = driver.mount_watch_open().expect("open the mount watch");
  let mut out_li = Vec::new();
  let deadline = Instant::now() + OP_TIMEOUT;
  loop {
    let polled = {
      // Leaving the block drops the future, which must cancel the ring entry
      // without disturbing the handle's snapshot.
      let mut fut = pin!(driver.mount_watch_next(&watch, &mut out_li));
      fut.as_mut().poll(&mut Context::from_waker(Waker::noop()))
    };
    // A cancelled ring entry is reaped by a later turn, so pump one no-op and
    // then drain completions until the orphaned slot is released.
    block_on(&driver, driver.nop()).expect("the cancellation no-op did not complete");
    let drain_deadline = Instant::now() + OP_TIMEOUT;
    while driver.live_slot_cnt() > 0 && Instant::now() < drain_deadline {
      driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
    }
    assert_eq!(
      driver.live_slot_cnt(),
      0,
      "a cancelled wait leaked its ring slot"
    );
    match polled {
      Poll::Pending => break,
      // A concurrent host mount change can satisfy the wait before it parks;
      // consume the event and park again on the now-settled table.
      Poll::Ready(Ok(_)) => assert!(
        Instant::now() < deadline,
        "the mount table never settled for the cancelled-wait case"
      ),
      Poll::Ready(Err(err)) => panic!("the mount wait failed: {err}"),
    }
  }
  let other = driver
    .mount_watch_open()
    .expect("open a watch after a cancelled wait");
  driver
    .mount_watch_close(other)
    .expect("close the second watch");
  driver
    .mount_watch_close(watch)
    .expect("close the cancelled watch");
  let event_li = block_on(&driver, driver.mount_list()).expect("snapshot after a cancelled wait");
  assert!(!event_li.is_empty());
}

#[test]
fn foreign_driver_is_rejected() {
  let (owner, _owner_wake) = UringDriver::new(&DriverCfg::new()).expect("owner io_uring driver");
  let (other, _other_wake) = UringDriver::new(&DriverCfg::new()).expect("other io_uring driver");
  let watch = owner.mount_watch_open().expect("open the mount watch");
  let mut out_li = Vec::new();
  let err = block_on(&other, other.mount_watch_next(&watch, &mut out_li))
    .expect_err("another loop awaited a mount watch it does not own");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  let err = other
    .mount_watch_close(watch)
    .expect_err("another loop closed a mount watch it does not own");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  // The rejected close consumed the handle, so the owner can open a fresh one.
  let again = owner.mount_watch_open().expect("reopen the mount watch");
  owner
    .mount_watch_close(again)
    .expect("close the reopened watch");
  let event_li = block_on(&owner, owner.mount_list()).expect("snapshot after a foreign close");
  assert!(!event_li.is_empty());
}
