#![cfg(all(target_os = "macos", feature = "watch"))]

//! Integration tests for [`MountWatchDriver`] on macOS (`EVFILT_FS` + `getfsstat`).

use std::io;

use hio_exec::Executor;
use hio_mac::{MacDriver, probe_page_byte};
use hio_trait::{
  DriverCfg, MountEvent, MountEventKind, MountWatchDriver, PathOwned, VolumeInfo, diff_mount_li,
};

/// Block size used by the synthetic records.
///
/// The diff only compares the field, so the probed page keeps the fixtures on the
/// same granularity as the host rather than pinning 4 KiB.
fn block_byte() -> u64 {
  u64::from(probe_page_byte())
}

/// Builds a mounted record for one mount point.
fn mount_ev(
  mount_point: impl Into<PathOwned>,
  fs_type: &str,
  block_size: u64,
  total_byte: u64,
  avail_byte: u64,
) -> MountEvent {
  MountEvent {
    kind: MountEventKind::Mounted,
    mount_point: mount_point.into(),
    fs_type: fs_type.to_owned(),
    vol_info: VolumeInfo {
      case_insensitive: false,
      block_size,
      total_byte,
      avail_byte,
    },
  }
}

#[test]
fn diff_ignores_free_space_churn() {
  let prev_li = vec![mount_ev("/", "apfs", block_byte(), 1000, 600)];
  let cur_li = vec![mount_ev("/", "apfs", block_byte(), 1000, 10)];
  let mut out_li = Vec::new();
  assert_eq!(diff_mount_li(&prev_li, &cur_li, &mut out_li), 0);
  assert!(out_li.is_empty());
}

#[test]
fn diff_reports_mount_unmount_and_remount() {
  let prev_li = vec![
    mount_ev("/a", "apfs", block_byte(), 1000, 500),
    mount_ev("/b", "apfs", block_byte(), 2000, 500),
  ];
  let cur_li = vec![
    mount_ev("/b", "apfs", 2 * block_byte(), 2000, 500),
    mount_ev("/c", "hfs", 512, 3000, 500),
  ];
  let mut out_li = Vec::new();
  assert_eq!(diff_mount_li(&prev_li, &cur_li, &mut out_li), 3);
  assert_eq!(out_li[0].kind, MountEventKind::Unmounted);
  assert_eq!(out_li[0].mount_point.as_bytes(), b"/a");
  assert_eq!(out_li[1].kind, MountEventKind::Remounted);
  assert_eq!(out_li[1].mount_point.as_bytes(), b"/b");
  assert_eq!(out_li[2].kind, MountEventKind::Mounted);
  assert_eq!(out_li[2].mount_point.as_bytes(), b"/c");
}

#[test]
fn mount_list_returns_root_volume() {
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::new(driver);
  let list = exec
    .block_on(async { exec.driver().mount_list().await })
    .expect("mount_list");
  assert!(!list.is_empty());
  let root = list
    .iter()
    .find(|ev| ev.mount_point.as_os_str() == "/")
    .expect("root mount must exist");
  assert_eq!(root.kind, MountEventKind::Mounted);
  assert!(!root.fs_type.is_empty());
  assert!(root.vol_info.block_size > 0);
  assert!(root.vol_info.total_byte > 0);
}

/// A close through another loop is rejected, and the consumed handle is
/// released by its owning loop on drop so the owner can register again.
#[test]
fn foreign_mount_watch_close_is_rejected() {
  let (owner, _owner_wake) = MacDriver::new(&DriverCfg::new()).expect("owner driver");
  let (other, _other_wake) = MacDriver::new(&DriverCfg::new()).expect("other driver");
  let watch = owner.mount_watch_open().expect("open mount watch");
  let err = other
    .mount_watch_close(watch)
    .expect_err("a foreign close must be rejected");
  assert_eq!(
    err.kind(),
    io::ErrorKind::InvalidInput,
    "a foreign close reports InvalidInput"
  );
  let again = owner
    .mount_watch_open()
    .expect("reopen on the owning driver");
  owner.mount_watch_close(again).expect("close the new watch");
}

#[test]
fn mount_watch_refcounts_open_and_close() {
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");
  let w1 = driver.mount_watch_open().expect("open first mount watch");
  let w2 = driver.mount_watch_open().expect("open second mount watch");
  driver.mount_watch_close(w1).expect("close first");
  driver.mount_watch_close(w2).expect("close second");

  // Re-opening after full close must re-arm `EVFILT_FS` cleanly.
  let w3 = driver.mount_watch_open().expect("re-open mount watch");
  drop(w3);
}
