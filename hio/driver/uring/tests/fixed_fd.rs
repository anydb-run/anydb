#![cfg(all(target_os = "linux", feature = "fs"))]
#![cfg(not(miri))]

//! Fixed-descriptor registration of opened files.
//!
//! The file layer takes a slot in the loop's fixed table when one is free, so
//! its transfers address an index instead of a descriptor. The cases below walk
//! the lifecycle: a full table falls back to the raw descriptor, and a close
//! returns its index to the table so the next open can reuse it.

#[path = "support/drive.rs"]
mod drive;

use std::{fs, path::Path, time::Duration};

use drive::block_on;
use hio_test_support::tmp_path;
use hio_trait::{DriverCfg, FsDriver, OpenOpt, PathOwned};
use hio_uring::UringDriver;

/// Wall-clock bound of one asynchronous operation.
const OP_TIMEOUT: Duration = Duration::from_secs(5);

/// Sleep slice used between completion polls.
const WAIT_SLICE: Duration = Duration::from_millis(5);

/// Opens one file with read and write access, creating it when missing.
fn open_rw(driver: &UringDriver, path: &Path) -> hio_uring::UringFile {
  let owned = PathOwned::from(path);
  let opt = OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true);
  block_on(driver, driver.file_open(owned.as_view(), opt)).expect("open")
}

/// Writes and reads back one payload through the file handle.
fn round_trip(driver: &UringDriver, file: &hio_uring::UringFile, payload: &[u8]) {
  let (res, _buf) = block_on(driver, driver.file_write_at(file, payload.to_vec(), 0));
  assert_eq!(res.expect("write"), payload.len());
  let (res, buf) = block_on(
    driver,
    driver.file_read_at(file, vec![0u8; payload.len()], 0),
  );
  let read = res.expect("read");
  assert_eq!(&buf[..read], payload);
}

#[test]
fn a_full_table_falls_back_and_a_close_reuses_the_slot() {
  let (driver, _wake) = UringDriver::new(
    &DriverCfg::new()
      .with_fixed_fd_cap(1)
      .with_inline_probe(false),
  )
  .expect("io_uring driver");
  assert_eq!(driver.fixed_fd_cap(), 1);

  let first = tmp_path("a");
  let second = tmp_path("b");
  let third = tmp_path("c");

  let file_a = open_rw(&driver, &first);
  assert!(
    driver.fixed_fd_active(),
    "fixed-file table must register on first file open on Linux io_uring"
  );
  assert!(file_a.fixed_idx().is_some(), "first file must claim slot");
  assert_eq!(driver.fixed_fd_live_cnt(), 1);

  // The table has one slot, so the second file keeps its raw descriptor while
  // every operation still succeeds.
  let file_b = open_rw(&driver, &second);
  assert!(
    file_b.fixed_idx().is_none(),
    "full table must leave second file on raw descriptor"
  );
  assert_eq!(
    driver.fixed_fd_live_cnt(),
    1,
    "a full table must not hand out a second slot"
  );
  round_trip(&driver, &file_a, b"first-payload");
  let ops_after_a = driver.fixed_fd_op_cnt();
  assert!(
    ops_after_a >= 2,
    "file_a write and read must use registered fixed fd (>= 2 SQEs)"
  );
  round_trip(&driver, &file_b, b"second-payload");
  assert_eq!(
    driver.fixed_fd_op_cnt(),
    ops_after_a,
    "raw-fd fallback file_b must not increment fixed_fd_op_cnt"
  );

  block_on(&driver, driver.file_close(file_a)).expect("close first");
  assert_eq!(driver.fixed_fd_live_cnt(), 0, "the close returns its slot");

  // The released index is handed to the next open instead of growing the table.
  let file_c = open_rw(&driver, &third);
  assert!(
    file_c.fixed_idx().is_some(),
    "third file must reuse released fixed slot"
  );
  assert_eq!(driver.fixed_fd_live_cnt(), 1);
  round_trip(&driver, &file_c, b"third-payload");
  assert!(
    driver.fixed_fd_op_cnt() >= ops_after_a + 2 && driver.fixed_fd_op_cnt() >= 4,
    "file_c write and read must reuse registered fixed fd (>= 4 total SQEs)"
  );

  block_on(&driver, driver.file_close(file_b)).expect("close second");
  block_on(&driver, driver.file_close(file_c)).expect("close third");
  assert_eq!(driver.fixed_fd_live_cnt(), 0);
  assert_eq!(
    driver.fixed_fd_clear_fail_cnt(),
    0,
    "healthy slot clears must not count tolerated failures"
  );

  let _ = fs::remove_file(first);
  let _ = fs::remove_file(second);
  let _ = fs::remove_file(third);
}
