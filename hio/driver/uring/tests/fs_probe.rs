#![cfg(all(target_os = "linux", feature = "fs", feature = "test-support"))]
#![cfg(not(miri))]

//! White-box cases of the inline buffered-write probe and inline-open retirement.
//!
//! The probe must retire a handle to the ring instead of running a blocking
//! `pwritev` on the event-loop thread, and one slow inline-open sample must not
//! retire the path while a streak must.

use std::{
  fs::{File, metadata, remove_file},
  os::fd::{AsRawFd, IntoRawFd},
};

use hio_test_support::tmp_path;
use hio_trait::{DriverCfg, FsExtDriver, IoSliceRaw};
use hio_uring::{
  __NOWAIT_RETRY_MAX, __Nowait, __SLOW_OPEN_STREAK, __ftruncate_blocking, __nowait_refusal,
  UringDriver,
};

#[test]
fn nowait_refusal_classifies_the_kernel_answer() {
  assert!(matches!(
    __nowait_refusal(Some(libc::EAGAIN)),
    __Nowait::Retry
  ));
  assert!(matches!(
    __nowait_refusal(Some(libc::EOPNOTSUPP)),
    __Nowait::NotSupported
  ));
  assert!(matches!(
    __nowait_refusal(Some(libc::ESPIPE)),
    __Nowait::Unsupported
  ));
  assert!(matches!(__nowait_refusal(None), __Nowait::Unsupported));
}

#[test]
fn refused_probe_streak_moves_the_handle_to_the_ring() {
  let path = tmp_path("probe_streak");
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  let raw = File::create(&path)
    .expect("create the probe file")
    .into_raw_fd();
  // SAFETY: `raw` is a live descriptor whose exclusive ownership moves into
  // the adoption call.
  let handle = unsafe { driver.file_from_raw(raw) }.expect("adopt the probe file");
  assert!(handle.__write_probe_on());

  // A completed probe clears the streak, so a single refusal never retires
  // the inline path.
  for _ in 0..__NOWAIT_RETRY_MAX - 1 {
    handle.__note_nowait(false);
  }
  handle.__note_nowait(true);
  assert!(handle.__write_probe_on());

  // A full refusal streak moves the handle straight to the ring.
  for _ in 0..__NOWAIT_RETRY_MAX {
    handle.__note_nowait(false);
  }
  assert!(!handle.__write_probe_on());

  // A retired handle never probes again, even though its descriptor is a
  // regular file.
  let payload = [0x5Au8; 8];
  let iov = [IoSliceRaw {
    ptr: payload.as_ptr(),
    len: payload.len(),
  }];
  assert!(
    handle.__try_fast_write(&iov, 0, true).is_none(),
    "a retired handle must hand its write to the ring"
  );
  assert_eq!(
    metadata(&path).expect("stat the probe file").len(),
    0,
    "the retired probe must not write through pwritev"
  );
  drop(handle);
  remove_file(&path).expect("remove the probe file");
}

#[test]
fn probe_refused_by_the_descriptor_retires_the_inline_write_path() {
  let path = tmp_path("readonly_probe");
  File::create(&path).expect("create the probe file");
  // A read-only descriptor refuses every write with `EBADF`, which the probe
  // reports as an unsupported answer instead of a sleeping retry.
  let read_only = File::open(&path).expect("reopen the probe file read-only");
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  let raw = read_only.into_raw_fd();
  // SAFETY: `raw` is a live descriptor whose exclusive ownership moves into
  // the adoption call.
  let handle = unsafe { driver.file_from_raw(raw) }.expect("adopt the probe file");
  let payload = [7u8; 4];
  let iov = [IoSliceRaw {
    ptr: payload.as_ptr(),
    len: payload.len(),
  }];
  assert!(
    handle.__try_fast_write(&iov, 0, true).is_none(),
    "a probe refused by the descriptor must hand the write to the ring"
  );
  assert!(
    handle.__nowait_off(),
    "the refusal must retire the probe for this handle"
  );
  assert!(!handle.__write_probe_on());
  drop(handle);
  remove_file(&path).expect("remove the probe file");
}

#[test]
fn blocking_truncate_fallback_resizes_the_file() {
  let path = tmp_path("ftruncate_fallback");
  let file = File::create(&path).expect("create the truncate file");
  let fd = file.as_raw_fd();
  // The fallback used when the kernel lacks `IORING_OP_FTRUNCATE` must move
  // the inode length in both directions.
  __ftruncate_blocking(fd, 4096).expect("grow the file through the fallback");
  assert_eq!(
    metadata(&path).expect("stat the grown file").len(),
    4096,
    "the fallback must extend the file"
  );
  __ftruncate_blocking(fd, 1024).expect("shrink the file through the fallback");
  assert_eq!(
    metadata(&path).expect("stat the shrunken file").len(),
    1024,
    "the fallback must shrink the file"
  );
  drop(file);
  remove_file(&path).expect("remove the truncate file");
}

#[test]
fn slow_open_streak_permanently_closes_inline_opens() {
  let Ok((driver, _wake)) = UringDriver::new(&DriverCfg::new()) else {
    return;
  };
  assert!(!driver.__open_inline_off());
  for _ in 0..__SLOW_OPEN_STREAK {
    driver.__note_open_slow(true);
  }
  assert!(
    driver.__open_inline_off(),
    "slow open samples must retire core-thread inline opens"
  );
  driver.__note_open_slow(false);
  assert!(
    driver.__open_inline_off(),
    "a retired inline open path must stay closed for this loop"
  );
}
