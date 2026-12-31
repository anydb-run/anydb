#![cfg(all(target_os = "linux", feature = "fs"))]
#![cfg(not(miri))]

//! Extended file operations of the `io_uring` completion loop.
//!
//! The adoption entry takes a pre-opened descriptor into a file handle. A
//! descriptor that could survive `execve` would leak into every child process,
//! so the case below proves adoption marks it close-on-exec before handing the
//! handle back.

use std::{
  fs,
  os::fd::{AsRawFd, IntoRawFd, RawFd},
};

use fs::File;
use hio_test_support::tmp_path;
use hio_trait::{DriverCfg, FsExtDriver};
use hio_uring::UringDriver;

/// Reads one descriptor flag set.
fn fd_flags(fd: RawFd) -> libc::c_int {
  // SAFETY: `fd` is open for the duration of the call, and `F_GETFD` only reads
  // its descriptor flags.
  unsafe { libc::fcntl(fd, libc::F_GETFD) }
}

#[test]
fn file_from_raw_marks_the_adopted_descriptor_close_on_exec() {
  let (driver, _wake) = UringDriver::new(&DriverCfg::new()).expect("io_uring driver");
  let path = tmp_path("cloexec");
  let raw = File::create(&path).expect("create temp file").into_raw_fd();
  // Clear the flag first so the assertion below proves adoption set it rather
  // than inheriting it from the descriptor `File::create` returned.
  assert_eq!(
    // SAFETY: `raw` is open and owned by this test until adoption below.
    unsafe { libc::fcntl(raw, libc::F_SETFD, 0) },
    0,
    "clear FD_CLOEXEC"
  );
  // SAFETY: exclusive ownership moves from `into_raw_fd` into the adoption call.
  let file = unsafe { driver.file_from_raw(raw) }.expect("adopt raw fd");
  let flags = fd_flags(file.as_raw_fd());
  assert!(flags >= 0, "read back descriptor flags");
  assert_ne!(
    flags & libc::FD_CLOEXEC,
    0,
    "adopted descriptor must stay close-on-exec"
  );
  drop(file);
  let _ = fs::remove_file(&path);
}
