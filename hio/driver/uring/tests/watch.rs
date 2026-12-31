#![cfg(all(target_os = "linux", feature = "watch"))]
#![cfg(not(miri))]

//! Integration tests for raw-descriptor waits on `io_uring`.
//!
//! `POLL_ADD` resolves its descriptor number when the kernel consumes the SQE,
//! not when the future first polls. A caller may close the waited descriptor
//! between those points, so the wait must own a duplicate instead of naming a
//! number that a later allocation can reuse.

#[path = "support/drive.rs"]
mod drive;

use std::{
  future::Future,
  os::fd::{AsRawFd, FromRawFd, OwnedFd},
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};

use drive::block_on;
use hio_trait::{DriverCfg, IoDriver, Platform, RawPollKind, WatchDriver};
use hio_uring::{UringDriver, UringPlatform};
use libc::{O_CLOEXEC, O_RDONLY, c_int, pipe2, read, write};

/// Wall-clock bound of one asynchronous operation.
const OP_TIMEOUT: Duration = Duration::from_secs(5);

/// Longest single wait handed to the ring.
const WAIT_SLICE: Duration = Duration::from_millis(10);

/// Returns `(read_end, write_end)` for one close-on-exec pipe.
fn make_pipe() -> (OwnedFd, OwnedFd) {
  let mut fd_pair = [0 as c_int; 2];
  // SAFETY: `fd_pair` provides two writable descriptor slots.
  let piped = unsafe { pipe2(fd_pair.as_mut_ptr(), O_CLOEXEC) };
  assert_eq!(piped, 0, "pipe creation failed");
  // SAFETY: each returned descriptor is fresh and owned exactly once.
  unsafe {
    (
      OwnedFd::from_raw_fd(fd_pair[0]),
      OwnedFd::from_raw_fd(fd_pair[1]),
    )
  }
}

/// Submits pending entries and waits up to [`WAIT_SLICE`].
fn drive(driver: &hio_uring::UringDriver) {
  driver.submit_wait(Some(WAIT_SLICE)).expect("wait failed");
}

/// A wait must follow the original description after its number is reused.
#[test]
fn raw_fd_wait_survives_caller_close_and_fd_reuse() {
  let (driver, _wake) = UringPlatform::new_driver(&DriverCfg::new()).expect("io_uring driver");
  let (read_end, write_end) = make_pipe();
  let watched = read_end.as_raw_fd();

  let mut fut = pin!(driver.raw_fd_wait(watched, RawPollKind::Read));
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  assert!(
    matches!(fut.as_mut().poll(&mut cx), Poll::Pending),
    "a fresh pipe must not report readiness"
  );

  // Close the descriptor the caller handed over, then put an always-readable
  // object on the same number before the SQE reaches the kernel.
  drop(read_end);
  // SAFETY: the path is a static NUL-terminated string.
  let reused = unsafe { libc::open(c"/dev/null".as_ptr(), O_RDONLY | O_CLOEXEC) };
  assert!(reused >= 0, "open failed");
  // SAFETY: `reused` is a fresh descriptor owned exactly once.
  let reused = unsafe { OwnedFd::from_raw_fd(reused) };
  assert_eq!(
    reused.as_raw_fd(),
    watched,
    "the test could not reuse the waited number"
  );

  drive(&driver);
  assert!(
    matches!(fut.as_mut().poll(&mut cx), Poll::Pending),
    "the wait followed a reused descriptor number"
  );

  // The duplicate still names the original pipe, so its writer wakes the wait.
  let msg = b"x";
  // SAFETY: `write_end` is live and `msg` is one readable byte.
  let written = unsafe { write(write_end.as_raw_fd(), msg.as_ptr().cast(), msg.len()) };
  assert_eq!(written, 1, "pipe write failed");
  let ready = block_on(&driver, fut.as_mut()).expect("pipe wait failed");
  assert!(
    ready.readable && !ready.err,
    "unexpected readiness: {ready:?}"
  );

  // The reused object stays independent of the original pipe.
  let mut byte = 0u8;
  // SAFETY: `reused` is live and `byte` is one writable byte.
  let got = unsafe { read(reused.as_raw_fd(), (&raw mut byte).cast(), 1) };
  assert_eq!(got, 0, "/dev/null should have no byte to read");
}
