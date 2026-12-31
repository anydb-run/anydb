#![cfg(all(target_os = "linux", feature = "proc"))]
#![cfg(not(miri))]

//! Fork integration test of the `close_range` fallback walker.
//!
//! The child side forks for real: the fallback walk must close every
//! unprotected descriptor even when its own `/proc/self/fd` directory
//! descriptor sits in the middle of the open number range, where closing it
//! would abort the enumeration.

use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

use hio_linux_sys::proc::close_via_proc;
use libc::{_exit, F_GETFD, O_CLOEXEC, O_RDONLY, c_int, fcntl, fork, open, waitpid};

/// Descriptors the fallback walk has to close in one batch-spanning pass.
const FD_CNT: usize = 192;

/// Descriptors still open in the child after the one hole is dropped.
const OPEN_CNT: usize = FD_CNT - 1;

/// Index of the descriptor dropped before the walk, so its number becomes the
/// lowest free slot and the walk opens its own directory there.
const HOLE_IDX: usize = 8;

/// The fallback walk closes every descriptor even when its own directory
/// descriptor sits in the middle of the number range.
#[test]
fn a_mid_range_directory_handle_does_not_stop_the_walk() {
  let null = c"/dev/null";
  let mut fd_li: Vec<OwnedFd> = (0..FD_CNT)
    .map(|_| {
      // SAFETY: the path is NUL-terminated and `open` only touches this
      // process's descriptor table.
      let raw = unsafe { open(null.as_ptr(), O_RDONLY | O_CLOEXEC) };
      assert!(raw >= 0, "descriptor setup failed");
      // SAFETY: `raw` is a fresh descriptor owned by this value.
      unsafe { OwnedFd::from_raw_fd(raw) }
    })
    .collect();
  // The hole makes the walk's own directory descriptor land below the fds
  // that are still open, exactly where closing it aborts the enumeration.
  drop(fd_li.remove(HOLE_IDX));
  let mut raw_li = [0 as RawFd; FD_CNT];
  for (slot, fd) in raw_li.iter_mut().zip(&fd_li) {
    *slot = fd.as_raw_fd();
  }
  // SAFETY: `fork` duplicates this process; the child below only calls
  // async-signal-safe entry points and exits without unwinding.
  let pid = unsafe { fork() };
  assert!(pid >= 0, "fork failed");
  if pid == 0 {
    close_via_proc(&[], u32::MAX);
    let leaked = raw_li[..OPEN_CNT].iter().any(|&fd| {
      // SAFETY: `F_GETFD` only reads the descriptor flags.
      unsafe { fcntl(fd, F_GETFD) >= 0 }
    });
    // SAFETY: `_exit` terminates the forked child without running
    // destructors, which is what a post-`fork` child requires.
    unsafe { _exit(if leaked { 1 } else { 0 }) }
  }
  let mut status: c_int = 0;
  // SAFETY: `pid` is the child just created and `status` is writable.
  let reaped = unsafe { waitpid(pid, &raw mut status, 0) };
  assert_eq!(reaped, pid, "child was not reaped");
  assert!(libc::WIFEXITED(status), "child did not exit normally");
  assert_eq!(
    libc::WEXITSTATUS(status),
    0,
    "the fallback walk leaked descriptors"
  );
}
