#![cfg(all(target_os = "linux", feature = "tty"))]
#![cfg(not(miri))]

//! Integration tests for [`TtyDriver`] on Linux under both event loops.
//!
//! Each backend must reject a negative handle, report a pipe as a non-terminal,
//! and switch a real pseudo-terminal into raw mode behind a guard whose drop
//! restores the original [`termios`] attributes.

pub mod support;

use std::{
  mem::MaybeUninit,
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  ptr::null_mut,
};

use hio_linux::{LinuxBackend, LinuxDriver};
use hio_trait::TtyDriver;
use libc::{EBADF, ICANON, c_int, openpty, pipe, tcgetattr, termios};
use support::try_driver;

#[test]
fn tty_driver_contract_on_both_backend() {
  run_backend(LinuxBackend::IoUring);
  run_backend(LinuxBackend::Epoll);
}

/// Runs the full contract against one event loop, skipping unavailable loops.
fn run_backend(backend: LinuxBackend) {
  let Some(driver) = try_driver(backend) else {
    return;
  };
  reject_invalid_handle(&driver);
  pipe_is_not_tty(&driver);
  raw_guard_restores_termios(&driver);
}

/// Reads the current attributes of `fd`.
fn read_termios(fd: RawFd) -> termios {
  let mut term = MaybeUninit::<termios>::zeroed();
  // SAFETY: `term` is zero-initialized writable storage of
  // `size_of::<termios>()` bytes, so every byte is valid for `tcgetattr` to
  // overwrite.
  let rc = unsafe { tcgetattr(fd, term.as_mut_ptr()) };
  assert_eq!(rc, 0, "tcgetattr failed");
  // SAFETY: zero-initialization guarantees every byte of `term` is initialized;
  // `tcgetattr` only writes the kernel fields, so the musl `c_cc` tail beyond
  // the kernel `NCCS` count keeps its zero bytes.
  unsafe { term.assume_init() }
}

/// Rejects a negative handle from both inspection and raw-mode entry.
fn reject_invalid_handle(driver: &LinuxDriver) {
  let info_err = match driver.tty_info(-1) {
    Ok(_) => panic!("tty_info accepted -1"),
    Err(err) => err,
  };
  assert_eq!(info_err.raw_os_error(), Some(EBADF));

  let raw_err = match driver.tty_set_raw(-1) {
    Ok(_) => panic!("tty_set_raw accepted -1"),
    Err(err) => err,
  };
  assert_eq!(raw_err.raw_os_error(), Some(EBADF));
}

/// A pipe carries no terminal geometry.
fn pipe_is_not_tty(driver: &LinuxDriver) {
  let mut fd = [0; 2];
  // SAFETY: `fd` is a valid two-element array receiving both pipe ends.
  assert_eq!(unsafe { pipe(fd.as_mut_ptr()) }, 0, "pipe failed");
  // SAFETY: the call above opened both descriptors; each is adopted once.
  let read_end = unsafe { OwnedFd::from_raw_fd(fd[0]) };
  // SAFETY: the call above opened both descriptors; each is adopted once.
  let write_end = unsafe { OwnedFd::from_raw_fd(fd[1]) };
  let info = driver
    .tty_info(read_end.as_raw_fd())
    .expect("pipe tty_info");
  assert!(!info.is_tty, "a pipe must not report as a terminal");
  drop(write_end);
}

/// Raw mode clears `ICANON` and the guard restores the prior attributes.
fn raw_guard_restores_termios(driver: &LinuxDriver) {
  let mut master: c_int = -1;
  let mut slave: c_int = -1;
  // SAFETY: both destinations are writable `c_int` slots and the optional
  // name/termios/winsize pointers are null as the API allows.
  let rc = unsafe {
    openpty(
      &raw mut master,
      &raw mut slave,
      null_mut(),
      null_mut(),
      null_mut(),
    )
  };
  assert_eq!(rc, 0, "openpty failed");
  // SAFETY: `openpty` created both descriptors; the master is only kept alive.
  let _master = unsafe { OwnedFd::from_raw_fd(master) };
  // SAFETY: `openpty` created both descriptors; the slave is owned below.
  let slave = unsafe { OwnedFd::from_raw_fd(slave) };
  let fd = slave.as_raw_fd();

  let info = driver.tty_info(fd).expect("pty tty_info");
  assert!(info.is_tty, "a pty slave must report as a terminal");

  let before = read_termios(fd);
  {
    let guard = driver.tty_set_raw(fd).expect("tty_set_raw");
    assert_eq!(
      guard.raw_fd(),
      fd,
      "guard must govern the requested terminal"
    );
    let during = read_termios(guard.raw_fd());
    assert_eq!(during.c_lflag & ICANON, 0, "raw mode must clear ICANON");
  }
  let after = read_termios(fd);
  assert_eq!(after.c_iflag, before.c_iflag, "drop must restore c_iflag");
  assert_eq!(after.c_oflag, before.c_oflag, "drop must restore c_oflag");
  assert_eq!(after.c_cflag, before.c_cflag, "drop must restore c_cflag");
  assert_eq!(after.c_lflag, before.c_lflag, "drop must restore c_lflag");
  assert_eq!(after.c_cc, before.c_cc, "drop must restore c_cc");
}
