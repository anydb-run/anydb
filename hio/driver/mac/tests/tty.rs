#![cfg(all(target_os = "macos", feature = "tty"))]

//! Integration tests for [`TtyDriver`] on macOS (PTY `termios`/`winsize`).

use std::{
  mem::MaybeUninit,
  os::fd::{AsRawFd, FromRawFd, OwnedFd},
  ptr::null_mut,
};

use hio_mac::MacDriver;
use hio_trait::{DriverCfg, TtyDriver};
use libc::{EBADF, ICANON, c_int, openpty, pipe, tcflag_t, tcgetattr, termios};

#[test]
fn tty_info_and_raw_mode_guard_on_pty_and_pipe() {
  let (driver, _wake) = MacDriver::new(&DriverCfg::new()).expect("driver");

  assert_eq!(
    driver.tty_info(-1).expect_err("reject -1").raw_os_error(),
    Some(EBADF)
  );

  // Pipe is not a TTY.
  let mut pipe_fd = [0; 2];
  // SAFETY: valid 2-int array.
  assert_eq!(unsafe { pipe(pipe_fd.as_mut_ptr()) }, 0);
  // SAFETY: fresh pipe fds.
  let _prd = unsafe { OwnedFd::from_raw_fd(pipe_fd[0]) };
  // SAFETY: fresh pipe fds.
  let _pwr = unsafe { OwnedFd::from_raw_fd(pipe_fd[1]) };
  let pinfo = driver.tty_info(pipe_fd[0]).expect("pipe tty_info");
  assert!(!pinfo.is_tty);

  // Allocate real pseudo-terminal pair via `openpty`.
  let mut master: c_int = -1;
  let mut slave: c_int = -1;
  // SAFETY: `master` and `slave` are writable `c_int` destinations; optional pointers null.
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
  // SAFETY: freshly created pty fds.
  let _master_fd = unsafe { OwnedFd::from_raw_fd(master) };
  // SAFETY: freshly created pty fds.
  let slave_fd = unsafe { OwnedFd::from_raw_fd(slave) };

  let info = driver.tty_info(slave_fd.as_raw_fd()).expect("pty info");
  assert!(info.is_tty);

  let mut before = MaybeUninit::<termios>::zeroed();
  assert_eq!(
    // SAFETY: `before` is zero-initialized writable storage for `tcgetattr`.
    unsafe { tcgetattr(slave_fd.as_raw_fd(), before.as_mut_ptr()) },
    0
  );
  // SAFETY: zero-initialization initialized every byte; `tcgetattr` only
  // overwrites the kernel fields.
  let before = unsafe { before.assume_init() };

  {
    let raw_guard = driver.tty_set_raw(slave_fd.as_raw_fd()).expect("set raw");
    let mut during = MaybeUninit::<termios>::zeroed();
    assert_eq!(
      // SAFETY: `during` is zero-initialized writable storage for `tcgetattr`.
      unsafe { tcgetattr(raw_guard.raw_fd(), during.as_mut_ptr()) },
      0
    );
    // SAFETY: zero-initialization initialized every byte; `tcgetattr` only
    // overwrites the kernel fields.
    let during = unsafe { during.assume_init() };
    assert_eq!(during.c_lflag & ICANON, 0, "raw mode must clear ICANON");
  }

  // Darwin kernel may transiently toggle PENDIN (0x2000_0000) in c_lflag across tcsetattr.
  const DARWIN_PENDIN: tcflag_t = 0x2000_0000;
  let mut after = MaybeUninit::<termios>::zeroed();
  assert_eq!(
    // SAFETY: `after` is zero-initialized writable storage for `tcgetattr`.
    unsafe { tcgetattr(slave_fd.as_raw_fd(), after.as_mut_ptr()) },
    0
  );
  // SAFETY: zero-initialization initialized every byte; `tcgetattr` only
  // overwrites the kernel fields.
  let after = unsafe { after.assume_init() };
  assert_eq!(
    after.c_lflag & !DARWIN_PENDIN,
    before.c_lflag & !DARWIN_PENDIN,
    "dropping MacRawGuard must restore original termios"
  );
  assert_eq!(
    after.c_lflag & ICANON,
    before.c_lflag & ICANON,
    "dropping MacRawGuard must restore ICANON"
  );
}
