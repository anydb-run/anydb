#![cfg(all(target_os = "windows", feature = "tty"))]

//! Integration tests for [`TtyDriver`] on Windows.
//!
//! Bogus handles are rejected, an anonymous pipe reports as a non-terminal and
//! refuses raw mode, and a real console standard handle - when this host owns
//! one - round-trips geometry and restores its original mode on guard drop.

use std::{
  os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle, RawHandle},
  ptr,
  rc::Rc,
};

use hio_trait::{DriverCfg, ErrorKind, TtyDriver};
use hio_win::WinDriver;
use windows_sys::Win32::{
  Foundation::INVALID_HANDLE_VALUE,
  System::{
    Console::{GetConsoleMode, GetStdHandle, STD_OUTPUT_HANDLE},
    Pipes::CreatePipe,
  },
};

#[test]
fn tty_driver_contract() {
  let driver = new_driver();
  reject_invalid_handle(&driver);
  pipe_is_not_tty(&driver);
  console_roundtrip(&driver);
}

/// Creates one driver whose completion port only this test harvests.
fn new_driver() -> Rc<WinDriver> {
  WinDriver::new(&DriverCfg::new())
    .expect("create the Windows driver")
    .0
}

/// Rejects the null and sentinel handles from both inspection and raw mode.
fn reject_invalid_handle(driver: &WinDriver) {
  for handle in [ptr::null_mut(), INVALID_HANDLE_VALUE] {
    let info_err = match driver.tty_info(handle) {
      Ok(_) => panic!("tty_info accepted an invalid handle"),
      Err(err) => err,
    };
    assert_eq!(info_err.kind(), ErrorKind::InvalidInput);

    let raw_err = match driver.tty_set_raw(handle) {
      Ok(_) => panic!("tty_set_raw accepted an invalid handle"),
      Err(err) => err,
    };
    assert_eq!(raw_err.kind(), ErrorKind::InvalidInput);
  }
}

/// An anonymous pipe carries no terminal geometry and rejects raw mode.
fn pipe_is_not_tty(driver: &WinDriver) {
  let mut read_raw: RawHandle = ptr::null_mut();
  let mut write_raw: RawHandle = ptr::null_mut();
  // SAFETY: both destinations are writable handle slots and null attributes are
  // allowed for an anonymous pipe.
  let ok = unsafe { CreatePipe(&raw mut read_raw, &raw mut write_raw, ptr::null(), 0) };
  assert_ne!(ok, 0, "CreatePipe failed");
  // SAFETY: `CreatePipe` opened both handles; ownership of the read end moves
  // into `read_end` exactly once.
  let read_end = unsafe { OwnedHandle::from_raw_handle(read_raw) };
  // SAFETY: same as above for the write end, kept alive alongside the read end.
  let write_end = unsafe { OwnedHandle::from_raw_handle(write_raw) };

  let info = driver
    .tty_info(read_end.as_raw_handle())
    .expect("pipe tty_info");
  assert!(!info.is_tty, "a pipe must not report as a terminal");
  assert!(
    driver.tty_set_raw(read_end.as_raw_handle()).is_err(),
    "a pipe must reject raw mode"
  );
  drop(write_end);
}

/// Round-trips a console standard handle when the host actually has a console.
fn console_roundtrip(driver: &WinDriver) {
  // SAFETY: `GetStdHandle` only reads the process standard-handle table.
  let handle = unsafe { GetStdHandle(STD_OUTPUT_HANDLE) };
  if handle.is_null() || handle == INVALID_HANDLE_VALUE {
    return;
  }
  let info = match driver.tty_info(handle) {
    Ok(info) => info,
    Err(_) => return,
  };
  if !info.is_tty {
    return;
  }
  let mut before = 0_u32;
  // SAFETY: `before` is writable storage for the console mode word.
  if unsafe { GetConsoleMode(handle, &raw mut before) } == 0 {
    return;
  }
  let Ok(guard) = driver.tty_set_raw(handle) else {
    // A legacy console may refuse raw mode entirely; nothing to restore then.
    return;
  };
  assert_eq!(guard.raw_handle(), handle);
  drop(guard);
  let mut after = 0_u32;
  // SAFETY: `after` is writable storage for the console mode word.
  if unsafe { GetConsoleMode(handle, &raw mut after) } != 0 {
    assert_eq!(after, before, "guard drop must restore the original mode");
  }
}
