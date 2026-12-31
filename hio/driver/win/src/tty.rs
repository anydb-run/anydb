#![cfg(all(target_os = "windows", feature = "tty"))]

//! Windows console geometry and raw-mode guard implementing [`TtyDriver`].
//!
//! A handle is a terminal only when `GetFileType` reports `FILE_TYPE_CHAR` and
//! the console API accepts it, which keeps pipes, files and the `NUL` device out.
//! Raw mode clears the three input buffering flags and asks for virtual-terminal
//! input, behind an RAII guard that restores the captured mode when it drops.
//! Process signal waiting lives in the orthogonal `signal` feature.

use std::{io, os::windows::io::RawHandle};

use hio_trait::{IoError, IoResult, TtyDriver, TtyInfo};
use windows_sys::Win32::{
  Foundation::{ERROR_INVALID_PARAMETER, GetLastError},
  Storage::FileSystem::{FILE_TYPE_CHAR, FILE_TYPE_UNKNOWN, GetFileType},
  System::Console::{
    CONSOLE_SCREEN_BUFFER_INFO, ENABLE_ECHO_INPUT, ENABLE_LINE_INPUT, ENABLE_PROCESSED_INPUT,
    ENABLE_VIRTUAL_TERMINAL_INPUT, GetConsoleMode, GetConsoleScreenBufferInfo, SetConsoleMode,
  },
};

use crate::{error::check_handle, iocp::WinDriver};

/// Message returned when a console handle is null or `INVALID_HANDLE_VALUE`.
const TXT_INVALID_HANDLE: &str = "invalid Windows console handle";

/// Input buffering flags raw mode clears so keystrokes arrive unbuffered.
const INPUT_STRIP: u32 = ENABLE_LINE_INPUT | ENABLE_ECHO_INPUT | ENABLE_PROCESSED_INPUT;

/// RAII console guard that restores the prior input mode on drop.
pub struct WinRawGuard {
  handle: RawHandle,
  orig_mode: u32,
}

impl WinRawGuard {
  /// Underlying console handle governed by this guard.
  #[inline]
  pub fn raw_handle(&self) -> RawHandle {
    self.handle
  }
}

impl Drop for WinRawGuard {
  fn drop(&mut self) {
    // SAFETY: `self.orig_mode` was captured from `GetConsoleMode(self.handle)`
    // when entering raw mode, and `self.handle` is still the console it governs.
    unsafe {
      let _ = SetConsoleMode(self.handle, self.orig_mode);
    }
  }
}

/// Reads the visible window width and height from a console screen buffer.
fn window_size(handle: RawHandle) -> (u16, u16) {
  let mut info = CONSOLE_SCREEN_BUFFER_INFO::default();
  // SAFETY: `info` is writable storage for one `CONSOLE_SCREEN_BUFFER_INFO`
  // structure; a rejected handle only leaves it untouched and returns zero.
  if unsafe { GetConsoleScreenBufferInfo(handle, &raw mut info) } == 0 {
    return (0, 0);
  }
  let col = (info.srWindow.Right - info.srWindow.Left + 1).max(0) as u16;
  let row = (info.srWindow.Bottom - info.srWindow.Top + 1).max(0) as u16;
  (col, row)
}

/// Inspects whether `handle` is a console and reads its current columns/rows.
fn tty_info(handle: RawHandle) -> IoResult<TtyInfo> {
  check_handle(handle, TXT_INVALID_HANDLE)?;
  // SAFETY: `GetFileType` only inspects handle metadata and never dereferences a
  // pointer.
  let file_type = unsafe { GetFileType(handle) };
  if file_type == FILE_TYPE_UNKNOWN {
    // SAFETY: `GetLastError` reads the calling thread's error slot.
    let code = unsafe { GetLastError() };
    if code != 0 {
      return Err(IoError::from(io::Error::last_os_error()));
    }
  }
  if file_type != FILE_TYPE_CHAR {
    return Ok(TtyInfo::default());
  }
  let mut mode = 0_u32;
  // SAFETY: `mode` is writable storage for the console mode word; a handle that
  // is `FILE_TYPE_CHAR` without a console (such as `NUL`) returns zero.
  if unsafe { GetConsoleMode(handle, &raw mut mode) } == 0 {
    return Ok(TtyInfo::default());
  }
  // An input console handle has a mode but no screen buffer, so geometry stays
  // zero instead of failing an otherwise valid terminal.
  let (col, row) = window_size(handle);
  Ok(TtyInfo {
    is_tty: true,
    col,
    row,
  })
}

/// Switches `handle` into raw unbuffered mode until the returned guard drops.
fn tty_set_raw(handle: RawHandle) -> IoResult<WinRawGuard> {
  check_handle(handle, TXT_INVALID_HANDLE)?;
  let mut orig_mode = 0_u32;
  // SAFETY: `orig_mode` is writable storage for the console mode word and
  // `handle` names the console this guard will restore.
  if unsafe { GetConsoleMode(handle, &raw mut orig_mode) } == 0 {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  let mut raw_mode = (orig_mode & !INPUT_STRIP) | ENABLE_VIRTUAL_TERMINAL_INPUT;
  // SAFETY: `handle` is a live console and `raw_mode` is a console mode word.
  if unsafe { SetConsoleMode(handle, raw_mode) } == 0 {
    let err = io::Error::last_os_error();
    // A legacy console or an output handle rejects virtual-terminal input, so
    // fall back to plain unbuffered mode without that flag.
    if err.raw_os_error() != Some(ERROR_INVALID_PARAMETER as i32) {
      return Err(IoError::from(err));
    }
    raw_mode = orig_mode & !INPUT_STRIP;
    // SAFETY: `handle` is a live console and `raw_mode` cleared the rejected flag.
    if unsafe { SetConsoleMode(handle, raw_mode) } == 0 {
      return Err(IoError::from(io::Error::last_os_error()));
    }
  }
  Ok(WinRawGuard { handle, orig_mode })
}

impl TtyDriver for WinDriver {
  type RawHandle = RawHandle;
  type RawGuard = WinRawGuard;

  #[inline]
  fn tty_info(&self, handle: Self::RawHandle) -> IoResult<TtyInfo> {
    tty_info(handle)
  }

  #[inline]
  fn tty_set_raw(&self, handle: Self::RawHandle) -> IoResult<Self::RawGuard> {
    tty_set_raw(handle)
  }
}
