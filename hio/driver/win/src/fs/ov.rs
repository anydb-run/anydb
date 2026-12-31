use std::{
  io,
  os::windows::io::{AsRawHandle, OwnedHandle},
  rc::Rc,
};

use hio_trait::{BufResult, IoBuf, IoBufMut, IoError, IoResult};
use windows_sys::Win32::Storage::FileSystem::{ReadFile, WriteFile};

use super::{
  buf::{finish_read, finish_write},
  *,
};
use crate::{
  iocp::WinDriver,
  raw_guard::{IoBufOwner, RawGuard, guard_new},
};

/// One positional transfer offered to the completion port.
pub(super) struct OvRw {
  /// Data address handed to the kernel.
  ptr: *mut u8,
  /// Byte count requested.
  len: usize,
  /// Absolute file offset; an appending write ignores it.
  off: u64,
  /// Whether every write is placed at the current end of the file.
  append: bool,
  /// Whether this is a read rather than a write.
  is_read: bool,
}

/// Submits one guarded positional transfer and awaits its completion.
///
/// The guard travels in the payload, so a cancelled future keeps the buffer
/// alive until the completion that releases it.
async fn guarded_rw_at<B: IoBuf>(
  driver: &WinDriver,
  file_rc: Rc<OwnedHandle>,
  guard: RawGuard<B::Raw>,
  io: OvRw,
  skip_iocp: bool,
) -> (IoResult<usize>, RawGuard<B::Raw>) {
  let handle = file_rc.as_raw_handle();
  let slot_off = if io.append { u64::MAX } else { io.off };
  let len = io.len.min(MAX_RW_LEN) as u32;
  let ptr = io.ptr;
  let is_read = io.is_read;
  let (res, (guard, _rc)) = submit_file_ov(
    driver,
    FileOv {
      handle,
      slot_off,
      len,
      skip_iocp,
    },
    (guard, file_rc),
    |ov| {
      let mut got = 0u32;
      // SAFETY: `ptr` names `len` bytes kept alive by the guard in the payload,
      // `got` is one writable count, and `ov` is the overlay of the slot just
      // allocated.
      let ok = if is_read {
        // SAFETY: the block above names the writable buffer and count.
        unsafe { ReadFile(handle, ptr, len, &raw mut got, ov) }
      } else {
        // SAFETY: the block above names the readable buffer and count.
        unsafe { WriteFile(handle, ptr.cast_const(), len, &raw mut got, ov) }
      };
      if ok != 0 {
        Ok(got)
      } else {
        Err(IoError::from(io::Error::last_os_error()))
      }
    },
  )
  .await;
  (res, guard)
}

/// Reads through the loop's completion port.
pub(super) async fn read_ov_at<B: IoBufMut + 'static>(
  driver: &WinDriver,
  file_rc: Rc<OwnedHandle>,
  buf: B,
  off: u64,
  len: usize,
  skip_iocp: bool,
) -> BufResult<usize, B> {
  let (raw, ptr, _cap) = buf.into_raw_mut();
  let guard = guard_new::<IoBufOwner<B>>(raw);
  let io = OvRw {
    ptr,
    len,
    off,
    append: false,
    is_read: true,
  };
  let (res, guard) = guarded_rw_at::<B>(driver, file_rc, guard, io, skip_iocp).await;
  finish_read(res, guard)
}

/// One positional write offered to the completion port.
#[derive(Clone, Copy)]
pub(super) struct OvWrite {
  /// Absolute file offset; an appending write ignores it.
  pub(super) off: u64,
  /// Byte count requested.
  pub(super) len: usize,
  /// Whether every write is placed at the current end of the file.
  pub(super) append: bool,
  /// Whether an inline success posts no completion record.
  pub(super) skip_iocp: bool,
}

/// Writes through the loop's completion port.
pub(super) async fn write_ov_at<B: IoBuf + 'static>(
  driver: &WinDriver,
  file_rc: Rc<OwnedHandle>,
  buf: B,
  req: OvWrite,
) -> BufResult<usize, B> {
  let (raw, ptr, _len) = buf.into_raw();
  let guard = guard_new::<IoBufOwner<B>>(raw);
  let io = OvRw {
    ptr: ptr.cast_mut(),
    len: req.len,
    off: req.off,
    append: req.append,
    is_read: false,
  };
  let (res, guard) = guarded_rw_at::<B>(driver, file_rc, guard, io, req.skip_iocp).await;
  finish_write(res, guard)
}
