use std::io;

use hio_trait::{BufResult, IoBuf, IoBufMut, IoError, IoResult};
use windows_sys::Win32::{
  Foundation::{ERROR_HANDLE_EOF, HANDLE},
  System::IO::{GetOverlappedResult, OVERLAPPED},
};

use crate::{
  iocp::{CancelTarget, OverlappedFuture, WinDriver, submit_ov_state},
  raw_guard::{IoBufOwner, RawGuard, guard_restore},
};

/// Restores a destination buffer and applies the bytes the kernel produced.
pub(super) fn finish_read<B: IoBufMut>(
  res: IoResult<usize>,
  guard: RawGuard<B::Raw>,
) -> BufResult<usize, B> {
  let mut buf = guard_restore::<IoBufOwner<B>>(guard);
  let got = match res {
    Ok(got) => got,
    // A read that starts at or past the end reports end-of-file instead of a
    // zero byte count.
    Err(err) if err.raw_os_error() == Some(ERROR_HANDLE_EOF as i32) => 0,
    Err(err) => return (Err(err), buf),
  };
  // SAFETY: the kernel initialized exactly `got` bytes of the offered
  // capacity, and `got` never exceeds it.
  unsafe { buf.set_len(got) };
  (Ok(got), buf)
}

/// Restores a source buffer after its transfer.
#[inline]
pub(super) fn finish_write<B: IoBuf>(
  res: IoResult<usize>,
  guard: RawGuard<B::Raw>,
) -> BufResult<usize, B> {
  (res, guard_restore::<IoBufOwner<B>>(guard))
}

/// Byte count of a request that completed inside the submission call.
///
/// A skip-mode handle posts no port record for an inline success, so the count
/// is read from the overlay's status block. A synchronous out-parameter that
/// already carries the value is preferred, and a zero count on a non-empty
/// request is settled through the documented query instead of being mistaken
/// for an empty transfer.
fn inline_cnt(handle: HANDLE, ov: *mut OVERLAPPED, len: u32, sync_cnt: u32) -> IoResult<usize> {
  let mut cnt = sync_cnt;
  if cnt == 0 && len != 0 {
    // SAFETY: the operation completed inline, so `ov` holds the status block the
    // kernel wrote and reading it touches no other slot.
    cnt = unsafe { (*ov).InternalHigh as u32 };
  }
  if cnt == 0 && len != 0 {
    // SAFETY: the operation completed inline, `ov` is its live overlay, and a
    // zero wait only reads the status already recorded there.
    if unsafe { GetOverlappedResult(handle, ov.cast_const(), &raw mut cnt, 0) } == 0 {
      return Err(IoError::from(io::Error::last_os_error()));
    }
  }
  Ok(cnt as usize)
}

/// One overlapped file submission.
///
/// The target, the slot offset and the requested length travel together, so a
/// submission names them once instead of through four positional arguments.
pub(crate) struct FileOv {
  /// File handle the kernel reads or writes.
  pub(crate) handle: HANDLE,
  /// Offset stored in the inline overlay, or `u64::MAX` for an append.
  pub(crate) slot_off: u64,
  /// Byte count requested.
  pub(crate) len: u32,
  /// Whether an inline success posts no completion record.
  pub(crate) skip_iocp: bool,
}

/// Submits one overlapped file request and awaits its completion.
///
/// `call` performs the kernel request with the inline overlay of a freshly
/// allocated slot and reports the synchronous byte count on success. A
/// skip-mode handle posts no record for an inline success, so that path frees
/// the slot here and reads the count from the overlay instead of losing it.
/// `payload` keeps every kernel-visible allocation alive across a cancellation.
///
/// The slot cannot be replaced with an overlay on this frame: a buffered handle
/// answers inline most of the time, but nothing tells the caller which case it
/// will be *before* the request, and a request the kernel parks keeps a pointer
/// to the overlay it was given. Only the slab owns an address that is stable
/// across an `ERROR_IO_PENDING` and survives the future, so every submission
/// reserves a slot first and an inline completion releases it again right here.
pub(crate) async fn submit_file_ov<P: 'static>(
  driver: &WinDriver,
  req: FileOv,
  payload: P,
  call: impl FnOnce(*mut OVERLAPPED) -> IoResult<u32>,
) -> (IoResult<usize>, P) {
  let FileOv {
    handle,
    slot_off,
    len,
    skip_iocp,
  } = req;
  let (key, ov) = driver.alloc_slot_with_off(slot_off);
  let state = match call(ov) {
    Ok(sync_cnt) => {
      if skip_iocp {
        let res = inline_cnt(handle, ov, len, sync_cnt);
        driver.free_slot(key);
        return (res, payload);
      }
      // A non-skip handle still receives the record of an inline success, and
      // that completion carries the authoritative byte count.
      submit_ov_state(driver, key, Ok(0), false)
    }
    Err(err) => submit_ov_state(driver, key, Err(err), false),
  };
  OverlappedFuture::new(driver, CancelTarget::Overlapped(handle), state, payload).await
}
