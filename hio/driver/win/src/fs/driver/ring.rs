use std::{
  io,
  os::windows::io::{AsRawHandle, OwnedHandle},
  rc::Rc,
};

use hio_trait::{IoError, IoResult, SyncMode};
use windows_sys::Win32::{
  Foundation::ERROR_HANDLE_EOF,
  Storage::FileSystem::{FILE_FLUSH_DATA, FILE_FLUSH_DEFAULT},
};

use super::*;
use crate::{
  iocp::{CancelTarget, OvState, OverlappedFuture},
  ioring::{BufRef, FileRef, IoRingRwReq, RING_FLAG_NONE},
};

impl WinDriver {
  /// Reads into the registered buffer `fixed` names and returns its byte count.
  ///
  /// The references name entries of the ring's fixed tables instead of a raw
  /// handle and user pointer, so the kernel resolves neither on submission. The
  /// bytes land in the storage the caller registered, not in a buffer owned by
  /// this call, so the call returns only the transferred count.
  ///
  /// # Safety
  ///
  /// `fixed.file_idx` must name a file handle registered on this loop's ring and
  /// still open, and `fixed.buf_idx`/`fixed.buf_off` must name a registered range
  /// that covers `len` bytes and stays mapped until the returned future
  /// completes.
  pub async unsafe fn ioring_read_fixed(
    &self,
    fixed: FixedIoRef,
    len: usize,
    off: u64,
  ) -> IoResult<usize> {
    let len = len.min(MAX_RW_LEN);
    let (key, _ov) = self.alloc_slot();
    let req = IoRingRwReq::read(
      FileRef::Fixed(fixed.file_idx),
      BufRef::Fixed {
        idx: fixed.buf_idx,
        off: fixed.buf_off,
      },
      len as u32,
      off,
      key,
    );
    if let Err(err) = build_ring_rw(self, req) {
      self.free_slot(key);
      return Err(err);
    }
    let (res, ()) =
      OverlappedFuture::new(self, CancelTarget::None, OvState::Pending(key), ()).await;
    finish_fixed_read(res)
  }

  /// Writes from the registered buffer `fixed` names and returns its byte count.
  ///
  /// # Safety
  ///
  /// `fixed.file_idx` must name a file handle registered on this loop's ring and
  /// still open, and `fixed.buf_idx`/`fixed.buf_off` must name a registered range
  /// that covers `len` bytes and stays mapped and unchanged until the returned
  /// future completes.
  pub async unsafe fn ioring_write_fixed(
    &self,
    fixed: FixedIoRef,
    len: usize,
    off: u64,
  ) -> IoResult<usize> {
    let len = len.min(MAX_RW_LEN);
    let (key, _ov) = self.alloc_slot();
    let req = IoRingRwReq::write(
      FileRef::Fixed(fixed.file_idx),
      BufRef::Fixed {
        idx: fixed.buf_idx,
        off: fixed.buf_off,
      },
      len as u32,
      off,
      key,
    );
    if let Err(err) = build_ring_rw(self, req) {
      self.free_slot(key);
      return Err(err);
    }
    let (res, ()) =
      OverlappedFuture::new(self, CancelTarget::None, OvState::Pending(key), ()).await;
    res
  }
}

/// Builds one ring read or write, reporting a ring that disappeared.
///
/// Every caller takes the same cell borrow and maps a missing ring to the same
/// error, so that setup lives here instead of in each direction.
pub(super) fn build_ring_rw(driver: &WinDriver, req: IoRingRwReq) -> IoResult<()> {
  let mut inner = driver.inner().borrow_mut();
  match inner.ioring.as_mut() {
    Some(ring) => ring.build_rw(req),
    None => Err(IoError::from(io::Error::other(TXT_RING_GONE))),
  }
}

/// Applies the end-of-file rule to a fixed-buffer read completion.
#[inline]
pub(super) fn finish_fixed_read(res: IoResult<usize>) -> IoResult<usize> {
  match res {
    Err(err) if err.raw_os_error() == Some(ERROR_HANDLE_EOF as i32) => Ok(0),
    other => other,
  }
}

/// Submits one ring flush and awaits its completion.
pub(super) async fn ring_flush(
  driver: &WinDriver,
  file_rc: &Rc<OwnedHandle>,
  mode: SyncMode,
) -> IoResult<()> {
  let handle = file_rc.as_raw_handle();
  let (key, _ov) = driver.alloc_slot();
  // `SyncMode::Barrier` requires metadata flush as well as data, matching
  // `FlushFileBuffers` / `FILE_FLUSH_DEFAULT`. Only `SyncMode::Data` maps to the
  // data-only flush, and `SyncMode::Full` uses the same strongest flush.
  let flush_mode = match mode {
    SyncMode::Data => FILE_FLUSH_DATA,
    SyncMode::Barrier | SyncMode::Full => FILE_FLUSH_DEFAULT,
  };
  let built = {
    let mut inner = driver.inner().borrow_mut();
    match inner.ioring.as_mut() {
      Some(ring) => ring.build_flush(FileRef::Raw(handle), key, flush_mode, RING_FLAG_NONE),
      None => Err(IoError::from(io::Error::other(TXT_RING_GONE))),
    }
  };
  if let Err(err) = built {
    driver.free_slot(key);
    return Err(err);
  }
  let (res, _file_rc) = OverlappedFuture::new(
    driver,
    CancelTarget::IoRing(handle),
    OvState::Pending(key),
    Rc::clone(file_rc),
  )
  .await;
  res.map(|_| ())
}

impl WinDriver {
  /// Whether the probed ring can flush files.
  pub(super) fn ring_flush_supported(&self) -> bool {
    self.ioring_info().is_some_and(|info| info.can_flush)
  }
}
