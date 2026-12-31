use std::{os::windows::io::OwnedHandle, rc::Rc};

use hio_trait::{BufResult, IoBuf, IoBufMut, IoResult};

use super::*;

/// Submits one positional read through the loop's completion port.
///
/// An `IoRing` operation behaves like `ReadFileEx`, which fails on a handle
/// bound to a completion port; every `WinFile` handle is bound so the ring can
/// never carry its transfers.
pub(super) async fn read_at_with<B: IoBufMut + 'static>(
  driver: &WinDriver,
  target: IoResult<Rc<OwnedHandle>>,
  buf: B,
  off: u64,
  skip_iocp: bool,
) -> BufResult<usize, B> {
  let file_rc = match target {
    Ok(file_rc) => file_rc,
    Err(err) => return (Err(err), buf),
  };
  if off > MAX_OFF {
    return (Err(range_error()), buf);
  }
  let cap = buf.buf_cap();
  if cap == 0 {
    return (Ok(0), buf);
  }
  let len = cap.min(MAX_RW_LEN);
  read_ov_at(driver, file_rc, buf, off, len, skip_iocp).await
}

/// One positional write request.
///
/// The target, buffer and flags travel together, so the dispatcher takes one
/// request instead of six positional arguments.
pub(super) struct WriteReq<B> {
  /// Handle the write targets, or the error that resolving it produced.
  pub(super) target: IoResult<Rc<OwnedHandle>>,
  /// Buffer handed to the completion port.
  pub(super) buf: B,
  /// Absolute file offset.
  pub(super) off: u64,
  /// Whether the handle appends and ignores the offset.
  pub(super) append: bool,
  /// Whether an inline success posts no completion record.
  pub(super) skip_iocp: bool,
}

/// Submits one positional write through the loop's completion port.
///
/// See [`read_at_with`] for why a `WinFile` transfer never enters the ring.
pub(super) async fn write_at_with<B: IoBuf + 'static>(
  driver: &WinDriver,
  req: WriteReq<B>,
) -> BufResult<usize, B> {
  let WriteReq {
    target,
    buf,
    off,
    append,
    skip_iocp,
  } = req;
  let file_rc = match target {
    Ok(file_rc) => file_rc,
    Err(err) => return (Err(err), buf),
  };
  // An appending handle places every write at the end and ignores the offset.
  if !append && off > MAX_OFF {
    return (Err(range_error()), buf);
  }
  let len = buf.buf_len();
  if len == 0 {
    return (Ok(0), buf);
  }
  let len = len.min(MAX_RW_LEN);
  write_ov_at(
    driver,
    file_rc,
    buf,
    OvWrite {
      off,
      len,
      append,
      skip_iocp,
    },
  )
  .await
}

impl WinDriver {
  /// Adopts the handle of `file` for one operation of this loop.
  ///
  /// The returned clone keeps the handle open until the completion is drained,
  /// even when the caller cancels the future and drops the handle.
  pub(crate) fn file_target(&self, file: &WinFile) -> IoResult<Rc<OwnedHandle>> {
    if !file.belongs_to(self.inner()) {
      return Err(invalid_input(TXT_FOREIGN_FILE));
    }
    file.cloned_handle()
  }
}
