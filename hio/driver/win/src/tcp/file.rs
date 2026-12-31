//! `TransmitFile` file-to-socket transfer.

use std::{io, ptr};

use hio_trait::{IoError, IoResult};
use windows_sys::Win32::{
  Foundation::{ERROR_HANDLE_EOF, ERROR_IO_PENDING, HANDLE},
  Storage::FileSystem::GetFileSizeEx,
  System::IO::GetOverlappedResult,
};

use crate::{
  iocp::{OvState, WinDriver},
  net::{WinSock, await_sock_ov, normalize_sock_err, sock_target, wsa_last_error},
  offload::OffloadHandle,
};

/// Largest range one `TransmitFile` call may carry.
const SEND_FILE_CHUNK: u64 = 0x7FFF_FFFE;

impl WinDriver {
  /// Transfers `len` bytes of `file_handle` from `off` onto `sock`.
  ///
  /// `TransmitFile` carries at most `0x7FFF_FFFE` bytes per submission, so a
  /// longer range is split into chunks whose offsets advance through the
  /// `OVERLAPPED` the slot table fills. A zero `len` moves nothing, and a
  /// completion that reports zero bytes means the file ended first.
  ///
  /// # Safety
  ///
  /// The caller must keep `file_handle` valid for reads until this future
  /// completes, or, if it is dropped, until the driver finishes draining the
  /// abandoned cancellation: every chunk hands the raw handle to the kernel,
  /// which may still read from it after the future is gone.
  pub async unsafe fn send_file_handle(
    &self,
    file_handle: HANDLE,
    sock: &WinSock,
    off: u64,
    len: u64,
  ) -> IoResult<u64> {
    // SAFETY: the caller upholds this method's `# Safety` contract.
    unsafe {
      self
        .send_file_with_owner(file_handle, sock, off, len, ())
        .await
    }
  }

  /// Transfers `len` bytes of `file_handle` from `off` onto `sock` while
  /// keeping `owner` alive for the kernel.
  ///
  /// `owner` travels with every chunk: it stays inside the future until the
  /// completion arrives and, when the future is dropped early, inside the
  /// orphan entry until `CancelIoEx` reports the cancelled `TransmitFile`. A
  /// caller that hands the kernel a resource reachable only through an owner
  /// therefore never releases it while the kernel may still read it.
  ///
  /// # Safety
  ///
  /// The caller must keep `file_handle` valid for reads until this future
  /// completes, or, if it is dropped, until the driver finishes draining the
  /// abandoned cancellation: every chunk hands the raw handle to the kernel,
  /// which may still read from it after the future is gone.
  pub(crate) async unsafe fn send_file_with_owner<O: Clone + 'static>(
    &self,
    file_handle: HANDLE,
    sock: &WinSock,
    off: u64,
    len: u64,
    owner: O,
  ) -> IoResult<u64> {
    let raw = sock_target(self, sock)?;
    if len == 0 {
      return Ok(0);
    }
    let handle = OffloadHandle::from_raw(file_handle);
    let offload = self.offload()?;
    let file_size = offload
      .run_blocking_with(owner.clone(), move || file_size_handle(handle.raw()))
      .await
      .0?;
    if file_size == 0 || off >= file_size {
      return Ok(0);
    }
    let domain = sock.domain();
    let handle = sock.raw_handle();
    let transmit = self
      .inner()
      .borrow_mut()
      .wsa_ext
      .transmit_file(raw, domain)?;
    let skip = sock.skip_iocp_on_success();
    let mut sent = 0u64;
    let mut cur_off = off;
    let mut remain = len.min(file_size - off);
    while remain > 0 {
      let chunk = remain.min(SEND_FILE_CHUNK) as u32;
      let (key, ov) = self.alloc_slot_with_off(cur_off);
      // SAFETY: the caller upholds the `# Safety` contract that keeps
      // `file_handle` readable until completion or abandoned cancellation
      // drain, `raw` is a live socket this loop owns, and `ov` carries the file
      // offset of this chunk.
      let res = unsafe { transmit(raw, file_handle, chunk, 0, ov, ptr::null(), 0) };
      let transferred = if res != 0 {
        if skip {
          // No record will be posted, so the byte count is read from the
          // overlay itself before the slot returns to the table.
          let mut got = 0u32;
          // SAFETY: the operation completed inline, `ov` is its live overlay,
          // and a zero wait only reads the status already recorded there.
          let ok = unsafe { GetOverlappedResult(handle, ov, &raw mut got, 0) };
          self.free_slot(key);
          if ok == 0 {
            // `GetOverlappedResult` is Kernel32 and reports through
            // `GetLastError`, not `WSAGetLastError`.
            return file_end(IoError::from(io::Error::last_os_error()), sent)
              .map_err(normalize_sock_err);
          }
          u64::from(got)
        } else {
          // The kernel reported an inline success but still posts a record, so
          // the owner travels with the slot until that record arrives.
          let (res, _kept) =
            await_sock_ov(self, handle, OvState::Pending(key), owner.clone()).await;
          match res {
            Ok(got) => got as u64,
            Err(err) => return file_end(err, sent),
          }
        }
      } else {
        let err = wsa_last_error();
        if err.raw_os_error() == Some(ERROR_IO_PENDING as i32) {
          let (res, _kept) =
            await_sock_ov(self, handle, OvState::Pending(key), owner.clone()).await;
          match res {
            Ok(got) => got as u64,
            Err(err) => return file_end(err, sent),
          }
        } else {
          self.free_slot(key);
          return file_end(err, sent).map_err(normalize_sock_err);
        }
      };
      if transferred == 0 {
        // The file ended before the requested range was produced.
        break;
      }
      let advanced = transferred.min(remain);
      sent += advanced;
      cur_off += advanced;
      remain -= advanced;
    }
    Ok(sent)
  }
}

/// Probes the byte length of `handle` on the offload worker.
///
/// `GetFileSizeEx` may touch a redirector or volume filter that parks, so the
/// event loop hands the probe to the background worker.
fn file_size_handle(handle: HANDLE) -> IoResult<u64> {
  let mut file_size = 0i64;
  // SAFETY: the caller keeps `handle` open and valid for the call, and
  // `file_size` is one writable `i64`.
  if unsafe { GetFileSizeEx(handle, &raw mut file_size) } == 0 {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  Ok(if file_size <= 0 { 0 } else { file_size as u64 })
}

/// Ends the transfer successfully when `err` reports that the file shrank below
/// the submitted range; otherwise passes the error through.
fn file_end(err: IoError, sent: u64) -> IoResult<u64> {
  if err.raw_os_error() == Some(ERROR_HANDLE_EOF as i32) {
    Ok(sent)
  } else {
    Err(err)
  }
}
