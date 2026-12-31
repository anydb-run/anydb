#![cfg(all(target_os = "windows", feature = "uds"))]

//! Atomic multi-handle passing over Windows `AF_UNIX` streams implementing
//! [`UdsHandlePassDriver`].
//!
//! Windows has no `SCM_RIGHTS`. The sender writes the values of its own source
//! handles, together with the payload, in one framed message and keeps those
//! handles open until the peer acknowledges the transfer at the application
//! layer. The receiver treats every frame value as an index into the peer's
//! handle table and pulls a fresh copy into its own process with
//! `DuplicateHandle`, so a forged frame can only ever name handles the sender
//! itself owns. A frame that fails midway closes only the copies this side
//! created, never a handle named by the frame.

use std::{
  ffi::c_void,
  future::Future,
  io,
  mem::{MaybeUninit, size_of, take},
  os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle, RawHandle},
  ptr::{null, null_mut},
};

use hio_trait::{
  BufResult, IoBuf, IoBufMut, IoError, IoResult, MAX_PASS_FD, SetLen, TXT_PASS_CAP_ZERO,
  UdsHandlePassDriver,
};
use windows_sys::Win32::{
  Foundation::{
    CloseHandle, DUPLICATE_SAME_ACCESS, DuplicateHandle, GetHandleInformation, HANDLE,
    INVALID_HANDLE_VALUE,
  },
  Networking::WinSock::{SOCKET, WSAIoctl},
  System::Threading::{GetCurrentProcess, OpenProcess, PROCESS_DUP_HANDLE},
};

use crate::{
  iocp::WinDriver,
  net::{WinSock, sock_target, stream_recv, stream_send, wsa_last_error},
};

/// Ioctl that reports the process id of the peer of an `AF_UNIX` socket.
const SIO_AF_UNIX_GETPEERPID: u32 = 0x5800_0100;

/// Frame marker identifying a Windows handle-passing message.
///
/// The frame writes it little-endian, so the wire bytes spell `POIQ`.
const PASS_FRAME_MAGIC: u32 = 0x5149_4F50;

/// Bytes of the frame header: magic, handle count, payload length, reserved.
const HDR_LEN: usize = 16;

/// Bytes one handle value occupies in the frame.
const HANDLE_WIRE_LEN: usize = 8;

/// Bytes a discarded oversized payload is drained through per read.
const DRAIN_BUF: usize = 4096;

/// Message returned when a caller passes more handles than one frame allows.
const TXT_HANDLE_CNT: &str = "handle count exceeds the frame limit";

/// Message returned when a transfer is asked for a zero-length payload.
const TXT_PAYLOAD_EMPTY: &str = "handle passing requires at least one payload byte";

/// Message returned when the payload length does not fit the frame field.
const TXT_PAYLOAD_RANGE: &str = "payload length exceeds the frame field width";

/// Message returned when a source handle is null or explicitly invalid.
const TXT_INVALID_HANDLE: &str = "invalid source handle";

/// Message returned when a frame header or its counts are malformed.
const TXT_FRAME: &str = "malformed handle-passing frame";

/// Message returned when a received payload does not fit the caller's buffer.
const TXT_PAYLOAD_LARGE: &str = "received payload exceeds the buffer capacity";

/// Message returned when the stream accepts no byte of a frame.
const TXT_WRITE_ZERO: &str = "stream accepted no frame byte";

/// Builds one invalid-input error with a fixed text.
#[inline]
fn invalid_input(txt: &'static str) -> IoError {
  IoError::invalid_input(txt)
}

/// Builds one invalid-data error with a fixed text.
#[inline]
fn invalid_data(txt: &'static str) -> IoError {
  IoError::from(io::Error::new(io::ErrorKind::InvalidData, txt))
}

/// Builds the error reported when a stream write accepts no byte.
#[inline]
fn write_zero() -> IoError {
  IoError::from(io::Error::new(io::ErrorKind::WriteZero, TXT_WRITE_ZERO))
}

/// Reads one little-endian `u32` at `off`.
#[inline]
fn read_u32(src: &[u8], off: usize) -> u32 {
  u32::from_le_bytes([src[off], src[off + 1], src[off + 2], src[off + 3]])
}

/// Reads one little-endian `u64` at `off`.
#[inline]
fn read_u64(src: &[u8], off: usize) -> u64 {
  u64::from_le_bytes([
    src[off],
    src[off + 1],
    src[off + 2],
    src[off + 3],
    src[off + 4],
    src[off + 5],
    src[off + 6],
    src[off + 7],
  ])
}

/// Asks the kernel for the process id of the peer of `sock`.
fn peer_pid(sock: SOCKET) -> IoResult<u32> {
  let mut pid: u32 = 0;
  let mut got: u32 = 0;
  // SAFETY: `pid` is one writable `u32`, `got` is one writable counter, `sock`
  // is a live local socket, and the ioctl reads no input buffer.
  let res = unsafe {
    WSAIoctl(
      sock,
      SIO_AF_UNIX_GETPEERPID,
      null(),
      0,
      (&raw mut pid).cast::<c_void>(),
      size_of::<u32>() as u32,
      &raw mut got,
      null_mut(),
      None,
    )
  };
  if res != 0 {
    return Err(wsa_last_error());
  }
  Ok(pid)
}

/// Opens the peer of `sock` with the right to duplicate its handles.
///
/// The returned handle is the only way a frame value becomes meaningful: it
/// makes the kernel resolve every value in the peer's handle table instead of
/// this process's.
fn peer_process(sock: SOCKET) -> IoResult<OwnedHandle> {
  let pid = peer_pid(sock)?;
  // SAFETY: `OpenProcess` takes no pointer and returns a fresh handle owned by
  // this call, or null on failure.
  let proc = unsafe { OpenProcess(PROCESS_DUP_HANDLE, 0, pid) };
  if proc.is_null() {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  // SAFETY: `proc` was just created by this call and no other owner exists.
  Ok(unsafe { OwnedHandle::from_raw_handle(proc) })
}

/// Copies one frame value out of the peer handle table into this process.
///
/// `val` is an index into `peer`'s handle table and nothing else, so a frame
/// cannot name a handle of this process. `None` reports a value the kernel
/// could not duplicate, which makes the whole frame malformed.
fn pull_from_peer(peer: HANDLE, val: u64) -> Option<RawHandle> {
  let mut dup: HANDLE = null_mut();
  // SAFETY: `peer` is an open process handle carrying `PROCESS_DUP_HANDLE`,
  // `val` is only interpreted inside that process, and `dup` receives the new
  // handle created in this process.
  let ok = unsafe {
    DuplicateHandle(
      peer,
      val as usize as HANDLE,
      GetCurrentProcess(),
      &raw mut dup,
      0,
      0,
      DUPLICATE_SAME_ACCESS,
    )
  };
  (ok != 0).then_some(dup)
}

/// Closes every received handle unless ownership was explicitly transferred.
struct RecvHandleGuard {
  /// Handles duplicated into this process for the frame.
  handle_li: Vec<RawHandle>,
  /// Whether a drop must close the duplicated handles.
  armed: bool,
}

impl RecvHandleGuard {
  /// Empty armed guard.
  #[inline]
  fn new() -> Self {
    Self {
      handle_li: Vec::new(),
      armed: true,
    }
  }

  /// Hands the received handles to the caller.
  #[inline]
  fn disarm(mut self) -> Vec<RawHandle> {
    self.armed = false;
    take(&mut self.handle_li)
  }
}

impl Drop for RecvHandleGuard {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    for handle in self.handle_li.drain(..) {
      // SAFETY: `handle` was created in this process by `DuplicateHandle` for
      // this frame and was not transferred to the caller.
      unsafe { CloseHandle(handle) };
    }
  }
}

/// Suffix view over a frame `Vec<u8>` used by looping stream sends.
struct SendWindow {
  /// Whole frame the window belongs to.
  data: Vec<u8>,
  /// Offset of the first byte still to send.
  off: usize,
}

// SAFETY: `into_raw` moves the whole vector into the token, the returned address
// stays valid for the remaining bytes, and `from_raw` rebuilds the window from
// exactly that token.
unsafe impl IoBuf for SendWindow {
  type Raw = (Vec<u8>, usize);

  #[inline]
  fn as_init(&self) -> &[u8] {
    &self.data[self.off..]
  }

  #[inline]
  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let off = self.off;
    let len = self.data.len() - off;
    let ptr = self.data.as_ptr().wrapping_add(off);
    ((self.data, off), ptr, len)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    Self {
      data: raw.0,
      off: raw.1,
    }
  }
}

/// Owned receive window over one bounded range of a buffer.
///
/// The wrapper keeps the original owner, so the storage travels with a
/// cancelled operation exactly like a plain buffer does, and only the bytes
/// between `off` and `end` are offered to the kernel. This lets a frame read
/// straight into the caller's buffer without bouncing through a temporary
/// allocation, and never consumes a byte beyond the frame field being read.
struct Tail<B: IoBufMut> {
  /// Owner of the storage.
  buf: B,
  /// First byte offered to the kernel; bytes below it are initialized.
  off: usize,
  /// One past the last byte offered to the kernel.
  end: usize,
}

// SAFETY: the wrapper keeps the whole owner alive, exposes the initialized
// prefix at its original address and the bounded writable window right after
// it, so the kernel writes nothing outside the owner.
unsafe impl<B: IoBufMut> IoBuf for Tail<B> {
  type Raw = (B::Raw, usize, usize);

  #[inline]
  fn as_init(&self) -> &[u8] {
    &self.buf.as_init()[..self.off]
  }

  #[inline]
  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let (off, end) = (self.off, self.end);
    let (raw, ptr, _cap) = self.buf.into_raw_mut();
    ((raw, off, end), ptr.cast_const(), off)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    // SAFETY: `raw` came from one decomposition of a window of this type, so
    // its owner token is un-restored and names the same allocation.
    let buf = unsafe { B::from_raw(raw.0) };
    Self {
      buf,
      off: raw.1,
      end: raw.2,
    }
  }
}

// SAFETY: the kernel initialized `len` bytes starting at the window, which sit
// directly after the already visible prefix of the owner.
unsafe impl<B: IoBufMut> SetLen for Tail<B> {
  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn set_len(&mut self, len: usize) {
    // SAFETY: the caller reports a length that the kernel initialized at the
    // window start.
    unsafe { self.buf.set_len(self.off + len) }
  }
}

// SAFETY: the writable view starts at the end of the initialized prefix and
// stops at the frame field boundary, inside the same owner allocation.
unsafe impl<B: IoBufMut> IoBufMut for Tail<B> {
  /// # Safety
  /// The visible prefix of the window must stay initialized until the next
  /// `set_len` or `into_raw_mut`.
  #[inline]
  unsafe fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
    // SAFETY: the window lies inside the inner buffer's capacity, so its
    // contract covers the carved span.
    unsafe { &mut self.buf.as_uninit()[self.off..self.end] }
  }

  #[inline]
  fn buf_cap(&self) -> usize {
    self.end - self.off
  }

  #[inline]
  fn into_raw_mut(self) -> (Self::Raw, *mut u8, usize) {
    let (off, end) = (self.off, self.end);
    let (raw, ptr, _cap) = self.buf.into_raw_mut();
    // SAFETY: `off` and `end` stay inside the owner capacity, so the window
    // starts inside its allocation.
    ((raw, off, end), unsafe { ptr.add(off) }, end - off)
  }
}

/// Reads exactly `len` bytes into `buf` starting at `off`.
///
/// Returns the owner with its visible length advanced by the bytes read. A
/// clean end of stream before the first byte yields `Ok(0)` only when
/// `eof_at_start_ok`, which is how a receiver tells an idle connection from a
/// truncated frame. `off + len` must not exceed the buffer capacity.
async fn read_frame<B: IoBufMut>(
  driver: &WinDriver,
  sock: &WinSock,
  buf: B,
  off: usize,
  len: usize,
  eof_at_start_ok: bool,
) -> (IoResult<usize>, B) {
  let mut buf = buf;
  let end = off + len;
  let mut got = 0usize;
  while got < len {
    let (res, back) = stream_recv(
      driver,
      sock,
      Tail {
        buf,
        off: off + got,
        end,
      },
    )
    .await;
    buf = back.buf;
    let n = match res {
      Ok(n) => n,
      Err(err) => return (Err(err), buf),
    };
    if n == 0 {
      return if got == 0 && eof_at_start_ok {
        (Ok(0), buf)
      } else {
        (
          Err(IoError::from(io::Error::from(io::ErrorKind::UnexpectedEof))),
          buf,
        )
      };
    }
    got += n;
  }
  (Ok(got), buf)
}

impl UdsHandlePassDriver for WinDriver {
  type RawHandle = RawHandle;

  fn uds_send_with_handle<'a, 'b, B: IoBuf>(
    &'a self,
    sock: &'a Self::Sock,
    buf: B,
    handle_li: &'b [Self::RawHandle],
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, 'b, B> {
    let target = sock_target(self, sock);
    async move {
      if let Err(err) = target {
        return (Err(err), buf);
      }
      if handle_li.len() > MAX_PASS_FD {
        return (Err(invalid_input(TXT_HANDLE_CNT)), buf);
      }
      if buf.buf_len() == 0 {
        return (Err(invalid_input(TXT_PAYLOAD_EMPTY)), buf);
      }
      let Ok(payload_len) = u32::try_from(buf.buf_len()) else {
        return (Err(invalid_input(TXT_PAYLOAD_RANGE)), buf);
      };
      for &handle in handle_li {
        if handle.is_null() || handle == INVALID_HANDLE_VALUE {
          return (Err(invalid_input(TXT_INVALID_HANDLE)), buf);
        }
        let mut flag: u32 = 0;
        // SAFETY: `GetHandleInformation` only reads the handle table entry of
        // the value it is given and writes one flag word.
        if unsafe { GetHandleInformation(handle, &raw mut flag) } == 0 {
          return (Err(IoError::from(io::Error::last_os_error())), buf);
        }
      }

      // The frame carries the caller's own handle values: the peer resolves
      // them in this process's handle table, so this side duplicates nothing
      // and keeps the source handles alive until the peer acknowledges.
      let mut frame =
        Vec::with_capacity(HDR_LEN + handle_li.len() * HANDLE_WIRE_LEN + buf.buf_len());
      frame.extend_from_slice(&PASS_FRAME_MAGIC.to_le_bytes());
      frame.extend_from_slice(&(handle_li.len() as u32).to_le_bytes());
      frame.extend_from_slice(&payload_len.to_le_bytes());
      frame.extend_from_slice(&0u32.to_le_bytes());
      for &handle in handle_li {
        frame.extend_from_slice(&(handle.addr() as u64).to_le_bytes());
      }
      frame.extend_from_slice(buf.as_init());

      let total = buf.buf_len();
      let mut win = SendWindow {
        data: frame,
        off: 0,
      };
      while win.buf_len() > 0 {
        let (res, mut back) = stream_send(self, sock, win).await;
        match res {
          Ok(0) => return (Err(write_zero()), buf),
          Ok(n) => {
            back.off += n;
            win = back;
          }
          Err(err) => return (Err(err), buf),
        }
      }
      (Ok(total), buf)
    }
  }

  fn uds_recv_with_handle<'a, 'b, B: IoBufMut>(
    &'a self,
    sock: &'a Self::Sock,
    mut buf: B,
    out_handle_li: &'b mut Vec<Self::RawHandle>,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, 'b, B> {
    let target = sock_target(self, sock);
    async move {
      let raw = match target {
        Ok(raw) => raw,
        Err(err) => return (Err(err), buf),
      };
      if buf.buf_cap() == 0 {
        return (Err(invalid_input(TXT_PASS_CAP_ZERO)), buf);
      }

      // One small owned cell carries the header and is then reused for every
      // handle value, so the non-payload part of a frame allocates once.
      let scratch: Box<[u8; HDR_LEN]> = Box::new([0u8; HDR_LEN]);
      let (res, scratch) = read_frame(self, sock, scratch, 0, HDR_LEN, true).await;
      let got = match res {
        Ok(got) => got,
        Err(err) => return (Err(err), buf),
      };
      if got == 0 {
        return (Ok(0), buf);
      }
      let magic = read_u32(&scratch[..], 0);
      let handle_cnt = read_u32(&scratch[..], 4) as usize;
      let payload_len = read_u32(&scratch[..], 8) as usize;
      let reserved = read_u32(&scratch[..], 12);
      // A `POIQ` frame always carries a non-empty payload: the stream reports
      // `Ok(0)` as EOF, so a zero length would masquerade as a clean peer close
      // while the handle values were already duplicated into this process.
      if magic != PASS_FRAME_MAGIC || reserved != 0 || handle_cnt > MAX_PASS_FD || payload_len == 0
      {
        return (Err(invalid_data(TXT_FRAME)), buf);
      }

      let mut scratch = scratch;
      // The peer process handle serves the whole frame and outlives every copy
      // pulled from it. Only a frame that names handles needs it, and a failure
      // to open it still consumes the frame so the stream stays aligned.
      let mut peer = None;
      let mut bad = None;
      if handle_cnt > 0 {
        match peer_process(raw) {
          Ok(proc) => peer = Some(proc),
          Err(err) => bad = Some(err),
        }
      }
      let mut guard = RecvHandleGuard::new();
      for _ in 0..handle_cnt {
        let (res, back) = read_frame(self, sock, scratch, 0, HANDLE_WIRE_LEN, false).await;
        scratch = back;
        if let Err(err) = res {
          return (Err(err), buf);
        }
        let val = read_u64(&scratch[..], 0);
        let Some(proc) = peer.as_ref() else {
          continue;
        };
        match pull_from_peer(proc.as_raw_handle(), val) {
          Some(handle) => guard.handle_li.push(handle),
          None => {
            bad.get_or_insert(invalid_data(TXT_FRAME));
          }
        }
      }

      if payload_len > buf.buf_cap() {
        // The whole frame is consumed before the overflow is reported, so the
        // bytes of this payload cannot desynchronize the next frame on the
        // stream. A scratch cell keeps the drain allocation-free in the loop.
        let mut drain: Box<[u8; DRAIN_BUF]> = Box::new([0u8; DRAIN_BUF]);
        let mut left = payload_len;
        while left > 0 {
          let want = left.min(DRAIN_BUF);
          let (res, back) = read_frame(self, sock, drain, 0, want, false).await;
          drain = back;
          if let Err(err) = res {
            return (Err(err), buf);
          }
          left -= want;
        }
        let err = match bad {
          Some(err) => err,
          None => invalid_input(TXT_PAYLOAD_LARGE),
        };
        return (Err(err), buf);
      }
      let (res, back) = read_frame(self, sock, buf, 0, payload_len, false).await;
      buf = back;
      if let Err(err) = res {
        return (Err(err), buf);
      }

      if let Some(err) = bad {
        return (Err(err), buf);
      }
      out_handle_li.extend(guard.disarm());
      (Ok(payload_len), buf)
    }
  }
}
