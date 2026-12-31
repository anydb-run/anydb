//! Atomic multi-descriptor `SCM_RIGHTS` passing shared by the POSIX backends.
//!
//! A send checks its bounds locally and lets the kernel reject an invalid
//! handle with `EBADF`, so one message costs one system call. A receive walks the control
//! buffer strictly inside the bytes the kernel reported, and every extracted
//! descriptor stays owned by a drop guard until [`extract_pass_fd_into`]
//! succeeds, so a truncated or failed receive cannot leak a kernel handle.
//! Successful extraction appends straight to the caller's list, with no
//! temporary vector on the receive hot path.

use std::{
  io,
  mem::{MaybeUninit, align_of, size_of, size_of_val},
  os::fd::RawFd,
  ptr::{copy_nonoverlapping, null_mut, read_unaligned, write_bytes},
  slice,
};

use hio_trait::{IoError, IoResult, MAX_PASS_FD, TXT_PASS_CAP_ZERO};
use libc::{
  CMSG_DATA, CMSG_FIRSTHDR, CMSG_LEN, CMSG_SPACE, MSG_CTRUNC, SCM_RIGHTS, SOL_SOCKET, c_uint,
  c_void, close, cmsghdr, msghdr,
};

use crate::cmsg::CtrlLen;
#[cfg(not(target_os = "linux"))]
use crate::guard::set_cloexec;

/// Message returned when too many descriptors are offered for one message.
const TXT_TOO_MANY: &str = "exceeded maximum SCM_RIGHTS descriptor count";

/// Message returned when a handle-passing send carries no payload byte.
const TXT_ZERO_PAYLOAD: &str = "SCM_RIGHTS message requires at least 1 payload byte";

/// Message returned when a peer truncated the descriptor list.
const TXT_TRUNC: &str = "SCM_RIGHTS control message truncated";

/// Slack above the descriptor array for the control header and padding.
const CMSG_PASS_HEADROOM: usize = 32;

/// Aligned stack storage large enough for [`MAX_PASS_FD`] descriptors.
///
/// `x86_64-unknown-linux-musl` reports `align_of::<cmsghdr>() == 4`, which
/// would leave the descriptor array under-aligned; backing storage by `u64`
/// with explicit 8-byte alignment satisfies every target's header alignment.
#[repr(C, align(8))]
pub struct CmsgPassBuf {
  /// Word-aligned backing storage the kernel reads and writes.
  word_li: [MaybeUninit<u64>; Self::WORD_CNT],
}

impl CmsgPassBuf {
  /// Writable capacity of the control buffer in bytes.
  pub const CAPACITY: usize = 512;

  /// Number of `u64` words spanning [`Self::CAPACITY`] bytes.
  const WORD_CNT: usize = Self::CAPACITY / size_of::<u64>();

  /// Uninitialized control buffer.
  ///
  /// A send defines only the prefix its message occupies, and a receive reads
  /// only the prefix the kernel reports, so no byte is cleared up front.
  #[inline]
  pub const fn new() -> Self {
    Self {
      word_li: [const { MaybeUninit::uninit() }; Self::WORD_CNT],
    }
  }

  /// Writable base address of the control buffer.
  #[inline]
  pub fn as_mut_ptr(&mut self) -> *mut c_void {
    self.word_li.as_mut_ptr().cast::<c_void>()
  }

  /// Zeroes the leading header an unwritten receive still walks.
  ///
  /// A cancelled `recvmsg` leaves `msg_controllen` at the offered capacity
  /// while the kernel wrote nothing, so the cancellation walk must read an
  /// empty first header there. Only that header is cleared; everything past it
  /// stays untouched and is never read without a kernel-reported length.
  #[inline]
  pub fn zero_head(&mut self) {
    // SAFETY: the buffer is at least one header wide, as asserted below.
    unsafe { write_bytes(self.as_mut_ptr().cast::<u8>(), 0, size_of::<cmsghdr>()) };
  }

  /// Writable capacity of the control buffer in bytes.
  #[inline]
  pub const fn capacity() -> usize {
    Self::CAPACITY
  }
}

impl Default for CmsgPassBuf {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

const _: () = assert!(CmsgPassBuf::CAPACITY.is_multiple_of(size_of::<u64>()));
const _: () = assert!(align_of::<CmsgPassBuf>() >= align_of::<cmsghdr>());
const _: () = assert!(align_of::<CmsgPassBuf>() >= size_of::<usize>());
const _: () = assert!(
  CmsgPassBuf::CAPACITY
    >= size_of::<cmsghdr>() + MAX_PASS_FD * size_of::<RawFd>() + CMSG_PASS_HEADROOM
);

/// Closes the descriptors one receive appended to a caller's list unless the
/// extraction disarms on success.
struct RecvFdGuard<'a> {
  /// Caller list the extraction appends to.
  li: &'a mut Vec<RawFd>,
  /// Length of `li` before the extraction, so a failure closes only its tail.
  base_len: usize,
  /// Whether a failure must still close and truncate the appended tail.
  armed: bool,
}

impl<'a> RecvFdGuard<'a> {
  /// Armed guard over the tail `li` will grow.
  #[inline]
  fn new(li: &'a mut Vec<RawFd>) -> Self {
    let base_len = li.len();
    Self {
      li,
      base_len,
      armed: true,
    }
  }

  /// Keeps the appended descriptors and disarms the guard.
  #[inline]
  fn disarm(mut self) {
    self.armed = false;
  }
}

impl Drop for RecvFdGuard<'_> {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    for fd in self.li.drain(self.base_len..) {
      // SAFETY: `fd` was freshly installed by `recvmsg` and not transferred.
      unsafe {
        let _ = close(fd);
      }
    }
  }
}

/// Alignment the kernel keeps between consecutive ancillary messages.
#[cfg(target_vendor = "apple")]
const CMSG_ALIGN_BYTE: usize = 4;
/// Alignment the kernel keeps between consecutive ancillary messages.
#[cfg(not(target_vendor = "apple"))]
const CMSG_ALIGN_BYTE: usize = size_of::<usize>();

/// Rounds `len` up to the alignment of the next ancillary message.
#[inline]
const fn cmsg_align(len: usize) -> usize {
  (len + CMSG_ALIGN_BYTE - 1) & !(CMSG_ALIGN_BYTE - 1)
}

/// Offset of the next ancillary message within `[0, total)`, or `None` when none remains.
#[inline]
const fn next_cmsg_off(off: usize, cmsg_len: usize, total: usize) -> Option<usize> {
  if cmsg_len < size_of::<cmsghdr>() || cmsg_len > total.saturating_sub(off) {
    return None;
  }
  let step = cmsg_align(cmsg_len);
  let Some(next) = off.checked_add(step) else {
    return None;
  };
  let Some(next_end) = next.checked_add(size_of::<cmsghdr>()) else {
    return None;
  };
  if next_end > total {
    return None;
  }
  Some(next)
}

/// Checks the local bounds of one descriptor-passing send.
///
/// An invalid handle needs no probe: the kernel rejects the whole `sendmsg`
/// with `EBADF` without touching any descriptor. Call this before
/// [`fill_pass_cmsg`], which relies on the bound it proves.
pub fn validate_send_pass(payload_len: usize, handle_li: &[RawFd]) -> IoResult<()> {
  if handle_li.len() > MAX_PASS_FD {
    return Err(IoError::invalid_input(TXT_TOO_MANY));
  }
  if payload_len == 0 {
    return Err(IoError::invalid_input(TXT_ZERO_PAYLOAD));
  }
  Ok(())
}

/// Validates receive buffer capacity before entering a handle-passing receive.
#[inline]
pub fn validate_recv_pass(cap: usize) -> IoResult<()> {
  if cap == 0 {
    return Err(IoError::invalid_input(TXT_PASS_CAP_ZERO));
  }
  Ok(())
}

/// Writes the `SCM_RIGHTS` control message of `handle_li` into `msg` via `cbuf`.
///
/// Clears the used prefix so padding bytes are deterministic even when `cbuf`
/// is reused.
///
/// # Safety
///
/// `handle_li.len()` must be at most [`MAX_PASS_FD`], as checked by
/// [`validate_send_pass`]; the compile-time capacity assertion on
/// [`CmsgPassBuf`] then keeps every write inside the control buffer.
pub unsafe fn fill_pass_cmsg(msg: &mut msghdr, cbuf: &mut CmsgPassBuf, handle_li: &[RawFd]) {
  if handle_li.is_empty() {
    msg.msg_control = null_mut();
    msg.msg_controllen = 0;
    return;
  }
  let byte_len = size_of_val(handle_li);
  // SAFETY: the caller's contract bounds `byte_len` by `MAX_PASS_FD` descriptors, so it fits `c_uint`.
  let space = unsafe { CMSG_SPACE(byte_len as c_uint) } as usize;
  let ctrl = cbuf.as_mut_ptr();
  // SAFETY: `space` covers exactly the header, payload and padding the kernel
  // reads, and the caller's contract keeps it within `cbuf`'s capacity.
  unsafe { write_bytes(ctrl.cast::<u8>(), 0, space) };
  msg.msg_control = ctrl;
  msg.msg_controllen = space as _;
  // SAFETY: `msg_control` names `space` writable word-aligned bytes inside
  // `cbuf`, whose capacity the caller's contract keeps within bounds, so
  // `CMSG_FIRSTHDR` always yields the header.
  let hdr = unsafe { CMSG_FIRSTHDR(&raw const *msg) };
  // SAFETY: `hdr` points at aligned storage inside `ctrl`, and `CMSG_DATA(hdr)`
  // has at least `byte_len` writable bytes; copying as `u8` avoids alignment UB.
  unsafe {
    (*hdr).cmsg_level = SOL_SOCKET;
    (*hdr).cmsg_type = SCM_RIGHTS;
    (*hdr).cmsg_len = CMSG_LEN(byte_len as c_uint) as _;
    copy_nonoverlapping(handle_li.as_ptr().cast::<u8>(), CMSG_DATA(hdr), byte_len);
  }
}

/// Visits every complete `RawFd` byte chunk inside `SCM_RIGHTS` messages of `msg`.
///
/// # Safety
///
/// `msg.msg_control` and `msg.msg_controllen` must describe a live control
/// buffer of at least `max_ctrl` readable bytes.
unsafe fn visit_pass_chunk(
  msg: &msghdr,
  max_ctrl: usize,
  mut on_chunk: impl FnMut(&[[u8; size_of::<RawFd>()]]),
) {
  let base = msg.msg_control;
  let total = msg.msg_controllen.to_usize().min(max_ctrl);
  if base.is_null() || total < size_of::<cmsghdr>() {
    return;
  }
  let ctrl_start = base.addr();
  let ctrl_end = ctrl_start.saturating_add(total);
  let clamped_total = ctrl_end - ctrl_start;
  // SAFETY: `CMSG_LEN(0)` computes the header-to-data byte offset without reading memory.
  let data_off = unsafe { CMSG_LEN(0) } as usize;
  // SAFETY: `msg` describes one control buffer the kernel filled.
  let mut cmsg = unsafe { CMSG_FIRSTHDR(&raw const *msg) };
  while !cmsg.is_null() {
    let cmsg_start = cmsg.addr();
    if cmsg_start < ctrl_start || cmsg_start.saturating_add(size_of::<cmsghdr>()) > ctrl_end {
      break;
    }
    let off = cmsg_start - ctrl_start;
    // SAFETY: `[cmsg_start, cmsg_start + size_of::<cmsghdr>())` lies inside the
    // control buffer, which may be unaligned on some platforms, so copy by value.
    let hdr = unsafe { read_unaligned(cmsg) };
    let cmsg_len = hdr.cmsg_len.to_usize();
    let max_cmsg_len = ctrl_end - cmsg_start;
    if hdr.cmsg_level == SOL_SOCKET && hdr.cmsg_type == SCM_RIGHTS && max_cmsg_len >= data_off {
      // A truncated kernel header may still carry its untruncated length, so
      // the payload is clamped strictly to the bytes the receive reported.
      let clamped_len = cmsg_len.min(max_cmsg_len);
      if clamped_len > data_off {
        let avail_byte = clamped_len - data_off;
        if avail_byte >= size_of::<RawFd>() {
          // SAFETY: `[cmsg_start + data_off, cmsg_start + data_off + avail_byte)`
          // lies strictly inside the live control buffer; bounds are checked
          // before computing the payload pointer to avoid OOB pointer arithmetic.
          let data_ptr = unsafe { cmsg.cast::<u8>().add(data_off) };
          // SAFETY: `data_ptr` is readable for `avail_byte` bytes within `msg_control`.
          let byte_li = unsafe { slice::from_raw_parts(data_ptr.cast_const(), avail_byte) };
          let (chunk_li, _) = byte_li.as_chunks::<{ size_of::<RawFd>() }>();
          on_chunk(chunk_li);
        }
      }
    }
    let Some(next_off) = next_cmsg_off(off, cmsg_len, clamped_total) else {
      break;
    };
    // SAFETY: `next_cmsg_off` proved `next_off + size_of::<cmsghdr>() <= clamped_total`.
    cmsg = unsafe { base.byte_add(next_off).cast::<cmsghdr>() };
  }
}

/// Extracts every descriptor from the control message of `msg` into `li`.
///
/// A truncated message closes every descriptor the kernel installed in O(1)
/// space and returns [`io::ErrorKind::InvalidData`]; a failure while marking
/// the appended descriptors close-on-exec closes and removes them again.
///
/// # Safety
///
/// `msg.msg_control` and `msg.msg_controllen` must describe a live control
/// buffer of at least `max_ctrl` readable bytes.
pub unsafe fn extract_pass_fd_into(
  msg: &msghdr,
  max_ctrl: usize,
  li: &mut Vec<RawFd>,
) -> IoResult<()> {
  if (msg.msg_flags & MSG_CTRUNC) != 0 {
    // SAFETY: forwarded from this function's contract.
    unsafe { close_pass_fd_li(msg, max_ctrl) };
    return Err(IoError::from(io::Error::new(
      io::ErrorKind::InvalidData,
      TXT_TRUNC,
    )));
  }
  let guard = RecvFdGuard::new(li);
  // SAFETY: forwarded from this function's contract.
  unsafe {
    visit_pass_chunk(msg, max_ctrl, |chunk_li| {
      guard.li.reserve(chunk_li.len());
      guard
        .li
        .extend(chunk_li.iter().map(|&raw| RawFd::from_ne_bytes(raw)));
    });
  }
  #[cfg(not(target_os = "linux"))]
  for &recv_fd in &guard.li[guard.base_len..] {
    set_cloexec(recv_fd)?;
  }
  guard.disarm();
  Ok(())
}

/// Extracts every descriptor from the control message of `msg`.
///
/// A truncated message closes every partially extracted descriptor in O(1)
/// space without heap allocation and returns [`io::ErrorKind::InvalidData`].
///
/// # Safety
///
/// `msg.msg_control` and `msg.msg_controllen` must describe a live control
/// buffer of at least `max_ctrl` readable bytes.
pub unsafe fn extract_pass_fd_li(msg: &msghdr, max_ctrl: usize) -> IoResult<Vec<RawFd>> {
  let mut li = Vec::new();
  // SAFETY: forwarded from this function's contract.
  unsafe { extract_pass_fd_into(msg, max_ctrl, &mut li)? };
  Ok(li)
}

/// Closes every descriptor still named by the control message of `msg`.
///
/// This is the cancel path of an asynchronous receive: the kernel may have
/// installed descriptors after the future was dropped, so the buffer is walked
/// in O(1) space and every handle it still names is closed directly.
///
/// # Safety
///
/// `msg.msg_control` and `msg.msg_controllen` must describe a live control
/// buffer of at least `max_ctrl` readable bytes.
pub unsafe fn close_pass_fd_li(msg: &msghdr, max_ctrl: usize) {
  // SAFETY: forwarded from this function's contract.
  unsafe {
    visit_pass_chunk(msg, max_ctrl, |chunk_li| {
      for &raw in chunk_li {
        let fd = RawFd::from_ne_bytes(raw);
        // SAFETY: `fd` was freshly installed by `recvmsg` and never transferred.
        let _ = close(fd);
      }
    });
  }
}
