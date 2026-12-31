//! Portable POSIX shared-memory mapping and descriptor adoption.
//!
//! The Linux and Darwin backends create a shared object differently (`memfd` and
//! `shm_open`), but the mapping half is identical: validate the length, check
//! that the backing object covers it, `mmap` it `MAP_SHARED`, and release both
//! the mapping and the descriptor from one owner. This module keeps that half in
//! one place so a backend only supplies the creation call.

use std::{
  io,
  mem::MaybeUninit,
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
  ptr::{self, NonNull},
};

use hio_trait::{IoError, IoResult, ShmRegion, TXT_SHM_LEN, TXT_SHM_SHORT};
use libc::{
  MAP_FAILED, MAP_SHARED, PROT_READ, PROT_WRITE, c_void, fstat, mmap, munmap, off_t, stat,
};

use crate::{
  err::{invalid_input, last_os_err, retry_eintr},
  guard::{check_raw_fd, set_cloexec},
};

/// Rejects a length the kernel cannot size or map.
#[inline]
pub fn check_shm_len(len: usize) -> IoResult<()> {
  if len == 0 || off_t::try_from(len).is_err() || len > isize::MAX as usize {
    return Err(invalid_input(TXT_SHM_LEN));
  }
  Ok(())
}

/// Rejects a backing object shorter than the requested map.
fn check_backing_len(fd: RawFd, len: usize) -> IoResult<()> {
  let mut st = MaybeUninit::<stat>::uninit();
  // SAFETY: `fd` is a live descriptor and `st` is writable storage for one
  // `stat`; a signal interruption is retried in place.
  retry_eintr(|| unsafe { fstat(fd, st.as_mut_ptr()) })?;
  // SAFETY: a successful `fstat` initialized every field of `st`.
  let st = unsafe { st.assume_init() };
  if st.st_size < 0 || (st.st_size as u64) < (len as u64) {
    return Err(IoError::from(io::Error::new(
      io::ErrorKind::UnexpectedEof,
      TXT_SHM_SHORT,
    )));
  }
  Ok(())
}

/// Maps `len` bytes of the shared object behind `fd` into this address space.
///
/// The length is validated and the backing object must cover it, so a caller
/// never maps past the end and faults on first touch. The mapping is
/// `MAP_SHARED` and writable, so every process that maps the same object observes
/// the other's stores.
///
/// # Errors
/// Returns [`io::ErrorKind::UnexpectedEof`] when the backing object is shorter
/// than `len`, and the mapping or validation failure otherwise.
pub fn map_shared_fd(fd: RawFd, len: usize) -> IoResult<NonNull<u8>> {
  check_shm_len(len)?;
  check_backing_len(fd, len)?;
  // SAFETY: `fd` is a live descriptor whose backing object covers `len` bytes,
  // `addr = null` lets the kernel choose the address, and the protection and
  // flags are valid.
  let addr = unsafe {
    mmap(
      ptr::null_mut(),
      len,
      PROT_READ | PROT_WRITE,
      MAP_SHARED,
      fd,
      0,
    )
  };
  if addr == MAP_FAILED {
    return Err(last_os_err());
  }
  // SAFETY: a successful `mmap` of a non-zero length never returns null, because
  // address zero is not a valid mapping.
  Ok(unsafe { NonNull::new_unchecked(addr.cast::<u8>()) })
}

/// Shared mapping that owns both the backing descriptor and the address range.
pub struct PosixShm {
  /// Backing object of the mapping.
  fd: OwnedFd,
  /// First mapped byte; released before the descriptor closes.
  ptr: NonNull<u8>,
  /// Mapped byte count.
  len: usize,
}

impl PosixShm {
  /// Maps `len` bytes of an already sized descriptor and takes ownership of it.
  ///
  /// # Errors
  /// Returns [`io::ErrorKind::UnexpectedEof`] when the backing object is shorter
  /// than `len`, and the mapping or validation failure otherwise.
  pub fn from_owned_fd(fd: OwnedFd, len: usize) -> IoResult<Self> {
    let ptr = map_shared_fd(fd.as_raw_fd(), len)?;
    Ok(Self { fd, ptr, len })
  }

  /// Returns the underlying open descriptor without transferring ownership.
  #[inline]
  pub fn raw_fd(&self) -> RawFd {
    self.fd.as_raw_fd()
  }
}

impl ShmRegion for PosixShm {
  #[inline]
  fn as_ptr(&self) -> *const u8 {
    self.ptr.as_ptr().cast_const()
  }

  #[inline]
  fn as_mut_ptr(&self) -> *mut u8 {
    self.ptr.as_ptr()
  }

  #[inline]
  fn len(&self) -> usize {
    self.len
  }
}

impl Drop for PosixShm {
  fn drop(&mut self) {
    // SAFETY: `self.ptr` and `self.len` came from one successful `mmap` of the
    // same length, and the mapping is released before the descriptor closes.
    unsafe {
      let _ = munmap(self.ptr.as_ptr().cast::<c_void>(), self.len);
    }
  }
}

/// Adopts a raw shared-memory descriptor and maps `len` bytes of it.
///
/// Concrete consumer: `hio_linux_sys::shm::shm_from_raw` forwards every
/// `ShmDriver::shm_from_raw` adoption of an `SCM_RIGHTS`-transferred descriptor
/// (epoll and io_uring Linux backends) to this helper.
///
/// # Safety
///
/// `raw` must be an open shared-memory descriptor whose exclusive ownership is
/// transferred to this call. A negative or closed handle is rejected before any
/// ownership is taken, so an invalid value is never double-closed.
pub unsafe fn shm_from_raw_fd(raw: RawFd, len: usize) -> IoResult<PosixShm> {
  check_raw_fd(raw)?;
  // SAFETY: the probe above proved `raw` open and the caller transferred its
  // exclusive ownership, so every later error closes it exactly once.
  let fd = unsafe { OwnedFd::from_raw_fd(raw) };
  set_cloexec(fd.as_raw_fd())?;
  PosixShm::from_owned_fd(fd, len)
}
