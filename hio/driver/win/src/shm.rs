#![cfg(all(target_os = "windows", feature = "shm"))]

//! Windows anonymous page-file shared memory allocator and importer implementing
//! [`ShmDriver`].
//!
//! Windows has no `shm_open`: a fresh region is a page-file-backed section
//! created through `CreateFileMappingW(INVALID_HANDLE_VALUE, ...)` and mapped
//! into the current address space with `MapViewOfFile`. The section handle stays
//! transferable between processes through `DuplicateHandle`, while teardown
//! unmaps the view before the section handle closes.

use core::ffi::c_void;
use std::{
  io,
  mem::size_of,
  os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle, RawHandle},
  ptr::{self, NonNull},
};

use hio_trait::{IoError, IoResult, ShmDriver, ShmRegion, TXT_SHM_LEN, TXT_SHM_SHORT};
use windows_sys::Win32::{
  Foundation::{GetHandleInformation, INVALID_HANDLE_VALUE},
  System::Memory::{
    CreateFileMappingW, FILE_MAP_ALL_ACCESS, MEMORY_BASIC_INFORMATION, MEMORY_MAPPED_VIEW_ADDRESS,
    MapViewOfFile, PAGE_READWRITE, UnmapViewOfFile, VirtualQuery,
  },
};

use crate::{error::check_handle, iocp::WinDriver};

/// Message returned when an adopted handle is null or `INVALID_HANDLE_VALUE`.
const TXT_INVALID_HANDLE: &str = "invalid Windows shared-memory handle";

/// Owned Windows shared memory mapping backed by a page-file section handle.
pub struct WinShm {
  handle: OwnedHandle,
  ptr: NonNull<u8>,
  len: usize,
}

impl WinShm {
  /// Returns the underlying section handle without transferring ownership.
  #[inline]
  pub fn raw_handle(&self) -> RawHandle {
    self.handle.as_raw_handle()
  }
}

impl ShmRegion for WinShm {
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

impl Drop for WinShm {
  fn drop(&mut self) {
    // SAFETY: `self.ptr` is the base of one view created by `MapViewOfFile`, and
    // dropping `self.handle` closes the section only after this unmaps the view.
    unsafe {
      let _ = UnmapViewOfFile(MEMORY_MAPPED_VIEW_ADDRESS {
        Value: self.ptr.as_ptr().cast(),
      });
    }
  }
}

/// Rejects a length the kernel cannot size or map.
#[inline]
fn check_len(len: usize) -> IoResult<()> {
  if len == 0 || len > isize::MAX as usize {
    return Err(IoError::invalid_input(TXT_SHM_LEN));
  }
  Ok(())
}

/// Maps `len` bytes of the live section behind `handle` into this address space.
fn map_view(handle: &OwnedHandle, len: usize) -> IoResult<NonNull<u8>> {
  // SAFETY: `handle` is a live section sized to at least `len` bytes; the whole
  // region is requested from offset zero with full access.
  let view = unsafe { MapViewOfFile(handle.as_raw_handle(), FILE_MAP_ALL_ACCESS, 0, 0, len) };
  NonNull::new(view.Value.cast::<u8>()).ok_or_else(|| IoError::from(io::Error::last_os_error()))
}

/// Rejects a view that does not cover the full requested length.
fn verify_view(shm: &WinShm) -> IoResult<()> {
  let mut info = MEMORY_BASIC_INFORMATION::default();
  // SAFETY: `shm.ptr` starts a live mapped view and `info` is writable storage
  // for one `MEMORY_BASIC_INFORMATION` structure.
  let queried = unsafe {
    VirtualQuery(
      shm.ptr.as_ptr().cast::<c_void>().cast_const(),
      &raw mut info,
      size_of::<MEMORY_BASIC_INFORMATION>(),
    )
  };
  if queried == 0 {
    return Err(IoError::from(io::Error::last_os_error()));
  }
  if info.RegionSize < shm.len {
    return Err(IoError::from(io::Error::new(
      io::ErrorKind::UnexpectedEof,
      TXT_SHM_SHORT,
    )));
  }
  Ok(())
}

/// Adopts an owned section handle and maps `len` bytes.
///
/// Any failure after the view exists drops the constructed map, which unmaps the
/// view before closing the section handle.
fn map_owned(handle: OwnedHandle, len: usize) -> IoResult<WinShm> {
  let ptr = map_view(&handle, len)?;
  let shm = WinShm { handle, ptr, len };
  verify_view(&shm)?;
  Ok(shm)
}

impl ShmDriver for WinDriver {
  type Shm = WinShm;
  type RawHandle = RawHandle;

  fn shm_create(&self, len: usize) -> IoResult<Self::Shm> {
    check_len(len)?;
    let size = len as u64;
    let hi = (size >> 32) as u32;
    let lo = size as u32;
    // SAFETY: an anonymous page-file section needs `INVALID_HANDLE_VALUE`, null
    // security attributes and a null name; `PAGE_READWRITE` accepts the nonzero
    // length split across `hi`/`lo`.
    let raw = unsafe {
      CreateFileMappingW(
        INVALID_HANDLE_VALUE,
        ptr::null(),
        PAGE_READWRITE,
        hi,
        lo,
        ptr::null(),
      )
    };
    if raw.is_null() {
      return Err(IoError::from(io::Error::last_os_error()));
    }
    // SAFETY: `raw` is a freshly created section handle whose exclusive
    // ownership moves into `owned` exactly once.
    let owned = unsafe { OwnedHandle::from_raw_handle(raw) };
    map_owned(owned, len)
  }

  /// # Safety
  ///
  /// Inherits the contract of the corresponding trait method.
  unsafe fn shm_from_raw(&self, raw: Self::RawHandle, len: usize) -> IoResult<Self::Shm> {
    check_handle(raw, TXT_INVALID_HANDLE)?;
    let mut flag = 0_u32;
    // SAFETY: `raw` is a candidate handle supplied by the caller; probing it with
    // `GetHandleInformation` reads handle metadata without closing anything.
    if unsafe { GetHandleInformation(raw, &raw mut flag) } == 0 {
      return Err(IoError::from(io::Error::last_os_error()));
    }
    // SAFETY: the probe above proved `raw` valid and the caller transferred its
    // exclusive ownership, so adopting it here closes it exactly once on any path.
    let owned = unsafe { OwnedHandle::from_raw_handle(raw) };
    check_len(len)?;
    map_owned(owned, len)
  }

  #[inline]
  fn shm_raw_handle(&self, shm: &Self::Shm) -> Self::RawHandle {
    shm.raw_handle()
  }
}
