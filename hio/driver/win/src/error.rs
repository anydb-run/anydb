//! Shared constructors for the fixed error values of the Windows backend.
//!
//! Each helper wraps the same `IoError::from(io::Error::new(..))` shape that the
//! file, watch, process, shared-memory, signal and console modules used to
//! spell out locally, so a failure class has exactly one definition.

#[cfg(any(feature = "proc", feature = "fs", feature = "watch"))]
use core::mem::transmute_copy;
#[cfg(any(
  feature = "proc",
  feature = "fs",
  feature = "watch",
  feature = "signal"
))]
use std::io;
#[cfg(any(feature = "shm", feature = "tty"))]
use std::os::windows::io::RawHandle;

use hio_trait::IoError;
#[cfg(any(feature = "shm", feature = "tty"))]
use hio_trait::IoResult;
#[cfg(feature = "watch")]
use windows_sys::Win32::Foundation::ERROR_INVALID_HANDLE;
#[cfg(any(feature = "shm", feature = "tty"))]
use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
#[cfg(any(feature = "proc", feature = "watch"))]
use windows_sys::Win32::Foundation::{NTSTATUS, RtlNtStatusToDosError};
#[cfg(any(feature = "proc", feature = "fs", feature = "watch"))]
use windows_sys::Win32::{
  Foundation::{FARPROC, HMODULE},
  System::LibraryLoader::GetProcAddress,
};

/// Builds an invalid-input failure carrying `text`.
#[cfg(any(feature = "proc", feature = "watch", feature = "shm", feature = "tty"))]
#[inline]
pub(crate) fn input_error(text: &'static str) -> IoError {
  IoError::invalid_input(text)
}

/// Rejects a null or sentinel handle before any ownership is taken.
#[cfg(any(feature = "shm", feature = "tty"))]
#[inline]
pub(crate) fn check_handle(handle: RawHandle, text: &'static str) -> IoResult<()> {
  if handle.is_null() || handle == INVALID_HANDLE_VALUE {
    return Err(input_error(text));
  }
  Ok(())
}

/// Builds the error reported when a watch handle is no longer usable.
#[cfg(feature = "watch")]
#[inline]
pub(crate) fn invalid_handle() -> IoError {
  IoError::from(io::Error::from_raw_os_error(ERROR_INVALID_HANDLE as i32))
}

/// Translates an `NTSTATUS` into an I/O error through the Win32 mapping.
#[cfg(any(feature = "proc", feature = "watch"))]
pub(crate) fn ntstatus_error(status: NTSTATUS) -> IoError {
  // SAFETY: `status` came from a documented `ntdll` call and the translation
  // only reads the value.
  let code = unsafe { RtlNtStatusToDosError(status) };
  IoError::from(io::Error::from_raw_os_error(code as i32))
}

/// Resolves one export to a function pointer of type `T`.
///
/// # Safety
///
/// `name` must name an export of `module` whose signature is exactly `T`.
#[cfg(any(feature = "proc", feature = "fs", feature = "watch"))]
pub(crate) unsafe fn sym<T>(module: HMODULE, name: *const u8) -> Option<T> {
  // SAFETY: the caller guarantees `module` is loaded and `name` is a
  // NUL-terminated ASCII literal owned by the binary.
  let proc = unsafe { GetProcAddress(module, name) };
  // SAFETY: `FARPROC` and `Option<T>` are niche-optimised function pointers of
  // the same size, and the caller vouched for the signature behind the export.
  unsafe { transmute_copy::<FARPROC, Option<T>>(&proc) }
}

/// Builds the error reported when the current kernel does not implement the
/// operation.
#[cfg(any(feature = "fs", feature = "signal"))]
#[inline]
pub(crate) fn unsupported(text: &'static str) -> IoError {
  IoError::from(io::Error::new(io::ErrorKind::Unsupported, text))
}
