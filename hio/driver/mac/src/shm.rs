#![cfg(all(target_os = "macos", feature = "shm"))]
#![expect(
  clippy::disallowed_types,
  reason = "one process-wide atomic sequence names the shared-memory objects"
)]

//! macOS POSIX shared memory allocator and importer implementing [`ShmDriver`].
//!
//! Fresh regions are created via `shm_open` with a unique per-process/sequence
//! name and immediately unlinked (`shm_unlink`) before returning, so crashed
//! processes never leave dangling `/shm` namespace entries behind while open
//! descriptors stay transferable via `SCM_RIGHTS` or explicit `posix_spawn`
//! inheritance. The mapping, adoption and length validation are the shared
//! POSIX ones, so only creation differs from the Linux `memfd` path.

use core::sync::atomic::{AtomicU64, Ordering};
use std::{
  ffi::CString,
  os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
};

use hio_posix::{
  err::retry_eintr,
  guard::set_cloexec,
  shm::{PosixShm, check_shm_len, shm_from_raw_fd},
};
use hio_trait::{IoError, IoResult, ShmDriver};
use libc::{O_CREAT, O_EXCL, O_RDWR, ftruncate, getpid, off_t, shm_open, shm_unlink};

use crate::kqueue::MacDriver;

/// Shared mapping exported by the macOS backend.
pub type MacShm = PosixShm;

/// Monotonic sequence counter guaranteeing unique temporary `shm_open` names.
static NEXT_SHM_SEQ: AtomicU64 = AtomicU64::new(1);

impl ShmDriver for MacDriver {
  type Shm = MacShm;
  type RawHandle = RawFd;

  fn shm_create(&self, len: usize) -> IoResult<Self::Shm> {
    check_shm_len(len)?;
    // SAFETY: `getpid` takes no pointers and always succeeds.
    let pid = unsafe { getpid() };
    let seq = NEXT_SHM_SEQ.fetch_add(1, Ordering::Relaxed);
    // The sequence is process-unique, so the only way this name can already
    // exist is a previous process with the same pid that died between creating
    // and unlinking it. That is the kernel's answer, reported as-is.
    // Keep below Darwin's `PSHMNAMLEN` (31 bytes).
    let cname = CString::new(format!("/hio_{pid}_{seq}"))
      .map_err(|_| IoError::invalid_input("invalid shm name"))?;
    // SAFETY: `cname` is NUL-terminated for the call; `0o600` mode fits `c_uint`.
    let raw =
      retry_eintr(|| unsafe { shm_open(cname.as_ptr(), O_RDWR | O_CREAT | O_EXCL, 0o600) })?;
    // SAFETY: `raw` is a newly created descriptor returned by `shm_open`.
    let owned = unsafe { OwnedFd::from_raw_fd(raw) };
    // Unlink immediately so no orphan POSIX SHM entry outlives the fd even on
    // panic/SIGKILL.
    // SAFETY: `cname` is the live NUL-terminated path just created.
    unsafe {
      let _ = shm_unlink(cname.as_ptr());
    }
    set_cloexec(owned.as_raw_fd())?;
    // SAFETY: `owned` is live and `len` was validated against `off_t`.
    retry_eintr(|| unsafe { ftruncate(owned.as_raw_fd(), len as off_t) })?;
    PosixShm::from_owned_fd(owned, len)
  }

  unsafe fn shm_from_raw(&self, raw: Self::RawHandle, len: usize) -> IoResult<Self::Shm> {
    // SAFETY: forwarded from this method's contract; the shared adoption
    // validates the handle before taking ownership.
    unsafe { shm_from_raw_fd(raw, len) }
  }

  #[inline]
  fn shm_raw_handle(&self, shm: &Self::Shm) -> Self::RawHandle {
    shm.raw_fd()
  }
}
