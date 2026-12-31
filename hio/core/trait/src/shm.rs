//! Cross-process shared memory mapping and address-wait synchronization contracts.
//!
//! Multiprocess runtimes share fixed memory regions across independent virtual
//! address spaces and coordinate through futex-style address parking rather than
//! named kernel pulse events or polling.

use core::{sync::atomic::AtomicU32, time::Duration};

use crate::IoResult;

/// Address scope for [`SharedPark`] wait and wake operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SyncScope {
  /// Synchronization confined to the calling process address space.
  ProcessLocal,
  /// Synchronization across processes sharing physical memory pages.
  CrossProcessShared,
}

/// Outcome of one [`SharedPark::wait_u32`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WaitOutcome {
  /// The caller parked and was woken explicitly or spuriously.
  Woken,
  /// `*atom` did not equal `expected` before parking.
  ValueMismatch,
  /// The optional timeout expired before a wake-up arrived.
  TimedOut,
}

/// Portable wait-on-address synchronization primitive.
pub trait SharedPark {
  /// Parks until woken if `*atom == expected` or `timeout` elapses.
  fn wait_u32(
    &self,
    scope: SyncScope,
    atom: &AtomicU32,
    expected: u32,
    timeout: Option<Duration>,
  ) -> IoResult<WaitOutcome>;

  /// Wakes at most one waiter parked on `atom` under `scope`.
  fn wake_one(&self, scope: SyncScope, atom: &AtomicU32) -> IoResult<()>;

  /// Wakes every waiter parked on `atom` under `scope`.
  fn wake_all(&self, scope: SyncScope, atom: &AtomicU32) -> IoResult<()>;
}

/// Process-local mapping of a cross-process shared memory region.
pub trait ShmRegion {
  /// Base address readable within this process.
  fn as_ptr(&self) -> *const u8;

  /// Base address writable within this process.
  fn as_mut_ptr(&self) -> *mut u8;

  /// Byte length of the mapped shared memory region.
  fn len(&self) -> usize;

  /// Whether the mapped region has zero length.
  #[inline]
  fn is_empty(&self) -> bool {
    self.len() == 0
  }
}

/// Allocator and importer of cross-process shared memory regions.
pub trait ShmDriver: Sized + 'static {
  /// Mapped shared region handle owned by this process.
  type Shm: ShmRegion + 'static;

  /// Platform-native handle transferable between processes via IPC.
  type RawHandle: Copy;

  /// Allocates and maps a fresh shared memory object of `len` bytes.
  fn shm_create(&self, len: usize) -> IoResult<Self::Shm>;

  /// Adopts a raw shared-memory handle transferred from another process and maps `len` bytes.
  ///
  /// # Safety
  ///
  /// `raw` must be an open, valid shared-memory handle whose ownership is
  /// transferred to this call; on error this function closes or leaves cleanup
  /// well-defined without double-closing an unrelated descriptor.
  unsafe fn shm_from_raw(&self, raw: Self::RawHandle, len: usize) -> IoResult<Self::Shm>;

  /// Borrows the raw transferable handle backing `shm`.
  fn shm_raw_handle(&self, shm: &Self::Shm) -> Self::RawHandle;
}
