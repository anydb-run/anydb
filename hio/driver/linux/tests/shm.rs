#![cfg(all(target_os = "linux", feature = "shm"))]
#![cfg(not(miri))]

//! Integration tests for [`ShmDriver`] on Linux under both event loops.
//!
//! Each backend must reject bogus handles without closing an unrelated
//! descriptor, map a descriptor duplicated from a freshly allocated region into
//! a coherent second view, and host a live [`ShmSpscRing`] plus
//! [`OsSharedPark`] round trip across threads sharing one mapping.

pub mod support;

use std::{
  mem::align_of,
  os::fd::RawFd,
  ptr::{NonNull, with_exposed_provenance_mut},
  slice::{from_raw_parts, from_raw_parts_mut},
  sync::atomic::{AtomicU32, Ordering},
  thread,
  time::Duration,
};

use hio_linux::{LinuxBackend, LinuxDriver};
use hio_queue::{OsSharedPark, ShmSpscRing};
use hio_trait::{ErrorKind, IoError, SharedPark, ShmDriver, ShmRegion, SyncScope, WaitOutcome};
use libc::{EBADF, dup};
use support::try_driver;

/// Byte length of the first region half holding the SPSC ring.
const RING_BYTE_LEN: usize = 4096;

/// Total region length used by the ring and park round trip.
const REGION_BYTE_LEN: usize = 8192;

/// Slot count of the test ring.
const RING_CAP: u32 = 32;

/// Bound on one address-park wait.
const PARK_WAIT: Duration = Duration::from_secs(5);

/// Borrows one aligned structure from the mapped shared region.
///
/// # Safety
///
/// `off` must be aligned for `T` and lie wholly inside the live mapping `base`.
unsafe fn shm_ref<'a, T>(base: *mut u8, off: usize) -> &'a T {
  debug_assert_eq!(
    base.addr().wrapping_add(off) % align_of::<T>(),
    0,
    "shared mapping offset is not aligned for the target type"
  );
  // SAFETY: the caller guarantees alignment and bounds for the live mapping.
  unsafe { &*base.add(off).cast::<T>() }
}

#[test]
fn shm_driver_contract_on_both_backend() {
  run_backend(LinuxBackend::IoUring);
  run_backend(LinuxBackend::Epoll);
}

/// Runs the full contract against one event loop, skipping unavailable loops.
fn run_backend(backend: LinuxBackend) {
  let Some(driver) = try_driver(backend) else {
    return;
  };
  reject_invalid_handle(&driver);
  adopt_dup_coherent_mapping(&driver);
  reject_closed_handle(&driver);
  ring_and_park_roundtrip(&driver);
}

/// Adopts `raw` expecting a rejection, and returns the reported failure.
fn adopt_err(driver: &LinuxDriver, raw: RawFd, len: usize) -> IoError {
  // SAFETY: every handle passed here is invalid, so no ownership is taken.
  match unsafe { driver.shm_from_raw(raw, len) } {
    Ok(_) => panic!("adopting handle {raw} unexpectedly succeeded"),
    Err(err) => err,
  }
}

/// Rejects a negative handle and an empty region length.
fn reject_invalid_handle(driver: &LinuxDriver) {
  assert_eq!(
    adopt_err(driver, -1, RING_BYTE_LEN).raw_os_error(),
    Some(EBADF)
  );
  let err = match driver.shm_create(0) {
    Ok(_) => panic!("creating a zero-length region unexpectedly succeeded"),
    Err(err) => err,
  };
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
}

/// Adopts a descriptor duplicated from a fresh region and checks coherence.
fn adopt_dup_coherent_mapping(driver: &LinuxDriver) {
  let created = driver.shm_create(RING_BYTE_LEN).expect("shm_create");
  assert_eq!(created.len(), RING_BYTE_LEN);
  let raw = driver.shm_raw_handle(&created);
  // SAFETY: `dup` duplicates the live descriptor into a new owned handle.
  let dup_fd = unsafe { dup(raw) };
  assert!(dup_fd >= 0, "dup failed");
  // SAFETY: `dup_fd` is freshly opened and its ownership moves into `shm_from_raw`.
  let adopted = unsafe { driver.shm_from_raw(dup_fd, RING_BYTE_LEN) }.expect("shm_from_raw");
  // SAFETY: both views map the same backing object and only `adopted` is written.
  unsafe {
    from_raw_parts_mut(adopted.as_mut_ptr(), adopted.len())[..8].copy_from_slice(b"HIO_LINX");
  }
  // SAFETY: `created` maps the same backing object and is not mutated concurrently.
  let src = unsafe { from_raw_parts(created.as_ptr(), created.len()) };
  assert_eq!(&src[..8], b"HIO_LINX");
}

/// A descriptor closed before adoption must be rejected, not closed twice.
fn reject_closed_handle(driver: &LinuxDriver) {
  let shm = driver.shm_create(RING_BYTE_LEN).expect("shm_create");
  let raw = driver.shm_raw_handle(&shm);
  drop(shm);
  assert_eq!(
    adopt_err(driver, raw, RING_BYTE_LEN).raw_os_error(),
    Some(EBADF)
  );
}

/// Pushes through one ring view and pops through a thread sharing the mapping.
#[expect(
  clippy::disallowed_types,
  reason = "the probe atomic lives in shared memory the worker thread polls"
)]
fn ring_and_park_roundtrip(driver: &LinuxDriver) {
  let shm = driver
    .shm_create(REGION_BYTE_LEN)
    .expect("shm_create region");
  let base = shm.as_mut_ptr();
  let ring_base = NonNull::new(base).expect("mapped region is never null");
  // SAFETY: the first region half is exclusively writable while initializing.
  let ring = unsafe { ShmSpscRing::<u64>::init_raw(ring_base, RING_BYTE_LEN, RING_CAP) }
    .expect("init spsc ring");
  // SAFETY: the park atom sits at the 4096-byte aligned end of the ring half.
  let atom = unsafe { shm_ref::<AtomicU32>(base, RING_BYTE_LEN) };
  atom.store(0, Ordering::Release);

  // A second view of the same mapping must observe the initialized header.
  // SAFETY: the ring above is initialized and the mapping outlives both views.
  let same =
    unsafe { ShmSpscRing::<u64>::attach_raw(ring_base, RING_BYTE_LEN) }.expect("attach spsc ring");
  assert_eq!(ring.try_push(7), Ok(()));
  assert_eq!(same.try_pop(), Some(7));

  let addr = shm.as_ptr().addr();
  let got = thread::scope(|scope| {
    let worker = scope.spawn(move || {
      // SAFETY: the parent keeps this mapping alive across the whole scope, so the
      // exposed address stays valid inside the worker thread.
      let base = with_exposed_provenance_mut::<u8>(addr);
      let ring_base = NonNull::new(base).expect("shared mapping is never null");
      // SAFETY: the worker attaches to the ring the parent initialized.
      let ring = unsafe { ShmSpscRing::<u64>::attach_raw(ring_base, RING_BYTE_LEN) }
        .expect("worker attach spsc ring");
      // SAFETY: the same aligned park atom lives in the live shared mapping.
      let atom = unsafe { shm_ref::<AtomicU32>(base, RING_BYTE_LEN) };
      let mut got = [0_u64; 3];
      for slot in &mut got {
        loop {
          if let Some(val) = ring.try_pop() {
            *slot = val;
            break;
          }
          let out = OsSharedPark
            .wait_u32(SyncScope::CrossProcessShared, atom, 0, Some(PARK_WAIT))
            .expect("worker shared park");
          assert_ne!(out, WaitOutcome::TimedOut, "worker wake timed out");
        }
      }
      got
    });

    for val in [11_u64, 22, 33] {
      assert_eq!(ring.try_push(val), Ok(()));
    }
    atom.store(1, Ordering::Release);
    OsSharedPark
      .wake_one(SyncScope::CrossProcessShared, atom)
      .expect("parent wake");
    worker.join().expect("worker join")
  });
  assert_eq!(got, [11, 22, 33]);
}
