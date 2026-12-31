#![cfg(all(target_os = "linux", feature = "shm"))]

//! Integration tests for the sealed anonymous shared memory allocator.

use hio_linux_sys::shm::shm_create;
use libc::{F_GET_SEALS, F_SEAL_SHRINK, fcntl};

/// A created region must carry the shrink seal the module promises.
#[test]
fn create_seals_against_shrink() {
  let shm = shm_create(4096).expect("allocate shared memory");
  // SAFETY: `shm` owns a live sealed `memfd` and `F_GET_SEALS` only reads it.
  let seal_li = unsafe { fcntl(shm.raw_fd(), F_GET_SEALS) };
  assert!(seal_li >= 0, "F_GET_SEALS failed");
  assert_ne!(
    seal_li & F_SEAL_SHRINK,
    0,
    "a shrink seal must protect the region"
  );
}
