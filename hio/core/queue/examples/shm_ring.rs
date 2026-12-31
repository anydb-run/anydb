//! Initializes a shared-memory ring inside an in-process writable byte slice.
//!
//! In real cross-process deployments this memory comes from `mmap` or
//! `MapViewOfFile`; here a 128-byte aligned stack buffer demonstrates the same
//! `init_in_slice` / `attach_raw` API.

use core::mem::MaybeUninit;

use hio_queue::ShmSpscRing;

#[repr(align(128))]
struct Region([MaybeUninit<u8>; 8192]);

fn main() {
  let mut region = Region([MaybeUninit::uninit(); 8192]);
  let cap = 8;
  let need = ShmSpscRing::<u64>::required_byte_len(cap).unwrap();
  assert!(need <= region.0.len());

  let ring = ShmSpscRing::<u64>::init_in_slice(&mut region.0, cap).unwrap();
  ring.try_push(7).unwrap();
  assert_eq!(ring.try_pop(), Some(7));
  assert!(ring.is_empty());
}
