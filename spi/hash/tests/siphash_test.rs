//! SipHash-2-4 regression tests.

use core::array::from_fn;

use anydb_hash::SipHash24;

#[test]
fn siphash24_matches_reference_vector_and_chunking() {
  // Reference vector from Aumasson & Bernstein (2012):
  // key = 00..=0f, msg = 00..=0e (15 bytes) => 0xa129ca6149be45e5.
  let k0 = u64::from_le_bytes([0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07]);
  let k1 = u64::from_le_bytes([0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f]);
  let msg: [u8; 15] = from_fn(|i| i as u8);

  let mut one_shot = SipHash24::new(k0, k1);
  one_shot.write(&msg);
  assert_eq!(one_shot.finish(), 0xa129_ca61_49be_45e5);

  let mut chunked = SipHash24::new(k0, k1);
  chunked.write(&msg[..3]);
  chunked.write(&msg[3..11]);
  chunked.write(&msg[11..]);
  assert_eq!(chunked.finish(), 0xa129_ca61_49be_45e5);
}
