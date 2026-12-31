use crc32c_simd::{Crc32cHasher, crc32c, crc32c_append};

fn main() {
  let full = crc32c(b"123456789");
  let split = crc32c_append(crc32c(b"1234"), b"56789");

  let mut hasher = Crc32cHasher::new();
  hasher.update(b"1234");
  hasher.update(b"56789");
  assert_eq!(full, 0xe306_9283);
  assert_eq!(split, full);
  assert_eq!(hasher.finalize(), full);
}
