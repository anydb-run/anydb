//! O09 tests verifying explicit CRC32 vs CRC32C checksum tagging and mismatch rejection.

use anydb_spi_obj::{Checksum, ChecksumAlg, ChecksumHasher, ObjErr};

const STD_VEC: &[u8] = b"123456789";
const EXPECTED_CRC32: u32 = 0xcbf4_3926;
const EXPECTED_CRC32C: u32 = 0xe306_9283;

#[test]
fn standard_vectors_and_algorithm_tags() {
  let c32 = Checksum::crc32(STD_VEC);
  let c32c = Checksum::crc32c(STD_VEC);
  assert_eq!(c32.alg, ChecksumAlg::Crc32);
  assert_eq!(c32.value, EXPECTED_CRC32);
  assert_eq!(c32c.alg, ChecksumAlg::Crc32c);
  assert_eq!(c32c.value, EXPECTED_CRC32C);

  assert_eq!(ChecksumAlg::from_tag(1).unwrap(), ChecksumAlg::Crc32);
  assert_eq!(ChecksumAlg::from_tag(2).unwrap(), ChecksumAlg::Crc32c);
  for bad in [0_u8, 3, 255] {
    assert!(matches!(
      ChecksumAlg::from_tag(bad),
      Err(ObjErr::UnknownChecksumAlg { tag }) if tag == bad
    ));
  }

  let () = c32.verify(STD_VEC).expect("crc32 standard vector verifies");
  let () = c32c
    .verify(STD_VEC)
    .expect("crc32c standard vector verifies");

  // Swapping algorithm tags must always fail.
  let swapped_32_as_32c = Checksum::new(ChecksumAlg::Crc32c, EXPECTED_CRC32);
  let swapped_32c_as_32 = Checksum::new(ChecksumAlg::Crc32, EXPECTED_CRC32C);
  assert!(matches!(
    swapped_32_as_32c.verify(STD_VEC),
    Err(ObjErr::Corrupt {
      expected: EXPECTED_CRC32,
      actual: EXPECTED_CRC32C,
    })
  ));
  assert!(matches!(
    swapped_32c_as_32.verify(STD_VEC),
    Err(ObjErr::Corrupt {
      expected: EXPECTED_CRC32C,
      actual: EXPECTED_CRC32,
    })
  ));
  assert!(matches!(
    c32.verify_match(c32c),
    Err(ObjErr::ChecksumAlgMismatch {
      expected: ChecksumAlg::Crc32,
      actual: ChecksumAlg::Crc32c,
    })
  ));
}

#[test]
fn incremental_hasher_matches_oneshot_across_splits_and_sizes() {
  for alg in [ChecksumAlg::Crc32, ChecksumAlg::Crc32c] {
    let want = Checksum::compute(alg, STD_VEC);
    for split in 0..=STD_VEC.len() {
      let mut h = ChecksumHasher::new(alg);
      h.update(&STD_VEC[..split]);
      h.update(&STD_VEC[split..]);
      assert_eq!(h.finalize_clone(), want);
      assert_eq!(h.finalize(), want);
    }

    let large: Vec<u8> = (0_usize..16_387)
      .map(|i| ((i * 73 + 11) & 0xff) as u8)
      .collect();
    let want_large = Checksum::compute(alg, &large);
    let mut h = ChecksumHasher::new(alg);
    for chunk in large.chunks(13) {
      h.update(chunk);
    }
    assert_eq!(h.finalize(), want_large);
  }
}

/// Bitwise reflected IEEE CRC32 kept as the reference for the table-driven path.
fn ieee_crc32_bitwise(data: &[u8]) -> u32 {
  let mut crc = u32::MAX;
  for &byte in data {
    crc ^= u32::from(byte);
    for _ in 0..8 {
      crc = if crc & 1 == 0 {
        crc >> 1
      } else {
        (crc >> 1) ^ 0xEDB8_8320
      };
    }
  }
  !crc
}

#[test]
fn ieee_crc32_matches_the_bitwise_reference_across_slice_boundaries() {
  // Lengths around the eight-byte step cover both the wide and the tail path of
  // the slicing-by-8 tables.
  for len in 0..=40_usize {
    let data: Vec<u8> = (0..len).map(|i| (i * 31 + 7) as u8).collect();
    let want = ieee_crc32_bitwise(&data);
    assert_eq!(
      Checksum::crc32(&data).value,
      want,
      "one-shot crc32 for {len}"
    );
    let mut hasher = ChecksumHasher::new(ChecksumAlg::Crc32);
    let (head, tail) = data.split_at(len / 2);
    hasher.update(head);
    hasher.update(tail);
    assert_eq!(hasher.finalize_clone().value, want, "split crc32 for {len}");
    assert_eq!(hasher.finalize().value, want, "finalize crc32 for {len}");
  }
}
