#![cfg(feature = "c")]

use core::ptr::{null, null_mut};

use aok::{OK, Void};
use ihash::{
  Stream,
  c::{
    ihash_hash_xof, ihash_hash_xof_seed, ihash_hash32, ihash_hash32_seed, ihash_hash64,
    ihash_hash64_seed, ihash_hash128, ihash_hash128_out, ihash_hash128_out_seed,
    ihash_hash128_seed, ihash_hash256, ihash_hash256_seed, ihash_xor_stream, ihash_xor_stream_seed,
  },
  hash_xof, hash32, hash64, hash128, hash256, seed as ihash_seed,
};

mod common;

#[test]
fn c_abi_matches_rust_api() -> Void {
  let buf_li: Vec<u8> = (0..2600usize)
    .map(|i| (i.wrapping_mul(31).wrapping_add(7)) as u8)
    .collect();
  let seed_li = [0u64, 1, 42, u64::MAX, 0x1234_5678_9ABC_DEF0];

  // SAFETY: empty/null buffer checks satisfy FFI safety contracts.
  unsafe {
    assert_eq!(ihash_hash32(null(), 0), hash32(&[]));
    assert_eq!(ihash_hash64(null(), 8), hash64(&[]));
    let u0 = ihash_hash128(null(), 0);
    assert_eq!((u0.lo as u128) | ((u0.hi as u128) << 64), hash128(&[]));
    assert_eq!(ihash_hash32_seed(null(), 0, 0), hash32(&[]));
    assert_eq!(
      ihash_hash64_seed(null(), 8, 42),
      ihash_seed::hash64(&[], 42)
    );
    let u = ihash_hash128_seed(null(), 0, 9);
    assert_eq!(
      (u.lo as u128) | ((u.hi as u128) << 64),
      ihash_seed::hash128(&[], 9)
    );
    let mut out16_li = [0u8; 16];
    ihash_hash128_out(null(), 0, out16_li.as_mut_ptr());
    assert_eq!(u128::from_le_bytes(out16_li), hash128(&[]));
    ihash_hash128_out_seed(null(), 0, u64::MAX, out16_li.as_mut_ptr());
    assert_eq!(
      u128::from_le_bytes(out16_li),
      ihash_seed::hash128(&[], u64::MAX)
    );
    let mut out32_li = [0u8; 32];
    ihash_hash256(null(), 0, out32_li.as_mut_ptr());
    assert_eq!(out32_li, hash256(&[]));
    ihash_hash256_seed(null(), 0, 7, out32_li.as_mut_ptr());
    assert_eq!(out32_li, ihash_seed::hash256(&[], 7));
    ihash_hash_xof(null(), 0, null_mut(), 32);
    ihash_hash_xof_seed(null(), 0, 0, null_mut(), 32);
  }

  let len_li = [
    0usize, 1, 7, 16, 32, 64, 65, 128, 256, 257, 1024, 1025, 2560,
  ];
  for &len in &len_li {
    let slice = &buf_li[..len];
    // SAFETY: slice points to len readable bytes and output buffers are sized cleanly.
    unsafe {
      assert_eq!(ihash_hash32(slice.as_ptr(), len), hash32(slice));
      assert_eq!(ihash_hash64(slice.as_ptr(), len), hash64(slice));
      let mut xof_c_li = vec![0u8; 64];
      let mut xof_r_li = vec![0u8; 64];
      ihash_hash_xof(slice.as_ptr(), len, xof_c_li.as_mut_ptr(), xof_c_li.len());
      hash_xof(slice, &mut xof_r_li);
      assert_eq!(xof_c_li, xof_r_li);

      let mut c_plain_li = slice.to_vec();
      let mut r_plain_li = slice.to_vec();
      ihash_xor_stream(
        buf_li.as_ptr(),
        32,
        11,
        c_plain_li.as_mut_ptr(),
        c_plain_li.len(),
      );
      Stream::new(&buf_li[..32])
        .seek(11)
        .xor_keystream(&mut r_plain_li);
      assert_eq!(c_plain_li, r_plain_li);
    }
  }

  for &seed in &seed_li {
    for &len in &len_li {
      let slice = &buf_li[..len];
      // SAFETY: slice points to len readable bytes and output buffers are appropriately sized.
      unsafe {
        assert_eq!(
          ihash_hash32_seed(slice.as_ptr(), len, seed),
          ihash_seed::hash32(slice, seed)
        );
        assert_eq!(
          ihash_hash64_seed(slice.as_ptr(), len, seed),
          ihash_seed::hash64(slice, seed)
        );

        let u = ihash_hash128_seed(slice.as_ptr(), len, seed);
        assert_eq!(
          (u.lo as u128) | ((u.hi as u128) << 64),
          ihash_seed::hash128(slice, seed)
        );

        let mut out16_li = [0u8; 16];
        ihash_hash128_out_seed(slice.as_ptr(), len, seed, out16_li.as_mut_ptr());
        assert_eq!(
          u128::from_le_bytes(out16_li),
          ihash_seed::hash128(slice, seed)
        );

        let mut out32_li = [0u8; 32];
        ihash_hash256_seed(slice.as_ptr(), len, seed, out32_li.as_mut_ptr());
        assert_eq!(out32_li, ihash_seed::hash256(slice, seed));

        let mut xof_c_li = vec![0u8; 197];
        let mut xof_r_li = vec![0u8; 197];
        ihash_hash_xof_seed(
          slice.as_ptr(),
          len,
          seed,
          xof_c_li.as_mut_ptr(),
          xof_c_li.len(),
        );
        ihash_seed::hash_xof(slice, seed, &mut xof_r_li);
        assert_eq!(xof_c_li, xof_r_li);

        let mut c_cipher_li = slice.to_vec();
        let mut r_cipher_li = slice.to_vec();
        ihash_xor_stream_seed(
          buf_li.as_ptr(),
          32,
          seed,
          29,
          c_cipher_li.as_mut_ptr(),
          c_cipher_li.len(),
        );
        ihash_seed::stream(&buf_li[..32], seed)
          .seek(29)
          .xor_keystream(&mut r_cipher_li);
        assert_eq!(c_cipher_li, r_cipher_li);
      }
    }
  }
  OK
}
