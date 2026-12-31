//! Canonical, overflow and non-canonical validation across 32, 64 and 128 bit widths.

use byte_varint::{
  Error, MAX_VARINT_LEN, MAX_VARINT_U32_LEN, MAX_VARINT_U128_LEN, decode_var_i32, decode_var_i64,
  decode_var_i128, decode_var_u32, decode_var_u64, decode_var_u64_rev, decode_var_u128,
  encode_var_i32, encode_var_i64, encode_var_i128, encode_var_u32, encode_var_u64, encode_var_u128,
  varint_len, varint_len_u32, varint_len_u128, write_var_i32, write_var_u32, write_var_u64,
  zigzag_decode, zigzag_decode_i32, zigzag_decode_i128, zigzag_encode, zigzag_encode_i32,
  zigzag_encode_i128,
};

#[test]
fn u32_canonical_roundtrip_and_limits() {
  let samples = [
    0_u32,
    1,
    0x7f,
    0x80,
    0x3fff,
    0x4000,
    1 << 21,
    u32::MAX - 1,
    u32::MAX,
  ];
  let mut buf = [0_u8; MAX_VARINT_U32_LEN];
  for &value in &samples {
    let encoded = encode_var_u32(value, &mut buf);
    assert_eq!(encoded.len(), varint_len_u32(value));
    assert_eq!(decode_var_u32(encoded), Ok((value, encoded.len())));
  }
  assert_eq!(write_var_u32(0x80, &mut [0_u8; 1]), Err(Error::Eof));
  assert_eq!(decode_var_u32(&[]), Err(Error::Eof));
  assert_eq!(decode_var_u32(&[0x80, 0x00]), Err(Error::NonCanonical));
  assert_eq!(
    decode_var_u32(&[0xff, 0xff, 0xff, 0xff, 0x10]),
    Err(Error::Overflow)
  );
  assert_eq!(
    decode_var_u32(&[0xff, 0xff, 0xff, 0xff, 0xff]),
    Err(Error::Overflow)
  );
}

#[test]
fn u64_canonical_roundtrip_and_limits() {
  let samples = [
    0_u64,
    1,
    0x7f,
    0x80,
    0x3fff,
    0x4000,
    u32::MAX as u64,
    1 << 56,
    u64::MAX - 1,
    u64::MAX,
  ];
  let mut buf = [0_u8; MAX_VARINT_LEN];
  for &value in &samples {
    let encoded = encode_var_u64(value, &mut buf);
    assert_eq!(encoded.len(), varint_len(value));
    assert_eq!(decode_var_u64(encoded), Ok((value, encoded.len())));
  }
  assert_eq!(write_var_u64(0x80, &mut [0_u8; 1]), Err(Error::Eof));
  assert_eq!(write_var_u64(u64::MAX, &mut [0_u8; 9]), Err(Error::Eof));
  assert_eq!(decode_var_u64(&[]), Err(Error::Eof));
  assert_eq!(decode_var_u64(&[0x80]), Err(Error::Eof));
  assert_eq!(decode_var_u64(&[0x80, 0x00]), Err(Error::NonCanonical));
  assert_eq!(
    decode_var_u64(&[0x81, 0x80, 0x00]),
    Err(Error::NonCanonical)
  );
  let mut overflow_two = [0xff_u8; 10];
  overflow_two[9] = 0x02;
  assert_eq!(decode_var_u64(&overflow_two), Err(Error::Overflow));
  let mut tenth_zero = [0x80_u8; 10];
  tenth_zero[9] = 0x00;
  assert_eq!(decode_var_u64(&tenth_zero), Err(Error::NonCanonical));
  assert_eq!(decode_var_u64(&[0xff_u8; 11]), Err(Error::Overflow));
}

#[test]
fn u128_canonical_roundtrip_and_limits() {
  let samples = [
    0_u128,
    1,
    0x7f,
    0x80,
    u64::MAX as u128,
    (1_u128 << 127) - 1,
    1_u128 << 127,
    u128::MAX - 1,
    u128::MAX,
  ];
  let mut buf = [0_u8; MAX_VARINT_U128_LEN];
  for &value in &samples {
    let encoded = encode_var_u128(value, &mut buf);
    assert_eq!(encoded.len(), varint_len_u128(value));
    assert_eq!(decode_var_u128(encoded), Ok((value, encoded.len())));
  }
  assert_eq!(decode_var_u128(&[]), Err(Error::Eof));
  assert_eq!(decode_var_u128(&[0x80, 0x00]), Err(Error::NonCanonical));
  let mut overflow_tail = [0xff_u8; 19];
  overflow_tail[18] = 0x04;
  assert_eq!(decode_var_u128(&overflow_tail), Err(Error::Overflow));
  let mut noncanonical_tail = [0x80_u8; 19];
  noncanonical_tail[18] = 0x00;
  assert_eq!(
    decode_var_u128(&noncanonical_tail),
    Err(Error::NonCanonical)
  );
  assert_eq!(decode_var_u128(&[0xff_u8; 20]), Err(Error::Overflow));
}

#[test]
fn signed_zigzag_roundtrip_and_limits() {
  let mut buf32 = [0_u8; MAX_VARINT_U32_LEN];
  for value in [0_i32, 1, -1, -2, 63, -64, i32::MIN, i32::MAX] {
    assert_eq!(zigzag_decode_i32(zigzag_encode_i32(value)), value);
    let encoded = encode_var_i32(value, &mut buf32);
    assert_eq!(decode_var_i32(encoded), Ok((value, encoded.len())));
  }
  assert_eq!(write_var_i32(-65, &mut [0_u8; 1]), Err(Error::Eof));

  let mut buf64 = [0_u8; MAX_VARINT_LEN];
  for value in [0_i64, 1, -1, -2, 63, -64, i64::MIN, i64::MAX] {
    assert_eq!(zigzag_decode(zigzag_encode(value)), value);
    let encoded = encode_var_i64(value, &mut buf64);
    assert_eq!(decode_var_i64(encoded), Ok((value, encoded.len())));
  }
  assert_eq!(decode_var_i64(&[0x80, 0x00]), Err(Error::NonCanonical));

  let mut buf128 = [0_u8; MAX_VARINT_U128_LEN];
  for value in [0_i128, 1, -1, -2, 63, -64, i128::MIN, i128::MAX] {
    assert_eq!(zigzag_decode_i128(zigzag_encode_i128(value)), value);
    let encoded = encode_var_i128(value, &mut buf128);
    assert_eq!(decode_var_i128(encoded), Ok((value, encoded.len())));
  }
  assert_eq!(decode_var_i128(&[0x80, 0x00]), Err(Error::NonCanonical));
}

#[test]
fn reverse_decoder_accepts_reversed_canonical_bytes() {
  let mut forward = [0_u8; MAX_VARINT_LEN];
  for value in [0_u64, 0x7f, 0xbf, 0x4000, u64::MAX] {
    let encoded = encode_var_u64(value, &mut forward);
    let mut reversed = encoded.to_vec();
    reversed.reverse();
    assert_eq!(decode_var_u64_rev(&reversed), Ok((value, encoded.len())));
  }
  assert_eq!(decode_var_u64_rev(&[]), Err(Error::Eof));
  assert_eq!(decode_var_u64_rev(&[0x00, 0x80]), Err(Error::NonCanonical));
  let mut reverse_overflow = [0xff_u8; 10];
  reverse_overflow[0] = 0x02;
  assert_eq!(decode_var_u64_rev(&reverse_overflow), Err(Error::Overflow));
}
