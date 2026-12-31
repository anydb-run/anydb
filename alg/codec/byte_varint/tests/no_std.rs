//! Verifies the core stack-only API remains usable without the `alloc` feature.

use byte_varint::{
  Error, MAX_VARINT_U32_LEN, MAX_VARINT_U128_LEN, decode_var_u32, decode_var_u64, decode_var_u128,
  encode_var_u32, encode_var_u64, encode_var_u128, varint_len, varint_len_u32, varint_len_u128,
};

#[test]
fn core_stack_api_works_without_alloc() {
  let mut buf32 = [0_u8; MAX_VARINT_U32_LEN];
  let encoded32 = encode_var_u32(u32::MAX, &mut buf32);
  assert_eq!(encoded32.len(), varint_len_u32(u32::MAX));
  assert_eq!(decode_var_u32(encoded32), Ok((u32::MAX, encoded32.len())));

  let mut buf64 = [0_u8; byte_varint::MAX_VARINT_LEN];
  let encoded64 = encode_var_u64(u64::MAX, &mut buf64);
  assert_eq!(encoded64.len(), varint_len(u64::MAX));
  assert_eq!(decode_var_u64(encoded64), Ok((u64::MAX, encoded64.len())));

  let mut buf128 = [0_u8; MAX_VARINT_U128_LEN];
  let encoded128 = encode_var_u128(u128::MAX, &mut buf128);
  assert_eq!(encoded128.len(), varint_len_u128(u128::MAX));
  assert_eq!(
    decode_var_u128(encoded128),
    Ok((u128::MAX, encoded128.len()))
  );

  assert_eq!(decode_var_u64(&[0x80, 0x00]), Err(Error::NonCanonical));
  assert_eq!(decode_var_u32(&[0xff; 5]), Err(Error::Overflow));
}
