//! Authoritative unit tests for `anydb_spi_rel::key` (`RV23_01` + `DF1_31`):
//! - `KeyTag`, `Numeric`, `Inet`, `Vector`, and `Array` rejection.
//! - `fts_token_prefix` zero-byte escaping (`"a"` vs `"a\0b"` non-prefix isolation).
//! - Fixed 8-byte `IntPk` non-unique key omission of the 5-byte trailer and `decode_kv_key`.

use core::cmp::Ordering;
use std::error::Error;

use anydb_spi_rel::{
  DecodedKey, KeyTag, decode_kv_key, fts_token_prefix, non_unique_index_key, non_unique_key_prefix,
  prefix_upper, try_encode_spi_key_col,
};
use anydb_spi_type::{ArrayRef, Datum, DecimalRef, IndexId, InetAddr, TableId};

type TestResult = Result<(), Box<dyn Error>>;

#[test]
fn spi_rel_key_codec_tags_numeric_inet_array_and_fts_isolation() -> TestResult {
  assert_eq!(KeyTag::Vector as u8, 22);
  assert_eq!(KeyTag::Oid as u8, 23);
  assert_eq!(KeyTag::Jsonb as u8, 24);
  assert_eq!(KeyTag::Inet as u8, 25);
  assert_eq!(KeyTag::Numeric as u8, 26);
  assert_eq!(KeyTag::Array as u8, 27);

  // `Numeric`: -Infinity < -10.5 < -1.5 < 0 == -0.00 < 1.5 == 1.50 < 10 < Infinity < NaN.
  let raw_seq: &[&[u8]] = &[
    &[0x00],
    &[3, 1, 0x75, 0xFA],
    &[2, 1, 0x7E, 0xFA],
    &[1, 0, 0x80],
    &[2, 1, 0x81, 0x05],
    &[2, 0, 0x8A],
    &[0xFE],
    &[0xFF],
  ];
  let mut enc_seq = Vec::with_capacity(raw_seq.len());
  for raw in raw_seq {
    let mut out = Vec::new();
    try_encode_spi_key_col(&[Datum::Numeric(DecimalRef::new(raw))], &mut out)?;
    enc_seq.push(out);
  }
  for pair in enc_seq.windows(2) {
    assert!(pair[0] < pair[1]);
  }
  let mut k15 = Vec::new();
  let mut k150 = Vec::new();
  try_encode_spi_key_col(
    &[Datum::Numeric(DecimalRef::new(&[2, 1, 0x81, 0x05]))],
    &mut k15,
  )?;
  try_encode_spi_key_col(
    &[Datum::Numeric(DecimalRef::new(&[3, 2, 0x81, 0x32]))],
    &mut k150,
  )?;
  assert_eq!(k15, k150);

  // `Inet`: family || masked_network || prefix || addr.
  let mut inet_a = Vec::new();
  let mut inet_b = Vec::new();
  let a = InetAddr::V4 {
    addr: [10, 0, 0, 1],
    prefix: 8,
  };
  let b = InetAddr::V4 {
    addr: [10, 0, 0, 0],
    prefix: 32,
  };
  try_encode_spi_key_col(&[Datum::Inet(a)], &mut inet_a)?;
  try_encode_spi_key_col(&[Datum::Inet(b)], &mut inet_b)?;
  assert_eq!(inet_a.cmp(&inet_b), a.cmp_pg(b));
  assert_eq!(inet_a.cmp(&inet_b), Ordering::Less);

  // `Array` and non-finite `Vector` fail explicitly.
  assert!(
    try_encode_spi_key_col(&[Datum::Array(ArrayRef::new(b"\x01"))], &mut Vec::new()).is_err()
  );
  assert!(try_encode_spi_key_col(&[Datum::Vector(&[f32::NAN])], &mut Vec::new()).is_err());

  // `fts_token_prefix`: `"a"` and `"a\0b"` cannot prefix-collide.
  let table = TableId::new(5000);
  let idx = IndexId::new(3);
  let p_a = fts_token_prefix(false, &[], table, idx, "a")?;
  let p_anb = fts_token_prefix(false, &[], table, idx, "a\0b")?;
  assert!(!p_anb.starts_with(&p_a));
  assert!(!p_a.starts_with(&p_anb));
  assert!(prefix_upper(&p_a)? > p_a);

  // Fixed-8B `IntPk` non-unique key omits 5-byte trailer and round-trips via `decode_kv_key`.
  let handle = 42_i64.to_be_bytes();
  let fixed_key = non_unique_index_key(false, &[], table, idx, true, (&k15, &handle))?;
  let fixed_prefix = non_unique_key_prefix(false, &[], table, idx, true, &k15)?;
  assert!(fixed_key.as_slice().starts_with(&fixed_prefix));
  assert_eq!(fixed_key.len(), fixed_prefix.len() + 8);
  assert_eq!(
    decode_kv_key(fixed_key.as_slice())?,
    Some(DecodedKey::Index {
      table,
      shard: &[],
      index: idx,
      key: k15.as_slice(),
      handle: &handle,
    })
  );
  Ok(())
}
