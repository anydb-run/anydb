//! Relative logical key vectors aligned with TiKV `table.rs`.

use anydb_tuple::{
  CLUSTERED_VALUE_HEAD, CLUSTERED_VALUE_HEAD_LEN, Error, KeyBuf, MIN_COMMON_HANDLE_LEN,
  decode_common_handle_index_value, decode_i64, decode_memcmp, encode_common_handle_index_value,
  encode_index_key, encode_memcmp, push_record_prefix,
};
use ordkey::encode_i64_arr;

use super::TestResult;

const RECORD_PREFIX: &[u8] = &[0x74, 0x80, 0, 0, 0, 0, 0, 0, 1, 0x5F, 0x72];
const INDEX_PREFIX: &[u8] = &[0x74, 0x80, 0, 0, 0, 0, 0, 0, 1, 0x5F, 0x69];

#[test]
fn comparable_i64_round_trip() -> TestResult {
  for value in [i64::MIN, -1, 0, 1, i64::MAX] {
    let encoded = encode_i64_arr(value);
    assert_eq!(decode_i64(&encoded)?, value);
  }
  assert_eq!(encode_i64_arr(0), [0x80, 0, 0, 0, 0, 0, 0, 0]);
  assert_eq!(
    encode_i64_arr(-1),
    [0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]
  );
  assert_eq!(encode_i64_arr(i64::MIN), [0, 0, 0, 0, 0, 0, 0, 0]);
  Ok(())
}

#[test]
fn row_and_index_key_match_tikv() {
  let mut row = KeyBuf::new();
  push_record_prefix(&mut row, 1);
  row.extend_from_slice(&encode_i64_arr(1));
  assert_eq!(
    row.as_slice(),
    &[
      0x74, 0x80, 0, 0, 0, 0, 0, 0, 1, 0x5F, 0x72, 0x80, 0, 0, 0, 0, 0, 0, 1,
    ]
  );

  let mut common = KeyBuf::new();
  push_record_prefix(&mut common, 1);
  common.extend_from_slice(b"abc");
  let mut expected = RECORD_PREFIX.to_vec();
  expected.extend_from_slice(b"abc");
  assert_eq!(common.as_slice(), expected.as_slice());

  let index = encode_index_key(1, 2, b"abc", None);
  let mut expected = INDEX_PREFIX.to_vec();
  expected.extend_from_slice(&encode_i64_arr(2));
  expected.extend_from_slice(b"abc");
  assert_eq!(index.as_slice(), expected.as_slice());
}

#[test]
fn clustered_index_value_layout() -> TestResult {
  let mut handle = Vec::new();
  encode_memcmp(b"abc", &mut handle);
  let value = encode_common_handle_index_value(&handle)?;
  let mut expected = CLUSTERED_VALUE_HEAD.to_vec();
  expected.extend_from_slice(&(handle.len() as u16).to_be_bytes());
  expected.extend_from_slice(&handle);
  assert_eq!(value.as_slice(), expected.as_slice());
  assert!(value.len() > 9);
  assert_eq!(decode_common_handle_index_value(&value)?, handle.as_slice());

  // Minimum valid length (4 bytes => total 10 > 9).
  let min_handle = [1_u8, 2, 3, 4];
  assert_eq!(min_handle.len(), MIN_COMMON_HANDLE_LEN);
  let min_val = encode_common_handle_index_value(&min_handle)?;
  assert_eq!(
    min_val.len(),
    CLUSTERED_VALUE_HEAD_LEN + MIN_COMMON_HANDLE_LEN
  );
  assert!(min_val.len() > 9);
  assert_eq!(
    decode_common_handle_index_value(&min_val)?,
    min_handle.as_slice()
  );

  // Declared lengths 0, 1, 2, 3 are rejected on both encode and decode.
  for len in 0..MIN_COMMON_HANDLE_LEN {
    let short = vec![0xAA_u8; len];
    assert!(matches!(
      encode_common_handle_index_value(&short),
      Err(Error::InvalidLength {
        kind: "clustered index value",
        ..
      })
    ));
    let mut forged = CLUSTERED_VALUE_HEAD.to_vec();
    forged.extend_from_slice(&(len as u16).to_be_bytes());
    forged.extend_from_slice(&short);
    assert!(matches!(
      decode_common_handle_index_value(&forged),
      Err(Error::InvalidLength {
        kind: "common handle",
        ..
      })
    ));
  }

  // Max representable length (u16::MAX) round-trips; overflow fails on encode.
  let max_handle = vec![0x5A_u8; usize::from(u16::MAX)];
  let max_val = encode_common_handle_index_value(&max_handle)?;
  assert_eq!(
    decode_common_handle_index_value(&max_val)?,
    max_handle.as_slice()
  );
  let overflow = vec![0x5A_u8; usize::from(u16::MAX) + 1];
  assert!(matches!(
    encode_common_handle_index_value(&overflow),
    Err(Error::InvalidLength {
      kind: "common handle",
      ..
    })
  ));

  // Bad header bytes, short header, truncated body and trailing bytes are rejected.
  for idx in 0..CLUSTERED_VALUE_HEAD.len() {
    let mut bad_head = min_val.clone();
    bad_head[idx] ^= 0x01;
    assert!(matches!(
      decode_common_handle_index_value(&bad_head),
      Err(Error::InvalidTag(_) | Error::InvalidLength { .. })
    ));
  }
  assert!(matches!(
    decode_common_handle_index_value(&min_val[..CLUSTERED_VALUE_HEAD_LEN - 1]),
    Err(Error::InvalidLength {
      kind: "clustered index value",
      ..
    })
  ));
  assert!(matches!(
    decode_common_handle_index_value(&min_val[..min_val.len() - 1]),
    Err(Error::InvalidLength {
      kind: "clustered index value",
      ..
    })
  ));
  let mut trailing = min_val.clone();
  trailing.push(0xFF);
  assert!(matches!(
    decode_common_handle_index_value(&trailing),
    Err(Error::InvalidLength {
      kind: "clustered index value",
      ..
    })
  ));
  Ok(())
}

#[test]
fn memcomparable_round_trip() -> TestResult {
  for value in [
    b"".as_slice(),
    b"a",
    b"abc",
    b"1234567",
    b"12345678",
    b"123456789",
    b"a-longer-value-with-many-groups",
  ] {
    let mut encoded = Vec::new();
    encode_memcmp(value, &mut encoded);
    let (decoded, consumed) = decode_memcmp(&encoded)?;
    assert_eq!(decoded, value);
    assert_eq!(consumed, encoded.len());
  }

  let mut encoded = Vec::new();
  encode_memcmp(b"abc", &mut encoded);
  assert_eq!(encoded, vec![97, 98, 99, 0, 0, 0, 0, 0, 0xFA]);

  encoded.clear();
  encode_memcmp(b"12345678", &mut encoded);
  assert_eq!(
    encoded,
    vec![
      49, 50, 51, 52, 53, 54, 55, 56, 0xFF, 0, 0, 0, 0, 0, 0, 0, 0, 0xF7
    ]
  );
  Ok(())
}
