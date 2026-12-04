//! Relative logical key vectors aligned with TiKV `table.rs`.

use anydb_base::KeyBound;
use anydb_tuple::{
  decode_i64, decode_memcmp, encode_common_handle_index_value, encode_common_handle_row_key,
  encode_i64, encode_index_seek_key, encode_int_handle_row_key, encode_memcmp, encode_scope_datum,
  encoded_memcmp_len, scope_index_range, scope_range,
};

type TestResult = Result<(), anydb_tuple::Error>;

#[test]
fn comparable_i64_round_trip() -> TestResult {
  for value in [i64::MIN, -1, 0, 1, i64::MAX] {
    let encoded = encode_i64(value);
    assert_eq!(decode_i64(&encoded)?, value);
  }
  assert_eq!(encode_i64(0), [0x80, 0, 0, 0, 0, 0, 0, 0]);
  assert_eq!(
    encode_i64(-1),
    [0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]
  );
  assert_eq!(encode_i64(i64::MIN), [0, 0, 0, 0, 0, 0, 0, 0]);
  Ok(())
}

#[test]
fn row_and_index_key_match_tikv() {
  let row = encode_int_handle_row_key(1, 1);
  assert_eq!(
    row.as_slice(),
    &[
      0x74, 0x80, 0, 0, 0, 0, 0, 0, 1, 0x5F, 0x72, 0x80, 0, 0, 0, 0, 0, 0, 1,
    ]
  );

  let common = encode_common_handle_row_key(1, b"abc");
  let mut expected = row.as_slice()[..11].to_vec();
  expected.extend_from_slice(b"abc");
  assert_eq!(common.as_slice(), expected.as_slice());

  let index = encode_index_seek_key(1, 2, b"abc");
  let mut expected = vec![0x74, 0x80, 0, 0, 0, 0, 0, 0, 1, 0x5F, 0x69];
  expected.extend_from_slice(&encode_i64(2));
  expected.extend_from_slice(b"abc");
  assert_eq!(index.as_slice(), expected.as_slice());
}

#[test]
fn clustered_index_value_layout() -> TestResult {
  let mut handle = Vec::new();
  encode_memcmp(b"abc", &mut handle);
  let value = encode_common_handle_index_value(&handle)?;
  let mut expected = vec![0, 125, 1, 127, 0, handle.len() as u8];
  expected.extend_from_slice(&handle);
  assert_eq!(value.as_slice(), expected.as_slice());
  assert!(value.len() > 9);
  assert!(encode_common_handle_index_value(b"abc").is_err());
  Ok(())
}

#[test]
fn scope_datum_and_range() {
  assert_eq!(encode_scope_datum(7), [0x04, 0, 0, 0, 0, 0, 0, 0, 7]);

  let range = scope_range(1, 7);
  let mut begin = vec![0x74, 0x80, 0, 0, 0, 0, 0, 0, 1, 0x5F, 0x72];
  begin.extend_from_slice(&[0x04, 0, 0, 0, 0, 0, 0, 0, 7]);
  let mut end = vec![0x74, 0x80, 0, 0, 0, 0, 0, 0, 1, 0x5F, 0x72];
  end.extend_from_slice(&[0x04, 0, 0, 0, 0, 0, 0, 0, 8]);
  assert_eq!(range.begin, KeyBound::Included(begin));
  assert_eq!(range.end, KeyBound::Excluded(end));

  let max_range = scope_range(1, u64::MAX);
  let max_end = {
    let mut end = vec![0x74, 0x80, 0, 0, 0, 0, 0, 0, 1, 0x5F, 0x72];
    end.push(0x05);
    end
  };
  assert_eq!(max_range.end, KeyBound::Excluded(max_end));

  let index_range = scope_index_range(1, 2, 7);
  let mut begin = vec![0x74, 0x80, 0, 0, 0, 0, 0, 0, 1, 0x5F, 0x69];
  begin.extend_from_slice(&encode_i64(2));
  begin.extend_from_slice(&[0x04, 0, 0, 0, 0, 0, 0, 0, 7]);
  assert_eq!(index_range.begin, KeyBound::Included(begin));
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
    assert_eq!(encoded_memcmp_len(&encoded), encoded.len());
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
