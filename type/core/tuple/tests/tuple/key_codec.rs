//! Unified physical key vectors and range bounds (`SF15`).

use std::borrow::Cow;

use anydb_tuple::{
  BYTEA_TAG, CLUSTERED_NON_UNIQUE_INDEX_VALUE, CLUSTERED_VALUE_HEAD, CLUSTERED_VALUE_HEAD_LEN,
  Error, KeyBuf, KeyDatum, MIN_COMMON_HANDLE_LEN, NON_UNIQUE_INDEX_VALUE,
  decode_common_handle_index_value, decode_key, encode_common_handle_index_value, encode_index_key,
  encode_key, push_fts_prefix, push_record_prefix, sql_range_end, table_boundary, table_end,
};
use ordkey::{decode_bytes, encode_bytes, encode_i64_arr};

use super::TestResult;

const RECORD_PREFIX: &[u8] = &[0x74, 0, 0, 0, 0, 0, 0, 0, 1, b'r'];
const INDEX_PREFIX: &[u8] = &[0x74, 0, 0, 0, 0, 0, 0, 0, 1, b'i'];
const FTS_PREFIX: &[u8] = &[0x74, 0, 0, 0, 0, 0, 0, 0, 1, b'f'];

#[test]
fn row_index_and_fts_keys_follow_single_physical_layout() {
  let mut row = KeyBuf::new();
  push_record_prefix(&mut row, 1);
  row.extend_from_slice(&encode_i64_arr(1));
  assert_eq!(
    row.as_slice(),
    &[
      0x74, 0, 0, 0, 0, 0, 0, 0, 1, b'r', 0x80, 0, 0, 0, 0, 0, 0, 1,
    ]
  );

  let mut common = KeyBuf::new();
  push_record_prefix(&mut common, 1);
  common.extend_from_slice(b"abc");
  let mut expected = RECORD_PREFIX.to_vec();
  expected.extend_from_slice(b"abc");
  assert_eq!(common.as_slice(), expected.as_slice());

  let index = encode_index_key(1, 2, b"abc", None);
  let mut expected_idx = INDEX_PREFIX.to_vec();
  expected_idx.extend_from_slice(&2_u64.to_be_bytes());
  expected_idx.extend_from_slice(b"abc");
  assert_eq!(index.as_slice(), expected_idx.as_slice());

  let mut fts = KeyBuf::new();
  push_fts_prefix(&mut fts, 1, 9);
  let mut expected_fts = FTS_PREFIX.to_vec();
  expected_fts.extend_from_slice(&9_u64.to_be_bytes());
  assert_eq!(fts.as_slice(), expected_fts.as_slice());
}

#[test]
fn sql_range_end_covers_table_row_index_fts_and_colocated_prefixes() {
  let tbl = table_boundary(42);
  assert_eq!(sql_range_end(&tbl), Some(table_end(42)));
  let tbl_max = table_boundary(i64::MAX);
  assert_eq!(table_end(i64::MAX), vec![b'u']);
  assert_eq!(sql_range_end(&tbl_max), Some(vec![b'u']));

  let mut row_pref = KeyBuf::new();
  push_record_prefix(&mut row_pref, 42);
  assert_eq!(
    sql_range_end(row_pref.as_slice()),
    Some(vec![b't', 0, 0, 0, 0, 0, 0, 0, 42, b's'])
  );

  let idx_pref = encode_index_key(42, 7, &[], None);
  let idx_end = sql_range_end(idx_pref.as_slice());
  assert!(idx_end.is_some());

  // Legacy double-byte `_r` separator is no longer accepted.
  let legacy = [b't', 0, 0, 0, 0, 0, 0, 0, 42, b'_', b'r'];
  assert_eq!(sql_range_end(&legacy), None);

  // Colocated `b's' || u8(shard_len) || shard || u64_be(table_id) || b'r'`.
  let mut coloc = vec![b's', 2, b'o', b'k'];
  coloc.extend_from_slice(&42_u64.to_be_bytes());
  coloc.push(b'r');
  assert!(sql_range_end(&coloc).is_some());
}

#[test]
fn clustered_index_value_layout() -> TestResult {
  let mut handle = Vec::new();
  encode_bytes(b"abc", &mut handle);
  let value = encode_common_handle_index_value(&handle)?;
  let mut expected = CLUSTERED_VALUE_HEAD.to_vec();
  expected.extend_from_slice(&(handle.len() as u16).to_be_bytes());
  expected.extend_from_slice(&handle);
  assert_eq!(value.as_slice(), expected.as_slice());
  assert!(value.len() > 9);
  assert_eq!(decode_common_handle_index_value(&value)?, handle.as_slice());

  let (decoded_handle, consumed) = decode_bytes(&handle).map_err(|_| Error::VarInt)?;
  assert_eq!(decoded_handle, b"abc");
  assert_eq!(consumed, handle.len());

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

  for idx in 0..CLUSTERED_VALUE_HEAD.len() {
    let mut bad_head = value.clone();
    bad_head[idx] ^= 0x01;
    assert!(matches!(
      decode_common_handle_index_value(&bad_head),
      Err(Error::InvalidTag(_) | Error::InvalidLength { .. })
    ));
  }
  assert!(matches!(
    decode_common_handle_index_value(&value[..CLUSTERED_VALUE_HEAD_LEN - 1]),
    Err(Error::InvalidLength {
      kind: "clustered index value",
      ..
    })
  ));
  assert!(matches!(
    decode_common_handle_index_value(&value[..value.len() - 1]),
    Err(Error::InvalidLength {
      kind: "clustered index value",
      ..
    })
  ));
  let mut trailing = value.clone();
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
fn clustered_index_value_accepts_short_common_handles() -> TestResult {
  // A common handle needs at least one memcomparable byte, never four.
  let min_handle = vec![0x01_u8];
  assert_eq!(min_handle.len(), MIN_COMMON_HANDLE_LEN);

  // One-byte, two-byte and eight-byte boundaries all round-trip; the eight-byte
  // handle below opens with the clustered head bytes and still stays a handle.
  let short_handle_li = [
    min_handle,
    vec![0x00_u8],
    vec![0x00_u8, 0x01],
    vec![0x00, 0x7d, 0x01, 0x7f, 0x11, 0x22, 0x33, 0x44],
  ];
  for handle in short_handle_li {
    let value = encode_common_handle_index_value(&handle)?;
    assert_eq!(value.len(), CLUSTERED_VALUE_HEAD_LEN + handle.len());
    assert_eq!(
      value.get(..CLUSTERED_VALUE_HEAD.len()),
      Some(CLUSTERED_VALUE_HEAD.as_slice())
    );
    assert_eq!(decode_common_handle_index_value(&value)?, handle.as_slice());
  }

  // The empty string keeps its three-byte key datum, so its unique value is
  // exactly nine bytes and decodes back to the same datum.
  let empty = KeyDatum::Bytea(Cow::Borrowed(&[]));
  let mut empty_handle: Vec<u8> = Vec::new();
  encode_key(&empty, &mut empty_handle)?;
  assert_eq!(empty_handle, vec![BYTEA_TAG, 0x00, 0x00]);
  let empty_value = encode_common_handle_index_value(&empty_handle)?;
  assert_eq!(empty_value.len(), 9);
  let mut expected_empty = CLUSTERED_VALUE_HEAD.to_vec();
  expected_empty.extend_from_slice(&3_u16.to_be_bytes());
  expected_empty.extend_from_slice(&empty_handle);
  assert_eq!(empty_value.as_slice(), expected_empty.as_slice());
  let mut cursor = decode_common_handle_index_value(&empty_value)?;
  assert_eq!(
    decode_key(&mut cursor)?,
    KeyDatum::Bytea(Cow::Owned(Vec::new()))
  );
  assert!(cursor.is_empty());

  // A composite primary-key handle mixing an empty string, an integer and text
  // round-trips through the same framing.
  let mut composite: Vec<u8> = Vec::new();
  encode_key(&KeyDatum::Bytea(Cow::Borrowed(&[])), &mut composite)?;
  encode_key(&KeyDatum::Int(-7), &mut composite)?;
  encode_key(&KeyDatum::Bytea(Cow::Borrowed(b"tenant")), &mut composite)?;
  let composite_value = encode_common_handle_index_value(&composite)?;
  let mut cursor = decode_common_handle_index_value(&composite_value)?;
  assert_eq!(
    decode_key(&mut cursor)?,
    KeyDatum::Bytea(Cow::Owned(Vec::new()))
  );
  assert_eq!(decode_key(&mut cursor)?, KeyDatum::Int(-7));
  assert_eq!(
    decode_key(&mut cursor)?,
    KeyDatum::Bytea(Cow::Owned(b"tenant".to_vec()))
  );
  assert!(cursor.is_empty());
  Ok(())
}

#[test]
fn clustered_index_value_rejects_zero_handle_and_legacy_payloads() -> TestResult {
  // A zero-byte handle is rejected by both the encoder and the decoder.
  assert!(matches!(
    encode_common_handle_index_value(&[]),
    Err(Error::InvalidLength {
      kind: "common handle",
      actual: 0,
    })
  ));
  let mut zero = CLUSTERED_VALUE_HEAD.to_vec();
  zero.extend_from_slice(&0_u16.to_be_bytes());
  assert!(matches!(
    decode_common_handle_index_value(&zero),
    Err(Error::InvalidLength {
      kind: "common handle",
      actual: 0,
    })
  ));

  // Legacy nine-byte integer payloads never decode: the raw eight-byte
  // `IntHandle` and its tagged form do not open with the clustered head.
  let legacy_int = [0x80_u8, 0, 0, 0, 0, 0, 0, 1];
  assert!(matches!(
    decode_common_handle_index_value(&legacy_int),
    Err(Error::InvalidTag(0x80))
  ));
  let legacy_int_flag = [0x80_u8, 0, 0, 0, 0, 0, 0, 1, 0x01];
  assert_eq!(legacy_int_flag.len(), 9);
  assert!(matches!(
    decode_common_handle_index_value(&legacy_int_flag),
    Err(Error::InvalidTag(0x80))
  ));

  // A nine-byte payload that opens with the clustered head but declares a body
  // width other than its three trailing bytes is malformed, not an old format.
  for (declared, expected_kind) in [
    (0_u16, "common handle"),
    (1, "clustered index value"),
    (2, "clustered index value"),
    (4, "clustered index value"),
  ] {
    let mut forged = CLUSTERED_VALUE_HEAD.to_vec();
    forged.extend_from_slice(&declared.to_be_bytes());
    forged.extend_from_slice(&[0xAA, 0xBB, 0xCC]);
    assert_eq!(forged.len(), 9);
    assert!(matches!(
      decode_common_handle_index_value(&forged),
      Err(Error::InvalidLength { kind, .. }) if kind == expected_kind
    ));
  }

  // Non-unique markers are neither a header nor a body.
  for marker in [
    NON_UNIQUE_INDEX_VALUE.as_slice(),
    CLUSTERED_NON_UNIQUE_INDEX_VALUE.as_slice(),
  ] {
    assert!(matches!(
      decode_common_handle_index_value(marker),
      Err(Error::InvalidLength {
        kind: "clustered index value",
        ..
      })
    ));
  }

  // A truncated frame and a frame with trailing bytes both stay rejected.
  let handle = [0x01_u8, 0x00, 0x00];
  let value = encode_common_handle_index_value(&handle)?;
  let mut extended = value.to_vec();
  extended.push(0x00);
  for bad in [
    value[..CLUSTERED_VALUE_HEAD_LEN].to_vec(),
    value[..value.len() - 1].to_vec(),
    extended,
  ] {
    assert!(matches!(
      decode_common_handle_index_value(&bad),
      Err(Error::InvalidLength {
        kind: "clustered index value",
        ..
      })
    ));
  }
  Ok(())
}
