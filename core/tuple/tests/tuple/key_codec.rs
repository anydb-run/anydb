//! Unified physical key vectors and range bounds (`SF15`).

use anydb_tuple::{
  CLUSTERED_VALUE_HEAD, CLUSTERED_VALUE_HEAD_LEN, Error, KeyBuf, MIN_COMMON_HANDLE_LEN,
  decode_common_handle_index_value, encode_common_handle_index_value, encode_index_key,
  push_fts_prefix, push_record_prefix, sql_range_end, table_boundary, table_end,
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
