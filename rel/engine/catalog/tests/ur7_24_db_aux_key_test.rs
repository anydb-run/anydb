//! UR7_24 regression tests for `SYS_META_DB` auxiliary key classification.
//!
//! The `SYS_META_DB` row space carries four payload shapes: the `b"D"` database
//! row, the variable-width `b"N"` name index, and two fixed-width auxiliary
//! fences (`b"M"` reverse name and `b"G"` generation). Only the fixed-width
//! shape may be skipped by the invalidation projector, so the classifier has to
//! reject every truncated, overlong, mis-prefixed and mis-tagged variant.

use anydb_catalog::{
  FIRST_USER_PHYS_TABLE_ID, SYS_META_DB, SYS_META_SCHEMA, db_key, db_norm_key, is_db_aux_key,
  parse_db_key, table_prefix_with,
};
use anydb_tuple::{ID_LEN, PREFIX_LEN, ROW_TAG};

/// Byte offset of the `b'r'` row tag inside every catalog record key.
const ROW_TAG_INDEX: usize = PREFIX_LEN - 1;
/// Byte offset of the record tag inside a `SYS_META_DB` key.
const RECORD_TAG_INDEX: usize = PREFIX_LEN;
/// Fixed tail length of a `SYS_META_DB` auxiliary key: one tag byte plus `(org, db)`.
const AUX_TAIL_LEN: usize = 1 + ID_LEN * 2;
/// Total byte length of a `SYS_META_DB` auxiliary key.
const AUX_KEY_LEN: usize = PREFIX_LEN + AUX_TAIL_LEN;
/// Marker byte of one reverse normalized-name row.
const NORM_TAG: u8 = b'M';
/// Marker byte of one permanent database generation fence.
const GENERATION_TAG: u8 = b'G';

/// Builds one `SYS_META_DB` auxiliary-shaped key with an arbitrary table and tag.
fn aux_shaped_key(table_id: i64, tag: u8, org_id: u64, db_id: u64) -> Vec<u8> {
  let mut out = table_prefix_with(table_id, AUX_TAIL_LEN);
  out.push(tag);
  out.extend_from_slice(&org_id.to_be_bytes());
  out.extend_from_slice(&db_id.to_be_bytes());
  out
}

/// Builds one `b"G"` generation fence key; its catalog builder is crate-private.
fn generation_key(org_id: u64, db_id: u64) -> Vec<u8> {
  aux_shaped_key(SYS_META_DB, GENERATION_TAG, org_id, db_id)
}

/// Fixed-width `b"M"` and `b"G"` keys under `SYS_META_DB` are auxiliary rows.
#[test]
fn accepts_fixed_width_auxiliary_keys() {
  let norm = db_norm_key(7, 9);
  let generation = generation_key(7, 9);
  assert_eq!(norm.len(), AUX_KEY_LEN);
  assert_eq!(generation.len(), AUX_KEY_LEN);
  assert_eq!(norm[RECORD_TAG_INDEX], NORM_TAG);
  assert_eq!(generation[RECORD_TAG_INDEX], GENERATION_TAG);
  for key in [norm.as_slice(), generation.as_slice()] {
    assert_eq!(key[ROW_TAG_INDEX], ROW_TAG);
    assert!(is_db_aux_key(key));
    assert!(parse_db_key(key).is_none());
  }
  assert!(is_db_aux_key(&generation_key(8, 10)));
  assert!(is_db_aux_key(&db_norm_key(8, 10)));
}

/// Every shorter slice of an auxiliary key is rejected.
#[test]
fn rejects_truncated_auxiliary_keys() {
  let norm = db_norm_key(7, 9);
  let generation = generation_key(7, 9);
  for len in [26, 19, 11, 10, 9, 0] {
    assert!(!is_db_aux_key(&norm[..len]), "norm len {len}");
    assert!(!is_db_aux_key(&generation[..len]), "generation len {len}");
    assert!(parse_db_key(&norm[..len]).is_none());
    assert!(parse_db_key(&generation[..len]).is_none());
  }
}

/// Trailing bytes past the fixed tail reject both auxiliary shapes.
#[test]
fn rejects_overlong_auxiliary_keys() {
  for mut key in [db_norm_key(7, 9), generation_key(7, 9)] {
    key.push(0);
    assert_eq!(key.len(), AUX_KEY_LEN + 1);
    assert!(!is_db_aux_key(&key));
    assert!(parse_db_key(&key).is_none());
  }
}

/// The row tag at byte 9 and the `b"t"` prefix are both mandatory.
#[test]
fn rejects_wrong_row_tag_and_prefix() {
  let mut wrong_row_tag = db_norm_key(7, 9);
  wrong_row_tag[ROW_TAG_INDEX] = b'x';
  assert!(!is_db_aux_key(&wrong_row_tag));
  assert!(parse_db_key(&wrong_row_tag).is_none());

  let mut wrong_row_tag_generation = generation_key(7, 9);
  wrong_row_tag_generation[ROW_TAG_INDEX] = b'x';
  assert!(!is_db_aux_key(&wrong_row_tag_generation));

  let mut wrong_prefix = generation_key(7, 9);
  wrong_prefix[0] = b's';
  assert!(!is_db_aux_key(&wrong_prefix));
  assert!(parse_db_key(&wrong_prefix).is_none());
}

/// Only `b"M"` and `b"G"` mark an auxiliary row; every other record tag fails.
#[test]
fn rejects_illegal_record_tags() {
  for &tag in b"XZDN" {
    for (org_id, db_id) in [(7, 9), (8, 10)] {
      let key = aux_shaped_key(SYS_META_DB, tag, org_id, db_id);
      assert!(!is_db_aux_key(&key), "tag {tag}");
    }
  }
  // The `b"D"` shape is the real database row, not an auxiliary fence.
  assert_eq!(aux_shaped_key(SYS_META_DB, b'D', 7, 9), db_key(7, 9));
  // The `b"N"` shape is the name index, so `parse_db_key` must reject it.
  assert!(parse_db_key(&aux_shaped_key(SYS_META_DB, b'N', 7, 9)).is_none());
}

/// The table id must be `SYS_META_DB`, not another reserved or user table.
#[test]
fn rejects_auxiliary_shape_from_other_tables() {
  for table_id in [SYS_META_SCHEMA, FIRST_USER_PHYS_TABLE_ID] {
    for tag in [NORM_TAG, GENERATION_TAG] {
      let key = aux_shaped_key(table_id, tag, 7, 9);
      assert_eq!(key.len(), AUX_KEY_LEN);
      assert!(!is_db_aux_key(&key));
      assert!(parse_db_key(&key).is_none());
    }
  }
}

/// `parse_db_key` accepts only the `b"D"` database row shape.
#[test]
fn parse_db_key_strictly_matches_database_rows() {
  let row = db_key(7, 9);
  assert_eq!(parse_db_key(&row), Some((7, 9)));
  assert!(parse_db_key(&db_norm_key(7, 9)).is_none());
  assert!(parse_db_key(&generation_key(7, 9)).is_none());

  for len in [26, 19, 11, 10, 9, 0] {
    assert!(parse_db_key(&row[..len]).is_none(), "row len {len}");
  }

  let mut overlong = row.clone();
  overlong.push(0);
  assert!(parse_db_key(&overlong).is_none());

  let mut wrong_row_tag = row.clone();
  wrong_row_tag[ROW_TAG_INDEX] = b'x';
  assert!(parse_db_key(&wrong_row_tag).is_none());

  let mut illegal_record_tag = row.clone();
  illegal_record_tag[RECORD_TAG_INDEX] = b'X';
  assert!(parse_db_key(&illegal_record_tag).is_none());

  let wrong_table = aux_shaped_key(SYS_META_SCHEMA, b'D', 7, 9);
  assert!(parse_db_key(&wrong_table).is_none());

  let mut wrong_prefix = row;
  wrong_prefix[0] = b's';
  assert!(parse_db_key(&wrong_prefix).is_none());
}
