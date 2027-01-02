//! Regression tests for `SqlArrayRef::from_bytes`, `Citext`, `TimeTz`, `Bool`, and `bytea` escapes.

use anydb_base::{Datum, MICRO_PER_DAY, OwnedDatum, SqlArray, SqlArrayBuilder, SqlArrayRef};
use anydb_spi_type::SqlType;

#[test]
fn rejects_dirty_null_bitmap_padding_and_nonzero_fixed_null_slots() {
  let mut builder = SqlArrayBuilder::with_capacity(SqlType::Int4, 1, true, 0).expect("builder");
  builder.push_datum(Datum::Int4(42)).expect("push");
  let arr = builder.finish().expect("finish");
  let mut dirty_pad = arr.as_bytes().to_vec();
  // Bitmap byte is at index 12; bit 1 is an unused padding bit for len=1.
  dirty_pad[12] |= 0b0000_0010;
  assert!(SqlArrayRef::from_bytes(&dirty_pad).is_none());

  let mut null_builder = SqlArrayBuilder::with_capacity(SqlType::Int4, 1, true, 0).expect("b");
  null_builder.push_null().expect("null");
  let null_arr = null_builder.finish().expect("finish");
  let mut dirty_slot = null_arr.as_bytes().to_vec();
  // Fixed slot starts at index 13; non-zero payload under NULL must fail.
  dirty_slot[13] = 1;
  assert!(SqlArrayRef::from_bytes(&dirty_slot).is_none());
}

#[test]
fn rejects_corrupt_elements_at_from_bytes_entry() {
  // Non-canonical Bool byte 2 must fail both `from_bytes` and `to_string`.
  let mut bool_builder = SqlArrayBuilder::with_capacity(SqlType::Bool, 1, false, 0).expect("b");
  bool_builder.push_fixed_bytes(&[2]).expect("push");
  let bad_bool = bool_builder.finish().expect("finish");
  assert!(SqlArrayRef::from_bytes(bad_bool.as_bytes()).is_none());
  assert!(bad_bool.as_ref().get_datum(0).is_none());
  let mut txt = Vec::new();
  assert!(bad_bool.as_ref().try_write_pg_text(&mut txt).is_err());

  // Non-finite Vector element must fail `from_bytes`.
  let mut vec_builder = SqlArrayBuilder::with_capacity(SqlType::Vector, 1, false, 4).expect("b");
  vec_builder
    .push_varlen_bytes(&f32::NAN.to_le_bytes())
    .expect("push");
  let bad_vec = vec_builder.finish().expect("finish");
  assert!(SqlArrayRef::from_bytes(bad_vec.as_bytes()).is_none());

  // Invalid UTF-8 in Text array must fail `from_bytes`.
  let mut text_builder = SqlArrayBuilder::with_capacity(SqlType::Text, 1, false, 2).expect("b");
  text_builder.push_varlen_bytes(&[0xff, 0xfe]).expect("push");
  let bad_text = text_builder.finish().expect("finish");
  assert!(SqlArrayRef::from_bytes(bad_text.as_bytes()).is_none());

  // Out-of-range TimeTz must fail `from_bytes` and `get_datum`.
  let mut tz_builder = SqlArrayBuilder::with_capacity(SqlType::TimeTz, 1, false, 0).expect("b");
  let mut tz_bytes = [0_u8; 12];
  tz_bytes[..8].copy_from_slice(&(MICRO_PER_DAY + 1).to_le_bytes());
  tz_builder.push_fixed_bytes(&tz_bytes).expect("push");
  let bad_tz = tz_builder.finish().expect("finish");
  assert!(SqlArrayRef::from_bytes(bad_tz.as_bytes()).is_none());
  assert!(bad_tz.as_ref().get_datum(0).is_none());
}

#[test]
fn citext_array_ops_are_case_insensitive() {
  let left = SqlArray::parse_pg_text(SqlType::Citext, b"{Abc,Def}").expect("left");
  let right = SqlArray::parse_pg_text(SqlType::Citext, b"{abc}").expect("right");
  assert!(left.as_ref().contains(right.as_ref()));
  assert!(left.as_ref().overlaps(right.as_ref()));
  assert_eq!(left.as_ref().any_eq(Datum::Text("ABC")), Some(true));
  assert_eq!(
    SqlArray::parse_pg_text(SqlType::Citext, b"{Abc}")
      .expect("a")
      .as_ref(),
    SqlArray::parse_pg_text(SqlType::Citext, b"{abc}")
      .expect("b")
      .as_ref()
  );
}

#[test]
fn bytea_array_text_supports_octal_backslash_and_spaced_hex() {
  let oct = SqlArray::parse_pg_text(SqlType::Bytea, br#"{"\\001","\\\\","\\x 41"}"#).expect("oct");
  assert_eq!(
    oct.as_ref().get_owned(0),
    Some(OwnedDatum::Bytea(vec![1].into_boxed_slice()))
  );
  assert_eq!(
    oct.as_ref().get_owned(1),
    Some(OwnedDatum::Bytea(vec![b'\\'].into_boxed_slice()))
  );
  assert_eq!(
    oct.as_ref().get_owned(2),
    Some(OwnedDatum::Bytea(vec![0x41].into_boxed_slice()))
  );
}
