//! Encode and read a row, then compare two vectors.

use anydb_spi_type::KeyspaceId;
use anydb_tuple::{
  KeyDatum, RowFieldLen, RowKeyAad, RowV2, VectorFloat32Ref, encode_key, encode_row_layout_xmin,
};

fn main() -> Result<(), anydb_tuple::Error> {
  let id = 7_i64.to_le_bytes();
  let text = b"hello";
  let mut row = Vec::new();
  row.extend_from_slice(&id);
  row.extend_from_slice(text);
  let aad = RowKeyAad::new(
    KeyspaceId::default(),
    b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x03\x80\x00\x00\x00\x00\x00\x00\x07",
  );
  encode_row_layout_xmin(
    &[
      RowFieldLen::new(1, Some(id.len())),
      RowFieldLen::new(2, Some(text.len())),
      RowFieldLen::new(3, None),
    ],
    &mut row,
    0,
    aad,
  )?;
  let parsed = RowV2::parse(&row, aad)?;
  assert_eq!(parsed.get(2)?, Some(text.as_slice()));
  assert_eq!(parsed.get(3)?, None);
  assert!(parsed.is_null(3));
  assert!(!parsed.is_null(4));

  let left = VectorFloat32Ref::from_f32(&[1.0, 2.0])?;
  let right = VectorFloat32Ref::from_f32(&[4.0, 6.0])?;
  assert_eq!(left.l2_distance(right)?, 5.0);

  let mut key = Vec::new();
  encode_key(&KeyDatum::Int(-1), &mut key)?;
  assert_eq!(
    key,
    vec![0x03, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]
  );
  Ok(())
}
