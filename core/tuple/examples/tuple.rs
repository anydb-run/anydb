//! Encode a row, project selected columns, and compare two vectors.

use anydb_tuple::{KeyDatum, RowColumn, RowV2, VectorFloat32, encode_key, encode_row};

fn main() -> Result<(), anydb_tuple::Error> {
  let id = 7_i64.to_le_bytes();
  let text = b"hello";
  let row = encode_row(&[
    RowColumn::new(1, Some(&id)),
    RowColumn::new(2, Some(text)),
    RowColumn::new(3, None),
  ])?;
  let parsed = RowV2::parse(&row)?;
  assert_eq!(parsed.get(2)?, Some(text.as_slice()));

  let default = b"default";
  let mut projected = Vec::new();
  parsed.project_into(&[1, 2, 3, 4], Some(default), &mut projected)?;
  assert_eq!(projected[2], Some(default.as_slice()));

  let left = VectorFloat32::from_f32(&[1.0, 2.0])?;
  let right = VectorFloat32::from_f32(&[4.0, 6.0])?;
  assert_eq!(left.as_ref().l2_distance(right.as_ref())?, 5.0);

  let mut key = Vec::new();
  encode_key(&KeyDatum::Int(-1), &mut key)?;
  assert_eq!(
    key,
    vec![0x03, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]
  );
  Ok(())
}
