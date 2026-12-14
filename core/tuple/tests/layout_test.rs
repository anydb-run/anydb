//! Single-buffer row layout encoding against the value-slice encoder.

use anydb_tuple::{
  Error, RowColumn, RowFieldLen, RowV2, encode_row, encode_row_into, encode_row_layout,
};

type TestResult<T = ()> = Result<T, Error>;

/// Builds the layout call from a column list by concatenating non-null values.
fn layout(col_li: &[RowColumn<'_>]) -> TestResult<Vec<u8>> {
  let mut payload = Vec::new();
  let mut field_li = Vec::with_capacity(col_li.len());
  for column in col_li {
    let len = column.value.map(|value| {
      payload.extend_from_slice(value);
      value.len()
    });
    field_li.push(RowFieldLen::new(column.id, len));
  }
  encode_row_layout(&field_li, &mut payload)?;
  Ok(payload)
}

#[test]
fn layout_matches_value_encoder_with_nulls() -> TestResult {
  let first = [7_u8];
  let second = b"payload".to_vec();
  let col_li = [
    RowColumn::new(1, Some(&first)),
    RowColumn::new(2, None),
    RowColumn::new(3, Some(&second)),
  ];
  let mut expected = Vec::new();
  encode_row_into(&col_li, &mut expected)?;
  assert_eq!(layout(&col_li)?, expected);
  assert_eq!(layout(&col_li)?, encode_row(&col_li)?);
  Ok(())
}

#[test]
fn layout_selects_the_big_row_width() -> TestResult {
  let value = 1000_i64.to_le_bytes();
  let col_li = [
    RowColumn::new(1, Some(&value)),
    RowColumn::new(300, Some(&value)),
    RowColumn::new(301, None),
  ];
  let encoded = layout(&col_li)?;
  assert_eq!(encoded[1] & 0x01, 1);
  let row = RowV2::parse(&encoded)?;
  assert_eq!(row.get(300)?, Some(value.as_slice()));
  assert!(row.is_null(301));
  assert_eq!(row.get(1)?, Some(value.as_slice()));
  Ok(())
}

#[test]
fn layout_rejects_unsorted_and_duplicate_columns() {
  let mut payload = vec![1_u8, 2];
  let unsorted = [RowFieldLen::new(2, Some(1)), RowFieldLen::new(1, Some(1))];
  assert!(matches!(
    encode_row_layout(&unsorted, &mut payload),
    Err(Error::ColumnOrder(1))
  ));
  let duplicate = [RowFieldLen::new(1, Some(1)), RowFieldLen::new(1, Some(1))];
  assert!(matches!(
    encode_row_layout(&duplicate, &mut payload),
    Err(Error::ColumnOrder(1))
  ));
}

#[test]
fn layout_rejects_a_payload_width_mismatch() {
  let mut payload = vec![1_u8];
  let field_li = [RowFieldLen::new(1, Some(2))];
  assert!(matches!(
    encode_row_layout(&field_li, &mut payload),
    Err(Error::InvalidLength { .. })
  ));
}
