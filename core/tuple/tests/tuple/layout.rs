//! Single-buffer row layout encoding against the value-slice encoder.

use anydb_tuple::{Error, RowFieldLen, RowV2, encode_row_layout};

use super::{TestCol, TestResult, test_aad};

/// Builds the layout call from a column list by concatenating non-null values.
fn layout(col_li: &[TestCol<'_>]) -> TestResult<Vec<u8>> {
  let mut payload = Vec::new();
  let mut field_li = Vec::with_capacity(col_li.len());
  for &(id, value) in col_li {
    let len = value.map(|bytes| {
      payload.extend_from_slice(bytes);
      bytes.len()
    });
    field_li.push(RowFieldLen::new(id, len));
  }
  encode_row_layout(&field_li, &mut payload)?;
  Ok(payload)
}

#[test]
fn layout_encodes_nulls_between_values() -> TestResult {
  let first = [7_u8];
  let second = b"payload";
  let col_li = [
    (1, Some(first.as_slice())),
    (2, None),
    (3, Some(second.as_slice())),
  ];
  let encoded = layout(&col_li)?;
  assert!(matches!(
    RowV2::parse(&encoded, test_aad()),
    Err(Error::RowFlag(_))
  ));
  let row = RowV2::parse_plain(&encoded)?;
  assert_eq!(row.get(1)?, Some(first.as_slice()));
  assert!(row.is_null(2));
  assert_eq!(row.get(3)?, Some(second.as_slice()));
  Ok(())
}

#[test]
fn layout_selects_the_wide_id_mode_when_needed() -> TestResult {
  let value = 1000_i64.to_le_bytes();
  let col_li = [
    (1, Some(value.as_slice())),
    (300, Some(value.as_slice())),
    (301, None),
  ];
  let encoded = layout(&col_li)?;
  assert_ne!(encoded[0] & 0x10, 0);
  assert!(matches!(
    RowV2::parse(&encoded, test_aad()),
    Err(Error::RowFlag(_))
  ));
  let row = RowV2::parse_plain(&encoded)?;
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
