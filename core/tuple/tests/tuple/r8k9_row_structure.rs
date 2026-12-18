//! Structural validation of row v2 identifiers and offsets.

use anydb_tuple::{
  Error, RowChecksumSpec, RowColumn, RowV2, encode_row, encode_row_with_checksum_stream,
};

use super::TestResult;

fn swap(left: &mut [u8], right: &mut [u8]) {
  left.swap_with_slice(right);
}

fn checked_row(col_li: &[RowColumn<'_>], extra: Option<u32>) -> TestResult<Vec<u8>> {
  Ok(encode_row_with_checksum_stream(
    col_li,
    RowChecksumSpec::new(0, extra),
    |_, value, sink| {
      sink.update(value);
      Ok(())
    },
  )?)
}

#[test]
fn r8k9_rejects_disordered_duplicate_and_crossed_ids() -> TestResult {
  // Small plain row: header(6) | id 1 | id 2 | offsets(4) | values(2).
  let encoded = encode_row(&[
    RowColumn::new(1, Some(&[1])),
    RowColumn::new(2, Some(&[2])),
  ])?;
  let mut unordered = encoded.clone();
  let (left, right) = unordered.split_at_mut(7);
  swap(&mut left[6..], &mut right[..1]);
  assert!(matches!(
    RowV2::parse(&unordered),
    Err(Error::ColumnOrder(1))
  ));

  let mut duplicate = encoded.clone();
  duplicate[7] = 1;
  assert!(matches!(
    RowV2::parse(&duplicate),
    Err(Error::ColumnOrder(1))
  ));

  // Small row with a null list: header(6) | value id 1 | null id 2 | offset | value.
  let encoded = encode_row(&[RowColumn::new(1, Some(&[5])), RowColumn::new(2, None)])?;
  let mut crossed = encoded;
  crossed[7] = 1;
  assert!(matches!(
    RowV2::parse(&crossed),
    Err(Error::ColumnOrder(1))
  ));

  // Big checked row with xmin: header(6) | id 300(4) | id 301(4) | offsets(8) |
  // values(2) | trailer(9).
  let encoded = checked_row(
    &[
      RowColumn::new(300, Some(&[1])),
      RowColumn::new(301, Some(&[2])),
    ],
    Some(0x1234),
  )?;
  let mut unordered = encoded.clone();
  let (left, right) = unordered.split_at_mut(10);
  swap(&mut left[6..10], &mut right[..4]);
  assert!(matches!(
    RowV2::parse(&unordered),
    Err(Error::ColumnOrder(300))
  ));

  let mut duplicate = encoded;
  duplicate[10..14].copy_from_slice(&300_u32.to_le_bytes());
  assert!(matches!(
    RowV2::parse(&duplicate),
    Err(Error::ColumnOrder(300))
  ));

  // Big crossing list: header(6) | value id 300 | null id 301 | offset | value.
  let encoded = encode_row(&[RowColumn::new(300, Some(&[7])), RowColumn::new(301, None)])?;
  let mut crossed = encoded;
  crossed[10..14].copy_from_slice(&300_u32.to_le_bytes());
  assert!(matches!(
    RowV2::parse(&crossed),
    Err(Error::ColumnOrder(300))
  ));
  Ok(())
}

#[test]
fn r8k9_rejects_regressing_offsets_and_bad_endpoints() -> TestResult {
  // Small plain row: header(6) | three ids | three u16 offsets | three values.
  let encoded = encode_row(&[
    RowColumn::new(1, Some(&[1])),
    RowColumn::new(2, Some(&[2])),
    RowColumn::new(3, Some(&[3])),
  ])?;
  let mut regressed = encoded.clone();
  regressed[11..13].copy_from_slice(&0_u16.to_le_bytes());
  assert!(matches!(
    RowV2::parse(&regressed),
    Err(Error::InvalidLength { kind: "row offset", .. })
  ));

  let mut bad_end = encoded;
  bad_end[13..15].copy_from_slice(&2_u16.to_le_bytes());
  assert!(matches!(
    RowV2::parse(&bad_end),
    Err(Error::InvalidLength { kind: "row payload", .. })
  ));

  // Small checked row: header(6) | three ids | three u16 offsets |
  // values(3) | trailer(5).
  let encoded = checked_row(
    &[
      RowColumn::new(1, Some(&[1])),
      RowColumn::new(2, Some(&[2])),
      RowColumn::new(3, Some(&[3])),
    ],
    None,
  )?;
  let mut regressed = encoded.clone();
  regressed[11..13].copy_from_slice(&0_u16.to_le_bytes());
  assert!(matches!(
    RowV2::parse(&regressed),
    Err(Error::InvalidLength { kind: "row offset", .. })
  ));
  let mut bad_end = encoded;
  bad_end[13..15].copy_from_slice(&2_u16.to_le_bytes());
  assert!(RowV2::parse(&bad_end).is_err());

  // Big plain row regressing offset: header(6) | three u32 ids |
  // three u32 offsets | values.
  let encoded = encode_row(&[
    RowColumn::new(300, Some(&[1])),
    RowColumn::new(301, Some(&[2])),
    RowColumn::new(302, Some(&[3])),
  ])?;
  let mut regressed = encoded;
  regressed[22..26].copy_from_slice(&0_u32.to_le_bytes());
  assert!(matches!(
    RowV2::parse(&regressed),
    Err(Error::InvalidLength { kind: "row offset", .. })
  ));
  Ok(())
}

#[test]
fn r8k9_rejects_zero_column_ids() {
  // Small row with id zero.
  let small = [0x80, 0, 1, 0, 0, 0, 0, 1, 0, 7];
  assert!(matches!(
    RowV2::parse(&small),
    Err(Error::InvalidColumnId(0))
  ));
  // Big row with id zero.
  let big = [0x80, 1, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 7];
  assert!(matches!(
    RowV2::parse(&big),
    Err(Error::InvalidColumnId(0))
  ));
}

#[test]
fn r8k9_accepts_empty_values_and_absent_columns() -> TestResult {
  let encoded = encode_row(&[
    RowColumn::new(1, Some(&[])),
    RowColumn::new(2, Some(&[])),
    RowColumn::new(3, Some(&[7])),
    RowColumn::new(5, None),
  ])?;
  let row = RowV2::parse(&encoded)?;
  assert_eq!(row.get(1)?, Some(&[][..]));
  assert_eq!(row.get(2)?, Some(&[][..]));
  assert_eq!(row.get(3)?, Some(&[7_u8][..]));
  assert_eq!(row.get(4)?, None);
  assert!(!row.is_null(4));
  assert!(row.is_null(5));

  // Big row with equal consecutive offsets from empty values.
  let encoded = encode_row(&[
    RowColumn::new(300, Some(&[])),
    RowColumn::new(301, Some(&[])),
    RowColumn::new(302, Some(&[9])),
  ])?;
  assert_eq!(encoded[1] & 0x01, 0x01);
  let row = RowV2::parse(&encoded)?;
  assert_eq!(row.get(300)?, Some(&[][..]));
  assert_eq!(row.get(301)?, Some(&[][..]));
  assert_eq!(row.get(302)?, Some(&[9_u8][..]));
  assert_eq!(row.get(303)?, None);
  Ok(())
}

#[test]
fn r8k9_checksum_does_not_substitute_for_structure() -> TestResult {
  let encoded = checked_row(
    &[
      RowColumn::new(1, Some(b"a")),
      RowColumn::new(2, Some(b"b")),
    ],
    Some(7),
  )?;
  let mut swapped = encoded.clone();
  let (left, right) = swapped.split_at_mut(7);
  swap(&mut left[6..], &mut right[..1]);
  // The CRC32 still matches the value stream: only the identifier order broke.
  assert!(matches!(
    RowV2::parse(&swapped),
    Err(Error::ColumnOrder(1))
  ));
  let row = RowV2::parse(&encoded)?;
  row.verify_checksum_stream(|_, value, sink| {
    sink.update(value);
    Ok(())
  })?;
  assert_eq!(row.extra(), Some(7));
  Ok(())
}
