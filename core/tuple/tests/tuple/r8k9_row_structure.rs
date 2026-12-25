//! Structural validation of row v2 identifiers and offsets.

use anydb_tuple::{Error, RowV2};

use super::{TestResult, encode_checked, encode_plain, test_aad};

fn swap(left: &mut [u8], right: &mut [u8]) {
  left.swap_with_slice(right);
}

#[test]
fn r8k9_rejects_disordered_duplicate_and_crossed_ids() -> TestResult {
  let aad = test_aad();
  // Small plain row: header(6) | id 1 | id 2 | offsets(4) | values(2).
  let encoded = encode_plain(&[(1, Some(&[1][..])), (2, Some(&[2][..]))])?;
  let mut unordered = encoded.clone();
  let (left, right) = unordered.split_at_mut(7);
  swap(&mut left[6..], &mut right[..1]);
  assert!(matches!(
    RowV2::parse_plain(&unordered),
    Err(Error::ColumnOrder(1))
  ));

  let mut duplicate = encoded.clone();
  duplicate[7] = 1;
  assert!(matches!(
    RowV2::parse_plain(&duplicate),
    Err(Error::ColumnOrder(1))
  ));

  // Small row with a null list: header(6) | value id 1 | null id 2 | offset | value.
  let encoded = encode_plain(&[(1, Some(&[5][..])), (2, None)])?;
  let mut crossed = encoded;
  crossed[7] = 1;
  assert!(matches!(
    RowV2::parse_plain(&crossed),
    Err(Error::ColumnOrder(1))
  ));

  // Big checked row with xmin: header(6) | id 300(4) | id 301(4) | offsets(8) |
  // values(2) | trailer(9).
  let encoded = encode_checked(&[(300, Some(&[1][..])), (301, Some(&[2][..]))], 0x1234, aad)?;
  let mut unordered = encoded.clone();
  let (left, right) = unordered.split_at_mut(10);
  swap(&mut left[6..10], &mut right[..4]);
  assert!(matches!(
    RowV2::parse(&unordered, aad),
    Err(Error::ColumnOrder(300))
  ));

  let mut duplicate = encoded;
  duplicate[10..14].copy_from_slice(&300_u32.to_le_bytes());
  assert!(matches!(
    RowV2::parse(&duplicate, aad),
    Err(Error::ColumnOrder(300))
  ));

  // Big crossing list: header(6) | value id 300 | null id 301 | offset | value.
  let encoded = encode_plain(&[(300, Some(&[7][..])), (301, None)])?;
  let mut crossed = encoded;
  crossed[10..14].copy_from_slice(&300_u32.to_le_bytes());
  assert!(matches!(
    RowV2::parse_plain(&crossed),
    Err(Error::ColumnOrder(300))
  ));
  Ok(())
}

#[test]
fn r8k9_rejects_regressing_offsets_and_bad_endpoints() -> TestResult {
  let aad = test_aad();
  // Small plain row: header(6) | three ids | three u16 offsets | three values.
  let encoded = encode_plain(&[
    (1, Some(&[1][..])),
    (2, Some(&[2][..])),
    (3, Some(&[3][..])),
  ])?;
  let mut regressed = encoded.clone();
  regressed[11..13].copy_from_slice(&0_u16.to_le_bytes());
  assert!(matches!(
    RowV2::parse_plain(&regressed),
    Err(Error::InvalidLength {
      kind: "row offset",
      ..
    })
  ));

  let mut bad_end = encoded;
  bad_end[13..15].copy_from_slice(&2_u16.to_le_bytes());
  assert!(matches!(
    RowV2::parse_plain(&bad_end),
    Err(Error::InvalidLength {
      kind: "row payload",
      ..
    })
  ));

  // Small checked row: header(6) | three ids | three u16 offsets |
  // values(3) | trailer(9).
  let encoded = encode_checked(
    &[
      (1, Some(&[1][..])),
      (2, Some(&[2][..])),
      (3, Some(&[3][..])),
    ],
    0,
    aad,
  )?;
  let mut regressed = encoded.clone();
  regressed[11..13].copy_from_slice(&0_u16.to_le_bytes());
  assert!(matches!(
    RowV2::parse(&regressed, aad),
    Err(Error::InvalidLength {
      kind: "row offset",
      ..
    })
  ));
  let mut bad_end = encoded;
  bad_end[13..15].copy_from_slice(&2_u16.to_le_bytes());
  assert!(matches!(
    RowV2::parse(&bad_end, aad),
    Err(Error::InvalidLength {
      kind: "row payload",
      ..
    })
  ));

  // Big plain row regressing offset: header(6) | three u32 ids |
  // three u32 offsets | values.
  let encoded = encode_plain(&[
    (300, Some(&[1][..])),
    (301, Some(&[2][..])),
    (302, Some(&[3][..])),
  ])?;
  let mut regressed = encoded;
  regressed[22..26].copy_from_slice(&0_u32.to_le_bytes());
  assert!(matches!(
    RowV2::parse_plain(&regressed),
    Err(Error::InvalidLength {
      kind: "row offset",
      ..
    })
  ));
  Ok(())
}

#[test]
fn r8k9_rejects_zero_column_ids() {
  // Small row with id zero.
  let small = [0x80, 0, 1, 0, 0, 0, 0, 1, 0, 7];
  assert!(matches!(
    RowV2::parse_plain(&small),
    Err(Error::InvalidColumnId(0))
  ));
  // Big row with id zero.
  let big = [0x80, 1, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 7];
  assert!(matches!(
    RowV2::parse_plain(&big),
    Err(Error::InvalidColumnId(0))
  ));
}

#[test]
fn r8k9_accepts_empty_values_and_absent_columns() -> TestResult {
  let aad = test_aad();
  let encoded = encode_checked(
    &[
      (1, Some(&[][..])),
      (2, Some(&[][..])),
      (3, Some(&[7][..])),
      (5, None),
    ],
    5,
    aad,
  )?;
  let row = RowV2::parse(&encoded, aad)?;
  assert_eq!(row.get(1)?, Some(&[][..]));
  assert_eq!(row.get(2)?, Some(&[][..]));
  assert_eq!(row.get(3)?, Some(&[7_u8][..]));
  assert_eq!(row.get(4)?, None);
  assert!(!row.is_null(4));
  assert!(row.is_null(5));

  // Big row with equal consecutive offsets from empty values.
  let encoded = encode_checked(
    &[
      (300, Some(&[][..])),
      (301, Some(&[][..])),
      (302, Some(&[9][..])),
    ],
    6,
    aad,
  )?;
  assert_eq!(encoded[1], 0x03);
  let row = RowV2::parse(&encoded, aad)?;
  assert_eq!(row.get(300)?, Some(&[][..]));
  assert_eq!(row.get(301)?, Some(&[][..]));
  assert_eq!(row.get(302)?, Some(&[9_u8][..]));
  assert_eq!(row.get(303)?, None);
  Ok(())
}

#[test]
fn r8k9_checksum_does_not_substitute_for_structure() -> TestResult {
  let aad = test_aad();
  let encoded = encode_checked(
    &[(1, Some(b"a".as_slice())), (2, Some(b"b".as_slice()))],
    7,
    aad,
  )?;
  let mut swapped = encoded.clone();
  let (left, right) = swapped.split_at_mut(7);
  swap(&mut left[6..], &mut right[..1]);
  assert!(matches!(
    RowV2::parse(&swapped, aad),
    Err(Error::ColumnOrder(1))
  ));
  let row = RowV2::parse(&encoded, aad)?;
  assert_eq!(row.extra(), 7);
  Ok(())
}
