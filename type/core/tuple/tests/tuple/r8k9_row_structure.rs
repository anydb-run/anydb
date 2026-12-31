//! Structural validation of compact row identifiers, bitmap padding, and offsets.

use anydb_tuple::{Error, RowV2};

use super::{TestResult, encode_checked, encode_plain, test_aad};

#[test]
fn r8k9_rejects_disordered_duplicate_and_zero_ids() -> TestResult {
  let aad = test_aad();
  // Sparse 8-bit plain row: [0xB8, 2, id_w=0, id0=1, id1=3, off0, off1, v0, v1].
  let encoded = encode_plain(&[(1, Some(&[1][..])), (3, Some(&[2][..]))])?;
  let mut unordered = encoded.clone();
  unordered.swap(3, 4);
  assert!(matches!(
    RowV2::parse_plain(&unordered),
    Err(Error::ColumnOrder(1))
  ));

  let mut duplicate = encoded;
  duplicate[4] = 1;
  assert!(matches!(
    RowV2::parse_plain(&duplicate),
    Err(Error::ColumnOrder(1))
  ));

  // Sparse 32-bit checked row: [0xBC, 2, id_w=1, id0(4), id1(4), off(4), data(2), trailer(13)].
  let encoded = encode_checked(&[(300, Some(&[1][..])), (301, Some(&[2][..]))], 0x1234, aad)?;
  let mut unordered = encoded.clone();
  let (left, right) = unordered.split_at_mut(7);
  left[3..7].swap_with_slice(&mut right[..4]);
  assert!(matches!(
    RowV2::parse(&unordered, aad),
    Err(Error::ColumnOrder(300))
  ));

  let mut duplicate = encoded;
  duplicate[7..11].copy_from_slice(&300_u32.to_le_bytes());
  assert!(matches!(
    RowV2::parse(&duplicate, aad),
    Err(Error::ColumnOrder(300))
  ));

  // Sparse 8-bit row with column id zero.
  let small_zero = [0xB8, 1, 0, 0, 1, 0, 7];
  assert!(matches!(
    RowV2::parse_plain(&small_zero),
    Err(Error::InvalidColumnId(0))
  ));
  Ok(())
}

#[test]
fn r8k9_rejects_regressing_offsets_and_bad_endpoints() -> TestResult {
  let aad = test_aad();
  // Dense self-contained plain row: [0xA8, 3, off0(2), off1(2), off2(2), v0, v1, v2].
  let encoded = encode_plain(&[
    (1, Some(&[1][..])),
    (2, Some(&[2][..])),
    (3, Some(&[3][..])),
  ])?;
  let mut regressed = encoded.clone();
  regressed[4..6].copy_from_slice(&0_u16.to_le_bytes());
  assert!(matches!(
    RowV2::parse_plain(&regressed),
    Err(Error::InvalidLength {
      kind: "row offset",
      ..
    })
  ));

  let mut bad_end = encoded;
  bad_end[6..8].copy_from_slice(&2_u16.to_le_bytes());
  assert!(matches!(
    RowV2::parse_plain(&bad_end),
    Err(Error::InvalidLength {
      kind: "row payload",
      ..
    })
  ));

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
  regressed[4..6].copy_from_slice(&0_u16.to_le_bytes());
  assert!(matches!(
    RowV2::parse(&regressed, aad),
    Err(Error::InvalidLength {
      kind: "row offset",
      ..
    })
  ));
  let mut bad_end = encoded;
  bad_end[6..8].copy_from_slice(&2_u16.to_le_bytes());
  assert!(matches!(
    RowV2::parse(&bad_end, aad),
    Err(Error::ChecksumLength(14))
  ));
  Ok(())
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

  let encoded = encode_checked(
    &[
      (300, Some(&[][..])),
      (301, Some(&[][..])),
      (302, Some(&[9][..])),
    ],
    6,
    aad,
  )?;
  let row = RowV2::parse(&encoded, aad)?;
  assert_eq!(row.get(300)?, Some(&[][..]));
  assert_eq!(row.get(301)?, Some(&[][..]));
  assert_eq!(row.get(302)?, Some(&[9_u8][..]));
  assert_eq!(row.get(303)?, None);
  assert_eq!(row.extra(), 6);
  Ok(())
}

#[test]
fn r8k9_checksum_does_not_substitute_for_structure() -> TestResult {
  let aad = test_aad();
  let encoded = encode_checked(
    &[(1, Some(b"a".as_slice())), (3, Some(b"b".as_slice()))],
    7,
    aad,
  )?;
  let mut swapped = encoded.clone();
  swapped.swap(3, 4);
  assert!(matches!(
    RowV2::parse(&swapped, aad),
    Err(Error::ColumnOrder(1))
  ));
  let row = RowV2::parse(&encoded, aad)?;
  assert_eq!(row.extra(), 7);
  Ok(())
}
