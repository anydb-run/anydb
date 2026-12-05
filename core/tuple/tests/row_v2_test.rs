//! Byte-exact row v2 vectors cross-checked against TiKV 9 golden fixtures.

use anydb_tuple::{
  Error, RowCell, RowChecksumSpec, RowColumn, RowV2, VectorFloat32Ref, encode_row,
  encode_row_with_checksum,
};
use crc32fast::Hasher;

type TestResult = Result<(), Error>;

#[test]
fn encode_unsigned_golden() -> TestResult {
  let unsigned = [0xFF_u8; 8];
  let negative_one = [0xFF_u8];
  let col_li = [
    RowColumn::new(1, Some(&unsigned)),
    RowColumn::new(2, Some(&negative_one)),
  ];
  let encoded = encode_row(&col_li)?;
  assert_eq!(
    encoded,
    vec![
      128, 0, 2, 0, 0, 0, 1, 2, 8, 0, 9, 0, 255, 255, 255, 255, 255, 255, 255, 255, 255,
    ]
  );
  Ok(())
}

#[test]
fn encode_small_golden() -> TestResult {
  let id1 = 1000_i64.to_le_bytes()[..2].to_vec();
  let id3 = vec![3_u8];
  let id6 = vec![64, 3, 51, 51, 51, 51, 51, 50];
  let id7 = b"abc".to_vec();
  let id8 = 32767_i16.to_le_bytes().to_vec();
  let id9 = vec![191, 252, 204, 204, 204, 204, 204, 205];
  let id12 = vec![2_u8];
  let id13 = vec![0, 0, 0, 135, 51, 230, 158, 25];
  let id14 = vec![1, 0, 129];
  let id15 = vec![
    1, 1, 0, 0, 0, 28, 0, 0, 0, 19, 0, 0, 0, 3, 0, 12, 22, 0, 0, 0, 107, 101, 121, 5, 118, 97, 108,
    117, 101,
  ];
  let id16 = vec![0, 202, 154, 59];
  let col_li = [
    RowColumn::new(1, Some(&id1)),
    RowColumn::new(12, Some(&id12)),
    RowColumn::new(33, None),
    RowColumn::new(3, Some(&id3)),
    RowColumn::new(8, Some(&id8)),
    RowColumn::new(7, Some(&id7)),
    RowColumn::new(9, Some(&id9)),
    RowColumn::new(6, Some(&id6)),
    RowColumn::new(13, Some(&id13)),
    RowColumn::new(14, Some(&id14)),
    RowColumn::new(15, Some(&id15)),
    RowColumn::new(16, Some(&id16)),
  ];
  let expected = vec![
    128, 0, 11, 0, 1, 0, 1, 3, 6, 7, 8, 9, 12, 13, 14, 15, 16, 33, 2, 0, 3, 0, 11, 0, 14, 0, 16, 0,
    24, 0, 25, 0, 33, 0, 36, 0, 65, 0, 69, 0, 232, 3, 3, 64, 3, 51, 51, 51, 51, 51, 50, 97, 98, 99,
    255, 127, 191, 252, 204, 204, 204, 204, 204, 205, 2, 0, 0, 0, 135, 51, 230, 158, 25, 1, 0, 129,
    1, 1, 0, 0, 0, 28, 0, 0, 0, 19, 0, 0, 0, 3, 0, 12, 22, 0, 0, 0, 107, 101, 121, 5, 118, 97, 108,
    117, 101, 0, 202, 154, 59,
  ];
  let encoded = encode_row(&col_li)?;
  assert_eq!(encoded, expected);

  let row = RowV2::parse(&encoded)?;
  assert!(!row.is_big());
  assert!(row.is_null(33));
  assert_eq!(row.get(1)?, Some(id1.as_slice()));
  assert_eq!(row.get(3)?, Some(id3.as_slice()));
  assert_eq!(row.get(16)?, Some(id16.as_slice()));
  assert_eq!(row.get(33)?, None);
  assert_eq!(row.get(34)?, None);
  Ok(())
}

#[test]
fn encode_big_golden() -> TestResult {
  let id1 = vec![232, 3];
  let id3 = vec![3];
  let id8 = vec![255, 127];
  let id12 = vec![2];
  let col_li = [
    RowColumn::new(1, Some(&id1)),
    RowColumn::new(12, Some(&id12)),
    RowColumn::new(335, None),
    RowColumn::new(3, Some(&id3)),
    RowColumn::new(8, Some(&id8)),
  ];
  let expected = vec![
    128, 1, 4, 0, 1, 0, 1, 0, 0, 0, 3, 0, 0, 0, 8, 0, 0, 0, 12, 0, 0, 0, 79, 1, 0, 0, 2, 0, 0, 0,
    3, 0, 0, 0, 5, 0, 0, 0, 6, 0, 0, 0, 232, 3, 3, 255, 127, 2,
  ];
  let encoded = encode_row(&col_li)?;
  assert_eq!(encoded, expected);

  let row = RowV2::parse(&encoded)?;
  assert!(row.is_big());
  assert!(row.is_null(335));
  assert_eq!(row.get(1)?, Some(id1.as_slice()));
  assert_eq!(row.get(3)?, Some(id3.as_slice()));
  assert_eq!(row.get(8)?, Some(id8.as_slice()));
  assert_eq!(row.get(12)?, Some(id12.as_slice()));
  Ok(())
}

#[test]
fn projection_and_default() -> TestResult {
  let first = b"a";
  let fifth = b"e";
  let col_li = [
    RowColumn::new(1, Some(first)),
    RowColumn::new(3, None),
    RowColumn::new(5, Some(fifth)),
  ];
  let encoded = encode_row(&col_li)?;
  let row = RowV2::parse(&encoded)?;
  let default = b"default";
  let mut out = Vec::new();
  row.project_into(&[1, 2, 3, 5], &mut out)?;
  assert_eq!(
    out,
    vec![
      RowCell::Value(first.as_slice()),
      RowCell::Absent,
      RowCell::Null,
      RowCell::Value(fifth.as_slice())
    ]
  );
  assert_eq!(row.get_or_default(3, Some(default))?, None);
  assert_eq!(
    row.get_or_default(2, Some(default))?,
    Some(default.as_slice())
  );
  assert!(matches!(
    row.project_into(&[3, 1], &mut out),
    Err(Error::ColumnOrder(1))
  ));
  Ok(())
}

#[test]
fn checksum_trailer_and_verification() -> TestResult {
  let first = [1_u8, 2];
  let second = [3_u8];
  let col_li = [
    RowColumn::new(1, Some(&first)),
    RowColumn::new(2, Some(&second)),
  ];
  let canonical = |_: i64, value: &[u8], out: &mut Vec<u8>| {
    out.extend_from_slice(value);
    Ok(())
  };
  let encoded = encode_row_with_checksum(
    &col_li,
    RowChecksumSpec::new(1, Some(0x1234_5678)),
    canonical,
  )?;
  let trailer = &encoded[encoded.len() - 9..];
  assert_eq!(trailer[0], 0b1001);
  let mut hasher = Hasher::new();
  hasher.update(&first);
  hasher.update(&second);
  let expected = hasher.finalize();
  assert_eq!(
    u32::from_le_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]),
    expected
  );
  assert_eq!(
    u32::from_le_bytes([trailer[5], trailer[6], trailer[7], trailer[8]]),
    0x1234_5678
  );

  let row = RowV2::parse(&encoded)?;
  let checksum = match row.checksum() {
    Some(checksum) => checksum,
    None => return Err(Error::ChecksumLength(0)),
  };
  assert_eq!(checksum.version, 1);
  assert_eq!(checksum.value, expected);
  assert_eq!(checksum.extra, Some(0x1234_5678));
  row.verify_checksum(canonical)?;
  assert!(matches!(
    row.verify_checksum(|_, _, out: &mut Vec<u8>| {
      out.push(0);
      Ok(())
    }),
    Err(Error::ChecksumMismatch { .. })
  ));
  Ok(())
}

#[test]
fn checksum_uses_ascending_canonical_value() -> TestResult {
  let compact_one = 1000_i16.to_le_bytes();
  let compact_two = [2_u8];
  let col_li = [
    RowColumn::new(2, Some(&compact_two)),
    RowColumn::new(1, Some(&compact_one)),
  ];
  let encoded =
    encode_row_with_checksum(&col_li, RowChecksumSpec::new(0, None), |_, value, out| {
      let mut wide = [0_u8; 8];
      wide[..value.len()].copy_from_slice(value);
      out.extend_from_slice(&u64::from_le_bytes(wide).to_le_bytes());
      Ok(())
    })?;

  let mut hasher = Hasher::new();
  hasher.update(&1000_u64.to_le_bytes());
  hasher.update(&2_u64.to_le_bytes());
  let expected = hasher.finalize();
  let trailer = &encoded[encoded.len() - 5..];
  assert_eq!(
    u32::from_le_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]),
    expected
  );
  Ok(())
}

#[test]
fn checksum_five_byte_trailer() -> TestResult {
  let value = [7_u8];
  let encoded = encode_row_with_checksum(
    &[RowColumn::new(1, Some(&value))],
    RowChecksumSpec::new(0, None),
    |_, value, out: &mut Vec<u8>| {
      out.extend_from_slice(value);
      Ok(())
    },
  )?;
  let trailer = &encoded[encoded.len() - 5..];
  assert_eq!(trailer[0], 0);
  let row = RowV2::parse(&encoded)?;
  assert_eq!(row.checksum().map(|checksum| checksum.extra), Some(None));
  Ok(())
}

#[test]
fn rejects_invalid_identifier() {
  assert!(matches!(
    encode_row(&[RowColumn::new(0, Some(b"x"))]),
    Err(Error::InvalidColumnId(0))
  ));
  assert!(matches!(
    encode_row(&[RowColumn::new(4, Some(b"a")), RowColumn::new(4, Some(b"b")),]),
    Err(Error::ColumnOrder(4))
  ));
  assert!(matches!(
    encode_row(&[RowColumn::new(9, None), RowColumn::new(9, None)]),
    Err(Error::ColumnOrder(9))
  ));
}

#[test]
fn rejects_truncated_and_bad_version() {
  assert!(matches!(
    RowV2::parse(&[0x81, 0, 0, 0, 0, 0]),
    Err(Error::RowVersion(0x81, 0x80))
  ));
  assert!(matches!(
    RowV2::parse(&[0x80, 0, 1, 0]),
    Err(Error::UnexpectedEof(_))
  ));
}

#[test]
fn validate_detects_null_and_value_overlap() -> TestResult {
  // version | flag | non-null cnt | null cnt | value id | null id | offset | value
  let malformed = [0x80, 0, 1, 0, 1, 0, 1, 1, 1, 0, 7];
  let row = RowV2::parse(&malformed)?;
  assert_eq!(row.get(1)?, Some(&[7_u8][..]));
  assert!(row.is_null(1));
  assert!(matches!(row.validate(), Err(Error::ColumnOrder(1))));
  Ok(())
}

#[test]
fn vector_decode_keeps_the_cursor_on_failure() {
  let mut raw = Vec::new();
  raw.extend_from_slice(&1_u32.to_le_bytes());
  raw.extend_from_slice(&f32::NAN.to_le_bytes());
  let mut cursor = raw.as_slice();
  assert!(VectorFloat32Ref::decode(&mut cursor).is_err());
  assert_eq!(cursor, raw.as_slice());
}
