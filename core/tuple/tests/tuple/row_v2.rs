//! Byte-exact row v2 vectors and whole-frame CRC32 trailer tests.

use core::mem::size_of;

use anydb_base::Crc32;
use anydb_tuple::{
  Error, RowColumn, RowFieldLen, RowV2, encode_row_layout_xmin, encode_row_with_xmin,
};

use super::{TestResult, encode_plain};

const _: () = assert!(size_of::<RowV2<'static>>() == 80);

fn expected_frame_crc(frame: &[u8]) -> u32 {
  let crc_pos = frame.len() - 8;
  let mut hasher = Crc32::new();
  hasher.update(&frame[..crc_pos]);
  hasher.update(&frame[crc_pos + 4..]);
  hasher.finalize()
}

#[test]
fn encode_unsigned_golden() -> TestResult {
  let unsigned = [0xFF_u8; 8];
  let negative_one = [0xFF_u8];
  let col_li = [
    RowColumn::new(1, Some(&unsigned)),
    RowColumn::new(2, Some(&negative_one)),
  ];
  let encoded = encode_plain(&col_li)?;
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
  let encoded = encode_plain(&col_li)?;
  assert_eq!(encoded, expected);

  let row = RowV2::parse_plain(&encoded)?;
  assert_eq!(encoded[1] & 0x01, 0);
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
  let encoded = encode_plain(&col_li)?;
  assert_eq!(encoded, expected);

  let row = RowV2::parse_plain(&encoded)?;
  assert_eq!(encoded[1] & 0x01, 1);
  assert!(row.is_null(335));
  assert_eq!(row.get(1)?, Some(id1.as_slice()));
  assert_eq!(row.get(3)?, Some(id3.as_slice()));
  assert_eq!(row.get(8)?, Some(id8.as_slice()));
  assert_eq!(row.get(12)?, Some(id12.as_slice()));
  Ok(())
}

#[test]
fn value_null_and_absent_are_distinct() -> TestResult {
  let first = b"a";
  let fifth = b"e";
  let col_li = [
    RowColumn::new(1, Some(first)),
    RowColumn::new(3, None),
    RowColumn::new(5, Some(fifth)),
  ];
  let encoded = encode_row_with_xmin(&col_li, 7)?;
  let row = RowV2::parse(&encoded)?;
  assert_eq!(row.get(1)?, Some(first.as_slice()));
  assert_eq!(row.get(2)?, None);
  assert!(!row.is_null(2));
  assert_eq!(row.get(3)?, None);
  assert!(row.is_null(3));
  assert_eq!(row.get(5)?, Some(fifth.as_slice()));
  assert_eq!(row.extra(), 7);
  Ok(())
}

#[test]
fn whole_frame_crc32_trailer_and_layout_match() -> TestResult {
  let first = [1_u8, 2];
  let second = [3_u8];
  let col_li = [
    RowColumn::new(2, Some(&second)),
    RowColumn::new(1, Some(&first)),
  ];
  let encoded = encode_row_with_xmin(&col_li, 0x1234_5678)?;
  let mut layout = [first.as_slice(), second.as_slice()].concat();
  encode_row_layout_xmin(
    &[
      RowFieldLen::new(1, Some(first.len())),
      RowFieldLen::new(2, Some(second.len())),
    ],
    &mut layout,
    0x1234_5678,
  )?;
  assert_eq!(encoded, layout);
  assert_eq!(encoded[1], 0x02);

  let trailer = &encoded[encoded.len() - 9..];
  assert_eq!(trailer[0], 0x0a);
  assert_eq!(
    u32::from_le_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]),
    expected_frame_crc(&encoded)
  );
  assert_eq!(
    u32::from_le_bytes([trailer[5], trailer[6], trailer[7], trailer[8]]),
    0x1234_5678
  );

  let row = RowV2::parse(&encoded)?;
  assert_eq!(row.extra(), 0x1234_5678);
  assert!(matches!(RowV2::parse_plain(&encoded), Err(Error::RowFlag(0x02))));
  Ok(())
}

#[test]
fn rejects_unknown_trailer_version_plain_and_five_byte_frames() -> TestResult {
  let value = [7_u8];
  let encoded = encode_row_with_xmin(&[RowColumn::new(1, Some(&value))], 9)?;
  let trailer_pos = encoded.len() - 9;

  for bad_header in [0x00_u8, 0x08, 0x09, 0x0b, 0x1a, 0xff] {
    let mut bad = encoded.clone();
    bad[trailer_pos] = bad_header;
    assert!(
      matches!(RowV2::parse(&bad), Err(Error::ChecksumHeader(h)) if h == bad_header),
      "header {bad_header:#04x} must be rejected"
    );
  }

  // Five-byte trailer without `xmin` is strictly rejected.
  let five_byte = encoded[..encoded.len() - 4].to_vec();
  assert!(matches!(
    RowV2::parse(&five_byte),
    Err(Error::ChecksumLength(5))
  ));

  // Plain unchecksummed frame is strictly rejected by `RowV2::parse`.
  let plain = encode_plain(&[RowColumn::new(1, Some(&value))])?;
  assert!(matches!(RowV2::parse(&plain), Err(Error::RowFlag(0))));
  Ok(())
}

#[test]
fn rejects_any_single_bit_flip_across_entire_frame() -> TestResult {
  let cases: Vec<(Vec<RowColumn<'_>>, u32)> = vec![
    (vec![], 0),
    (vec![RowColumn::new(1, None), RowColumn::new(3, None)], 1),
    (
      vec![
        RowColumn::new(1, Some(b"alpha")),
        RowColumn::new(2, None),
        RowColumn::new(300, Some(b"wide")),
      ],
      0xCAFE_BAB1,
    ),
  ];
  for (col_li, xmin) in cases {
    let frame = encode_row_with_xmin(&col_li, xmin)?;
    for byte_idx in 0..frame.len() {
      for bit in 0..8_u8 {
        let mut corrupt = frame.clone();
        corrupt[byte_idx] ^= 1 << bit;
        assert!(
          RowV2::parse(&corrupt).is_err(),
          "bit {bit} at byte {byte_idx} (len {}) was not rejected",
          frame.len()
        );
      }
    }
  }
  Ok(())
}

#[test]
fn rejects_invalid_identifier() {
  assert!(matches!(
    encode_plain(&[RowColumn::new(0, Some(b"x"))]),
    Err(Error::InvalidColumnId(0))
  ));
  assert!(matches!(
    encode_plain(&[RowColumn::new(4, Some(b"a")), RowColumn::new(4, Some(b"b"))]),
    Err(Error::ColumnOrder(4))
  ));
  assert!(matches!(
    encode_plain(&[RowColumn::new(9, None), RowColumn::new(9, None)]),
    Err(Error::ColumnOrder(9))
  ));
}

#[test]
fn rejects_truncated_and_bad_version() {
  assert!(matches!(
    RowV2::parse(&[0x81, 2, 0, 0, 0, 0]),
    Err(Error::RowVersion(0x81, 0x80))
  ));
  assert!(matches!(
    RowV2::parse(&[0x80, 2, 1, 0]),
    Err(Error::UnexpectedEof(_))
  ));
}

#[test]
fn r8k9_overlap_is_rejected_by_parse() {
  // version | flag | non-null cnt | null cnt | value id | null id | offset | value
  let malformed = [0x80, 0, 1, 0, 1, 0, 1, 1, 1, 0, 7];
  assert!(matches!(
    RowV2::parse_plain(&malformed),
    Err(Error::ColumnOrder(1))
  ));
}

#[test]
fn big_row_offsets_use_four_bytes() -> TestResult {
  let payload = vec![7_u8; u16::MAX as usize + 1];
  let col_li = [RowColumn::new(1, Some(&payload))];
  let encoded = encode_row_with_xmin(&col_li, 42)?;
  assert_eq!(encoded[1], 0x03);
  let row = RowV2::parse(&encoded)?;
  assert_eq!(row.get(1)?, Some(payload.as_slice()));
  assert_eq!(row.extra(), 42);
  Ok(())
}
