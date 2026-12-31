//! Compact O(1) row vectors, 32-column header budget check, and 13-byte AAD CRC32 + u64 xmin tests.

use anydb_spi_type::KeyspaceId;
use anydb_tuple::{
  Error, RowCell, RowFieldLen, RowKeyAad, RowSchema, RowV2, dense_row_meta_len,
  encode_dense_row_layout_xmin, encode_row_layout_xmin,
};

use super::{TestCol, TestResult, encode_checked, encode_plain, test_aad};

#[test]
fn row_version_prefix_is_locked_and_distinct_from_spi_row_codec() {
  assert_eq!(anydb_tuple::ROW_VERSION, 0xA0);
  assert_ne!(anydb_tuple::ROW_VERSION, 0xC0);
}

fn crc32c_update(mut crc: u32, data: &[u8]) -> u32 {
  for &byte in data {
    crc ^= u32::from(byte);
    for _ in 0..8 {
      crc = if crc & 1 != 0 {
        (crc >> 1) ^ 0x82F6_3B78
      } else {
        crc >> 1
      };
    }
  }
  crc
}

fn expected_frame_crc(frame: &[u8], aad: RowKeyAad<'_>) -> u32 {
  let crc_pos = frame.len() - 12;
  let mut crc = !0_u32;
  crc = crc32c_update(crc, &frame[..crc_pos]);
  crc = crc32c_update(crc, &frame[crc_pos + 4..]);
  crc = crc32c_update(crc, &aad.keyspace_id.prefix_bytes());
  crc = crc32c_update(crc, aad.row_key);
  crc = crc32c_update(crc, &(aad.row_key.len() as u32).to_le_bytes());
  !crc
}

#[test]
fn castagnoli_crc32c_reference_vector() {
  assert_eq!(crc32c_update(!0_u32, b"123456789") ^ !0_u32, 0xE306_9283);
}

#[test]
fn encode_dense_self_contained_omits_ids_and_bitmap_when_non_null() -> TestResult {
  let unsigned = [0xFF_u8; 8];
  let negative_one = [0xFF_u8];
  let col_li = [
    (1, Some(unsigned.as_slice())),
    (2, Some(negative_one.as_slice())),
  ];
  let encoded = encode_plain(&col_li)?;
  // 2B header (0xA0 | FLAG_SELF_CONTAINED = 0xA8, cnt=2) + two u16 offsets + 9B payload.
  assert_eq!(
    encoded,
    vec![
      0xA8, 2, 8, 0, 9, 0, 255, 255, 255, 255, 255, 255, 255, 255, 255,
    ]
  );
  let row = RowV2::parse_plain(&encoded)?;
  assert_eq!(row.get(1)?, Some(unsigned.as_slice()));
  assert_eq!(row.get(2)?, Some(negative_one.as_slice()));
  assert_eq!(row.get(3)?, None);
  Ok(())
}

#[test]
fn dense_schema_32col_row_header_at_most_40_bytes_and_o1_access() -> TestResult {
  // 32 columns: 20 fixed (8B/4B) + 12 variable-width, 4 NULLs -> 2B header + 4B bitmap + 24B var offsets = 30 B.
  let mut col_defs = Vec::with_capacity(32);
  for idx in 1..=32_i64 {
    if idx <= 20 {
      col_defs.push((idx, Some(if idx % 2 == 0 { 8 } else { 4 })));
    } else {
      col_defs.push((idx, None));
    }
  }
  let schema = RowSchema::from_cols(&col_defs)?;
  let meta_bytes = dense_row_meta_len(32, true, 12, false);
  assert_eq!(meta_bytes, 30);
  assert!(meta_bytes <= 40);

  let mut bitmap = [0_u8; 4];
  for null_slot in [1_usize, 7, 21, 30] {
    bitmap[null_slot >> 3] |= 1_u8 << (null_slot & 7);
  }
  let fixed_len = schema.fixed_len_for(32).ok_or(Error::OffsetOverflow)?;
  let mut buf = vec![0_u8; fixed_len];
  // Populate slot 0 (col 1, 4B fixed) and slot 19 (col 20, 8B fixed).
  buf[..4].copy_from_slice(&42_i32.to_le_bytes());
  let slot19_off = match schema.slot_layout(19) {
    Some(anydb_tuple::ColSlotLayout::Fixed { offset, len: 8 }) => offset,
    _ => return Err(Error::OffsetOverflow),
  };
  buf[slot19_off..slot19_off + 8].copy_from_slice(&9_999_999_i64.to_le_bytes());

  let mut var_len_li = Vec::with_capacity(12);
  for v in 0..12_usize {
    let slot = 20 + v;
    if slot == 21 || slot == 30 {
      var_len_li.push(0);
    } else {
      let val = format!("var-{slot:02}");
      var_len_li.push(val.len());
      buf.extend_from_slice(val.as_bytes());
    }
  }

  let aad = test_aad();
  let tso_xmin: u64 = 0x0001_0000_1234_5678;
  encode_dense_row_layout_xmin(&schema, 32, &bitmap, &var_len_li, &mut buf, (tso_xmin, aad))?;
  assert_eq!(
    buf.len(),
    meta_bytes + fixed_len + var_len_li.iter().sum::<usize>() + 13
  );

  let row = RowV2::parse_dense(&buf, &schema, aad)?;
  assert_eq!(row.extra(), tso_xmin);
  assert_eq!(
    row.get_slot(&schema, 0)?,
    RowCell::Value(&42_i32.to_le_bytes())
  );
  assert_eq!(row.get_slot(&schema, 1)?, RowCell::Null);
  assert_eq!(row.get_slot(&schema, 7)?, RowCell::Null);
  assert_eq!(
    row.get_slot(&schema, 19)?,
    RowCell::Value(&9_999_999_i64.to_le_bytes())
  );
  assert_eq!(row.get_slot(&schema, 20)?, RowCell::Value(b"var-20"));
  assert_eq!(row.get_slot(&schema, 21)?, RowCell::Null);
  assert_eq!(row.get_slot(&schema, 30)?, RowCell::Null);
  assert_eq!(row.get_slot(&schema, 31)?, RowCell::Value(b"var-31"));
  assert_eq!(row.get_slot(&schema, 32)?, RowCell::Absent);
  Ok(())
}

#[test]
fn value_null_and_absent_are_distinct() -> TestResult {
  let first = b"a";
  let fifth = b"e";
  let aad = test_aad();
  let col_li = [
    (1, Some(first.as_slice())),
    (3, None),
    (5, Some(fifth.as_slice())),
  ];
  let encoded = encode_checked(&col_li, 7, aad)?;
  let row = RowV2::parse(&encoded, aad)?;
  assert_eq!(row.get(1)?, Some(first.as_slice()));
  assert_eq!(row.get(2)?, None);
  assert!(!row.is_null(2));
  assert_eq!(row.get(3)?, None);
  assert!(row.is_null(3));
  assert_eq!(row.get(5)?, Some(fifth.as_slice()));
  assert_eq!(row.extra(), 7);
  assert_eq!(row.byte_len(), encoded.len());
  Ok(())
}

#[test]
fn whole_frame_crc32_trailer_binds_aad_and_64bit_xmin() -> TestResult {
  let first = [1_u8, 2];
  let second = [3_u8];
  let aad = test_aad();
  let mut encoded = [first.as_slice(), second.as_slice()].concat();
  let tso_xmin: u64 = 0x1122_3344_5566_7788;
  encode_row_layout_xmin(
    &[
      RowFieldLen::new(1, Some(first.len())),
      RowFieldLen::new(2, Some(second.len())),
    ],
    &mut encoded,
    tso_xmin,
    aad,
  )?;

  let trailer = &encoded[encoded.len() - 13..];
  assert_eq!(trailer[0], 0x0a);
  assert_eq!(
    u32::from_le_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]),
    expected_frame_crc(&encoded, aad)
  );
  assert_eq!(
    u64::from_le_bytes(
      trailer[5..13]
        .try_into()
        .map_err(|_| Error::ChecksumLength(0))?
    ),
    tso_xmin
  );

  let row = RowV2::parse(&encoded, aad)?;
  assert_eq!(row.extra(), tso_xmin);
  assert!(matches!(
    RowV2::parse_plain(&encoded),
    Err(Error::RowFlag(_))
  ));

  let other_key = RowKeyAad::new(aad.keyspace_id, b"t\x00\x00\x00\x00\x00\x00\x04\x01r\x01");
  assert!(matches!(
    RowV2::parse(&encoded, other_key),
    Err(Error::ChecksumMismatch { .. })
  ));
  let other_ks = RowKeyAad::new(
    KeyspaceId::new(1).map_err(|_| Error::InvalidLength {
      kind: "keyspace",
      actual: 1,
    })?,
    aad.row_key,
  );
  assert!(matches!(
    RowV2::parse(&encoded, other_ks),
    Err(Error::ChecksumMismatch { .. })
  ));
  Ok(())
}

#[test]
fn rejects_unknown_trailer_version_plain_and_short_frames() -> TestResult {
  let value = [7_u8];
  let aad = test_aad();
  let encoded = encode_checked(&[(1, Some(value.as_slice()))], 9, aad)?;
  let trailer_pos = encoded.len() - 13;

  for bad_header in [0x00_u8, 0x08, 0x09, 0x0b, 0x1a, 0xff] {
    let mut bad = encoded.clone();
    bad[trailer_pos] = bad_header;
    assert!(
      matches!(RowV2::parse(&bad, aad), Err(Error::ChecksumHeader(h)) if h == bad_header),
      "header {bad_header:#04x} must be rejected"
    );
  }

  let short_trailer = encoded[..encoded.len() - 4].to_vec();
  assert!(matches!(
    RowV2::parse(&short_trailer, aad),
    Err(Error::ChecksumLength(9))
  ));

  let plain = encode_plain(&[(1, Some(value.as_slice()))])?;
  assert!(matches!(RowV2::parse(&plain, aad), Err(Error::RowFlag(_))));
  Ok(())
}

#[test]
fn rejects_any_single_bit_flip_across_entire_frame() -> TestResult {
  let aad = test_aad();
  let cases: Vec<(Vec<TestCol<'_>>, u64)> = vec![
    (vec![], 0),
    (vec![(1, None), (3, None)], 1),
    (
      vec![
        (1, Some(b"alpha".as_slice())),
        (2, None),
        (300, Some(b"wide".as_slice())),
      ],
      0xDEAD_BEEF_CAFE_BAB1,
    ),
  ];
  for (col_li, xmin) in cases {
    let frame = encode_checked(&col_li, xmin, aad)?;
    for byte_idx in 0..frame.len() {
      for bit in 0..8_u8 {
        let mut corrupt = frame.clone();
        corrupt[byte_idx] ^= 1 << bit;
        assert!(
          matches!(
            RowV2::parse(&corrupt, aad),
            Err(
              Error::RowVersion(..)
                | Error::RowFlag(_)
                | Error::InvalidLength { .. }
                | Error::InvalidColumnId(_)
                | Error::ColumnIdTooLarge(..)
                | Error::ColumnOrder(_)
                | Error::ChecksumLength(_)
                | Error::ChecksumHeader(_)
                | Error::ChecksumMismatch { .. }
                | Error::UnexpectedEof(_)
            )
          ),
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
    encode_plain(&[(0, Some(b"x".as_slice()))]),
    Err(Error::InvalidColumnId(0))
  ));
  assert!(matches!(
    encode_plain(&[(4, Some(b"a".as_slice())), (4, Some(b"b".as_slice()))]),
    Err(Error::ColumnOrder(4))
  ));
  assert!(matches!(
    encode_plain(&[(9, None), (9, None)]),
    Err(Error::ColumnOrder(9))
  ));
}

#[test]
fn rejects_truncated_and_bad_version() {
  let aad = test_aad();
  assert!(matches!(
    RowV2::parse(&[0x80, 2], aad),
    Err(Error::RowVersion(0x80, 0xA0))
  ));
  assert!(matches!(
    RowV2::parse(&[0xAC, 2], aad),
    Err(Error::UnexpectedEof(_))
  ));
}

#[test]
fn big_row_offsets_use_four_bytes() -> TestResult {
  let payload = vec![7_u8; u16::MAX as usize + 1];
  let aad = test_aad();
  let col_li = [(1, Some(payload.as_slice()))];
  let encoded = encode_checked(&col_li, 42, aad)?;
  assert_ne!(encoded[0] & 0x02, 0);
  let row = RowV2::parse(&encoded, aad)?;
  assert_eq!(row.get(1)?, Some(payload.as_slice()));
  assert_eq!(row.extra(), 42);
  Ok(())
}
