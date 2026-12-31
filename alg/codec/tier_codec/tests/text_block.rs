use tier_codec::{
  CodecError, ColumnBlockCodec, ColumnKind, DefaultCodecPolicy, pack_text_column_frame,
  unpack_text_column_frame,
};

const MAGIC: &[u8] = b"TXB1";
const TABLE_OFFSET: usize = MAGIC.len() + 14;

fn test_crc(bytes: &[u8]) -> u32 {
  let mut hash = 0x811C_9DC5_u32;
  for &byte in bytes {
    hash ^= u32::from(byte);
    hash = hash.wrapping_mul(0x0100_0193);
  }
  hash
}

fn rewrite_crc(frame: &mut [u8]) -> Result<(), CodecError> {
  let body_end = frame.len().checked_sub(4).ok_or(CodecError::CorruptInput)?;
  let body = frame.get(..body_end).ok_or(CodecError::CorruptInput)?;
  let sum = test_crc(body);
  let tail = frame.get_mut(body_end..).ok_or(CodecError::CorruptInput)?;
  tail.copy_from_slice(&sum.to_le_bytes());
  Ok(())
}

fn make_short_text_rows(count: usize) -> Vec<Vec<u8>> {
  let tenant_li = ["acme", "globex", "initech", "umbrella"];
  let resource_li = ["users", "orders", "invoices", "sessions"];
  (0..count)
    .map(|idx| {
      let tenant = tenant_li[idx % tenant_li.len()];
      let resource = resource_li[(idx / 4) % resource_li.len()];
      format!(
        "https://api.example.com/v2/tenants/{tenant}/{resource}/{id:06}?region=us-east-1",
        id = idx * 17 + 1000
      )
      .into_bytes()
    })
    .collect()
}

#[test]
fn column_kind_selects_fsst_for_text() {
  assert_eq!(ColumnKind::Text.block_codec(), ColumnBlockCodec::FsstText);
  assert_eq!(
    ColumnKind::Other.block_codec(),
    ColumnBlockCodec::GenericBlock
  );
}

#[test]
fn fsst_text_column_roundtrip_and_single_row_decode() -> Result<(), CodecError> {
  let rows = make_short_text_rows(256);
  let row_li: Vec<&[u8]> = rows.iter().map(Vec::as_slice).collect();
  let raw_total: usize = row_li.iter().map(|row| row.len()).sum();
  let policy = DefaultCodecPolicy::new();
  let frame = pack_text_column_frame(MAGIC, &row_li, &policy, test_crc)?;
  assert_eq!(frame.get(MAGIC.len() + 1).copied(), Some(1_u8));
  assert!(frame.len() < raw_total);

  let block = unpack_text_column_frame(MAGIC, &frame, raw_total, test_crc)?;
  assert_eq!(block.row_cnt(), row_li.len());
  assert_eq!(block.raw_len(), raw_total);
  assert_eq!(block.offsets().len(), row_li.len() + 1);
  assert_eq!(block.payload().len(), raw_total);
  for (idx, row) in row_li.iter().enumerate() {
    assert_eq!(block.row(idx), Some(*row));
  }
  Ok(())
}

#[test]
fn short_text_rows_fall_back_to_raw_when_below_threshold() -> Result<(), CodecError> {
  let rows: Vec<&[u8]> = vec![b"alpha", b"beta"];
  let raw_total = 9usize;
  let policy = DefaultCodecPolicy::new();
  let frame = pack_text_column_frame(MAGIC, &rows, &policy, test_crc)?;
  assert_eq!(frame.get(MAGIC.len() + 1).copied(), Some(0_u8));

  let block = unpack_text_column_frame(MAGIC, &frame, raw_total, test_crc)?;
  assert_eq!(block.row_cnt(), 2);
  assert_eq!(block.raw_len(), raw_total);
  assert_eq!(block.row(0), Some(&b"alpha"[..]));
  assert_eq!(block.row(1), Some(&b"beta"[..]));
  Ok(())
}

#[test]
fn corrupted_symbol_table_and_crc_are_rejected() -> Result<(), CodecError> {
  let rows = make_short_text_rows(64);
  let row_li: Vec<&[u8]> = rows.iter().map(Vec::as_slice).collect();
  let raw_total: usize = row_li.iter().map(|row| row.len()).sum();
  let policy = DefaultCodecPolicy::new();
  let frame = pack_text_column_frame(MAGIC, &row_li, &policy, test_crc)?;

  // Flip a byte inside the symbol table and repair only the outer checksum.
  let mut bad_table = frame.clone();
  let table_byte = bad_table
    .get_mut(TABLE_OFFSET)
    .ok_or(CodecError::CorruptInput)?;
  *table_byte ^= 0x01;
  rewrite_crc(&mut bad_table)?;
  assert!(matches!(
    unpack_text_column_frame(MAGIC, &bad_table, raw_total, test_crc),
    Err(CodecError::CorruptInput)
  ));

  // A payload mutation without an updated checksum is rejected by CRC verification.
  let mut bad_crc = frame.clone();
  let payload_end = bad_crc.len().saturating_sub(4);
  let payload_byte = payload_end
    .checked_sub(1)
    .and_then(|idx| bad_crc.get_mut(idx))
    .ok_or(CodecError::CorruptInput)?;
  *payload_byte ^= 0x01;
  assert!(matches!(
    unpack_text_column_frame(MAGIC, &bad_crc, raw_total, test_crc),
    Err(CodecError::CorruptInput)
  ));
  Ok(())
}

#[test]
fn decompression_bomb_limit_is_enforced() -> Result<(), CodecError> {
  let rows = make_short_text_rows(64);
  let row_li: Vec<&[u8]> = rows.iter().map(Vec::as_slice).collect();
  let raw_total: usize = row_li.iter().map(|row| row.len()).sum();
  let policy = DefaultCodecPolicy::new();
  let frame = pack_text_column_frame(MAGIC, &row_li, &policy, test_crc)?;
  let max_raw = raw_total.saturating_sub(1);
  assert!(matches!(
    unpack_text_column_frame(MAGIC, &frame, max_raw, test_crc),
    Err(CodecError::RawLenExceeded {
      raw_len,
      max_raw_bytes,
    }) if raw_len == raw_total && max_raw_bytes == max_raw
  ));
  Ok(())
}
