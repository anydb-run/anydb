use tier_codec::{ColumnBlockCodec, ColumnKind, pack_text_column_frame, unpack_text_column_frame};

/// Magic prefix of one FSST short-text column frame inside a spill block.
const SPILL_TEXT_MAGIC: &[u8] = b"STXT";

/// Returns whether a byte lane tag selects the FSST short-text block codec.
pub(crate) fn byte_lane_uses_fsst(tag: u8) -> bool {
  let kind = if tag == COL_TEXT {
    ColumnKind::Text
  } else {
    ColumnKind::Other
  };
  kind.block_codec() == ColumnBlockCodec::FsstText
}

/// Encodes one FSST short-text lane into a length-prefixed column frame.
pub(crate) fn encode_text_lane(
  buf: &ByteBuf,
  start: usize,
  end: usize,
  out: &mut Vec<u8>,
) -> Result<()> {
  let row_cnt = end.saturating_sub(start);
  let mut rows = Vec::with_capacity(row_cnt);
  for row in start..end {
    let byte_start = buf.off_li.get(row).copied().ok_or(Error::RowWidth)? as usize;
    let byte_end = buf
      .off_li
      .get(row.saturating_add(1))
      .copied()
      .ok_or(Error::RowWidth)? as usize;
    let slice = buf
      .buf_li
      .get(byte_start..byte_end)
      .ok_or(Error::RowWidth)?;
    rows.push(slice);
  }
  let policy = DefaultCodecPolicy::new();
  let frame = pack_text_column_frame(SPILL_TEXT_MAGIC, &rows, &policy, crc32c)?;
  let frame_len =
    u32::try_from(frame.len()).map_err(|_| Error::CorruptSpill("text column frame overflows"))?;
  out.extend_from_slice(&frame_len.to_le_bytes());
  out.extend_from_slice(&frame);
  Ok(())
}

/// Decodes one length-prefixed FSST short-text lane into a text column.
pub(crate) fn decode_text_lane(
  ty: SqlType,
  raw: &[u8],
  offset: &mut usize,
  row_len: usize,
) -> Result<ColumnVec> {
  let null_words = pack_null_words(raw, offset, row_len)?;
  let frame_len = take_u32(raw, offset)? as usize;
  let frame = take_slice(raw, offset, frame_len)?;
  let decoded =
    unpack_text_column_frame(SPILL_TEXT_MAGIC, frame, DEFAULT_MAX_FRAME_RAW_BYTES, crc32c)?;
  if decoded.row_cnt() != row_len {
    return Err(Error::CorruptSpill("text column row count mismatch"));
  }
  let mut buf = ByteBuf::with_capacity(ty, 0);
  if null_words.is_empty() {
    for row in 0..row_len {
      let slice = decoded
        .row(row)
        .ok_or(Error::CorruptSpill("text column row is missing"))?;
      from_utf8(slice).map_err(|_| Error::CorruptSpill("text is not UTF-8"))?;
    }
    let (off_li, payload) = decoded.into_parts();
    buf.buf_li = payload;
    buf.off_li = off_li;
  } else {
    for row in 0..row_len {
      let is_null = null_words
        .get(row / 64)
        .is_some_and(|word| word & (1_u64 << (row % 64)) != 0);
      let slice = decoded
        .row(row)
        .ok_or(Error::CorruptSpill("text column row is missing"))?;
      if is_null {
        if !slice.is_empty() {
          return Err(Error::CorruptSpill("null row carries non-empty byte span"));
        }
        buf.push_null()?;
      } else {
        from_utf8(slice).map_err(|_| Error::CorruptSpill("text is not UTF-8"))?;
        buf.push(slice)?;
      }
    }
  }
  Ok(ColumnVec::Text(buf))
}
