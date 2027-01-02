/// Sentinel byte at offset 8 marking a v3 columnar spill block.
const SPILL_BLOCK_V3_TAG: u8 = 0xFD;
/// Lane mode marking an FSST short-text column encoded once without outer LZ4 or inner CRC.
const LANE_MODE_FSST_TEXT: u8 = 0x80;

/// Encodes `[start, end)` into a single-layer v3 columnar spill block protected by one outer CRC32C.
///
/// `Text` columns encode directly via FSST without double compression or inner CRC; all other
/// lanes encode once through the local `tier_codec` without redundant per-lane frame checksums.
pub fn pack_spill_block(
  col_ty: &[SqlType],
  chunk: &DataChunk,
  start: usize,
  end: usize,
) -> Result<Vec<u8>> {
  if start > end || end > chunk.row_len() || col_ty.len() > chunk.col_len() {
    return Err(Error::RowWidth);
  }
  let col_cnt =
    u32::try_from(col_ty.len()).map_err(|_| Error::CorruptSpill("row column count overflow"))?;
  let row_cnt = u32::try_from(end.saturating_sub(start))
    .map_err(|_| Error::CorruptSpill("row count overflow"))?;
  let mut out = Vec::with_capacity((row_cnt as usize).saturating_mul(col_ty.len().max(1) * 8) + 20);
  out.extend_from_slice(&col_cnt.to_le_bytes());
  out.extend_from_slice(&row_cnt.to_le_bytes());
  if col_ty.is_empty() || start == end {
    let crc = crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    return Ok(out);
  }
  out.push(SPILL_BLOCK_V3_TAG);
  let dense = chunk.sel_row_li().is_none();
  let mut lane_buf = Vec::new();
  let policy = DefaultCodecPolicy::new();
  for (col, &ty) in col_ty.iter().enumerate() {
    if dense
      && let Some(lane) = chunk.lane(col)
      && lane.ty() == ty
    {
      if let ColumnVec::Text(buf) = lane
        && byte_lane_uses_fsst(COL_TEXT)
      {
        out.push(LANE_MODE_FSST_TEXT);
        push_null_mask(start, end, |row| buf.is_null(row), &mut out);
        encode_text_lane_with_crc(buf, start, end, &mut out, no_crc)?;
        continue;
      }
      lane_buf.clear();
      encode_dense_lane(lane, start, end, &mut lane_buf)?;
    } else {
      lane_buf.clear();
      lane_buf.push(COL_DATUM);
      for row in start..end {
        let value = chunk.datum(row, col).ok_or(Error::RowWidth)?;
        encode_datum(value, &mut lane_buf).map_err(map_codec_err)?;
      }
    }
    append_compressed_v3_lane(&lane_buf, &policy, &mut out)?;
  }
  let crc = crc32c(&out);
  out.extend_from_slice(&crc.to_le_bytes());
  Ok(out)
}

fn append_compressed_v3_lane(
  lane_buf: &[u8],
  policy: &DefaultCodecPolicy,
  out: &mut Vec<u8>,
) -> Result<()> {
  if lane_buf.len() > DEFAULT_MAX_FRAME_RAW_BYTES {
    return Err(
      CodecError::RawLenExceeded {
        raw_len: lane_buf.len(),
        max_raw_bytes: DEFAULT_MAX_FRAME_RAW_BYTES,
      }
      .into(),
    );
  }
  let raw_len = u32::try_from(lane_buf.len())
    .map_err(|_| Error::CorruptSpill("spill column lane overflows"))?;
  with_local_tier_codec(|codec| {
    let enc = codec.encode_ref_with_policy(lane_buf, TierProfile::Hot, false, policy, None)?;
    out.push(enc.codec.tag());
    out.extend_from_slice(&raw_len.to_le_bytes());
    if enc.codec != CodecKind::Raw {
      let comp_len = u32::try_from(enc.payload.len()).map_err(|_| CodecError::OutputTooSmall)?;
      out.extend_from_slice(&comp_len.to_le_bytes());
    }
    out.extend_from_slice(enc.payload);
    Ok::<(), CodecError>(())
  })?;
  Ok(())
}

/// Verifies the outer block CRC32C and unpacks one v3 columnar spill block into a [`DataChunk`].
pub fn unpack_spill_block(
  col_ty: &[SqlType],
  raw: &[u8],
  expected_row_cnt: usize,
) -> Result<DataChunk> {
  if raw.len() < 12 {
    return Err(Error::CorruptSpill("truncated spill v3 block"));
  }
  let body_end = raw.len() - 4;
  let expected_crc = read_u32(raw, body_end)?;
  let actual_crc = crc32c(&raw[..body_end]);
  if actual_crc != expected_crc {
    return Err(CodecError::CorruptInput.into());
  }
  let body = &raw[..body_end];
  let col_len = read_u32(body, 0)? as usize;
  let row_len = read_u32(body, 4)? as usize;
  if col_len != col_ty.len() {
    return Err(Error::CorruptSpill(
      "column count does not match the schema",
    ));
  }
  if row_len != expected_row_cnt {
    return Err(Error::CorruptSpill("row count does not match the header"));
  }
  if col_len == 0 || row_len == 0 {
    if body.len() != 8 {
      return Err(Error::CorruptSpill(
        "trailing bytes after empty spill block",
      ));
    }
    return if col_len == 0 {
      DataChunk::with_row_cnt(col_ty.to_vec(), row_len)
    } else {
      Ok(DataChunk::with_lane_capacity(col_ty.to_vec(), 0))
    };
  }
  if body.get(8) != Some(&SPILL_BLOCK_V3_TAG) {
    return Err(Error::CorruptSpill("missing v3 spill block tag"));
  }
  let mut offset = 9;
  let mut col_li = Vec::with_capacity(col_ty.len());
  let mut decode_buf = Vec::new();
  for &ty in col_ty {
    let mode = take_u8(body, &mut offset)?;
    let lane = if mode == LANE_MODE_FSST_TEXT {
      if !tag_matches_type(COL_TEXT, ty) {
        return Err(Error::CorruptSpill(
          "fsst text lane does not match column schema",
        ));
      }
      decode_text_lane_with_crc(ty, body, &mut offset, row_len, no_crc)?
    } else {
      decode_compressed_v3_lane(ty, row_len, mode, (body, &mut offset), &mut decode_buf)?
    };
    col_li.push(lane);
  }
  if offset != body.len() {
    return Err(Error::CorruptSpill("trailing bytes after the last row"));
  }
  DataChunk::from_lane_li(col_ty.to_vec(), col_li, row_len, None)
}

fn decode_compressed_v3_lane(
  ty: SqlType,
  row_len: usize,
  mode: u8,
  (body, offset): (&[u8], &mut usize),
  decode_buf: &mut Vec<u8>,
) -> Result<ColumnVec> {
  let kind = CodecKind::from_tag(mode)?;
  let raw_len = take_u32(body, offset)? as usize;
  if raw_len > DEFAULT_MAX_FRAME_RAW_BYTES {
    return Err(
      CodecError::RawLenExceeded {
        raw_len,
        max_raw_bytes: DEFAULT_MAX_FRAME_RAW_BYTES,
      }
      .into(),
    );
  }
  let raw_lane = if kind == CodecKind::Raw {
    take_slice(body, offset, raw_len)?
  } else {
    let comp_len = take_u32(body, offset)? as usize;
    let comp = take_slice(body, offset, comp_len)?;
    with_local_tier_codec(|codec| codec.decode_to_vec(kind, comp, raw_len, decode_buf, None))?;
    decode_buf.as_slice()
  };
  let mut lane_off = 0;
  let lane = decode_lane(ty, row_len, raw_lane, &mut lane_off)?;
  if lane_off != raw_lane.len() {
    return Err(Error::CorruptSpill(
      "trailing bytes inside decompressed spill lane",
    ));
  }
  Ok(lane)
}
