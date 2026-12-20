use anydb_base::{Error as BaseError, decode_datum, encode_datum};

/// Maps shared codec failures onto executor spill errors.
fn map_codec_err(err: BaseError) -> Error {
  match err {
    BaseError::Codec(reason) => Error::CorruptSpill(reason),
    other => Error::from(other),
  }
}

/// Encodes a row range of one columnar chunk without transposing it.
pub fn encode_chunk_range(
  col_ty: &[SqlType],
  chunk: &DataChunk,
  start: usize,
  end: usize,
) -> Result<Vec<u8>> {
  let col_cnt =
    u32::try_from(col_ty.len()).map_err(|_| Error::CorruptSpill("row column count overflow"))?;
  let row_cnt = u32::try_from(end.saturating_sub(start))
    .map_err(|_| Error::CorruptSpill("row count overflow"))?;
  let mut out = Vec::with_capacity(row_cnt.saturating_mul(32) as usize);
  out.extend_from_slice(&col_cnt.to_le_bytes());
  out.extend_from_slice(&row_cnt.to_le_bytes());
  for row in start..end {
    for col in 0..col_ty.len() {
      let value = chunk.datum(row, col).ok_or(Error::RowWidth)?;
      encode_datum(value, &mut out).map_err(map_codec_err)?;
    }
  }
  Ok(out)
}

/// Encodes dense rows using the shared tagged datum layout.
pub fn encode_row_li(col_ty: &[SqlType], row_li: &[DataRow]) -> Result<Vec<u8>> {
  let col_cnt =
    u32::try_from(col_ty.len()).map_err(|_| Error::CorruptSpill("row column count overflow"))?;
  let row_cnt =
    u32::try_from(row_li.len()).map_err(|_| Error::CorruptSpill("row count overflow"))?;
  let mut out = Vec::with_capacity(row_li.len().saturating_mul(32));
  out.extend_from_slice(&col_cnt.to_le_bytes());
  out.extend_from_slice(&row_cnt.to_le_bytes());
  for row in row_li {
    if row.len() != col_ty.len() {
      return Err(Error::RowWidth);
    }
    for value in row {
      encode_datum(value.as_datum(), &mut out).map_err(map_codec_err)?;
    }
  }
  Ok(out)
}

/// Decodes one block directly into a columnar [`DataChunk`], avoiding per-row `Vec` allocations.
pub fn decode_chunk(
  col_ty: &[SqlType],
  raw: &[u8],
  expected_row_cnt: usize,
) -> Result<DataChunk> {
  let col_len = read_u32(raw, 0)? as usize;
  let row_len = read_u32(raw, 4)? as usize;
  if col_len != col_ty.len() {
    return Err(Error::CorruptSpill("column count does not match the schema"));
  }
  if row_len != expected_row_cnt {
    return Err(Error::CorruptSpill("row count does not match the header"));
  }
  let payload_byte = raw.len().saturating_sub(8);
  if row_len.saturating_mul(col_len) > payload_byte {
    return Err(Error::CorruptSpill("row shape exceeds the payload"));
  }
  let mut chunk = DataChunk::with_lane_capacity(col_ty.to_vec(), row_len);
  let mut offset = 8;
  for _ in 0..row_len {
    for col in 0..col_len {
      let (value, used) = decode_datum(raw, offset).map_err(map_codec_err)?;
      chunk.push_cell(col, value.as_datum())?;
      offset = offset
        .checked_add(used)
        .ok_or(Error::CorruptSpill("row offset overflow"))?;
    }
  }
  if offset != raw.len() {
    return Err(Error::CorruptSpill("trailing bytes after the last row"));
  }
  chunk.finish_row_cnt(row_len);
  Ok(chunk)
}

/// Decodes rows previously written by [`encode_row_li`].
pub fn decode_row_li(raw: &[u8], expected_row_cnt: usize) -> Result<Vec<DataRow>> {
  let col_len = read_u32(raw, 0)? as usize;
  let row_len = read_u32(raw, 4)? as usize;
  if row_len != expected_row_cnt {
    return Err(Error::CorruptSpill("row count does not match the header"));
  }
  let payload_byte = raw.len().saturating_sub(8);
  // A zero-column row is legal (a row with no projected values); only a shape
  // that cannot fit the remaining payload is rejected.
  if row_len.saturating_mul(col_len) > payload_byte {
    return Err(Error::CorruptSpill("row shape exceeds the payload"));
  }
  let mut row_li = Vec::with_capacity(row_len.min(payload_byte));
  let mut offset = 8;
  for _ in 0..row_len {
    let mut row = Vec::with_capacity(col_len.min(payload_byte));
    for _ in 0..col_len {
      let (value, used) = decode_datum(raw, offset).map_err(map_codec_err)?;
      row.push(value);
      offset = offset
        .checked_add(used)
        .ok_or(Error::CorruptSpill("row offset overflow"))?;
    }
    row_li.push(row);
  }
  // A payload that leaves undecoded bytes behind is malformed, not merely
  // shorter: the row count in the header must describe every byte.
  if offset != raw.len() {
    return Err(Error::CorruptSpill("trailing bytes after the last row"));
  }
  Ok(row_li)
}

fn read_u32(raw: &[u8], offset: usize) -> Result<u32> {
  let end = offset
    .checked_add(4)
    .ok_or(Error::CorruptSpill("fixed field offset overflow"))?;
  raw
    .get(offset..end)
    .and_then(|slice| <[u8; 4]>::try_from(slice).ok())
    .map(u32::from_le_bytes)
    .ok_or(Error::CorruptSpill("fixed field"))
}
