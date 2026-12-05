//! Row v2 encoder with optional CRC32 trailer.

use core::cmp::Ordering;

use crc32fast::Hasher;
use smallvec::SmallVec;

use super::{
  COL_INLINE_CNT, ChecksumSink, ColumnPair, FLAG_BIG, FLAG_CHECKSUM, ID_MAX, ID_MIN, ROW_VERSION,
  RowChecksumSpec, RowColumn, SMALL_ID_MAX,
};
use crate::error::{Error, Result};

/// Encodes a row without a checksum trailer.
pub fn encode_row(col_li: &[RowColumn<'_>]) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  encode_row_inner(col_li, None, &mut out, |_, _, _| Ok(()))?;
  Ok(out)
}

/// Encodes a row with a CRC32 trailer computed over canonical column values.
///
/// `canonical` receives each non-null column in ascending identifier order and
/// must append the type-specific canonical bytes from TiKV's
/// `encode_for_checksum` to the scratch buffer.
pub fn encode_row_with_checksum<F>(
  col_li: &[RowColumn<'_>],
  spec: RowChecksumSpec,
  mut canonical: F,
) -> Result<Vec<u8>>
where
  F: FnMut(i64, &[u8], &mut Vec<u8>) -> Result<()>,
{
  let mut scratch = Vec::new();
  encode_row_with_checksum_stream(col_li, spec, |id, value, sink| {
    scratch.clear();
    canonical(id, value, &mut scratch)?;
    sink.update(&scratch);
    Ok(())
  })
}

/// Encodes a row with a streaming CRC32 callback that avoids intermediate `Vec` buffers.
pub fn encode_row_with_checksum_stream<F>(
  col_li: &[RowColumn<'_>],
  spec: RowChecksumSpec,
  canonical: F,
) -> Result<Vec<u8>>
where
  F: FnMut(i64, &[u8], &mut ChecksumSink<'_>) -> Result<()>,
{
  let mut out = Vec::new();
  encode_row_with_checksum_stream_into(col_li, spec, &mut out, canonical)?;
  Ok(out)
}

/// Encodes a row with a streaming CRC32 callback into a reusable buffer.
fn encode_row_with_checksum_stream_into<F>(
  col_li: &[RowColumn<'_>],
  spec: RowChecksumSpec,
  out: &mut Vec<u8>,
  canonical: F,
) -> Result<()>
where
  F: FnMut(i64, &[u8], &mut ChecksumSink<'_>) -> Result<()>,
{
  if spec.version > 0b111 {
    return Err(Error::ChecksumHeader(spec.version));
  }
  encode_row_inner(col_li, Some(spec), out, canonical)
}

/// Shared encoder; the canonicalizer is only invoked when a checksum is set.
fn encode_row_inner<F>(
  col_li: &[RowColumn<'_>],
  checksum: Option<RowChecksumSpec>,
  out: &mut Vec<u8>,
  mut canonical: F,
) -> Result<()>
where
  F: FnMut(i64, &[u8], &mut ChecksumSink<'_>) -> Result<()>,
{
  let mut non_null: SmallVec<[ColumnPair<'_>; COL_INLINE_CNT]> =
    SmallVec::with_capacity(col_li.len());
  let mut null_id: SmallVec<[i64; COL_INLINE_CNT]> = SmallVec::new();
  let mut payload_len = 0_usize;
  let mut max_id = 0_i64;
  let mut non_null_ascending = true;
  let mut null_ascending = true;
  let mut last_non_null = 0_i64;
  let mut last_null = 0_i64;
  for column in col_li {
    validate_id(column.id)?;
    max_id = max_id.max(column.id);
    match column.value {
      Some(value) => {
        payload_len = payload_len
          .checked_add(value.len())
          .ok_or(Error::OffsetOverflow)?;
        if column.id <= last_non_null {
          non_null_ascending = false;
        }
        last_non_null = column.id;
        non_null.push((column.id, value));
      }
      None => {
        if column.id <= last_null {
          null_ascending = false;
        }
        last_null = column.id;
        null_id.push(column.id);
      }
    }
  }
  if non_null.len() > u16::MAX as usize || null_id.len() > u16::MAX as usize {
    return Err(Error::InvalidLength {
      kind: "row column count",
      actual: non_null.len().max(null_id.len()),
    });
  }
  if payload_len > u32::MAX as usize {
    return Err(Error::OffsetOverflow);
  }
  // A list that was already strictly ascending cannot contain a duplicate.
  if !non_null_ascending {
    non_null.sort_unstable_by_key(|(id, _)| *id);
    for pair in non_null.windows(2) {
      if pair[0].0 == pair[1].0 {
        return Err(Error::ColumnOrder(pair[0].0));
      }
    }
  }
  if !null_ascending {
    null_id.sort_unstable();
    for pair in null_id.windows(2) {
      if pair[0] == pair[1] {
        return Err(Error::ColumnOrder(pair[0]));
      }
    }
  }
  if overlap_possible(&non_null, &null_id) {
    let mut non_null_pos = 0_usize;
    let mut null_pos = 0_usize;
    while non_null_pos < non_null.len() && null_pos < null_id.len() {
      let left = non_null[non_null_pos].0;
      let right = null_id[null_pos];
      match left.cmp(&right) {
        Ordering::Equal => return Err(Error::ColumnOrder(left)),
        Ordering::Less => non_null_pos += 1,
        Ordering::Greater => null_pos += 1,
      }
    }
  }

  let big = payload_len > u16::MAX as usize || max_id > SMALL_ID_MAX;
  let id_w = if big { 4 } else { 1 };
  let off_w = if big { 4 } else { 2 };
  let trailer_len = match checksum {
    None => 0,
    Some(spec) if spec.extra.is_some() => 9,
    Some(_) => 5,
  };
  let capacity = 6
    + (non_null.len() + null_id.len()) * id_w
    + non_null.len() * off_w
    + payload_len
    + trailer_len;
  out.clear();
  out.reserve(capacity);

  out.push(ROW_VERSION);
  let mut flag = 0_u8;
  if big {
    flag |= FLAG_BIG;
  }
  if checksum.is_some() {
    flag |= FLAG_CHECKSUM;
  }
  out.push(flag);
  out.extend_from_slice(&(non_null.len() as u16).to_le_bytes());
  out.extend_from_slice(&(null_id.len() as u16).to_le_bytes());

  for &(id, _) in &non_null {
    push_id(out, big, id);
  }
  for &id in &null_id {
    push_id(out, big, id);
  }

  let mut offset = 0_usize;
  for (_, value) in &non_null {
    offset += value.len();
    push_offset(out, big, offset)?;
  }
  for (_, value) in &non_null {
    out.extend_from_slice(value);
  }

  if let Some(spec) = checksum {
    let mut hasher = Hasher::new();
    let mut sink = ChecksumSink(&mut hasher);
    for (id, value) in &non_null {
      canonical(*id, value, &mut sink)?;
    }
    let mut header = spec.version & 0b111;
    if spec.extra.is_some() {
      header |= 0b1000;
    }
    out.push(header);
    out.extend_from_slice(&hasher.finalize().to_le_bytes());
    if let Some(extra) = spec.extra {
      out.extend_from_slice(&extra.to_le_bytes());
    }
  }
  Ok(())
}

/// Whether two individually sorted identifier lists may intersect.
///
/// When both lists are already ascending a cheap range comparison can still
/// prove they are disjoint, letting the dual-pointer pass be skipped.
#[inline]
fn overlap_possible(non_null: &[ColumnPair<'_>], null_id: &[i64]) -> bool {
  match (
    non_null.first(),
    non_null.last(),
    null_id.first(),
    null_id.last(),
  ) {
    (Some(first), Some(last), Some(null_first), Some(null_last)) => {
      first.0 <= *null_last && *null_first <= last.0
    }
    _ => false,
  }
}

/// Rejects identifiers outside the v2 range.
fn validate_id(id: i64) -> Result<()> {
  if id < ID_MIN {
    Err(Error::InvalidColumnId(id))
  } else if id > ID_MAX {
    Err(Error::ColumnIdTooLarge(id, 32))
  } else {
    Ok(())
  }
}

/// Appends one identifier in the width selected by `big`.
fn push_id(out: &mut Vec<u8>, big: bool, id: i64) {
  if big {
    out.extend_from_slice(&(id as u32).to_le_bytes());
  } else {
    out.push(id as u8);
  }
}

/// Appends one cumulative offset in the width selected by `big`.
fn push_offset(out: &mut Vec<u8>, big: bool, offset: usize) -> Result<()> {
  if big {
    let offset = u32::try_from(offset).map_err(|_| Error::OffsetOverflow)?;
    out.extend_from_slice(&offset.to_le_bytes());
  } else {
    let offset = u16::try_from(offset).map_err(|_| Error::OffsetOverflow)?;
    out.extend_from_slice(&offset.to_le_bytes());
  }
  Ok(())
}
