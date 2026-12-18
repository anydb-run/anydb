//! Row v2 encoder with optional CRC32 trailer.

use core::cmp::Ordering;

use anydb_base::Crc32;
use smallvec::SmallVec;
use zerocopy::IntoBytes;

use super::{
  COL_INLINE_CNT, ChecksumSink, ColumnPair, FLAG_BIG, FLAG_CHECKSUM, ID_MAX, ID_MIN, ROW_VERSION,
  RowChecksumSpec, RowColumn, RowV2ChecksumTrailer, RowV2ChecksumTrailerExtra, RowV2Header,
  SMALL_ID_MAX,
};
use crate::{
  error::{Error, Result},
  key_codec::TupleBuf,
};

/// One field of a row whose value bytes are already concatenated in a payload.
///
/// [`encode_row_layout`] writes the v2 header, identifier and offset lists in
/// front of the caller-owned payload, so a hot write path can encode every
/// value once straight into its final buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowFieldLen {
  /// Column identifier, at least one.
  pub id: i64,
  /// Value width, or `None` for SQL `NULL`.
  pub len: Option<usize>,
}

impl RowFieldLen {
  /// Builds one field entry.
  #[inline]
  pub const fn new(id: i64, len: Option<usize>) -> Self {
    Self { id, len }
  }
}

/// Encodes a row without a checksum trailer.
pub fn encode_row(col_li: &[RowColumn<'_>]) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  encode_row_into(col_li, &mut out)?;
  Ok(out)
}

/// Encodes a row without a checksum trailer into a caller-owned buffer.
///
/// The buffer is cleared first, so a hot loop can encode consecutive rows
/// without allocating a fresh vector per row.
pub fn encode_row_into(col_li: &[RowColumn<'_>], out: &mut Vec<u8>) -> Result<()> {
  encode_row_inner(col_li, None, out, |_, _, _| Ok(()))
}

/// Prepends the v2 layout to an already encoded value payload.
///
/// `field_li` must list the columns in ascending identifier order, and
/// `payload` must hold exactly the concatenated values of the non-null fields
/// in that same order. The payload is shifted in place behind the header, so
/// the hot write path allocates one buffer and copies every value once.
pub fn encode_row_layout(field_li: &[RowFieldLen], payload: &mut Vec<u8>) -> Result<()> {
  let mut payload_len = 0_usize;
  let mut max_id = 0_i64;
  let mut non_null_cnt = 0_usize;
  let mut null_cnt = 0_usize;
  let mut last_id = 0_i64;
  for field in field_li {
    validate_id(field.id)?;
    if field.id <= last_id {
      return Err(Error::ColumnOrder(field.id));
    }
    last_id = field.id;
    max_id = max_id.max(field.id);
    match field.len {
      Some(len) => {
        payload_len = payload_len.checked_add(len).ok_or(Error::OffsetOverflow)?;
        non_null_cnt += 1;
      }
      None => null_cnt += 1,
    }
  }
  if non_null_cnt > u16::MAX as usize || null_cnt > u16::MAX as usize {
    return Err(Error::InvalidLength {
      kind: "row column count",
      actual: non_null_cnt.max(null_cnt),
    });
  }
  if payload_len != payload.len() {
    return Err(Error::InvalidLength {
      kind: "row payload",
      actual: payload.len(),
    });
  }
  if payload_len > u32::MAX as usize {
    return Err(Error::OffsetOverflow);
  }
  let big = payload_len > u16::MAX as usize || max_id > SMALL_ID_MAX;
  let id_w = if big { 4 } else { 1 };
  let off_w = if big { 4 } else { 2 };
  let header_len = 6 + (non_null_cnt + null_cnt) * id_w + non_null_cnt * off_w;
  payload.resize(header_len + payload_len, 0);
  payload.copy_within(0..payload_len, header_len);

  let mut head: SmallVec<[u8; 64]> = SmallVec::with_capacity(header_len);
  let header = RowV2Header {
    version: ROW_VERSION,
    flag: if big { FLAG_BIG } else { 0 },
    non_null_cnt: (non_null_cnt as u16).into(),
    null_cnt: (null_cnt as u16).into(),
  };
  head.extend_from_slice(header.as_bytes());
  for field in field_li.iter().filter(|field| field.len.is_some()) {
    push_id(&mut head, big, field.id);
  }
  for field in field_li.iter().filter(|field| field.len.is_none()) {
    push_id(&mut head, big, field.id);
  }
  let mut offset = 0_usize;
  for field in field_li.iter().filter(|field| field.len.is_some()) {
    offset += field.len.unwrap_or(0);
    push_offset(&mut head, big, offset);
  }
  payload[..header_len].copy_from_slice(&head);
  Ok(())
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
  encode_row_with_checksum_into(col_li, spec, &mut out, canonical)?;
  Ok(out)
}

/// Encodes a row with a streaming CRC32 callback into a reusable buffer.
pub(crate) fn encode_row_with_checksum_into<F>(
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

  let mut flag = 0_u8;
  if big {
    flag |= FLAG_BIG;
  }
  if checksum.is_some() {
    flag |= FLAG_CHECKSUM;
  }
  let header = RowV2Header {
    version: ROW_VERSION,
    flag,
    non_null_cnt: (non_null.len() as u16).into(),
    null_cnt: (null_id.len() as u16).into(),
  };
  out.extend_from_slice(header.as_bytes());

  for &(id, _) in &non_null {
    push_id(out, big, id);
  }
  for &id in &null_id {
    push_id(out, big, id);
  }

  let mut offset = 0_usize;
  for (_, value) in &non_null {
    offset += value.len();
    push_offset(out, big, offset);
  }
  for (_, value) in &non_null {
    out.extend_from_slice(value);
  }

  if let Some(spec) = checksum {
    let mut hasher = Crc32::new();
    let mut sink = ChecksumSink(&mut hasher);
    for (id, value) in &non_null {
      canonical(*id, value, &mut sink)?;
    }
    let mut header = spec.version & 0b111;
    if spec.extra.is_some() {
      header |= 0b1000;
    }
    let crc = hasher.finalize();
    match spec.extra {
      Some(extra) => {
        let trailer = RowV2ChecksumTrailerExtra {
          header,
          crc: crc.into(),
          extra: extra.into(),
        };
        out.extend_from_slice(trailer.as_bytes());
      }
      None => {
        let trailer = RowV2ChecksumTrailer {
          header,
          crc: crc.into(),
        };
        out.extend_from_slice(trailer.as_bytes());
      }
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
fn push_id<B: TupleBuf>(out: &mut B, big: bool, id: i64) {
  if big {
    out.extend_from_slice(&(id as u32).to_le_bytes());
  } else {
    out.push(id as u8);
  }
}

/// Appends one cumulative offset in the width selected by `big`.
///
/// `big` is set exactly when `payload_len` exceeds `u16::MAX`, and every
/// offset is at most `payload_len`, so the chosen width always fits and no
/// fallible narrowing remains on the encoding path.
#[inline]
fn push_offset<B: TupleBuf>(out: &mut B, big: bool, offset: usize) {
  if big {
    out.extend_from_slice(&(offset as u32).to_le_bytes());
  } else {
    out.extend_from_slice(&(offset as u16).to_le_bytes());
  }
}
