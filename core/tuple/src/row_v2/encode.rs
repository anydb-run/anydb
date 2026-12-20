//! Row v2 encoder with whole-frame AAD-bound CRC32 trailer.

use smallvec::SmallVec;
use zerocopy::IntoBytes;

use super::{
  CHECKSUM_TRAILER_LEN, FLAG_BIG, FLAG_CHECKSUM, ID_MAX, ID_MIN, ROW_VERSION, RowKeyAad,
  RowV2Header, SMALL_ID_MAX, checksum::write_checksum_trailer,
};
use crate::{
  error::{Error, Result},
  key_codec::TupleBuf,
};

/// One field of a row whose value bytes are already concatenated in a payload.
///
/// [`encode_row_layout`] and [`encode_row_layout_xmin`] write the v2 header,
/// identifier and offset lists in front of the caller-owned payload, so a hot
/// write path can encode every value once straight into its final buffer.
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

/// Prepends the plain tail-less v2 layout to an already encoded value payload.
///
/// Reserved for canonical temporary comparisons; persistent rows must use
/// [`encode_row_layout_xmin`].
pub fn encode_row_layout(field_li: &[RowFieldLen], payload: &mut Vec<u8>) -> Result<()> {
  encode_layout_inner(field_li, payload, None)
}

/// Prepends the v2 layout and appends the authenticated nine-byte trailer bound to `aad`.
///
/// `field_li` must list the columns in ascending identifier order, and
/// `payload` must hold exactly the concatenated values of the non-null fields
/// in that same order.
pub fn encode_row_layout_xmin(
  field_li: &[RowFieldLen],
  payload: &mut Vec<u8>,
  xmin: u32,
  aad: RowKeyAad<'_>,
) -> Result<()> {
  encode_layout_inner(field_li, payload, Some((xmin, aad)))
}

/// Shared single-buffer layout builder with an optional persistent trailer.
fn encode_layout_inner(
  field_li: &[RowFieldLen],
  payload: &mut Vec<u8>,
  trailer: Option<(u32, RowKeyAad<'_>)>,
) -> Result<()> {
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
  let trailer_len = if trailer.is_some() {
    CHECKSUM_TRAILER_LEN
  } else {
    0
  };
  let trailer_pos = header_len + payload_len;
  payload.resize(trailer_pos + trailer_len, 0);
  if payload_len > 0 {
    payload.copy_within(0..payload_len, header_len);
  }

  let mut head: SmallVec<[u8; 64]> = SmallVec::with_capacity(header_len);
  let mut flag = 0_u8;
  if big {
    flag |= FLAG_BIG;
  }
  if trailer.is_some() {
    flag |= FLAG_CHECKSUM;
  }
  let header = RowV2Header {
    version: ROW_VERSION,
    flag,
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
  for field in field_li {
    if let Some(len) = field.len {
      offset += len;
      push_offset(&mut head, big, offset);
    }
  }
  payload[..header_len].copy_from_slice(&head);
  if let Some((xmin, aad)) = trailer {
    write_checksum_trailer(payload, trailer_pos, xmin, aad)?;
  }
  Ok(())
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
