//! Row v2 encoder with whole-frame AAD-bound CRC32 trailer.

use zerocopy::IntoBytes;

use super::{
  CHECKSUM_TRAILER_LEN, FLAG_BIG, FLAG_CHECKSUM, ID_MAX, ID_MIN, ROW_VERSION, RowKeyAad,
  RowV2Header, SMALL_ID_MAX, checksum::write_checksum_trailer,
};
use crate::error::{Error, Result};

/// Exact byte width of a Row v2 header, identifier lists and offset table.
#[inline]
pub const fn row_header_len(non_null_cnt: usize, null_cnt: usize, big: bool) -> usize {
  let id_w = if big { 4 } else { 1 };
  let off_w = if big { 4 } else { 2 };
  6 + (non_null_cnt + null_cnt) * id_w + non_null_cnt * off_w
}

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
  encode_layout_reserved_inner(field_li, payload, 0, None)
}

/// Writes the plain tail-less v2 layout into a buffer that reserved `reserved_head` leading bytes.
pub fn encode_row_layout_reserved(
  field_li: &[RowFieldLen],
  buf: &mut Vec<u8>,
  reserved_head: usize,
) -> Result<()> {
  encode_layout_reserved_inner(field_li, buf, reserved_head, None)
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
  encode_layout_reserved_inner(field_li, payload, 0, Some((xmin, aad)))
}

/// Writes the v2 layout and nine-byte trailer into a buffer that reserved `reserved_head` leading bytes.
///
/// When `reserved_head` equals the exact final header length, the payload is
/// never shifted and the header is written directly in place.
pub fn encode_row_layout_xmin_reserved(
  field_li: &[RowFieldLen],
  buf: &mut Vec<u8>,
  reserved_head: usize,
  xmin: u32,
  aad: RowKeyAad<'_>,
) -> Result<()> {
  encode_layout_reserved_inner(field_li, buf, reserved_head, Some((xmin, aad)))
}

/// Shared single-buffer layout builder with pre-reserved header space and an optional persistent trailer.
fn encode_layout_reserved_inner(
  field_li: &[RowFieldLen],
  buf: &mut Vec<u8>,
  reserved_head: usize,
  trailer: Option<(u32, RowKeyAad<'_>)>,
) -> Result<()> {
  if reserved_head > buf.len() {
    return Err(Error::InvalidLength {
      kind: "row reserved header",
      actual: reserved_head,
    });
  }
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
  let actual_payload_len = buf.len() - reserved_head;
  if payload_len != actual_payload_len {
    return Err(Error::InvalidLength {
      kind: "row payload",
      actual: actual_payload_len,
    });
  }
  if payload_len > u32::MAX as usize {
    return Err(Error::OffsetOverflow);
  }
  let big = payload_len > u16::MAX as usize || max_id > SMALL_ID_MAX;
  let header_len = row_header_len(non_null_cnt, null_cnt, big);
  let trailer_len = if trailer.is_some() {
    CHECKSUM_TRAILER_LEN
  } else {
    0
  };
  let trailer_pos = header_len + payload_len;
  let total_len = trailer_pos + trailer_len;
  if header_len == reserved_head {
    buf.resize(total_len, 0);
  } else if header_len > reserved_head {
    buf.resize(total_len, 0);
    if payload_len > 0 {
      buf.copy_within(reserved_head..reserved_head + payload_len, header_len);
    }
  } else {
    if payload_len > 0 {
      buf.copy_within(reserved_head..reserved_head + payload_len, header_len);
    }
    buf.resize(total_len, 0);
  }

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
  let head = &mut buf[..header_len];
  let header_bytes = header.as_bytes();
  let mut pos = header_bytes.len();
  head[..pos].copy_from_slice(header_bytes);
  for field in field_li.iter().filter(|field| field.len.is_some()) {
    write_id(head, &mut pos, big, field.id);
  }
  for field in field_li.iter().filter(|field| field.len.is_none()) {
    write_id(head, &mut pos, big, field.id);
  }
  let mut offset = 0_usize;
  for field in field_li {
    if let Some(len) = field.len {
      offset += len;
      write_offset(head, &mut pos, big, offset);
    }
  }
  if let Some((xmin, aad)) = trailer {
    write_checksum_trailer(buf, trailer_pos, xmin, aad)?;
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

/// Writes one identifier directly into the pre-sized header slice.
#[inline]
fn write_id(head: &mut [u8], pos: &mut usize, big: bool, id: i64) {
  if big {
    let bytes = (id as u32).to_le_bytes();
    head[*pos..*pos + 4].copy_from_slice(&bytes);
    *pos += 4;
  } else {
    head[*pos] = id as u8;
    *pos += 1;
  }
}

/// Writes one cumulative offset directly into the pre-sized header slice.
///
/// `big` is set exactly when `payload_len` exceeds `u16::MAX`, and every
/// offset is at most `payload_len`, so the chosen width always fits.
#[inline]
fn write_offset(head: &mut [u8], pos: &mut usize, big: bool, offset: usize) {
  if big {
    let bytes = (offset as u32).to_le_bytes();
    head[*pos..*pos + 4].copy_from_slice(&bytes);
    *pos += 4;
  } else {
    let bytes = (offset as u16).to_le_bytes();
    head[*pos..*pos + 2].copy_from_slice(&bytes);
    *pos += 2;
  }
}
