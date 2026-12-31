//! Compact O(1) row encoder supporting schema-driven dense fixed/var layout
//! and self-contained layout, with whole-frame AAD-bound CRC32 + 64-bit `xmin` trailer.

use super::{
  CHECKSUM_TRAILER_LEN, EXT_COL_CNT_SENTINEL, FLAG_BIG_OFF, FLAG_CHECKSUM, FLAG_HAS_NULL,
  FLAG_SELF_CONTAINED, FLAG_SPARSE_IDS, ID_MAX, ID_MIN, ROW_VERSION, RowKeyAad, SMALL_ID_MAX,
  checksum::write_checksum_trailer,
};
use crate::error::{Error, Result};

/// Maximum column identifier supported in O(1) dense lookup table on [`RowSchema`].
const DENSE_ID_LOOKUP_CAP: usize = 4096;

/// Static slot layout within a schema-driven dense row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColSlotLayout {
  /// Fixed-width column residing at static byte offset inside the fixed partition.
  Fixed {
    /// Byte offset from the start of the fixed partition.
    offset: usize,
    /// Fixed byte width (`1..=16`).
    len: u8,
  },
  /// Variable-width column indexed in O(1) via the variable offset table.
  Var {
    /// Ordinal index inside the variable offset table.
    var_idx: usize,
  },
}

/// Precomputed schema layout enabling strict O(1) dense row encoding and reading.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowSchema {
  col_id_li: Vec<i64>,
  slot_li: Vec<ColSlotLayout>,
  prefix_fixed_len: Vec<usize>,
  prefix_var_cnt: Vec<usize>,
  slot_by_id: Vec<Option<usize>>,
}

impl RowSchema {
  /// Compiles a schema from `(col_id, fixed_byte_len)` pairs in catalog slot order.
  ///
  /// Column identifiers must be positive, unique, and strictly ascending.
  pub fn from_cols(col_li: &[(i64, Option<u8>)]) -> Result<Self> {
    if col_li.len() > u16::MAX as usize {
      return Err(Error::InvalidLength {
        kind: "row schema column count",
        actual: col_li.len(),
      });
    }
    let mut col_id_li = Vec::with_capacity(col_li.len());
    let mut slot_li = Vec::with_capacity(col_li.len());
    let mut prefix_fixed_len = Vec::with_capacity(col_li.len() + 1);
    let mut prefix_var_cnt = Vec::with_capacity(col_li.len() + 1);
    prefix_fixed_len.push(0);
    prefix_var_cnt.push(0);

    let mut cur_fixed = 0_usize;
    let mut cur_var = 0_usize;
    let mut prev_id = 0_i64;
    let mut max_id = 0_i64;

    for &(id, fixed_opt) in col_li {
      validate_id(id)?;
      if id <= prev_id {
        return Err(Error::ColumnOrder(id));
      }
      prev_id = id;
      max_id = max_id.max(id);
      col_id_li.push(id);
      match fixed_opt {
        Some(len) if len > 0 => {
          slot_li.push(ColSlotLayout::Fixed {
            offset: cur_fixed,
            len,
          });
          cur_fixed = cur_fixed
            .checked_add(usize::from(len))
            .ok_or(Error::OffsetOverflow)?;
        }
        Some(_) => {
          return Err(Error::InvalidLength {
            kind: "fixed column width",
            actual: 0,
          });
        }
        None => {
          slot_li.push(ColSlotLayout::Var { var_idx: cur_var });
          cur_var += 1;
        }
      }
      prefix_fixed_len.push(cur_fixed);
      prefix_var_cnt.push(cur_var);
    }

    let mut slot_by_id = if max_id <= DENSE_ID_LOOKUP_CAP as i64 {
      vec![None; max_id as usize + 1]
    } else {
      Vec::new()
    };
    if !slot_by_id.is_empty() {
      for (slot, &id) in col_id_li.iter().enumerate() {
        if let Some(entry) = slot_by_id.get_mut(id as usize) {
          *entry = Some(slot);
        }
      }
    }

    Ok(Self {
      col_id_li,
      slot_li,
      prefix_fixed_len,
      prefix_var_cnt,
      slot_by_id,
    })
  }

  /// Total number of columns in this schema.
  #[inline]
  pub fn len(&self) -> usize {
    self.col_id_li.len()
  }

  /// Whether the schema defines zero columns.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.col_id_li.is_empty()
  }

  /// Total fixed-partition byte width for the first `stored_col_cnt` columns.
  #[inline]
  pub fn fixed_len_for(&self, stored_col_cnt: usize) -> Option<usize> {
    self.prefix_fixed_len.get(stored_col_cnt).copied()
  }

  /// Number of variable-length columns in the first `stored_col_cnt` columns.
  #[inline]
  pub fn var_cnt_for(&self, stored_col_cnt: usize) -> Option<usize> {
    self.prefix_var_cnt.get(stored_col_cnt).copied()
  }

  /// Resolves `col_id` to its catalog slot index in O(1) when `col_id <= 4096`.
  #[inline]
  pub fn slot_of(&self, col_id: i64) -> Option<usize> {
    if col_id < ID_MIN {
      return None;
    }
    if !self.slot_by_id.is_empty() {
      return self.slot_by_id.get(col_id as usize).copied().flatten();
    }
    self.col_id_li.binary_search(&col_id).ok()
  }

  /// Returns the static slot layout for `slot`.
  #[inline]
  pub fn slot_layout(&self, slot: usize) -> Option<ColSlotLayout> {
    self.slot_li.get(slot).copied()
  }

  /// Returns the column identifier at `slot`.
  #[inline]
  pub fn col_id(&self, slot: usize) -> Option<i64> {
    self.col_id_li.get(slot).copied()
  }
}

/// Exact byte length of the row header prefix (`2` bytes for `< 255` cols, `4` bytes otherwise).
#[inline]
pub const fn base_row_header_len(col_cnt: usize) -> usize {
  if col_cnt < EXT_COL_CNT_SENTINEL as usize {
    2
  } else {
    4
  }
}

/// Exact metadata byte overhead (header + optional NULL bitmap + variable offset table)
/// for a schema-driven dense row (excluding fixed/variable payload bytes and trailer).
#[inline]
pub const fn dense_row_meta_len(
  col_cnt: usize,
  has_null: bool,
  var_cnt: usize,
  big_off: bool,
) -> usize {
  let base = base_row_header_len(col_cnt);
  let bitmap = if has_null { col_cnt.div_ceil(8) } else { 0 };
  let off_w = if big_off { 4 } else { 2 };
  base + bitmap + var_cnt * off_w
}

/// Exact metadata byte overhead for a self-contained row.
#[inline]
pub const fn row_header_len(non_null_cnt: usize, null_cnt: usize, big_off: bool) -> usize {
  let col_cnt = non_null_cnt + null_cnt;
  let base = base_row_header_len(col_cnt);
  let bitmap = if null_cnt > 0 { col_cnt.div_ceil(8) } else { 0 };
  let off_w = if big_off { 4 } else { 2 };
  base + bitmap + col_cnt * off_w
}

/// One field of a self-contained row whose value bytes are already concatenated in a payload.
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

/// Writes the 2-byte (or extended 4-byte) row header into `dst`.
#[inline]
pub(crate) fn write_base_header(dst: &mut [u8], pos: &mut usize, flags: u8, col_cnt: usize) {
  dst[*pos] = ROW_VERSION | flags;
  if col_cnt < EXT_COL_CNT_SENTINEL as usize {
    dst[*pos + 1] = col_cnt as u8;
    *pos += 2;
  } else {
    dst[*pos + 1] = EXT_COL_CNT_SENTINEL;
    let cnt = (col_cnt as u16).to_le_bytes();
    dst[*pos + 2] = cnt[0];
    dst[*pos + 3] = cnt[1];
    *pos += 4;
  }
}

/// Encodes a schema-driven dense row (plain tail-less frame) from concatenated `[fixed | var]` bytes.
pub fn encode_dense_row_layout(
  schema: &RowSchema,
  stored_col_cnt: usize,
  null_bitmap: &[u8],
  var_len_li: &[usize],
  buf: &mut Vec<u8>,
) -> Result<()> {
  encode_dense_inner(
    schema,
    stored_col_cnt,
    (null_bitmap, var_len_li),
    buf,
    0,
    None,
  )
}

/// Encodes a persistent schema-driven dense row with AAD-bound CRC32 and 64-bit `xmin` trailer.
pub fn encode_dense_row_layout_xmin(
  schema: &RowSchema,
  stored_col_cnt: usize,
  null_bitmap: &[u8],
  var_len_li: &[usize],
  buf: &mut Vec<u8>,
  trailer: (u64, RowKeyAad<'_>),
) -> Result<()> {
  encode_dense_inner(
    schema,
    stored_col_cnt,
    (null_bitmap, var_len_li),
    buf,
    0,
    Some(trailer),
  )
}

/// Encodes a persistent schema-driven dense row into `buf` with `reserved_head` leading bytes
/// before `[fixed_section | var_data]`.
pub fn encode_dense_row_layout_xmin_reserved(
  schema: &RowSchema,
  stored_col_cnt: usize,
  cols: (&[u8], &[usize]),
  buf: &mut Vec<u8>,
  reserved_head: usize,
  trailer: (u64, RowKeyAad<'_>),
) -> Result<()> {
  encode_dense_inner(
    schema,
    stored_col_cnt,
    cols,
    buf,
    reserved_head,
    Some(trailer),
  )
}

fn encode_dense_inner(
  schema: &RowSchema,
  stored_col_cnt: usize,
  cols: (&[u8], &[usize]),
  buf: &mut Vec<u8>,
  reserved_head: usize,
  trailer: Option<(u64, RowKeyAad<'_>)>,
) -> Result<()> {
  let (null_bitmap, var_len_li) = cols;
  if reserved_head > buf.len() {
    return Err(Error::InvalidLength {
      kind: "row reserved header",
      actual: reserved_head,
    });
  }
  let fixed_len = schema
    .fixed_len_for(stored_col_cnt)
    .ok_or(Error::InvalidLength {
      kind: "row column count",
      actual: stored_col_cnt,
    })?;
  let var_cnt = schema
    .var_cnt_for(stored_col_cnt)
    .ok_or(Error::InvalidLength {
      kind: "row column count",
      actual: stored_col_cnt,
    })?;
  if var_len_li.len() != var_cnt {
    return Err(Error::InvalidLength {
      kind: "variable column count",
      actual: var_len_li.len(),
    });
  }
  let expect_bitmap_len = stored_col_cnt.div_ceil(8);
  if !null_bitmap.is_empty() && null_bitmap.len() != expect_bitmap_len {
    return Err(Error::InvalidLength {
      kind: "null bitmap",
      actual: null_bitmap.len(),
    });
  }
  let has_null = null_bitmap.iter().any(|&b| b != 0);
  let mut var_payload_len = 0_usize;
  for &vlen in var_len_li {
    var_payload_len = var_payload_len
      .checked_add(vlen)
      .ok_or(Error::OffsetOverflow)?;
  }
  if var_payload_len > u32::MAX as usize {
    return Err(Error::OffsetOverflow);
  }
  let body_len = fixed_len
    .checked_add(var_payload_len)
    .ok_or(Error::OffsetOverflow)?;
  let actual_body_len = buf.len() - reserved_head;
  if actual_body_len != body_len {
    return Err(Error::InvalidLength {
      kind: "row payload",
      actual: actual_body_len,
    });
  }

  let big_off = var_payload_len > u16::MAX as usize;
  let off_w = if big_off { 4 } else { 2 };
  let base_len = base_row_header_len(stored_col_cnt);
  let bitmap_len = if has_null { expect_bitmap_len } else { 0 };
  let front_len = base_len + bitmap_len;
  let var_off_len = var_cnt * off_w;
  let trailer_len = if trailer.is_some() {
    CHECKSUM_TRAILER_LEN
  } else {
    0
  };
  let trailer_pos = front_len + fixed_len + var_off_len + var_payload_len;
  let total_len = trailer_pos + trailer_len;

  // Arrange: [front | fixed | var_off_table | var_payload | trailer]
  let old_var_start = reserved_head + fixed_len;
  let new_fixed_start = front_len;
  let new_var_off_start = front_len + fixed_len;
  let new_var_start = new_var_off_start + var_off_len;

  if total_len > buf.len() {
    buf.resize(total_len, 0);
  }
  if var_payload_len > 0 && new_var_start > old_var_start {
    buf.copy_within(
      old_var_start..old_var_start + var_payload_len,
      new_var_start,
    );
  }
  if fixed_len > 0 && new_fixed_start != reserved_head {
    buf.copy_within(reserved_head..reserved_head + fixed_len, new_fixed_start);
  }
  if var_payload_len > 0 && new_var_start < old_var_start {
    buf.copy_within(
      old_var_start..old_var_start + var_payload_len,
      new_var_start,
    );
  }
  if total_len < buf.len() {
    buf.truncate(total_len);
  }

  let mut flags = 0_u8;
  if has_null {
    flags |= FLAG_HAS_NULL;
  }
  if big_off {
    flags |= FLAG_BIG_OFF;
  }
  if trailer.is_some() {
    flags |= FLAG_CHECKSUM;
  }

  let mut pos = 0_usize;
  write_base_header(buf, &mut pos, flags, stored_col_cnt);
  if has_null {
    buf[pos..pos + bitmap_len].copy_from_slice(&null_bitmap[..bitmap_len]);
    pos += bitmap_len;
  }
  let _ = pos;

  let mut off_pos = new_var_off_start;
  let mut acc = 0_usize;
  for &vlen in var_len_li {
    acc += vlen;
    write_offset(buf, &mut off_pos, big_off, acc);
  }
  if let Some((xmin, aad)) = trailer {
    write_checksum_trailer(buf, trailer_pos, xmin, aad)?;
  }
  Ok(())
}

/// Prepends the plain tail-less self-contained layout to an already encoded payload.
pub fn encode_row_layout(field_li: &[RowFieldLen], payload: &mut Vec<u8>) -> Result<()> {
  encode_layout_reserved_inner(field_li, payload, 0, None)
}

/// Writes the plain tail-less self-contained layout with `reserved_head` leading bytes.
pub fn encode_row_layout_reserved(
  field_li: &[RowFieldLen],
  buf: &mut Vec<u8>,
  reserved_head: usize,
) -> Result<()> {
  encode_layout_reserved_inner(field_li, buf, reserved_head, None)
}

/// Prepends the self-contained layout and appends the 13-byte AAD-bound CRC32 + `xmin` trailer.
pub fn encode_row_layout_xmin(
  field_li: &[RowFieldLen],
  payload: &mut Vec<u8>,
  xmin: u64,
  aad: RowKeyAad<'_>,
) -> Result<()> {
  encode_layout_reserved_inner(field_li, payload, 0, Some((xmin, aad)))
}

/// Writes the self-contained layout and 13-byte trailer with `reserved_head` leading bytes.
pub fn encode_row_layout_xmin_reserved(
  field_li: &[RowFieldLen],
  buf: &mut Vec<u8>,
  reserved_head: usize,
  xmin: u64,
  aad: RowKeyAad<'_>,
) -> Result<()> {
  encode_layout_reserved_inner(field_li, buf, reserved_head, Some((xmin, aad)))
}

fn encode_layout_reserved_inner(
  field_li: &[RowFieldLen],
  buf: &mut Vec<u8>,
  reserved_head: usize,
  trailer: Option<(u64, RowKeyAad<'_>)>,
) -> Result<()> {
  if reserved_head > buf.len() {
    return Err(Error::InvalidLength {
      kind: "row reserved header",
      actual: reserved_head,
    });
  }
  if field_li.len() > u16::MAX as usize {
    return Err(Error::InvalidLength {
      kind: "row column count",
      actual: field_li.len(),
    });
  }
  let mut payload_len = 0_usize;
  let mut max_id = 0_i64;
  let mut has_null = false;
  let mut dense_ids = true;
  let mut last_id = 0_i64;
  for (idx, field) in field_li.iter().enumerate() {
    validate_id(field.id)?;
    if field.id <= last_id {
      return Err(Error::ColumnOrder(field.id));
    }
    if field.id != (idx + 1) as i64 {
      dense_ids = false;
    }
    last_id = field.id;
    max_id = max_id.max(field.id);
    match field.len {
      Some(len) => payload_len = payload_len.checked_add(len).ok_or(Error::OffsetOverflow)?,
      None => has_null = true,
    }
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

  let col_cnt = field_li.len();
  let big_off = payload_len > u16::MAX as usize;
  let sparse_ids = !dense_ids;
  let id_wide = max_id > SMALL_ID_MAX;
  let id_section_len = if sparse_ids {
    1 + col_cnt * if id_wide { 4 } else { 1 }
  } else {
    0
  };
  let bitmap_len = if has_null { col_cnt.div_ceil(8) } else { 0 };
  let off_len = col_cnt * if big_off { 4 } else { 2 };
  let header_len = base_row_header_len(col_cnt) + bitmap_len + id_section_len + off_len;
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

  let mut flags = FLAG_SELF_CONTAINED;
  if has_null {
    flags |= FLAG_HAS_NULL;
  }
  if big_off {
    flags |= FLAG_BIG_OFF;
  }
  if trailer.is_some() {
    flags |= FLAG_CHECKSUM;
  }
  if sparse_ids {
    flags |= FLAG_SPARSE_IDS;
  }

  let head = &mut buf[..header_len];
  head.fill(0);
  let mut pos = 0_usize;
  write_base_header(head, &mut pos, flags, col_cnt);
  if has_null {
    for (slot, field) in field_li.iter().enumerate() {
      if field.len.is_none() {
        head[pos + (slot >> 3)] |= 1_u8 << (slot & 7);
      }
    }
    pos += bitmap_len;
  }
  if sparse_ids {
    head[pos] = u8::from(id_wide);
    pos += 1;
    for field in field_li {
      write_id(head, &mut pos, id_wide, field.id);
    }
  }
  let mut offset = 0_usize;
  for field in field_li {
    if let Some(len) = field.len {
      offset += len;
    }
    write_offset(head, &mut pos, big_off, offset);
  }
  if let Some((xmin, aad)) = trailer {
    write_checksum_trailer(buf, trailer_pos, xmin, aad)?;
  }
  Ok(())
}

/// Rejects identifiers outside the row range.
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
fn write_id(head: &mut [u8], pos: &mut usize, wide: bool, id: i64) {
  if wide {
    let bytes = (id as u32).to_le_bytes();
    head[*pos..*pos + 4].copy_from_slice(&bytes);
    *pos += 4;
  } else {
    head[*pos] = id as u8;
    *pos += 1;
  }
}

/// Writes one cumulative offset directly into the pre-sized header slice.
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
