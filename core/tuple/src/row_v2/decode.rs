//! Compact O(1) row parser and column accessors (schema-driven dense and self-contained).

use core::result::Result as CoreResult;

use super::{
  EXT_COL_CNT_SENTINEL, FLAG_BIG_OFF, FLAG_CHECKSUM, FLAG_HAS_NULL, FLAG_MASK, FLAG_SELF_CONTAINED,
  FLAG_SPARSE_IDS, ID_MIN, ROW_VERSION, ROW_VERSION_MASK, RowCell, RowKeyAad, RowSchema, RowV2,
  checksum::verify_checksum_trailer, encode::ColSlotLayout,
};
use crate::error::{Error, Result};

impl<'a> RowV2<'a> {
  /// Splits a persistent self-contained frame and verifies its whole-frame CRC32 bound to `aad`.
  pub fn parse(origin: &'a [u8], aad: RowKeyAad<'_>) -> Result<Self> {
    Self::parse_inner(origin, None, Some(aad))
  }

  /// Splits a plain tail-less self-contained frame.
  pub fn parse_plain(origin: &'a [u8]) -> Result<Self> {
    Self::parse_inner(origin, None, None)
  }

  /// Splits a persistent schema-driven dense frame and verifies whole-frame CRC32 bound to `aad`.
  pub fn parse_dense(origin: &'a [u8], schema: &RowSchema, aad: RowKeyAad<'_>) -> Result<Self> {
    Self::parse_inner(origin, Some(schema), Some(aad))
  }

  /// Splits a plain tail-less schema-driven dense frame.
  pub fn parse_dense_plain(origin: &'a [u8], schema: &RowSchema) -> Result<Self> {
    Self::parse_inner(origin, Some(schema), None)
  }

  /// Returns `true` when `origin` begins with a schema-driven dense Row v2 header byte.
  #[inline]
  pub fn is_dense_frame(origin: &[u8]) -> bool {
    origin.first().is_some_and(|&byte| {
      (byte & ROW_VERSION_MASK) == ROW_VERSION && (byte & FLAG_SELF_CONTAINED) == 0
    })
  }

  /// Parses a persistent frame as schema-driven dense when `FLAG_SELF_CONTAINED` is unset,
  /// or as self-contained otherwise, verifying whole-frame CRC32 against `aad`.
  pub fn parse_auto(
    origin: &'a [u8],
    schema: Option<&RowSchema>,
    aad: RowKeyAad<'_>,
  ) -> Result<Self> {
    let self_contained = origin
      .first()
      .is_some_and(|&byte| (byte & FLAG_SELF_CONTAINED) != 0);
    Self::parse_inner(
      origin,
      (!self_contained).then_some(schema).flatten(),
      Some(aad),
    )
  }

  /// Shared single-pass frame parser and structural validator.
  fn parse_inner(
    origin: &'a [u8],
    schema: Option<&RowSchema>,
    expected_aad: Option<RowKeyAad<'_>>,
  ) -> Result<Self> {
    let expect_checksum = expected_aad.is_some();
    let mut cursor = origin;
    let header_pair = take(&mut cursor, 2, "row header")?;
    let ver_flags = header_pair[0];
    if (ver_flags & ROW_VERSION_MASK) != ROW_VERSION {
      return Err(Error::RowVersion(ver_flags & ROW_VERSION_MASK, ROW_VERSION));
    }
    let flags = ver_flags & !ROW_VERSION_MASK;
    if (flags & !FLAG_MASK) != 0 {
      return Err(Error::RowFlag(flags));
    }
    let with_checksum = (flags & FLAG_CHECKSUM) != 0;
    if with_checksum != expect_checksum {
      return Err(Error::RowFlag(flags));
    }
    let self_contained = (flags & FLAG_SELF_CONTAINED) != 0;
    if schema.is_some() && self_contained {
      return Err(Error::RowFlag(flags));
    }
    if schema.is_none() && !self_contained {
      return Err(Error::RowFlag(flags));
    }
    if !self_contained && (flags & FLAG_SPARSE_IDS) != 0 {
      return Err(Error::RowFlag(flags));
    }

    let col_cnt = if header_pair[1] < EXT_COL_CNT_SENTINEL {
      usize::from(header_pair[1])
    } else {
      let ext = take(&mut cursor, 2, "extended column count")?;
      usize::from(u16::from_le_bytes([ext[0], ext[1]]))
    };

    let has_null = (flags & FLAG_HAS_NULL) != 0;
    let big_off = (flags & FLAG_BIG_OFF) != 0;
    let off_w = if big_off { 4 } else { 2 };
    let null_bitmap = if has_null {
      take(&mut cursor, col_cnt.div_ceil(8), "null bitmap")?
    } else {
      &[]
    };

    let (id_wide, id_raw, fixed_raw, offset_raw, value, trailer_pos) = if let Some(schema) = schema
    {
      let fixed_len = schema.fixed_len_for(col_cnt).ok_or(Error::InvalidLength {
        kind: "row column count",
        actual: col_cnt,
      })?;
      let var_cnt = schema.var_cnt_for(col_cnt).ok_or(Error::InvalidLength {
        kind: "row column count",
        actual: col_cnt,
      })?;
      let fixed_raw = take(&mut cursor, fixed_len, "fixed section")?;
      let offset_raw = take(
        &mut cursor,
        var_cnt.checked_mul(off_w).ok_or(Error::OffsetOverflow)?,
        "offset list",
      )?;
      let (value, trailer_pos) = split_payload_and_trailer(
        origin,
        cursor,
        offset_raw,
        var_cnt,
        big_off,
        expect_checksum,
      )?;
      (false, &[][..], fixed_raw, offset_raw, value, trailer_pos)
    } else {
      let sparse_ids = (flags & FLAG_SPARSE_IDS) != 0;
      let (id_wide, id_raw) = if sparse_ids {
        let mode = take(&mut cursor, 1, "column id width")?[0];
        if mode > 1 {
          return Err(Error::RowFlag(flags));
        }
        let wide = mode == 1;
        let id_len = if wide { 4 } else { 1 };
        let raw = take(
          &mut cursor,
          col_cnt.checked_mul(id_len).ok_or(Error::OffsetOverflow)?,
          "column id list",
        )?;
        (wide, raw)
      } else {
        (false, &[][..])
      };
      let offset_raw = take(
        &mut cursor,
        col_cnt.checked_mul(off_w).ok_or(Error::OffsetOverflow)?,
        "offset list",
      )?;
      let (value, trailer_pos) = split_payload_and_trailer(
        origin,
        cursor,
        offset_raw,
        col_cnt,
        big_off,
        expect_checksum,
      )?;
      (id_wide, id_raw, &[][..], offset_raw, value, trailer_pos)
    };

    let mut row = Self {
      flags,
      col_cnt,
      null_bitmap,
      id_wide,
      id_raw,
      fixed_raw,
      offset_raw,
      value,
      byte_len: origin.len(),
      extra: 0,
    };
    row.validate_structure(schema)?;
    if let (Some(pos), Some(aad)) = (trailer_pos, expected_aad) {
      row.extra = verify_checksum_trailer(origin, pos, aad)?;
    }
    Ok(row)
  }

  /// Validates column ids, NULL bitmap padding bits, and monotonic offsets.
  fn validate_structure(&self, schema: Option<&RowSchema>) -> Result<()> {
    let big_off = (self.flags & FLAG_BIG_OFF) != 0;
    if !self.null_bitmap.is_empty() && !self.col_cnt.is_multiple_of(8) {
      let used_bits = self.col_cnt % 8;
      let unused_mask = !((1_u8 << used_bits) - 1);
      if (self.null_bitmap[self.null_bitmap.len() - 1] & unused_mask) != 0 {
        return Err(Error::InvalidLength {
          kind: "null bitmap padding",
          actual: self.null_bitmap.len(),
        });
      }
    }

    if let Some(schema) = schema {
      let var_cnt = schema
        .var_cnt_for(self.col_cnt)
        .ok_or(Error::InvalidLength {
          kind: "row column count",
          actual: self.col_cnt,
        })?;
      let mut prev_offset = 0_usize;
      for idx in 0..var_cnt {
        let off = offset_at_raw(self.offset_raw, big_off, idx).ok_or(Error::InvalidLength {
          kind: "row offset",
          actual: idx,
        })?;
        if off < prev_offset {
          return Err(Error::InvalidLength {
            kind: "row offset",
            actual: off,
          });
        }
        prev_offset = off;
      }
      if prev_offset != self.value.len() {
        return Err(Error::InvalidLength {
          kind: "row payload",
          actual: self.value.len(),
        });
      }
      return Ok(());
    }

    let sparse_ids = (self.flags & FLAG_SPARSE_IDS) != 0;
    let mut prev_id = 0_i64;
    let mut prev_offset = 0_usize;
    for slot in 0..self.col_cnt {
      if sparse_ids {
        let id = id_from(self.id_raw, self.id_wide, slot);
        if id < ID_MIN {
          return Err(Error::InvalidColumnId(id));
        }
        if slot > 0 && id <= prev_id {
          return Err(Error::ColumnOrder(id));
        }
        prev_id = id;
      }
      let off = offset_at_raw(self.offset_raw, big_off, slot).ok_or(Error::InvalidLength {
        kind: "row offset",
        actual: slot,
      })?;
      if off < prev_offset {
        return Err(Error::InvalidLength {
          kind: "row offset",
          actual: off,
        });
      }
      if self.is_null_slot(slot) && off != prev_offset {
        return Err(Error::InvalidLength {
          kind: "null column length",
          actual: off - prev_offset,
        });
      }
      prev_offset = off;
    }
    if prev_offset != self.value.len() {
      return Err(Error::InvalidLength {
        kind: "row payload",
        actual: self.value.len(),
      });
    }
    Ok(())
  }

  /// Whether slot `slot` is marked SQL `NULL` in the NULL bitmap (`O(1)`).
  #[inline]
  pub fn is_null_slot(&self, slot: usize) -> bool {
    if self.null_bitmap.is_empty() || slot >= self.col_cnt {
      return false;
    }
    let byte = self.null_bitmap[slot >> 3];
    (byte >> (slot & 7)) & 1 != 0
  }

  /// Reads one slot from a schema-driven dense row in strict `O(1)`.
  #[inline]
  pub fn get_slot(&self, schema: &RowSchema, slot: usize) -> Result<RowCell<'a>> {
    if !self.is_schema_dense() {
      return Err(Error::RowFlag(self.flags));
    }
    if slot >= self.col_cnt {
      return Ok(RowCell::Absent);
    }
    if self.is_null_slot(slot) {
      return Ok(RowCell::Null);
    }
    let layout = schema.slot_layout(slot).ok_or(Error::InvalidLength {
      kind: "row slot",
      actual: slot,
    })?;
    match layout {
      ColSlotLayout::Fixed { offset, len } => {
        let end = offset + usize::from(len);
        let slice = self
          .fixed_raw
          .get(offset..end)
          .ok_or(Error::InvalidLength {
            kind: "fixed section",
            actual: end,
          })?;
        Ok(RowCell::Value(slice))
      }
      ColSlotLayout::Var { var_idx } => self.var_value_at(var_idx).map(RowCell::Value),
    }
  }

  /// Visits every requested column in a schema-driven dense row in strict `O(1)` per column.
  pub fn visit_dense_slots<E, F>(
    &self,
    schema: &RowSchema,
    slot_li: &[usize],
    mut visit: F,
  ) -> CoreResult<(), E>
  where
    F: FnMut(usize, RowCell<'a>) -> CoreResult<(), E>,
    E: From<Error>,
  {
    for &slot in slot_li {
      let cell = self.get_slot(schema, slot)?;
      visit(slot, cell)?;
    }
    Ok(())
  }

  /// Visits `id_li` (ascending) on a schema-driven dense row in `O(P)` (`O(1)` per column).
  pub fn visit_dense_col_li<E, F>(
    &self,
    schema: &RowSchema,
    id_li: &[i64],
    mut visit: F,
  ) -> CoreResult<(), E>
  where
    F: FnMut(i64, RowCell<'a>) -> CoreResult<(), E>,
    E: From<Error>,
  {
    for &col_id in id_li {
      let cell = match schema.slot_of(col_id) {
        Some(slot) => self.get_slot(schema, slot)?,
        None => RowCell::Absent,
      };
      visit(col_id, cell)?;
    }
    Ok(())
  }

  #[inline]
  fn var_value_at(&self, index: usize) -> Result<&'a [u8]> {
    let big_off = (self.flags & FLAG_BIG_OFF) != 0;
    let end = offset_at_raw(self.offset_raw, big_off, index).ok_or(Error::InvalidLength {
      kind: "row offset",
      actual: index,
    })?;
    let start = if index == 0 {
      0
    } else {
      offset_at_raw(self.offset_raw, big_off, index - 1).ok_or(Error::InvalidLength {
        kind: "row offset",
        actual: index,
      })?
    };
    self.value.get(start..end).ok_or(Error::InvalidLength {
      kind: "row value",
      actual: end,
    })
  }

  /// Resolves `column_id` inside a self-contained row (`O(1)` for dense `1..=C`, `O(log C)` for sparse).
  #[inline]
  fn self_slot_of(&self, column_id: i64) -> Option<usize> {
    if column_id < ID_MIN {
      return None;
    }
    if (self.flags & FLAG_SPARSE_IDS) == 0 {
      let idx = usize::try_from(column_id - 1).ok()?;
      return (idx < self.col_cnt).then_some(idx);
    }
    index_of(self.id_raw, self.id_wide, column_id)
  }

  /// Returns the value of `column_id` from a self-contained row, or `None` when null or absent.
  pub fn get(&self, column_id: i64) -> Result<Option<&'a [u8]>> {
    if self.is_schema_dense() {
      return Err(Error::RowFlag(self.flags));
    }
    let Some(slot) = self.self_slot_of(column_id) else {
      return Ok(None);
    };
    if self.is_null_slot(slot) {
      return Ok(None);
    }
    self.var_value_at(slot).map(Some)
  }

  /// Whether `column_id` is explicitly stored as SQL `NULL` in a self-contained row.
  pub fn is_null(&self, column_id: i64) -> bool {
    if self.is_schema_dense() {
      return false;
    }
    self
      .self_slot_of(column_id)
      .is_some_and(|slot| self.is_null_slot(slot))
  }

  /// Visits every requested column (`id_li` sorted ascending) in a self-contained row.
  pub fn visit_col_li<E, F>(&self, id_li: &[i64], mut visit: F) -> CoreResult<(), E>
  where
    F: FnMut(i64, RowCell<'a>) -> CoreResult<(), E>,
    E: From<Error>,
  {
    if self.is_schema_dense() {
      return Err(Error::RowFlag(self.flags).into());
    }
    if (self.flags & FLAG_SPARSE_IDS) == 0 {
      for &column_id in id_li {
        let cell = match self.self_slot_of(column_id) {
          Some(slot) if self.is_null_slot(slot) => RowCell::Null,
          Some(slot) => RowCell::Value(self.var_value_at(slot)?),
          None => RowCell::Absent,
        };
        visit(column_id, cell)?;
      }
      return Ok(());
    }
    let mut pos = 0_usize;
    for &column_id in id_li {
      while pos < self.col_cnt && id_from(self.id_raw, self.id_wide, pos) < column_id {
        pos += 1;
      }
      if pos < self.col_cnt && id_from(self.id_raw, self.id_wide, pos) == column_id {
        if self.is_null_slot(pos) {
          visit(column_id, RowCell::Null)?;
        } else {
          visit(column_id, RowCell::Value(self.var_value_at(pos)?))?;
        }
      } else {
        visit(column_id, RowCell::Absent)?;
      }
    }
    Ok(())
  }
}

type PayloadAndTrailer<'a> = (&'a [u8], Option<usize>);

fn split_payload_and_trailer<'a>(
  origin: &'a [u8],
  cursor: &'a [u8],
  offset_raw: &[u8],
  off_cnt: usize,
  big_off: bool,
  expect_checksum: bool,
) -> Result<PayloadAndTrailer<'a>> {
  if expect_checksum {
    let payload_len = if off_cnt == 0 {
      0
    } else {
      offset_at_raw(offset_raw, big_off, off_cnt - 1).ok_or(Error::InvalidLength {
        kind: "row offset",
        actual: off_cnt,
      })?
    };
    if payload_len > cursor.len() {
      return Err(Error::InvalidLength {
        kind: "row payload",
        actual: cursor.len(),
      });
    }
    let trailer_pos = origin.len() - cursor.len() + payload_len;
    Ok((&cursor[..payload_len], Some(trailer_pos)))
  } else {
    if off_cnt != 0 {
      let payload_len =
        offset_at_raw(offset_raw, big_off, off_cnt - 1).ok_or(Error::InvalidLength {
          kind: "row offset",
          actual: off_cnt,
        })?;
      if payload_len != cursor.len() {
        return Err(Error::InvalidLength {
          kind: "row payload",
          actual: cursor.len(),
        });
      }
    } else if !cursor.is_empty() {
      return Err(Error::InvalidLength {
        kind: "row payload",
        actual: cursor.len(),
      });
    }
    Ok((cursor, None))
  }
}

#[inline]
fn id_from(raw: &[u8], wide: bool, index: usize) -> i64 {
  if wide {
    raw
      .as_chunks::<4>()
      .0
      .get(index)
      .map_or(0, |chunk| i64::from(u32::from_le_bytes(*chunk)))
  } else {
    raw.get(index).map_or(0, |byte| i64::from(*byte))
  }
}

#[inline]
fn index_of(raw: &[u8], wide: bool, column_id: i64) -> Option<usize> {
  if wide {
    let target = u32::try_from(column_id).ok()?;
    raw
      .as_chunks::<4>()
      .0
      .binary_search_by_key(&target, |chunk| u32::from_le_bytes(*chunk))
      .ok()
  } else {
    raw.binary_search(&u8::try_from(column_id).ok()?).ok()
  }
}

fn take<'a>(cursor: &mut &'a [u8], len: usize, kind: &'static str) -> Result<&'a [u8]> {
  if cursor.len() < len {
    return Err(Error::UnexpectedEof(kind));
  }
  let (head, tail) = cursor.split_at(len);
  *cursor = tail;
  Ok(head)
}

#[inline]
fn offset_at_raw(raw: &[u8], big: bool, index: usize) -> Option<usize> {
  if big {
    raw
      .as_chunks::<4>()
      .0
      .get(index)
      .map(|chunk| u32::from_le_bytes(*chunk) as usize)
  } else {
    raw
      .as_chunks::<2>()
      .0
      .get(index)
      .map(|chunk| usize::from(u16::from_le_bytes(*chunk)))
  }
}
