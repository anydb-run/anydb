//! Row v2 parser and column accessors.

use core::cmp::Ordering;

use super::{
  FLAG_BIG, FLAG_CHECKSUM, FLAG_MASK, ID_MAX, ID_MIN, ROW_VERSION, RowCell, RowChecksum, RowV2,
  SMALL_ID_MAX, checksum::parse_checksum,
};
use crate::error::{Error, Result};

impl<'a> RowV2<'a> {
  /// Splits the header in constant time.
  ///
  /// Structural order, offset monotonicity and identifier disjointness are not
  /// checked here so point lookups stay `O(1)`; call [`Self::validate`] when a
  /// row crosses a trust boundary.
  pub fn parse(origin: &'a [u8]) -> Result<Self> {
    let mut cursor = origin;
    let version = take(&mut cursor, 1, "row version")?[0];
    if version != ROW_VERSION {
      return Err(Error::RowVersion(version, ROW_VERSION));
    }
    let flag = take(&mut cursor, 1, "row flag")?[0];
    if flag & !FLAG_MASK != 0 {
      return Err(Error::RowFlag(flag));
    }
    let big = flag & FLAG_BIG != 0;
    let with_checksum = flag & FLAG_CHECKSUM != 0;
    let non_null_cnt = read_u16(take(&mut cursor, 2, "non-null count")?)? as usize;
    let null_cnt = read_u16(take(&mut cursor, 2, "null count")?)? as usize;
    let id_len = if big { 4 } else { 1 };
    let non_null_id = take(
      &mut cursor,
      non_null_cnt
        .checked_mul(id_len)
        .ok_or(Error::InvalidLength {
          kind: "non-null id list",
          actual: non_null_cnt,
        })?,
      "non-null id list",
    )?;
    let null_id = take(
      &mut cursor,
      null_cnt.checked_mul(id_len).ok_or(Error::InvalidLength {
        kind: "null id list",
        actual: null_cnt,
      })?,
      "null id list",
    )?;
    let offset_len = if big { 4 } else { 2 };
    let offset_raw = take(
      &mut cursor,
      non_null_cnt
        .checked_mul(offset_len)
        .ok_or(Error::InvalidLength {
          kind: "offset list",
          actual: non_null_cnt,
        })?,
      "offset list",
    )?;

    let (value, checksum) = if with_checksum {
      let payload_len = if non_null_cnt == 0 {
        0
      } else {
        offset_at_raw(offset_raw, big, non_null_cnt - 1).ok_or(Error::InvalidLength {
          kind: "row offset",
          actual: non_null_cnt,
        })?
      };
      if payload_len > cursor.len() {
        return Err(Error::InvalidLength {
          kind: "row payload",
          actual: cursor.len(),
        });
      }
      let trailer = &cursor[payload_len..];
      let checksum = parse_checksum(trailer)?;
      (&cursor[..payload_len], Some(checksum))
    } else {
      if non_null_cnt != 0 {
        let payload_len =
          offset_at_raw(offset_raw, big, non_null_cnt - 1).ok_or(Error::InvalidLength {
            kind: "row offset",
            actual: non_null_cnt,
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
      (cursor, None)
    };

    Ok(Self {
      big,
      non_null_cnt,
      non_null_id,
      null_id,
      offset_raw,
      value,
      checksum,
    })
  }

  /// Whether the row uses the big layout.
  #[inline]
  pub const fn is_big(&self) -> bool {
    self.big
  }

  /// Checksum trailer, when present.
  #[inline]
  pub const fn checksum(&self) -> Option<RowChecksum> {
    self.checksum
  }

  /// Number of explicitly null columns.
  #[inline]
  fn null_cnt(&self) -> usize {
    self.null_id.len() / if self.big { 4 } else { 1 }
  }

  /// Reads one non-null identifier.
  #[inline]
  pub(super) fn id_at(&self, index: usize) -> i64 {
    id_from(self.non_null_id, self.big, index)
  }

  /// Reads one null identifier.
  #[inline]
  fn null_id_at(&self, index: usize) -> i64 {
    id_from(self.null_id, self.big, index)
  }

  /// Reads one cumulative offset, or `None` when the list is truncated.
  #[inline]
  fn offset_at(&self, index: usize) -> Option<usize> {
    offset_at_raw(self.offset_raw, self.big, index)
  }

  /// Extracts the value at non-null slot `index`.
  pub(super) fn value_at(&self, index: usize) -> Result<&'a [u8]> {
    let end = self.offset_at(index).ok_or(Error::InvalidLength {
      kind: "row offset",
      actual: index,
    })?;
    let start = if index == 0 {
      0
    } else {
      self.offset_at(index - 1).ok_or(Error::InvalidLength {
        kind: "row offset",
        actual: index,
      })?
    };
    self.value.get(start..end).ok_or(Error::InvalidLength {
      kind: "row value",
      actual: end,
    })
  }

  /// Binary-searches the sorted non-null identifier list.
  #[inline]
  fn search_id(&self, column_id: i64) -> Option<usize> {
    index_of(self.non_null_id, self.big, column_id)
  }

  /// Returns the value of `column_id`, or `None` when it is null or absent.
  ///
  /// The non-null identifier list is sorted, so this is `O(log C)` and never
  /// decodes the other columns.
  pub fn get(&self, column_id: i64) -> Result<Option<&'a [u8]>> {
    if column_id < ID_MIN || column_id > self.id_upper() {
      return Ok(None);
    }
    match self.search_id(column_id) {
      Some(index) => self.value_at(index).map(Some),
      None => Ok(None),
    }
  }

  /// Returns `column_id`'s value, or `default` when the column is absent.
  ///
  /// An explicit SQL `NULL` always stays `None`; only a column missing from
  /// both identifier lists (an added column) yields `default`.
  pub fn get_or_default(
    &self,
    column_id: i64,
    default: Option<&'a [u8]>,
  ) -> Result<Option<&'a [u8]>> {
    match self.get(column_id)? {
      Some(value) => Ok(Some(value)),
      None if self.is_null(column_id) => Ok(None),
      None => Ok(default),
    }
  }

  /// Projects sorted identifiers without decoding unrelated columns.
  ///
  /// `column_id_li` must be strictly ascending and start at one; both
  /// identifier lists are walked by dual pointers, so the cost is `O(C + K)`.
  /// The output distinguishes an explicit SQL `NULL` from a column absent from
  /// the row, so the caller can fill per-column schema defaults.
  pub fn project_into(&self, column_id_li: &[i64], out: &mut Vec<RowCell<'a>>) -> Result<()> {
    out.clear();
    out.reserve(column_id_li.len());
    let null_cnt = self.null_cnt();
    let big = self.big;
    let mut next_non_null = 0_usize;
    let mut next_null = 0_usize;
    let mut previous = 0_i64;
    for (position, &column_id) in column_id_li.iter().enumerate() {
      if column_id < ID_MIN {
        return Err(Error::InvalidColumnId(column_id));
      }
      if position > 0 && column_id <= previous {
        return Err(Error::ColumnOrder(column_id));
      }
      previous = column_id;
      while next_non_null < self.non_null_cnt
        && id_from(self.non_null_id, big, next_non_null) < column_id
      {
        next_non_null += 1;
      }
      while next_null < null_cnt && id_from(self.null_id, big, next_null) < column_id {
        next_null += 1;
      }
      if next_non_null < self.non_null_cnt
        && id_from(self.non_null_id, big, next_non_null) == column_id
      {
        out.push(RowCell::Value(self.value_at(next_non_null)?));
      } else if next_null < null_cnt && id_from(self.null_id, big, next_null) == column_id {
        out.push(RowCell::Null);
      } else {
        out.push(RowCell::Absent);
      }
    }
    Ok(())
  }

  /// Whether `column_id` is explicitly null in this row.
  pub fn is_null(&self, column_id: i64) -> bool {
    if column_id < ID_MIN || column_id > self.id_upper() {
      return false;
    }
    index_of(self.null_id, self.big, column_id).is_some()
  }

  /// Fully validates identifier ordering, offset monotonicity and identifier
  /// disjointness in one `O(C)` scan.
  pub fn validate(&self) -> Result<()> {
    self.validate_id_list(self.non_null_id)?;
    self.validate_id_list(self.null_id)?;
    let mut previous = 0_usize;
    for index in 0..self.non_null_cnt {
      let offset = self.offset_at(index).ok_or(Error::InvalidLength {
        kind: "row offset",
        actual: index,
      })?;
      if offset < previous || offset > self.value.len() {
        return Err(Error::InvalidLength {
          kind: "row offset",
          actual: offset,
        });
      }
      previous = offset;
    }
    if self.non_null_cnt != 0 && previous != self.value.len() {
      return Err(Error::InvalidLength {
        kind: "row payload",
        actual: previous,
      });
    }
    let null_cnt = self.null_cnt();
    let mut non_null_pos = 0_usize;
    let mut null_pos = 0_usize;
    while non_null_pos < self.non_null_cnt && null_pos < null_cnt {
      let left = self.id_at(non_null_pos);
      let right = self.null_id_at(null_pos);
      match left.cmp(&right) {
        Ordering::Equal => return Err(Error::ColumnOrder(left)),
        Ordering::Less => non_null_pos += 1,
        Ordering::Greater => null_pos += 1,
      }
    }
    Ok(())
  }

  /// Validates one raw identifier list as non-zero and strictly ascending.
  fn validate_id_list(&self, raw: &[u8]) -> Result<()> {
    let mut previous = 0_i64;
    let mut check = |id: i64, first: bool| -> Result<()> {
      if id < ID_MIN {
        return Err(Error::InvalidColumnId(id));
      }
      if !first && id <= previous {
        return Err(Error::ColumnOrder(id));
      }
      previous = id;
      Ok(())
    };
    if self.big {
      let (chunk_li, _) = raw.as_chunks::<4>();
      for (index, chunk) in chunk_li.iter().enumerate() {
        check(i64::from(u32::from_le_bytes(*chunk)), index == 0)?;
      }
    } else {
      for (index, byte) in raw.iter().enumerate() {
        check(i64::from(*byte), index == 0)?;
      }
    }
    Ok(())
  }

  /// Largest identifier this layout can address.
  #[inline]
  const fn id_upper(&self) -> i64 {
    if self.big { ID_MAX } else { SMALL_ID_MAX }
  }
}

/// Reads one identifier from a raw little-endian list.
#[inline]
fn id_from(raw: &[u8], big: bool, index: usize) -> i64 {
  if big {
    raw
      .as_chunks::<4>()
      .0
      .get(index)
      .map_or(0, |chunk| i64::from(u32::from_le_bytes(*chunk)))
  } else {
    raw.get(index).map_or(0, |byte| i64::from(*byte))
  }
}

/// Binary-searches one sorted raw identifier list without per-element width
/// branches.
#[inline]
fn index_of(raw: &[u8], big: bool, column_id: i64) -> Option<usize> {
  if big {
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

/// Reads a little-endian `u16`.
fn read_u16(raw: &[u8]) -> Result<u16> {
  let chunk = raw.get(..2).ok_or(Error::UnexpectedEof("u16"))?;
  let mut buf = [0_u8; 2];
  buf.copy_from_slice(chunk);
  Ok(u16::from_le_bytes(buf))
}

/// Splits `len` bytes off the front of `cursor`.
fn take<'a>(cursor: &mut &'a [u8], len: usize, kind: &'static str) -> Result<&'a [u8]> {
  if cursor.len() < len {
    return Err(Error::UnexpectedEof(kind));
  }
  let (head, tail) = cursor.split_at(len);
  *cursor = tail;
  Ok(head)
}

/// Reads one cumulative offset from a raw list, or `None` when truncated.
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
