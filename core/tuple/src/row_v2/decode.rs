//! Row v2 parser and column accessors.

use super::{
  FLAG_BIG, FLAG_CHECKSUM, FLAG_MASK, ID_MAX, ID_MIN, ROW_VERSION, RowChecksum, RowV2,
  SMALL_ID_MAX, checksum::parse_checksum,
};
use crate::error::{Error, Result};

impl<'a> RowV2<'a> {
  /// Splits the header in constant time.
  ///
  /// Structural order, offset monotonicity and identifier disjointness are not
  /// checked here so point lookups stay `O(1)`.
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

  /// Reads one non-null identifier.
  #[inline]
  pub(super) fn id_at(&self, index: usize) -> i64 {
    id_from(self.non_null_id, self.big, index)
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

  /// Whether `column_id` is explicitly null in this row.
  pub fn is_null(&self, column_id: i64) -> bool {
    if column_id < ID_MIN || column_id > self.id_upper() {
      return false;
    }
    index_of(self.null_id, self.big, column_id).is_some()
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
