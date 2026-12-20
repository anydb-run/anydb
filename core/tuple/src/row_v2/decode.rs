//! Row v2 parser and column accessors.

use core::result::Result as CoreResult;

use zerocopy::FromBytes;

use super::{
  FLAG_BIG, FLAG_CHECKSUM, FLAG_MASK, ID_MAX, ID_MIN, ROW_VERSION, RowCell, RowKeyAad, RowV2,
  RowV2Header, SMALL_ID_MAX, checksum::verify_checksum_trailer,
};
use crate::error::{Error, Result};

impl<'a> RowV2<'a> {
  /// Splits a persistent frame, validates its structure and verifies whole-frame CRC32 bound to `aad`.
  ///
  /// Strictly rejects plain tail-less frames, five-byte trailers, unknown
  /// checksum trailer versions and frames authenticated for another row key
  /// or keyspace.
  pub fn parse(origin: &'a [u8], aad: RowKeyAad<'_>) -> Result<Self> {
    Self::parse_inner(origin, Some(aad))
  }

  /// Splits a plain tail-less frame for canonical temporary comparisons.
  ///
  /// Strictly rejects frames carrying `FLAG_CHECKSUM`.
  pub fn parse_plain(origin: &'a [u8]) -> Result<Self> {
    Self::parse_inner(origin, None)
  }

  /// Shared single-pass frame parser and structural validator.
  fn parse_inner(origin: &'a [u8], expected_aad: Option<RowKeyAad<'_>>) -> Result<Self> {
    let expect_checksum = expected_aad.is_some();
    let (header, mut cursor) =
      RowV2Header::ref_from_prefix(origin).map_err(|_| Error::UnexpectedEof("row v2 header"))?;
    if header.version != ROW_VERSION {
      return Err(Error::RowVersion(header.version, ROW_VERSION));
    }
    let flag = header.flag;
    if flag & !FLAG_MASK != 0 {
      return Err(Error::RowFlag(flag));
    }
    let big = flag & FLAG_BIG != 0;
    let with_checksum = flag & FLAG_CHECKSUM != 0;
    if with_checksum != expect_checksum {
      return Err(Error::RowFlag(flag));
    }
    let non_null_cnt = usize::from(header.non_null_cnt.get());
    let null_cnt = usize::from(header.null_cnt.get());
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

    let (value, trailer_pos) = if expect_checksum {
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
      let trailer_pos = origin.len() - cursor.len() + payload_len;
      (&cursor[..payload_len], Some(trailer_pos))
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

    let mut row = Self {
      big,
      non_null_cnt,
      non_null_id,
      null_id,
      offset_raw,
      value,
      byte_len: origin.len(),
      extra: 0,
    };
    row.validate_structure()?;
    if let (Some(pos), Some(aad)) = (trailer_pos, expected_aad) {
      row.extra = verify_checksum_trailer(origin, pos, aad)?;
    }
    Ok(row)
  }

  /// Verifies both sorted identifier lists, their disjointness, offset
  /// monotonicity and the payload endpoint in one merged walk.
  fn validate_structure(&self) -> Result<()> {
    let null_cnt = null_cnt_of(self.null_id, self.big);
    let mut non_null_pos = 0_usize;
    let mut null_pos = 0_usize;
    let mut prev_non_null_id = 0_i64;
    let mut prev_null_id = 0_i64;
    let mut prev_offset = 0_usize;
    while non_null_pos < self.non_null_cnt || null_pos < null_cnt {
      let non_null_id = (non_null_pos < self.non_null_cnt).then(|| self.id_at(non_null_pos));
      let null_id = (null_pos < null_cnt).then(|| self.null_id_at(null_pos));
      let step = match (non_null_id, null_id) {
        (Some(left), Some(right)) if left == right => return Err(Error::ColumnOrder(left)),
        (Some(left), Some(right)) if left < right => Some((true, left)),
        (Some(_), Some(right)) => Some((false, right)),
        (Some(left), None) => Some((true, left)),
        (None, Some(right)) => Some((false, right)),
        (None, None) => None,
      };
      let Some((is_non_null, id)) = step else {
        break;
      };
      if id < ID_MIN {
        return Err(Error::InvalidColumnId(id));
      }
      if is_non_null {
        if non_null_pos > 0 && id <= prev_non_null_id {
          return Err(Error::ColumnOrder(id));
        }
        let offset = self.offset_at(non_null_pos).ok_or(Error::InvalidLength {
          kind: "row offset",
          actual: non_null_pos,
        })?;
        if offset < prev_offset {
          return Err(Error::InvalidLength {
            kind: "row offset",
            actual: offset,
          });
        }
        prev_offset = offset;
        prev_non_null_id = id;
        non_null_pos += 1;
      } else {
        if null_pos > 0 && id <= prev_null_id {
          return Err(Error::ColumnOrder(id));
        }
        prev_null_id = id;
        null_pos += 1;
      }
    }
    if prev_offset != self.value.len() {
      return Err(Error::InvalidLength {
        kind: "row payload",
        actual: self.value.len(),
      });
    }
    Ok(())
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

  /// Visits every requested column with one merged pass.
  ///
  /// `id_li` must be sorted ascending. Each column is resolved against the
  /// non-null and null identifier lists in a single walk, so a projection of
  /// `P` columns costs `O(C + P)` rather than `P` binary searches.
  pub fn visit_col_li<E, F>(&self, id_li: &[i64], mut visit: F) -> CoreResult<(), E>
  where
    F: FnMut(i64, RowCell<'a>) -> CoreResult<(), E>,
    E: From<Error>,
  {
    let null_cnt = null_cnt_of(self.null_id, self.big);
    let mut non_null_pos = 0_usize;
    let mut null_pos = 0_usize;
    for &column_id in id_li {
      while non_null_pos < self.non_null_cnt && self.id_at(non_null_pos) < column_id {
        non_null_pos += 1;
      }
      if non_null_pos < self.non_null_cnt && self.id_at(non_null_pos) == column_id {
        let value = self.value_at(non_null_pos)?;
        visit(column_id, RowCell::Value(value))?;
        continue;
      }
      while null_pos < null_cnt && self.null_id_at(null_pos) < column_id {
        null_pos += 1;
      }
      if null_pos < null_cnt && self.null_id_at(null_pos) == column_id {
        visit(column_id, RowCell::Null)?;
      } else {
        visit(column_id, RowCell::Absent)?;
      }
    }
    Ok(())
  }

  /// Reads one null identifier.
  #[inline]
  fn null_id_at(&self, index: usize) -> i64 {
    id_from(self.null_id, self.big, index)
  }
}

/// Number of identifiers in a raw list.
#[inline]
fn null_cnt_of(raw: &[u8], big: bool) -> usize {
  if big { raw.len() / 4 } else { raw.len() }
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
