//! TiKV row format v2.
//!
//! Header layout:
//! `version(0x80) | flag | non_null_cnt(u16_le) | null_cnt(u16_le) |
//! non_null_id | null_id | offset_li | value | [checksum]`.
//!
//! Small rows store identifiers and offsets as `u8`/`u16_le`; big rows use
//! `u32_le`. Column identifiers start at one. A checksum trailer is either
//! `header(1) | crc32_le(4)` or `header(1) | crc32_le(4) | extra_crc32_le(4)`.

use core::cmp::Ordering;

use crc32fast::Hasher;
use smallvec::SmallVec;

use crate::error::{Error, Result};

/// Inline capacity of the encoder column tables.
const COL_INLINE_CNT: usize = 32;

/// One non-null column while encoding.
type ColumnPair<'a> = (i64, &'a [u8]);

/// First byte of every v2 row.
pub const ROW_VERSION: u8 = 0x80;
/// Row uses four-byte identifiers and offsets.
pub const FLAG_BIG: u8 = 0x01;
/// Row carries a checksum trailer.
pub const FLAG_CHECKSUM: u8 = 0x02;
/// Every defined flag bit.
const FLAG_MASK: u8 = FLAG_BIG | FLAG_CHECKSUM;
/// Largest identifier representable by a small row.
const SMALL_ID_MAX: i64 = u8::MAX as i64;
/// Smallest legal column identifier.
const ID_MIN: i64 = 1;
/// Largest identifier representable by a big row.
const ID_MAX: i64 = u32::MAX as i64;

/// One column supplied to the encoder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowColumn<'a> {
  /// Column identifier, at least one.
  pub id: i64,
  /// Compact v2 datum payload, or `None` for SQL `NULL`.
  pub value: Option<&'a [u8]>,
}

impl<'a> RowColumn<'a> {
  /// Builds a column entry.
  #[inline]
  pub const fn new(id: i64, value: Option<&'a [u8]>) -> Self {
    Self { id, value }
  }
}

/// Checksum trailer requested by the encoder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowChecksumSpec {
  /// Three-bit format version.
  pub version: u8,
  /// Optional second CRC32 stored in the nine-byte trailer.
  pub extra: Option<u32>,
}

impl RowChecksumSpec {
  /// Builds a checksum request; the encoder rejects versions above seven.
  #[inline]
  pub const fn new(version: u8, extra: Option<u32>) -> Self {
    Self { version, extra }
  }
}

/// Checksum trailer read from a row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowChecksum {
  /// Three-bit format version.
  pub version: u8,
  /// CRC32 of the canonical non-null values.
  pub value: u32,
  /// Optional second CRC32.
  pub extra: Option<u32>,
}

/// Streaming CRC32 sink passed to canonicalizers in [`encode_row_with_checksum_stream`]
/// and [`RowV2::verify_checksum_stream`].
pub struct ChecksumSink<'a>(&'a mut Hasher);

impl ChecksumSink<'_> {
  /// Feeds canonical column bytes straight into the active CRC32 hasher.
  #[inline]
  pub fn update(&mut self, raw: &[u8]) {
    self.0.update(raw);
  }
}

/// Encodes a row without a checksum trailer.
pub fn encode_row(col_li: &[RowColumn<'_>]) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  encode_row_into(col_li, &mut out)?;
  Ok(out)
}

/// Encodes a row without a checksum trailer into a reusable buffer.
pub fn encode_row_into(col_li: &[RowColumn<'_>], out: &mut Vec<u8>) -> Result<()> {
  encode_row_inner(col_li, None, out, |_, _, _| Ok(()))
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
pub fn encode_row_with_checksum_stream_into<F>(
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
  let mut null_id: SmallVec<[i64; COL_INLINE_CNT]> = SmallVec::with_capacity(col_li.len());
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
  if !non_null_ascending {
    non_null.sort_unstable_by_key(|(id, _)| *id);
  }
  if !null_ascending {
    null_id.sort_unstable();
  }
  for pair in non_null.windows(2) {
    if pair[0].0 == pair[1].0 {
      return Err(Error::ColumnOrder(pair[0].0));
    }
  }
  for pair in null_id.windows(2) {
    if pair[0] == pair[1] {
      return Err(Error::ColumnOrder(pair[0]));
    }
  }
  if !(non_null_ascending && null_ascending) || overlap_possible(&non_null, &null_id) {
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

/// A parsed row v2 payload.
#[derive(Debug, Clone, Copy)]
pub struct RowV2<'a> {
  /// Complete original payload.
  origin: &'a [u8],
  /// Whether identifiers and offsets are four bytes wide.
  big: bool,
  /// Number of non-null columns.
  non_null_cnt: usize,
  /// Raw non-null identifier list.
  non_null_id: &'a [u8],
  /// Raw null identifier list.
  null_id: &'a [u8],
  /// Raw cumulative offset list.
  offset_raw: &'a [u8],
  /// Compact value payload.
  value: &'a [u8],
  /// Checksum trailer, when present.
  checksum: Option<RowChecksum>,
}

/// One projected column of [`RowV2::project_into`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowCell<'a> {
  /// The row stores a value.
  Value(&'a [u8]),
  /// The row explicitly stores SQL `NULL`.
  Null,
  /// The column is absent from this row, so a schema default applies.
  Absent,
}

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
      origin,
      big,
      non_null_cnt,
      non_null_id,
      null_id,
      offset_raw,
      value,
      checksum,
    })
  }

  /// Complete original payload.
  #[inline]
  pub const fn origin(&self) -> &'a [u8] {
    self.origin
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
  fn id_at(&self, index: usize) -> i64 {
    if self.big {
      let (chunk_li, _) = self.non_null_id.as_chunks::<4>();
      chunk_li
        .get(index)
        .map_or(0, |chunk| u32::from_le_bytes(*chunk) as i64)
    } else {
      self
        .non_null_id
        .get(index)
        .map_or(0, |byte| i64::from(*byte))
    }
  }

  /// Reads one null identifier.
  #[inline]
  fn null_id_at(&self, index: usize) -> i64 {
    if self.big {
      let (chunk_li, _) = self.null_id.as_chunks::<4>();
      chunk_li
        .get(index)
        .map_or(0, |chunk| u32::from_le_bytes(*chunk) as i64)
    } else {
      self.null_id.get(index).map_or(0, |byte| i64::from(*byte))
    }
  }

  /// Reads one cumulative offset, or `None` when the list is truncated.
  #[inline]
  fn offset_at(&self, index: usize) -> Option<usize> {
    offset_at_raw(self.offset_raw, self.big, index)
  }

  /// Extracts the value at non-null slot `index`.
  fn value_at(&self, index: usize) -> Result<&'a [u8]> {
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

  /// Binary-searches one sorted identifier list without per-element width
  /// branches.
  #[inline]
  fn search_id(&self, column_id: i64) -> Option<usize> {
    if self.big {
      let (chunk_li, _) = self.non_null_id.as_chunks::<4>();
      let target = u32::try_from(column_id).ok()?;
      chunk_li
        .binary_search_by_key(&target, |chunk| u32::from_le_bytes(*chunk))
        .ok()
    } else {
      self.non_null_id.binary_search(&(column_id as u8)).ok()
    }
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
  /// `column_id_li` must be strictly ascending; both identifier lists are
  /// walked by dual pointers, so the cost is `O(C + K)`. The output
  /// distinguishes an explicit SQL `NULL` from a column absent from the row,
  /// so the caller can fill per-column schema defaults.
  pub fn project_into(&self, column_id_li: &[i64], out: &mut Vec<RowCell<'a>>) -> Result<()> {
    out.clear();
    out.reserve(column_id_li.len());
    let null_cnt = self.null_cnt();
    let mut next_non_null = 0_usize;
    let mut next_null = 0_usize;
    let mut previous = 0_i64;
    for (position, &column_id) in column_id_li.iter().enumerate() {
      if position > 0 && column_id <= previous {
        return Err(Error::ColumnOrder(column_id));
      }
      previous = column_id;
      while next_non_null < self.non_null_cnt && self.id_at(next_non_null) < column_id {
        next_non_null += 1;
      }
      while next_null < null_cnt && self.null_id_at(next_null) < column_id {
        next_null += 1;
      }
      if next_non_null < self.non_null_cnt && self.id_at(next_non_null) == column_id {
        out.push(RowCell::Value(self.value_at(next_non_null)?));
      } else if next_null < null_cnt && self.null_id_at(next_null) == column_id {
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
    if self.big {
      let (chunk_li, _) = self.null_id.as_chunks::<4>();
      let Ok(target) = u32::try_from(column_id) else {
        return false;
      };
      chunk_li
        .binary_search_by_key(&target, |chunk| u32::from_le_bytes(*chunk))
        .is_ok()
    } else {
      self.null_id.binary_search(&(column_id as u8)).is_ok()
    }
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
        check(u32::from_le_bytes(*chunk) as i64, index == 0)?;
      }
    } else {
      for (index, byte) in raw.iter().enumerate() {
        check(i64::from(*byte), index == 0)?;
      }
    }
    Ok(())
  }

  /// Recomputes the CRC32 trailer over canonical column values.
  ///
  /// Returns `Ok(())` when the row carries no checksum. `canonical` must append
  /// the same type-specific bytes the writer used.
  pub fn verify_checksum<F>(&self, mut canonical: F) -> Result<()>
  where
    F: FnMut(i64, &[u8], &mut Vec<u8>) -> Result<()>,
  {
    let mut scratch = Vec::new();
    self.verify_checksum_stream(|id, value, sink| {
      scratch.clear();
      canonical(id, value, &mut scratch)?;
      sink.update(&scratch);
      Ok(())
    })
  }

  /// Recomputes the CRC32 trailer by streaming canonical bytes without intermediate allocations.
  pub fn verify_checksum_stream<F>(&self, mut canonical: F) -> Result<()>
  where
    F: FnMut(i64, &[u8], &mut ChecksumSink<'_>) -> Result<()>,
  {
    let Some(stored) = self.checksum else {
      return Ok(());
    };
    let mut hasher = Hasher::new();
    let mut sink = ChecksumSink(&mut hasher);
    for index in 0..self.non_null_cnt {
      canonical(self.id_at(index), self.value_at(index)?, &mut sink)?;
    }
    let computed = hasher.finalize();
    if computed == stored.value {
      Ok(())
    } else {
      Err(Error::ChecksumMismatch {
        stored: stored.value,
        computed,
      })
    }
  }

  /// Largest identifier this layout can address.
  #[inline]
  const fn id_upper(&self) -> i64 {
    if self.big { ID_MAX } else { SMALL_ID_MAX }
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

/// Parses a five- or nine-byte checksum trailer.
fn parse_checksum(trailer: &[u8]) -> Result<RowChecksum> {
  if trailer.len() != 5 && trailer.len() != 9 {
    return Err(Error::ChecksumLength(trailer.len()));
  }
  let header = trailer[0];
  let version = header & 0b111;
  let has_extra = header & 0b1000 != 0;
  if has_extra != (trailer.len() == 9) {
    return Err(Error::ChecksumHeader(header));
  }
  let value = u32::from_le_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]);
  let extra = trailer
    .get(5..9)
    .map(|raw| u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]));
  Ok(RowChecksum {
    version,
    value,
    extra,
  })
}
