//! TiKV row format v2.
//!
//! Header layout:
//! `version(0x80) | flag | non_null_cnt(u16_le) | null_cnt(u16_le) |
//! non_null_id | null_id | offset_li | value | [checksum]`.
//!
//! Small rows store identifiers and offsets as `u8`/`u16_le`; big rows use
//! `u32_le`. Column identifiers start at one. A checksum trailer is either
//! `header(1) | crc32_le(4)` or `header(1) | crc32_le(4) | extra_crc32_le(4)`.

use crc32fast::Hasher;

use crate::error::{Error, Result};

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
  pub fn update(&mut self, bytes: &[u8]) {
    self.0.update(bytes);
  }
}

/// Encodes a row without a checksum trailer.
pub fn encode_row(col_li: &[RowColumn<'_>]) -> Result<Vec<u8>> {
  encode_row_inner(col_li, None, |_, _, _| Ok(()))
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
  if spec.version > 0b111 {
    return Err(Error::ChecksumHeader(spec.version));
  }
  encode_row_inner(col_li, Some(spec), canonical)
}

/// Shared encoder; the canonicalizer is only invoked when a checksum is set.
fn encode_row_inner<F>(
  col_li: &[RowColumn<'_>],
  checksum: Option<RowChecksumSpec>,
  mut canonical: F,
) -> Result<Vec<u8>>
where
  F: FnMut(i64, &[u8], &mut ChecksumSink<'_>) -> Result<()>,
{
  let mut non_null = Vec::with_capacity(col_li.len());
  let mut null_id = Vec::with_capacity(col_li.len());
  for column in col_li {
    validate_id(column.id)?;
    match column.value {
      Some(value) => non_null.push((column.id, value)),
      None => null_id.push(column.id),
    }
  }
  non_null.sort_unstable_by_key(|(id, _)| *id);
  null_id.sort_unstable();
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
  for id in &null_id {
    if non_null
      .binary_search_by_key(id, |(column_id, _)| *column_id)
      .is_ok()
    {
      return Err(Error::ColumnOrder(*id));
    }
  }

  if non_null.len() > u16::MAX as usize || null_id.len() > u16::MAX as usize {
    return Err(Error::InvalidLength {
      kind: "row column count",
      actual: non_null.len().max(null_id.len()),
    });
  }

  let mut payload_len = 0_usize;
  for (_, value) in &non_null {
    payload_len = payload_len
      .checked_add(value.len())
      .ok_or(Error::OffsetOverflow)?;
  }
  if payload_len > u32::MAX as usize {
    return Err(Error::OffsetOverflow);
  }

  let mut big = payload_len > u16::MAX as usize;
  for &(id, _) in &non_null {
    if id > SMALL_ID_MAX {
      big = true;
    }
  }
  if null_id.iter().any(|id| *id > SMALL_ID_MAX) {
    big = true;
  }

  let mut out =
    Vec::with_capacity(8 + (non_null.len() + null_id.len()) * 4 + non_null.len() * 4 + payload_len);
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
    push_id(&mut out, big, id);
  }
  for &id in &null_id {
    push_id(&mut out, big, id);
  }

  let mut offset = 0_usize;
  for (_, value) in &non_null {
    offset += value.len();
    push_offset(&mut out, big, offset)?;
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
  Ok(out)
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

impl<'a> RowV2<'a> {
  /// Parses and validates a row payload.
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
        read_offset(offset_raw, big, non_null_cnt - 1)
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
        let payload_len = read_offset(offset_raw, big, non_null_cnt - 1);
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

    validate_id_list(non_null_id, big, non_null_cnt)?;
    validate_id_list(null_id, big, null_cnt)?;
    validate_offset_list(offset_raw, big, non_null_cnt, value.len())?;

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

  /// Reads one non-null identifier.
  #[inline]
  fn id_at(&self, index: usize) -> i64 {
    read_id(self.non_null_id, self.big, index) as i64
  }

  /// Reads one null identifier.
  #[inline]
  fn null_id_at(&self, index: usize) -> i64 {
    read_id(self.null_id, self.big, index) as i64
  }

  /// Extracts the value at non-null slot `index`.
  fn value_at(&self, index: usize) -> Result<&'a [u8]> {
    let end = read_offset(self.offset_raw, self.big, index);
    let start = if index == 0 {
      0
    } else {
      read_offset(self.offset_raw, self.big, index - 1)
    };
    self.value.get(start..end).ok_or(Error::InvalidLength {
      kind: "row value",
      actual: end,
    })
  }

  /// Returns the value of `column_id`, or `None` when it is null or absent.
  ///
  /// The non-null identifier list is sorted, so this is `O(log C)` and never
  /// decodes the other columns.
  pub fn get(&self, column_id: i64) -> Result<Option<&'a [u8]>> {
    if column_id < ID_MIN || column_id > self.id_upper() {
      return Ok(None);
    }
    let mut low = 0_usize;
    let mut high = self.non_null_cnt;
    while low < high {
      let mid = low + (high - low) / 2;
      if self.id_at(mid) < column_id {
        low = mid + 1;
      } else {
        high = mid;
      }
    }
    if low < self.non_null_cnt && self.id_at(low) == column_id {
      Ok(Some(self.value_at(low)?))
    } else {
      Ok(None)
    }
  }

  /// Returns `column_id`'s value, or `default` when it is null or absent.
  ///
  /// PostgreSQL added columns use this to present a schema default without
  /// rewriting existing rows.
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
  /// walked by dual pointers, so the cost is `O(C + K)`. An explicit SQL `NULL`
  /// yields `None`; a column absent from both lists is an added column and
  /// yields `default`.
  pub fn project_into(
    &self,
    column_id_li: &[i64],
    default: Option<&'a [u8]>,
    out: &mut Vec<Option<&'a [u8]>>,
  ) -> Result<()> {
    out.clear();
    out.reserve(column_id_li.len());
    let null_cnt = self.null_id.len() / if self.big { 4 } else { 1 };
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
        out.push(Some(self.value_at(next_non_null)?));
      } else if next_null < null_cnt && self.null_id_at(next_null) == column_id {
        out.push(None);
      } else {
        out.push(default);
      }
    }
    Ok(())
  }

  /// Whether `column_id` is explicitly null in this row.
  pub fn is_null(&self, column_id: i64) -> bool {
    if column_id < ID_MIN || column_id > self.id_upper() {
      return false;
    }
    let count = self.null_id.len() / if self.big { 4 } else { 1 };
    let mut low = 0_usize;
    let mut high = count;
    while low < high {
      let mid = low + (high - low) / 2;
      if self.null_id_at(mid) < column_id {
        low = mid + 1;
      } else {
        high = mid;
      }
    }
    low < count && self.null_id_at(low) == column_id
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

/// Reads one identifier from a raw list.
fn read_id(raw: &[u8], big: bool, index: usize) -> u32 {
  if big {
    let start = index * 4;
    u32::from_le_bytes([raw[start], raw[start + 1], raw[start + 2], raw[start + 3]])
  } else {
    u32::from(raw[index])
  }
}

/// Reads one cumulative offset from a raw list.
fn read_offset(raw: &[u8], big: bool, index: usize) -> usize {
  if big {
    let start = index * 4;
    u32::from_le_bytes([raw[start], raw[start + 1], raw[start + 2], raw[start + 3]]) as usize
  } else {
    let start = index * 2;
    u16::from_le_bytes([raw[start], raw[start + 1]]) as usize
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

/// Validates that a raw identifier list is non-zero and strictly ascending.
fn validate_id_list(raw: &[u8], big: bool, count: usize) -> Result<()> {
  let mut previous = 0_i64;
  for index in 0..count {
    let id = read_id(raw, big, index) as i64;
    if id < ID_MIN {
      return Err(Error::InvalidColumnId(id));
    }
    if index > 0 && id <= previous {
      return Err(Error::ColumnOrder(id));
    }
    previous = id;
  }
  Ok(())
}

/// Validates that offsets are nondecreasing and inside the payload.
fn validate_offset_list(raw: &[u8], big: bool, count: usize, payload_len: usize) -> Result<()> {
  let mut previous = 0_usize;
  for index in 0..count {
    let offset = read_offset(raw, big, index);
    if offset < previous || offset > payload_len {
      return Err(Error::InvalidLength {
        kind: "row offset",
        actual: offset,
      });
    }
    previous = offset;
  }
  Ok(())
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
