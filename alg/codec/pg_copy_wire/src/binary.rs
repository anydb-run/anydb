//! Streaming PostgreSQL binary `COPY` reader and writer.

use crate::{
  COPY_CRITICAL_FLAG_MASK, PG_COPY_HEADER_LEN, PG_COPY_SIGNATURE,
  error::{Error, Result},
};

/// Decoded header of a PostgreSQL binary `COPY` stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BinaryHeader {
  /// Raw 32-bit flag word from bytes `11..15`.
  pub flags: u32,
  /// Extension area length in bytes from bytes `15..19`.
  pub ext_len: u32,
}

/// Borrowed view of an optional binary `COPY` field for zero-copy writing.
pub trait BinaryField {
  /// Returns `None` for SQL `NULL`, or the raw wire field bytes.
  fn as_copy_bytes(&self) -> Option<&[u8]>;
}

impl BinaryField for Option<&[u8]> {
  #[inline]
  fn as_copy_bytes(&self) -> Option<&[u8]> {
    *self
  }
}

impl BinaryField for &Option<&[u8]> {
  #[inline]
  fn as_copy_bytes(&self) -> Option<&[u8]> {
    **self
  }
}

impl<const N: usize> BinaryField for Option<&[u8; N]> {
  #[inline]
  fn as_copy_bytes(&self) -> Option<&[u8]> {
    match *self {
      Some(slice) => Some(slice.as_slice()),
      None => None,
    }
  }
}

impl<const N: usize> BinaryField for &Option<&[u8; N]> {
  #[inline]
  fn as_copy_bytes(&self) -> Option<&[u8]> {
    match **self {
      Some(slice) => Some(slice.as_slice()),
      None => None,
    }
  }
}

impl BinaryField for Option<Vec<u8>> {
  #[inline]
  fn as_copy_bytes(&self) -> Option<&[u8]> {
    self.as_deref()
  }
}

impl BinaryField for &Option<Vec<u8>> {
  #[inline]
  fn as_copy_bytes(&self) -> Option<&[u8]> {
    self.as_deref()
  }
}

impl BinaryField for Option<&str> {
  #[inline]
  fn as_copy_bytes(&self) -> Option<&[u8]> {
    match *self {
      Some(text) => Some(text.as_bytes()),
      None => None,
    }
  }
}

impl BinaryField for &Option<&str> {
  #[inline]
  fn as_copy_bytes(&self) -> Option<&[u8]> {
    match **self {
      Some(text) => Some(text.as_bytes()),
      None => None,
    }
  }
}

impl BinaryField for Option<String> {
  #[inline]
  fn as_copy_bytes(&self) -> Option<&[u8]> {
    self.as_deref().map(str::as_bytes)
  }
}

impl BinaryField for &Option<String> {
  #[inline]
  fn as_copy_bytes(&self) -> Option<&[u8]> {
    self.as_deref().map(str::as_bytes)
  }
}

/// Incremental reader for PostgreSQL binary `COPY` streams.
#[derive(Debug, Clone)]
pub struct BinaryReader {
  header: Option<BinaryHeader>,
  trailer_done: bool,
  pos: usize,
}

impl Default for BinaryReader {
  fn default() -> Self {
    Self::new()
  }
}

impl BinaryReader {
  /// Creates a reader positioned at the beginning of a binary `COPY` stream.
  #[must_use]
  pub const fn new() -> Self {
    Self {
      header: None,
      trailer_done: false,
      pos: 0,
    }
  }

  /// Returns the parsed stream header once [`Self::poll_header`] succeeds.
  #[must_use]
  pub const fn header(&self) -> Option<BinaryHeader> {
    self.header
  }

  /// Returns `true` after the 19-byte header and its extension have been consumed.
  #[must_use]
  pub const fn header_done(&self) -> bool {
    self.header.is_some()
  }

  /// Returns `true` after the header, all preceding rows, and the `-1` trailer have been consumed.
  #[must_use]
  pub const fn is_complete(&self) -> bool {
    self.header.is_some() && self.trailer_done
  }

  /// Returns the number of consumed bytes from the start of the caller's buffer.
  #[must_use]
  pub const fn consumed(&self) -> usize {
    self.pos
  }

  /// Resets the internal cursor to `0` after the caller manually compacted its buffer.
  pub fn reset_cursor(&mut self) {
    self.pos = 0;
  }

  /// Drains all consumed bytes from `buf` and resets the internal cursor to `0`.
  ///
  /// Returns the number of drained bytes.
  pub fn drain_consumed(&mut self, buf: &mut Vec<u8>) -> usize {
    let drained = self.pos.min(buf.len());
    if drained > 0 {
      buf.drain(..drained);
      self.pos -= drained;
    }
    drained
  }

  /// Attempts to parse the binary `COPY` header and skip its extension payload.
  ///
  /// Returns `Ok(None)` when `buf` does not yet contain the full 19-byte header
  /// plus `ext_len` extension bytes, leaving the cursor unchanged.
  pub fn poll_header(&mut self, buf: &[u8]) -> Result<Option<BinaryHeader>> {
    if let Some(header) = self.header {
      return Ok(Some(header));
    }
    let Some(hdr_bytes) = buf.get(self.pos..self.pos.saturating_add(PG_COPY_HEADER_LEN)) else {
      return Ok(None);
    };
    let Some(sig) = hdr_bytes.get(..PG_COPY_SIGNATURE.len()) else {
      return Ok(None);
    };
    if sig != PG_COPY_SIGNATURE {
      return Err(Error::InvalidHeader);
    }
    let flag_raw = [hdr_bytes[11], hdr_bytes[12], hdr_bytes[13], hdr_bytes[14]];
    let ext_raw = [hdr_bytes[15], hdr_bytes[16], hdr_bytes[17], hdr_bytes[18]];
    let flags = u32::from_be_bytes(flag_raw);
    if flags & COPY_CRITICAL_FLAG_MASK != 0 {
      return Err(Error::UnsupportedCriticalFlags(flags));
    }
    let ext_len = u32::from_be_bytes(ext_raw);
    let ext_usize = usize::try_from(ext_len).map_err(|_| Error::HeaderExtensionOverflow)?;
    let total_len = PG_COPY_HEADER_LEN
      .checked_add(ext_usize)
      .ok_or(Error::HeaderExtensionOverflow)?;
    let header_end = self
      .pos
      .checked_add(total_len)
      .ok_or(Error::HeaderExtensionOverflow)?;
    if buf.len() < header_end {
      return Ok(None);
    }
    let header = BinaryHeader { flags, ext_len };
    self.pos = header_end;
    self.header = Some(header);
    Ok(Some(header))
  }

  /// Decodes the next complete binary row into `out`, reusing `out`'s allocation.
  ///
  /// Returns `Ok(true)` when a full row was decoded into `out`.
  /// Returns `Ok(false)` either when more bytes are needed or when the `-1`
  /// end-of-stream trailer was consumed (in which case [`Self::is_complete`]
  /// becomes `true`).
  pub fn next_row_into<'a>(
    &mut self,
    buf: &'a [u8],
    col_cnt: usize,
    out: &mut Vec<Option<&'a [u8]>>,
  ) -> Result<bool> {
    out.clear();
    if self.header.is_none() {
      return Err(Error::InvalidHeader);
    }
    if self.trailer_done {
      return Ok(false);
    }
    let Some(cnt_bytes) = buf.get(self.pos..self.pos.saturating_add(2)) else {
      return Ok(false);
    };
    let field_cnt = i16::from_be_bytes([cnt_bytes[0], cnt_bytes[1]]);
    if field_cnt == -1 {
      self.pos = self.pos.saturating_add(2);
      self.trailer_done = true;
      return Ok(false);
    }
    if field_cnt < 0 {
      out.clear();
      return Err(Error::NegativeColumnCount(field_cnt));
    }
    let actual = usize::from(field_cnt.cast_unsigned());
    if actual != col_cnt {
      return Err(Error::ColumnCountMismatch {
        expected: col_cnt,
        actual,
      });
    }
    let mut cursor = self.pos.saturating_add(2);
    let max_fit = buf.len().saturating_sub(cursor) / 4;
    if out.capacity() < col_cnt {
      out.reserve(col_cnt.min(max_fit));
    }
    for _ in 0..col_cnt {
      let Some(len_bytes) = buf.get(cursor..cursor.saturating_add(4)) else {
        out.clear();
        return Ok(false);
      };
      let len = i32::from_be_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]]);
      cursor = cursor.saturating_add(4);
      if len == -1 {
        out.push(None);
        continue;
      }
      if len < -1 {
        out.clear();
        return Err(Error::NegativeFieldLength(len));
      }
      let Ok(size) = usize::try_from(len) else {
        out.clear();
        return Err(Error::FieldLengthOverflow);
      };
      let Some(end) = cursor.checked_add(size) else {
        out.clear();
        return Err(Error::FieldLengthOverflow);
      };
      let Some(raw) = buf.get(cursor..end) else {
        out.clear();
        return Ok(false);
      };
      out.push(Some(raw));
      cursor = end;
    }
    self.pos = cursor;
    Ok(true)
  }

  /// Decodes the next complete binary row into a newly allocated vector.
  pub fn next_row<'a>(
    &mut self,
    buf: &'a [u8],
    col_cnt: usize,
  ) -> Result<Option<Vec<Option<&'a [u8]>>>> {
    let mut row = Vec::new();
    if self.next_row_into(buf, col_cnt, &mut row)? {
      Ok(Some(row))
    } else {
      Ok(None)
    }
  }
}

/// Stateless encoder for PostgreSQL binary `COPY` frames.
#[derive(Debug, Clone, Copy, Default)]
pub struct BinaryWriter;

impl BinaryWriter {
  /// Appends the standard 19-byte binary `COPY` header (`flags = 0`, `ext_len = 0`).
  pub fn write_header(out: &mut Vec<u8>) {
    out.reserve(PG_COPY_HEADER_LEN);
    out.extend_from_slice(PG_COPY_SIGNATURE);
    out.extend_from_slice(&0_u32.to_be_bytes());
    out.extend_from_slice(&0_u32.to_be_bytes());
  }

  /// Appends a binary `COPY` header with custom flags and extension bytes.
  ///
  /// Rejects flags matching [`COPY_CRITICAL_FLAG_MASK`].
  pub fn write_header_with(out: &mut Vec<u8>, flags: u32, ext: &[u8]) -> Result<()> {
    if flags & COPY_CRITICAL_FLAG_MASK != 0 {
      return Err(Error::UnsupportedCriticalFlags(flags));
    }
    let ext_len = u32::try_from(ext.len()).map_err(|_| Error::LengthOverflow(ext.len()))?;
    out.reserve(PG_COPY_HEADER_LEN.saturating_add(ext.len()));
    out.extend_from_slice(PG_COPY_SIGNATURE);
    out.extend_from_slice(&flags.to_be_bytes());
    out.extend_from_slice(&ext_len.to_be_bytes());
    out.extend_from_slice(ext);
    Ok(())
  }

  /// Appends one binary `COPY` data row from a slice of optional field payloads.
  pub fn write_row(out: &mut Vec<u8>, col_li: &[Option<&[u8]>]) -> Result<()> {
    Self::write_row_with(out, col_li.iter())
  }

  /// Appends one binary `COPY` data row from any exact-size iterator of [`BinaryField`].
  ///
  /// On error, `out` is truncated back to its original length.
  pub fn write_row_with<I, F>(out: &mut Vec<u8>, col_li: I) -> Result<()>
  where
    I: IntoIterator<Item = F>,
    I::IntoIter: ExactSizeIterator,
    F: BinaryField,
  {
    let iter = col_li.into_iter();
    let col_cnt = iter.len();
    let ncol = i16::try_from(col_cnt).map_err(|_| Error::TooManyColumns(col_cnt))?;
    let start = out.len();
    out.extend_from_slice(&ncol.to_be_bytes());
    for field in iter {
      let Some(raw) = field.as_copy_bytes() else {
        out.extend_from_slice(&(-1_i32).to_be_bytes());
        continue;
      };
      let Ok(len) = i32::try_from(raw.len()) else {
        out.truncate(start);
        return Err(Error::LengthOverflow(raw.len()));
      };
      out.extend_from_slice(&len.to_be_bytes());
      out.extend_from_slice(raw);
    }
    Ok(())
  }

  /// Appends the 2-byte `-1` binary `COPY` end-of-stream trailer.
  pub fn write_trailer(out: &mut Vec<u8>) {
    out.extend_from_slice(&(-1_i16).to_be_bytes());
  }
}
