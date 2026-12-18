//! Append-only writer and bounds-checked reader for length-prefixed values.
//!
//! Every field is big-endian and every variable-width field carries a `u32`
//! length, so two peers with different native endianness decode the same bytes
//! and a malformed or truncated value is rejected before a large allocation.
//!
//! [`EnvelopeWriter`] and [`EnvelopeReader`] add the forward-compatible value
//! envelope shared by every persistent codec:
//!
//! ```text
//! [ver: u8][flags: u8][core_len: u16_be][core_body: core_len bytes][tlv...]
//! ```
//!
//! Each trailer item is `[tag: u16_be][len: u32_be][payload: len bytes]`. Bit
//! `0x8000` of `tag` marks a `CRITICAL` field: an older reader skips an unknown
//! non-critical tag by `len` and rejects an unknown critical tag. A newer writer
//! only appends bytes to `core_body`, so an older reader consumes its known
//! prefix, ignores the unknown core tail within `core_len`, and resumes at the
//! first trailer byte.

use core::{fmt, str};

use crate::error::{Error, Result};

/// Append-only writer.
#[derive(Debug, Clone, Default)]
pub struct WireWriter {
  /// Encoded bytes, exposed so a caller can back-fill a length prefix.
  pub buf: Vec<u8>,
}

impl WireWriter {
  /// Creates an empty writer with a hint for `cap` bytes.
  #[inline]
  pub fn with_capacity(cap: usize) -> Self {
    Self {
      buf: Vec::with_capacity(cap),
    }
  }

  /// Creates a writer prefixed with `header`.
  pub fn new(header: &[u8]) -> Self {
    let mut buf = Vec::with_capacity(128);
    buf.extend_from_slice(header);
    Self { buf }
  }

  /// Appends one byte.
  #[inline]
  pub fn u8(&mut self, value: u8) {
    self.buf.push(value);
  }

  /// Appends one boolean as `0` or `1`.
  #[inline]
  pub fn bool(&mut self, value: bool) {
    self.buf.push(u8::from(value));
  }

  /// Appends one big-endian `i8`.
  #[inline]
  pub fn i8(&mut self, value: i8) {
    self.buf.push(value as u8);
  }

  /// Appends one big-endian `u16`.
  #[inline]
  pub fn u16(&mut self, value: u16) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends one big-endian `i16`.
  #[inline]
  pub fn i16(&mut self, value: i16) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends one big-endian `u32`.
  #[inline]
  pub fn u32(&mut self, value: u32) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends one big-endian `i32`.
  #[inline]
  pub fn i32(&mut self, value: i32) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends one big-endian `u64`.
  #[inline]
  pub fn u64(&mut self, value: u64) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends one big-endian `i64`.
  #[inline]
  pub fn i64(&mut self, value: i64) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends one big-endian `i128`.
  #[inline]
  pub fn i128(&mut self, value: i128) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends one big-endian `u128`.
  #[inline]
  pub fn u128(&mut self, value: u128) {
    self.buf.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends one little-endian `f32`.
  #[inline]
  pub fn f32(&mut self, value: f32) {
    self.buf.extend_from_slice(&value.to_le_bytes());
  }

  /// Appends one little-endian `f64`.
  #[inline]
  pub fn f64(&mut self, value: f64) {
    self.buf.extend_from_slice(&value.to_le_bytes());
  }

  /// Appends a length-prefixed byte string.
  pub fn raw(&mut self, raw: &[u8]) -> Result<()> {
    self.u32(u32::try_from(raw.len()).map_err(|_| Error::Codec("wire length"))?);
    self.buf.extend_from_slice(raw);
    Ok(())
  }

  /// Appends a length-prefixed UTF-8 string.
  #[inline]
  pub fn text(&mut self, text: &str) -> Result<()> {
    self.raw(text.as_bytes())
  }

  /// Appends the decimal representation of `value` without a temporary string.
  pub fn display(&mut self, value: impl fmt::Display) -> Result<()> {
    let len_pos = self.buf.len();
    self.u32(0);
    let start = self.buf.len();
    fmt::write(&mut VecTail { buf: &mut self.buf }, format_args!("{value}"))
      .map_err(|_| Error::Codec("wire display"))?;
    let len = u32::try_from(self.buf.len() - start).map_err(|_| Error::Codec("wire length"))?;
    self.buf[len_pos..len_pos + 4].copy_from_slice(&len.to_be_bytes());
    Ok(())
  }

  /// Appends an optional length-prefixed byte string.
  pub fn opt_raw(&mut self, raw: Option<&[u8]>) -> Result<()> {
    match raw {
      Some(raw) => {
        self.u8(1);
        self.raw(raw)
      }
      None => {
        self.u8(0);
        Ok(())
      }
    }
  }

  /// Appends an optional boolean.
  #[inline]
  pub fn opt_bool(&mut self, value: Option<bool>) -> Result<()> {
    self.opt_with(value, Self::bool)
  }

  /// Appends an optional `u8`.
  #[inline]
  pub fn opt_u8(&mut self, value: Option<u8>) -> Result<()> {
    self.opt_with(value, Self::u8)
  }

  /// Appends an optional `u16`.
  #[inline]
  pub fn opt_u16(&mut self, value: Option<u16>) -> Result<()> {
    self.opt_with(value, Self::u16)
  }

  /// Appends an optional `u32`.
  #[inline]
  pub fn opt_u32(&mut self, value: Option<u32>) -> Result<()> {
    self.opt_with(value, Self::u32)
  }

  /// Appends an optional `u64`.
  #[inline]
  pub fn opt_u64(&mut self, value: Option<u64>) -> Result<()> {
    self.opt_with(value, Self::u64)
  }

  /// Appends an optional `i32`.
  #[inline]
  pub fn opt_i32(&mut self, value: Option<i32>) -> Result<()> {
    self.opt_with(value, Self::i32)
  }

  /// Appends an optional `i64`.
  #[inline]
  pub fn opt_i64(&mut self, value: Option<i64>) -> Result<()> {
    self.opt_with(value, Self::i64)
  }

  /// Appends an optional `f32`.
  #[inline]
  pub fn opt_f32(&mut self, value: Option<f32>) -> Result<()> {
    self.opt_with(value, Self::f32)
  }

  /// Appends an optional `f64`.
  #[inline]
  pub fn opt_f64(&mut self, value: Option<f64>) -> Result<()> {
    self.opt_with(value, Self::f64)
  }

  /// Appends an optional length-prefixed UTF-8 string.
  pub fn opt_text(&mut self, value: Option<&str>) -> Result<()> {
    self.opt_raw(value.map(str::as_bytes))
  }

  /// Writes one presence tag and then the value through `write`.
  fn opt_with<T>(&mut self, value: Option<T>, write: impl FnOnce(&mut Self, T)) -> Result<()> {
    match value {
      Some(value) => {
        self.u8(1);
        write(self, value);
        Ok(())
      }
      None => {
        self.u8(0);
        Ok(())
      }
    }
  }
}

/// Zero-allocation `fmt::Write` adapter that appends to a byte vector.
struct VecTail<'a> {
  buf: &'a mut Vec<u8>,
}

impl fmt::Write for VecTail<'_> {
  #[inline]
  fn write_str(&mut self, text: &str) -> fmt::Result {
    self.buf.extend_from_slice(text.as_bytes());
    Ok(())
  }
}

/// Bounds-checked reader.
#[derive(Debug, Clone, Copy)]
pub struct WireReader<'a> {
  data: &'a [u8],
  pos: usize,
}

impl<'a> WireReader<'a> {
  /// Creates a reader over `data`.
  #[inline]
  pub const fn new(data: &'a [u8]) -> Self {
    Self { data, pos: 0 }
  }

  /// Bytes left after the current position.
  #[inline]
  pub fn remaining(&self) -> usize {
    self.data.len().saturating_sub(self.pos)
  }

  /// Reads the next `len` bytes.
  #[inline]
  pub fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self
      .pos
      .checked_add(len)
      .ok_or(Error::Codec("wire length"))?;
    let raw = self
      .data
      .get(self.pos..end)
      .ok_or(Error::Codec("wire truncated"))?;
    self.pos = end;
    Ok(raw)
  }

  /// Reads one byte.
  #[inline]
  pub fn u8(&mut self) -> Result<u8> {
    self
      .take(1)?
      .first()
      .copied()
      .ok_or(Error::Codec("wire truncated"))
  }

  /// Reads one boolean, rejecting any byte other than `0` or `1`.
  pub fn bool(&mut self) -> Result<bool> {
    match self.u8()? {
      0 => Ok(false),
      1 => Ok(true),
      _ => Err(Error::Codec("wire boolean tag")),
    }
  }

  /// Reads one big-endian `i8`.
  #[inline]
  pub fn i8(&mut self) -> Result<i8> {
    Ok(self.u8()? as i8)
  }

  /// Reads one big-endian `u16`.
  #[inline]
  pub fn u16(&mut self) -> Result<u16> {
    let raw = self.take(2)?;
    let mut buf = [0_u8; 2];
    buf.copy_from_slice(raw);
    Ok(u16::from_be_bytes(buf))
  }

  /// Reads one big-endian `i16`.
  #[inline]
  pub fn i16(&mut self) -> Result<i16> {
    Ok(self.u16()? as i16)
  }

  /// Reads one big-endian `u32`.
  #[inline]
  pub fn u32(&mut self) -> Result<u32> {
    let raw = self.take(4)?;
    let mut buf = [0_u8; 4];
    buf.copy_from_slice(raw);
    Ok(u32::from_be_bytes(buf))
  }

  /// Reads one big-endian `i32`.
  #[inline]
  pub fn i32(&mut self) -> Result<i32> {
    Ok(self.u32()? as i32)
  }

  /// Reads one big-endian `u64`.
  #[inline]
  pub fn u64(&mut self) -> Result<u64> {
    let raw = self.take(8)?;
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(raw);
    Ok(u64::from_be_bytes(buf))
  }

  /// Reads one big-endian `i64`.
  #[inline]
  pub fn i64(&mut self) -> Result<i64> {
    Ok(self.u64()? as i64)
  }

  /// Reads one big-endian `i128`.
  #[inline]
  pub fn i128(&mut self) -> Result<i128> {
    let raw = self.take(16)?;
    let mut buf = [0_u8; 16];
    buf.copy_from_slice(raw);
    Ok(i128::from_be_bytes(buf))
  }

  /// Reads one big-endian `u128`.
  #[inline]
  pub fn u128(&mut self) -> Result<u128> {
    let raw = self.take(16)?;
    let mut buf = [0_u8; 16];
    buf.copy_from_slice(raw);
    Ok(u128::from_be_bytes(buf))
  }

  /// Reads one little-endian `f32`.
  #[inline]
  pub fn f32(&mut self) -> Result<f32> {
    let raw = self.take(4)?;
    let mut buf = [0_u8; 4];
    buf.copy_from_slice(raw);
    Ok(f32::from_le_bytes(buf))
  }

  /// Reads one little-endian `f64`.
  #[inline]
  pub fn f64(&mut self) -> Result<f64> {
    let raw = self.take(8)?;
    let mut buf = [0_u8; 8];
    buf.copy_from_slice(raw);
    Ok(f64::from_le_bytes(buf))
  }

  /// Reads one `u32` length and rejects a value above `max`.
  ///
  /// This is the only accepted way to size a variable-length allocation from
  /// untrusted bytes, so a huge prefix cannot force a huge reservation.
  pub fn bounded_len(&mut self, max: usize) -> Result<usize> {
    let len = self.u32()? as usize;
    if len > max {
      return Err(Error::Codec("wire length bound"));
    }
    Ok(len)
  }

  /// Reads a length-prefixed byte string.
  #[inline]
  pub fn raw(&mut self) -> Result<&'a [u8]> {
    let len = self.u32()? as usize;
    self.take(len)
  }

  /// Reads a length-prefixed byte string bounded by `max`.
  pub fn raw_bounded(&mut self, max: usize) -> Result<&'a [u8]> {
    let len = self.bounded_len(max)?;
    self.take(len)
  }

  /// Reads a length-prefixed UTF-8 string.
  #[inline]
  pub fn str_ref(&mut self) -> Result<&'a str> {
    str::from_utf8(self.raw()?).map_err(|_| Error::Codec("wire utf8"))
  }

  /// Reads an optional length-prefixed byte string.
  pub fn opt_raw(&mut self) -> Result<Option<&'a [u8]>> {
    match self.u8()? {
      0 => Ok(None),
      1 => self.raw().map(Some),
      _ => Err(Error::Codec("wire optional tag")),
    }
  }

  /// Reads an optional boolean.
  #[inline]
  pub fn opt_bool(&mut self) -> Result<Option<bool>> {
    self.opt_with(Self::bool)
  }

  /// Reads an optional `u8`.
  #[inline]
  pub fn opt_u8(&mut self) -> Result<Option<u8>> {
    self.opt_with(Self::u8)
  }

  /// Reads an optional `u16`.
  #[inline]
  pub fn opt_u16(&mut self) -> Result<Option<u16>> {
    self.opt_with(Self::u16)
  }

  /// Reads an optional `u32`.
  #[inline]
  pub fn opt_u32(&mut self) -> Result<Option<u32>> {
    self.opt_with(Self::u32)
  }

  /// Reads an optional `u64`.
  #[inline]
  pub fn opt_u64(&mut self) -> Result<Option<u64>> {
    self.opt_with(Self::u64)
  }

  /// Reads an optional `i32`.
  #[inline]
  pub fn opt_i32(&mut self) -> Result<Option<i32>> {
    self.opt_with(Self::i32)
  }

  /// Reads an optional `i64`.
  #[inline]
  pub fn opt_i64(&mut self) -> Result<Option<i64>> {
    self.opt_with(Self::i64)
  }

  /// Reads an optional `f32`.
  #[inline]
  pub fn opt_f32(&mut self) -> Result<Option<f32>> {
    self.opt_with(Self::f32)
  }

  /// Reads an optional `f64`.
  #[inline]
  pub fn opt_f64(&mut self) -> Result<Option<f64>> {
    self.opt_with(Self::f64)
  }

  /// Reads an optional length-prefixed UTF-8 string.
  pub fn opt_str(&mut self) -> Result<Option<&'a str>> {
    match self.opt_raw()? {
      Some(raw) => str::from_utf8(raw)
        .map(Some)
        .map_err(|_| Error::Codec("wire utf8")),
      None => Ok(None),
    }
  }

  /// Reads one presence tag and then the value through `read`.
  fn opt_with<T>(&mut self, read: impl FnOnce(&mut Self) -> Result<T>) -> Result<Option<T>> {
    match self.u8()? {
      0 => Ok(None),
      1 => read(self).map(Some),
      _ => Err(Error::Codec("wire optional tag")),
    }
  }

  /// Whether every byte was consumed.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.pos == self.data.len()
  }
}

/// Bit marking a TLV tag as mandatory for every reader.
pub const TLV_CRITICAL: u16 = 0x8000;

/// Mask selecting the tag identifier without the [`TLV_CRITICAL`] bit.
pub const TLV_TAG_MASK: u16 = 0x7FFF;

/// Byte length of the envelope header `[ver][flags][core_len]`.
pub const ENVELOPE_HEADER_LEN: usize = 4;

/// Byte length of one TLV item header `[tag][len]`.
pub const TLV_HEADER_LEN: usize = 6;

/// Builds a critical tag from its 15-bit identifier.
#[inline]
pub const fn tlv_critical(id: u16) -> u16 {
  (id & TLV_TAG_MASK) | TLV_CRITICAL
}

/// Whether `tag` carries the [`TLV_CRITICAL`] bit.
#[inline]
pub const fn tlv_is_critical(tag: u16) -> bool {
  tag & TLV_CRITICAL != 0
}

/// Returns the 15-bit identifier of `tag`.
#[inline]
pub const fn tlv_id(tag: u16) -> u16 {
  tag & TLV_TAG_MASK
}

/// Builds one forward-compatible persistent value.
///
/// Fields written through [`EnvelopeWriter::core`] form the fixed core body.
/// Extensions go through [`EnvelopeWriter::tlv`]; the first call seals the core
/// length, so a newer writer can only grow the core before any trailer item.
#[derive(Debug, Clone, Default)]
pub struct EnvelopeWriter {
  wire: WireWriter,
  sealed: bool,
}

impl EnvelopeWriter {
  /// Starts an envelope with format `ver` and `flags`.
  pub fn new(ver: u8, flags: u8) -> Self {
    let mut wire = WireWriter::with_capacity(64);
    wire.u8(ver);
    wire.u8(flags);
    wire.u16(0);
    Self {
      wire,
      sealed: false,
    }
  }

  /// Writer over the core body; only valid before the first trailer item.
  pub fn core(&mut self) -> Result<&mut WireWriter> {
    if self.sealed {
      return Err(Error::Codec("wire envelope core is sealed"));
    }
    Ok(&mut self.wire)
  }

  /// Appends one TLV item, sealing the core body first.
  pub fn tlv(&mut self, tag: u16, payload: &[u8]) -> Result<()> {
    self.seal()?;
    self.wire.u16(tag);
    self
      .wire
      .u32(u32::try_from(payload.len()).map_err(|_| Error::Codec("wire length"))?);
    self.wire.buf.extend_from_slice(payload);
    Ok(())
  }

  /// Builds one TLV payload with `write` and appends it.
  pub fn tlv_with(
    &mut self,
    tag: u16,
    write: impl FnOnce(&mut WireWriter) -> Result<()>,
  ) -> Result<()> {
    let mut payload = WireWriter::with_capacity(32);
    write(&mut payload)?;
    self.tlv(tag, &payload.buf)
  }

  /// Seals the core length and returns the encoded value.
  pub fn finish(mut self) -> Result<Vec<u8>> {
    self.seal()?;
    Ok(self.wire.buf)
  }

  fn seal(&mut self) -> Result<()> {
    if self.sealed {
      return Ok(());
    }
    let core_len = u16::try_from(self.wire.buf.len() - ENVELOPE_HEADER_LEN)
      .map_err(|_| Error::Codec("wire envelope core length"))?;
    self.wire.buf[2..ENVELOPE_HEADER_LEN].copy_from_slice(&core_len.to_be_bytes());
    self.sealed = true;
    Ok(())
  }
}

/// One decoded TLV trailer item.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tlv<'a> {
  tag: u16,
  payload: &'a [u8],
}

impl<'a> Tlv<'a> {
  /// Raw tag including the [`TLV_CRITICAL`] bit.
  #[inline]
  pub const fn tag(self) -> u16 {
    self.tag
  }

  /// Tag identifier without the critical bit.
  #[inline]
  pub const fn id(self) -> u16 {
    tlv_id(self.tag)
  }

  /// Whether the field is critical.
  #[inline]
  pub const fn is_critical(self) -> bool {
    tlv_is_critical(self.tag)
  }

  /// Raw payload bytes.
  #[inline]
  pub const fn payload(self) -> &'a [u8] {
    self.payload
  }

  /// Reader over the payload bytes.
  #[inline]
  pub const fn reader(self) -> WireReader<'a> {
    WireReader::new(self.payload)
  }
}

/// Bounds-checked reader for one enveloped value.
///
/// The core body is bounded by `core_len`, so unknown trailing core bytes that
/// a newer writer appended never reach the trailer cursor.
#[derive(Debug, Clone, Copy)]
pub struct EnvelopeReader<'a> {
  ver: u8,
  flags: u8,
  core: WireReader<'a>,
  core_len: usize,
  trailer: &'a [u8],
  trailer_pos: usize,
}

impl<'a> EnvelopeReader<'a> {
  /// Parses the envelope header and splits core from trailer.
  pub fn parse(data: &'a [u8]) -> Result<Self> {
    let header = WireReader::new(data).take(ENVELOPE_HEADER_LEN)?;
    let ver = header[0];
    let flags = header[1];
    let core_len = usize::from(u16::from_be_bytes([header[2], header[3]]));
    let core_end = ENVELOPE_HEADER_LEN
      .checked_add(core_len)
      .ok_or(Error::Codec("wire envelope core length"))?;
    let core = data
      .get(ENVELOPE_HEADER_LEN..core_end)
      .ok_or(Error::Codec("wire truncated"))?;
    let trailer = data.get(core_end..).ok_or(Error::Codec("wire truncated"))?;
    Ok(Self {
      ver,
      flags,
      core: WireReader::new(core),
      core_len,
      trailer,
      trailer_pos: 0,
    })
  }

  /// Persisted format version.
  #[inline]
  pub const fn version(&self) -> u8 {
    self.ver
  }

  /// Requires the persisted format version to equal `ver`.
  ///
  /// Every codec calls this before decoding a core body, so a value written by
  /// an incompatible format is rejected instead of misread.
  #[inline]
  pub const fn expect_ver(&self, ver: u8) -> Result<()> {
    if self.ver == ver {
      Ok(())
    } else {
      Err(Error::Codec("wire version"))
    }
  }

  /// Persisted format flags.
  #[inline]
  pub const fn flags(&self) -> u8 {
    self.flags
  }

  /// Declared core body length.
  #[inline]
  pub const fn core_len(&self) -> usize {
    self.core_len
  }

  /// Reader over the core body.
  #[inline]
  pub fn core(&mut self) -> &mut WireReader<'a> {
    &mut self.core
  }

  /// Unread core bytes that a newer writer appended.
  #[inline]
  pub fn core_remaining(&self) -> usize {
    self.core.remaining()
  }

  /// Returns the next TLV item whose identifier appears in `known`.
  ///
  /// Unknown non-critical items are skipped; an unknown critical item is an
  /// error because dropping it would change persisted semantics.
  pub fn next_tlv(&mut self, known: &[u16]) -> Result<Option<Tlv<'a>>> {
    loop {
      let rest = self
        .trailer
        .get(self.trailer_pos..)
        .ok_or(Error::Codec("wire truncated"))?;
      if rest.is_empty() {
        return Ok(None);
      }
      if rest.len() < TLV_HEADER_LEN {
        return Err(Error::Codec("wire tlv truncated"));
      }
      let tag = u16::from_be_bytes([rest[0], rest[1]]);
      let len = u32::from_be_bytes([rest[2], rest[3], rest[4], rest[5]]) as usize;
      let payload_end = TLV_HEADER_LEN
        .checked_add(len)
        .ok_or(Error::Codec("wire tlv length"))?;
      let payload = rest
        .get(TLV_HEADER_LEN..payload_end)
        .ok_or(Error::Codec("wire tlv truncated"))?;
      self.trailer_pos += payload_end;
      if known.contains(&tlv_id(tag)) {
        return Ok(Some(Tlv { tag, payload }));
      }
      if tlv_is_critical(tag) {
        return Err(Error::Codec("wire unknown critical tlv tag"));
      }
    }
  }
}
