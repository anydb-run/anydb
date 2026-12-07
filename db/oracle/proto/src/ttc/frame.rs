//! TTC message framing inside a TNS data packet.
//!
//! Every message carries a length prefix, a one-byte message kind and its
//! body. Versions at or above 315 negotiate the `NSPTL` 32-bit extension: a
//! `0xffff` prefix marker followed by a `u32` length. The long form keeps the
//! 8-byte TNS header untouched because fragmentation stays at the TNS layer.

use crate::{Error, MAX_TNS_PACKET, Result};

/// TTC protocol negotiation message.
pub const TTC_MSG_PROTOCOL: u8 = 1;
/// TTC data type negotiation message.
pub const TTC_MSG_DATA_TYPE: u8 = 2;
/// TTC function call message.
pub const TTC_MSG_FUNCTION: u8 = 3;
/// TTC `ORA-xxxxx` error message.
pub const TTC_MSG_ERROR: u8 = 4;
/// TTC warning message.
pub const TTC_MSG_WARNING: u8 = 5;
/// TTC row header message.
pub const TTC_MSG_ROW_HEADER: u8 = 6;
/// TTC row data message.
pub const TTC_MSG_ROW_DATA: u8 = 7;
/// TTC status message.
pub const TTC_MSG_STATUS: u8 = 9;
/// TTC LOB chunk message.
pub const TTC_MSG_LOB: u8 = 12;

/// `NSPTL` marker announcing a 32-bit length prefix.
pub const NSPTL_LONG_MARKER: u16 = 0xffff;
/// Length of the short TTC length prefix.
pub const NSPTL_SHORT_LEN: usize = 2;
/// Length of the long TTC length prefix, marker included.
pub const NSPTL_LONG_LEN: usize = 6;

/// Kind of one TTC message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TtcMsgKind {
  /// Version and SDU negotiation.
  Protocol,
  /// Data type negotiation.
  DataType,
  /// Remote function call.
  Function,
  /// Oracle error diagnostic.
  Error,
  /// Oracle warning diagnostic.
  Warning,
  /// Row metadata.
  RowHeader,
  /// Row values.
  RowData,
  /// Execution status.
  Status,
  /// Large object chunk.
  Lob,
}

impl TtcMsgKind {
  /// Wire discriminant of this message kind.
  #[inline]
  #[must_use]
  pub const fn as_u8(self) -> u8 {
    match self {
      Self::Protocol => TTC_MSG_PROTOCOL,
      Self::DataType => TTC_MSG_DATA_TYPE,
      Self::Function => TTC_MSG_FUNCTION,
      Self::Error => TTC_MSG_ERROR,
      Self::Warning => TTC_MSG_WARNING,
      Self::RowHeader => TTC_MSG_ROW_HEADER,
      Self::RowData => TTC_MSG_ROW_DATA,
      Self::Status => TTC_MSG_STATUS,
      Self::Lob => TTC_MSG_LOB,
    }
  }

  /// Decodes a wire discriminant.
  #[inline]
  #[must_use]
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      TTC_MSG_PROTOCOL => Some(Self::Protocol),
      TTC_MSG_DATA_TYPE => Some(Self::DataType),
      TTC_MSG_FUNCTION => Some(Self::Function),
      TTC_MSG_ERROR => Some(Self::Error),
      TTC_MSG_WARNING => Some(Self::Warning),
      TTC_MSG_ROW_HEADER => Some(Self::RowHeader),
      TTC_MSG_ROW_DATA => Some(Self::RowData),
      TTC_MSG_STATUS => Some(Self::Status),
      TTC_MSG_LOB => Some(Self::Lob),
      _ => None,
    }
  }
}

/// One decoded TTC message borrowing its body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TtcFrame<'a> {
  /// Message kind.
  pub kind: TtcMsgKind,
  /// Message body without the kind byte.
  pub body: &'a [u8],
}

impl<'a> TtcFrame<'a> {
  /// Byte length of this message on the wire.
  #[must_use]
  pub const fn frame_len(&self) -> usize {
    if self.body.len() < NSPTL_LONG_MARKER as usize - 1 {
      NSPTL_SHORT_LEN + 1 + self.body.len()
    } else {
      NSPTL_LONG_LEN + 1 + self.body.len()
    }
  }

  /// Decodes one message and reports how many bytes it consumed.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NeedBytes`] when a prefix or body is incomplete,
  /// [`Error::BadTtcKind`] for an unknown kind and [`Error::BadTtcLength`] for
  /// a prefix that cannot describe its message.
  pub fn decode(buf: &'a [u8]) -> Result<(Self, usize)> {
    let Some([hi, lo]) = buf.get(..NSPTL_SHORT_LEN) else {
      return Err(Error::NeedBytes {
        need: NSPTL_SHORT_LEN,
        got: buf.len(),
      });
    };
    let short_len = u16::from_be_bytes([*hi, *lo]);
    if short_len == NSPTL_LONG_MARKER {
      return Self::decode_long(buf);
    }
    let len = usize::from(short_len);
    if len == 0 {
      return Err(Error::BadTtcLength);
    }
    let total = NSPTL_SHORT_LEN
      .checked_add(len)
      .ok_or(Error::BadTtcLength)?;
    if total > MAX_TNS_PACKET {
      return Err(Error::TtcFrameTooLarge(total));
    }
    let kind = *buf.get(NSPTL_SHORT_LEN).ok_or(Error::NeedBytes {
      need: NSPTL_SHORT_LEN + 1,
      got: buf.len(),
    })?;
    let kind = TtcMsgKind::from_u8(kind).ok_or(Error::BadTtcKind(kind))?;
    let body = buf
      .get(NSPTL_SHORT_LEN + 1..total)
      .ok_or(Error::NeedBytes {
        need: total,
        got: buf.len(),
      })?;
    Ok((Self { kind, body }, total))
  }

  fn decode_long(buf: &'a [u8]) -> Result<(Self, usize)> {
    let raw = buf
      .get(NSPTL_SHORT_LEN..NSPTL_LONG_LEN)
      .ok_or(Error::NeedBytes {
        need: NSPTL_LONG_LEN,
        got: buf.len(),
      })?;
    let [a, b, c, d] = raw else {
      return Err(Error::BadTtcLength);
    };
    let len = u32::from_be_bytes([*a, *b, *c, *d]);
    let len = usize::try_from(len).map_err(|_| Error::BadTtcLength)?;
    if len == 0 {
      return Err(Error::BadTtcLength);
    }
    let total = NSPTL_LONG_LEN.checked_add(len).ok_or(Error::BadTtcLength)?;
    if total > MAX_TNS_PACKET {
      return Err(Error::TtcFrameTooLarge(total));
    }
    let kind = *buf.get(NSPTL_LONG_LEN).ok_or(Error::NeedBytes {
      need: NSPTL_LONG_LEN + 1,
      got: buf.len(),
    })?;
    let kind = TtcMsgKind::from_u8(kind).ok_or(Error::BadTtcKind(kind))?;
    let body = buf.get(NSPTL_LONG_LEN + 1..total).ok_or(Error::NeedBytes {
      need: total,
      got: buf.len(),
    })?;
    Ok((Self { kind, body }, total))
  }

  /// Appends this message to `out`, choosing the shortest length prefix.
  ///
  /// # Errors
  ///
  /// Returns [`Error::TtcFrameTooLarge`] when the body exceeds the ceiling.
  pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
    let len = self.body.len().checked_add(1).ok_or(Error::BadTtcLength)?;
    if len + NSPTL_LONG_LEN > MAX_TNS_PACKET {
      return Err(Error::TtcFrameTooLarge(len));
    }
    if len < usize::from(NSPTL_LONG_MARKER) {
      let len = u16::try_from(len).map_err(|_| Error::BadTtcLength)?;
      out.extend_from_slice(&len.to_be_bytes());
    } else {
      out.extend_from_slice(&NSPTL_LONG_MARKER.to_be_bytes());
      let len = u32::try_from(len).map_err(|_| Error::TtcFrameTooLarge(len))?;
      out.extend_from_slice(&len.to_be_bytes());
    }
    out.push(self.kind.as_u8());
    out.extend_from_slice(self.body);
    Ok(())
  }
}

/// Incremental TTC message writer over caller-provided scratch storage.
///
/// `finish` upgrades the short prefix to the `NSPTL` long form when the body
/// outgrows the 16-bit length, so callers never pre-size a frame.
#[derive(Debug)]
pub struct TtcWriter<'a> {
  out: &'a mut Vec<u8>,
  start: usize,
  long: bool,
}

impl<'a> TtcWriter<'a> {
  /// Starts a short-prefix message.
  #[must_use]
  pub fn begin(kind: TtcMsgKind, out: &'a mut Vec<u8>) -> Self {
    let start = out.len();
    out.extend_from_slice(&[0, 0, kind.as_u8()]);
    Self {
      out,
      start,
      long: false,
    }
  }

  /// Starts an explicitly long-prefix message.
  #[must_use]
  pub fn begin_long(kind: TtcMsgKind, out: &'a mut Vec<u8>) -> Self {
    let start = out.len();
    out.extend_from_slice(&[0xff, 0xff, 0, 0, 0, 0, kind.as_u8()]);
    Self {
      out,
      start,
      long: true,
    }
  }

  /// Appends one byte.
  pub fn put_u8(&mut self, value: u8) {
    self.out.push(value);
  }

  /// Appends a big-endian `u16`.
  pub fn put_u16(&mut self, value: u16) {
    self.out.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends a big-endian `u32`.
  pub fn put_u32(&mut self, value: u32) {
    self.out.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends a big-endian `u64`.
  pub fn put_u64(&mut self, value: u64) {
    self.out.extend_from_slice(&value.to_be_bytes());
  }

  /// Appends raw bytes.
  pub fn put_bytes(&mut self, src: &[u8]) {
    self.out.extend_from_slice(src);
  }

  /// Appends a `u16` length prefix followed by `src`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::TtcFrameTooLarge`] when `src` does not fit a `u16`.
  pub fn put_sized(&mut self, src: &[u8]) -> Result<()> {
    let len = u16::try_from(src.len()).map_err(|_| Error::TtcFrameTooLarge(src.len()))?;
    self.put_u16(len);
    self.put_bytes(src);
    Ok(())
  }

  /// Appends a `u32` length prefix followed by `src`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::TtcFrameTooLarge`] when `src` does not fit a `u32`.
  pub fn put_sized32(&mut self, src: &[u8]) -> Result<()> {
    let len = u32::try_from(src.len()).map_err(|_| Error::TtcFrameTooLarge(src.len()))?;
    self.put_u32(len);
    self.put_bytes(src);
    Ok(())
  }

  /// Patches the length prefix and completes the message.
  ///
  /// # Errors
  ///
  /// Returns [`Error::TtcFrameTooLarge`] when the body exceeds the ceiling or
  /// [`Error::BadTtcLength`] when the scratch buffer was truncated.
  pub fn finish(mut self) -> Result<()> {
    let prefix_len = if self.long {
      NSPTL_LONG_LEN
    } else {
      NSPTL_SHORT_LEN
    };
    let body_len = self
      .out
      .len()
      .checked_sub(self.start)
      .and_then(|len| len.checked_sub(prefix_len))
      .ok_or(Error::BadTtcLength)?;
    if !self.long && body_len > usize::from(NSPTL_LONG_MARKER) - 1 {
      self.out.splice(
        self.start + NSPTL_SHORT_LEN..self.start + NSPTL_SHORT_LEN,
        [0; 4],
      );
      self.long = true;
    }
    let prefix_len = if self.long {
      NSPTL_LONG_LEN
    } else {
      NSPTL_SHORT_LEN
    };
    if body_len + prefix_len > MAX_TNS_PACKET {
      return Err(Error::TtcFrameTooLarge(body_len));
    }
    if self.long {
      let raw = self
        .out
        .get_mut(self.start..self.start + NSPTL_LONG_LEN)
        .ok_or(Error::BadTtcLength)?;
      raw[..2].copy_from_slice(&NSPTL_LONG_MARKER.to_be_bytes());
      let len = u32::try_from(body_len).map_err(|_| Error::TtcFrameTooLarge(body_len))?;
      raw[2..].copy_from_slice(&len.to_be_bytes());
    } else {
      let len = u16::try_from(body_len).map_err(|_| Error::BadTtcLength)?;
      let raw = self
        .out
        .get_mut(self.start..self.start + NSPTL_SHORT_LEN)
        .ok_or(Error::BadTtcLength)?;
      raw.copy_from_slice(&len.to_be_bytes());
    }
    Ok(())
  }
}
