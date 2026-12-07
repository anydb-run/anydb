//! RESP2/RESP3 frame model, streaming decoder and buffer encoder.
//!
//! The decoder borrows simple, bulk and aggregate payloads from the receive
//! buffer; only aggregate frames allocate their element list. The encoder
//! writes straight into an `hio_buf` buffer so a session never builds an
//! intermediate `String` for the wire body.

use core::str;

use hio_buf::LocalBufMut;

use crate::error::{Error, Result};

/// Maximum nesting depth accepted by the decoder and encoder.
pub const MAX_DEPTH: usize = 32;

/// Line terminator of every RESP frame.
pub const CRLF: &[u8; 2] = b"\r\n";

/// Wire dialect negotiated by `HELLO`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RespVersion {
  /// RESP2, the default dialect every client understands.
  #[default]
  Resp2,
  /// RESP3 with maps, sets, booleans, doubles and push frames.
  Resp3,
}

impl RespVersion {
  /// Numeric `HELLO` protocol version.
  #[inline]
  #[must_use]
  pub const fn hello_ver(self) -> u32 {
    match self {
      Self::Resp2 => 2,
      Self::Resp3 => 3,
    }
  }

  /// Resolves a `HELLO` protocol version, rejecting anything outside `2..=3`.
  #[inline]
  #[must_use]
  pub const fn from_hello_ver(raw: u32) -> Option<Self> {
    match raw {
      2 => Some(Self::Resp2),
      3 => Some(Self::Resp3),
      _ => None,
    }
  }
}

/// Ordered elements of one RESP array, set or push frame.
pub type RespArray<'a> = Vec<RespFrame<'a>>;

/// One key/value entry of a RESP3 map.
pub type RespMapEntry<'a> = (RespFrame<'a>, RespFrame<'a>);

/// Ordered entries of one RESP3 map frame.
pub type RespMap<'a> = Vec<RespMapEntry<'a>>;

/// One decoded RESP2/RESP3 frame.
#[derive(Debug, Clone, PartialEq)]
pub enum RespFrame<'a> {
  /// `+` simple string.
  Simple(&'a [u8]),
  /// `-` simple error.
  Error(&'a [u8]),
  /// `:` signed integer.
  Integer(i64),
  /// `$` bulk string, or a null bulk string.
  Bulk(Option<&'a [u8]>),
  /// `*` array, or a null array.
  Array(Option<RespArray<'a>>),
  /// `%` RESP3 map, or a null map.
  Map(Option<RespMap<'a>>),
  /// `~` RESP3 set, or a null set.
  Set(Option<RespArray<'a>>),
  /// `#` RESP3 boolean.
  Bool(bool),
  /// `,` RESP3 double.
  Double(f64),
  /// `_` RESP3 null.
  Null,
  /// `(` RESP3 big number encoded as decimal text.
  BigNumber(&'a [u8]),
  /// `=` RESP3 verbatim string including its `txt:` style prefix.
  Verbatim(&'a [u8]),
  /// `>` RESP3 out-of-band push frame.
  Push(RespArray<'a>),
}

impl<'a> RespFrame<'a> {
  /// Number of elements a caller must expect inside this aggregate.
  #[inline]
  #[must_use]
  pub fn element_cnt(&self) -> usize {
    match self {
      Self::Array(Some(item_li)) | Self::Set(Some(item_li)) | Self::Push(item_li) => item_li.len(),
      Self::Map(Some(pair_li)) => pair_li.len().saturating_mul(2),
      Self::Array(None)
      | Self::Set(None)
      | Self::Map(None)
      | Self::Simple(_)
      | Self::Error(_)
      | Self::Integer(_)
      | Self::Bulk(_)
      | Self::Bool(_)
      | Self::Double(_)
      | Self::Null
      | Self::BigNumber(_)
      | Self::Verbatim(_) => 0,
    }
  }
}

/// Encodes one frame into a fresh byte vector.
pub fn encode_vec(frame: &RespFrame<'_>, version: RespVersion) -> Result<Vec<u8>> {
  let mut out = LocalBufMut::new();
  encode(frame, version, &mut out)?;
  Ok(out.as_slice().to_vec())
}

/// Encodes one frame into `out` using the negotiated dialect.
pub fn encode(frame: &RespFrame<'_>, version: RespVersion, out: &mut LocalBufMut) -> Result<()> {
  encode_depth(frame, version, out, 0)
}

fn encode_depth(
  frame: &RespFrame<'_>,
  version: RespVersion,
  out: &mut LocalBufMut,
  depth: usize,
) -> Result<()> {
  if depth > MAX_DEPTH {
    return Err(Error::Depth);
  }
  match frame {
    RespFrame::Simple(raw) => {
      out.put_u8(b'+');
      out.put_slice(raw);
      out.put_slice(CRLF);
    }
    RespFrame::Error(raw) => {
      out.put_u8(b'-');
      out.put_slice(raw);
      out.put_slice(CRLF);
    }
    RespFrame::Integer(raw) => {
      out.put_u8(b':');
      put_i64(*raw, out);
      out.put_slice(CRLF);
    }
    RespFrame::Bulk(raw) => match raw {
      Some(bytes) => {
        out.put_u8(b'$');
        put_len(bytes.len(), out)?;
        out.put_slice(CRLF);
        out.put_slice(bytes);
        out.put_slice(CRLF);
      }
      None => out.put_slice(b"$-1\r\n"),
    },
    RespFrame::Array(raw) => match raw {
      Some(item_li) => {
        out.put_u8(b'*');
        put_len(item_li.len(), out)?;
        out.put_slice(CRLF);
        for item in item_li {
          encode_depth(item, version, out, depth + 1)?;
        }
      }
      None => out.put_slice(b"*-1\r\n"),
    },
    RespFrame::Map(raw) => {
      require_resp3(version)?;
      match raw {
        Some(pair_li) => {
          out.put_u8(b'%');
          put_len(pair_li.len(), out)?;
          out.put_slice(CRLF);
          for (key, value) in pair_li {
            encode_depth(key, version, out, depth + 1)?;
            encode_depth(value, version, out, depth + 1)?;
          }
        }
        None => out.put_slice(b"%-1\r\n"),
      }
    }
    RespFrame::Set(raw) => {
      require_resp3(version)?;
      match raw {
        Some(item_li) => {
          out.put_u8(b'~');
          put_len(item_li.len(), out)?;
          out.put_slice(CRLF);
          for item in item_li {
            encode_depth(item, version, out, depth + 1)?;
          }
        }
        None => out.put_slice(b"~-1\r\n"),
      }
    }
    RespFrame::Bool(raw) => {
      require_resp3(version)?;
      out.put_slice(if *raw { b"#t\r\n" } else { b"#f\r\n" });
    }
    RespFrame::Double(raw) => {
      require_resp3(version)?;
      encode_double(*raw, out);
    }
    RespFrame::Null => {
      if version == RespVersion::Resp3 {
        out.put_slice(b"_\r\n");
      } else {
        out.put_slice(b"$-1\r\n");
      }
    }
    RespFrame::BigNumber(raw) => {
      require_resp3(version)?;
      out.put_u8(b'(');
      out.put_slice(raw);
      out.put_slice(CRLF);
    }
    RespFrame::Verbatim(raw) => {
      require_resp3(version)?;
      out.put_u8(b'=');
      put_len(raw.len(), out)?;
      out.put_slice(CRLF);
      out.put_slice(raw);
      out.put_slice(CRLF);
    }
    RespFrame::Push(item_li) => {
      require_resp3(version)?;
      out.put_u8(b'>');
      put_len(item_li.len(), out)?;
      out.put_slice(CRLF);
      for item in item_li {
        encode_depth(item, version, out, depth + 1)?;
      }
    }
  }
  Ok(())
}

#[inline]
fn require_resp3(version: RespVersion) -> Result<()> {
  if version == RespVersion::Resp3 {
    Ok(())
  } else {
    Err(Error::Resp2Only)
  }
}

fn put_len(len: usize, out: &mut LocalBufMut) -> Result<()> {
  let raw = i64::try_from(len).map_err(|_| Error::Length)?;
  put_i64(raw, out);
  Ok(())
}

/// Writes a signed decimal integer without an intermediate allocation.
fn put_i64(raw: i64, out: &mut LocalBufMut) {
  let mut buf = [0_u8; 20];
  let mut idx = buf.len();
  let mut rest = raw.unsigned_abs();
  loop {
    idx -= 1;
    buf[idx] = b'0' + (rest % 10) as u8;
    rest /= 10;
    if rest == 0 {
      break;
    }
  }
  if raw < 0 {
    idx -= 1;
    buf[idx] = b'-';
  }
  out.put_slice(&buf[idx..]);
}

fn encode_double(raw: f64, out: &mut LocalBufMut) {
  out.put_u8(b',');
  if raw.is_nan() {
    out.put_slice(b"nan");
  } else if raw.is_infinite() {
    if raw.is_sign_negative() {
      out.put_slice(b"-inf");
    } else {
      out.put_slice(b"inf");
    }
  } else {
    out.put_slice(raw.to_string().as_bytes());
  }
  out.put_slice(CRLF);
}

/// Streaming decoder over one receive buffer.
///
/// A caller keeps the decoder across reads: [`Self::next_frame`] returns
/// `Ok(None)` while the buffer only holds a partial frame, so the receive loop
/// can read more bytes and resume at the same position.
#[derive(Debug, Clone)]
pub struct RespDecoder<'a> {
  raw: &'a [u8],
  pos: usize,
}

impl<'a> RespDecoder<'a> {
  /// Wraps the currently received bytes.
  #[inline]
  #[must_use]
  pub const fn new(raw: &'a [u8]) -> Self {
    Self { raw, pos: 0 }
  }

  /// Bytes consumed by every frame decoded so far.
  #[inline]
  #[must_use]
  pub const fn position(&self) -> usize {
    self.pos
  }

  /// Whether the whole buffer has been consumed.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.pos >= self.raw.len()
  }

  /// Decodes the next complete frame, or `None` at the buffer end.
  pub fn next_frame(&mut self) -> Result<Option<RespFrame<'a>>> {
    if self.is_empty() {
      return Ok(None);
    }
    let start = self.pos;
    match self.parse(0) {
      Ok(frame) => Ok(Some(frame)),
      Err(Error::Incomplete) => {
        self.pos = start;
        Err(Error::Incomplete)
      }
      Err(err) => Err(err),
    }
  }

  fn parse(&mut self, depth: usize) -> Result<RespFrame<'a>> {
    if depth > MAX_DEPTH {
      return Err(Error::Depth);
    }
    let tag = self.next_byte()?;
    match tag {
      b'+' => Ok(RespFrame::Simple(self.read_line()?)),
      b'-' => Ok(RespFrame::Error(self.read_line()?)),
      b':' => Ok(RespFrame::Integer(parse_i64(self.read_line()?)?)),
      b'$' => self.parse_bulk().map(RespFrame::Bulk),
      b'*' => self.parse_array(depth).map(RespFrame::Array),
      b'%' => self.parse_map(depth).map(RespFrame::Map),
      b'~' => self.parse_array(depth).map(RespFrame::Set),
      b'#' => self.parse_bool(),
      b',' => self.parse_double(),
      b'_' => {
        self.expect_crlf()?;
        Ok(RespFrame::Null)
      }
      b'(' => Ok(RespFrame::BigNumber(self.read_line()?)),
      b'=' => self.parse_verbatim().map(RespFrame::Verbatim),
      b'>' => self.parse_push(depth).map(RespFrame::Push),
      other => Err(Error::TypeByte(other)),
    }
  }

  fn next_byte(&mut self) -> Result<u8> {
    let byte = self.raw.get(self.pos).copied().ok_or(Error::Incomplete)?;
    self.pos += 1;
    Ok(byte)
  }

  fn read_line(&mut self) -> Result<&'a [u8]> {
    let rest = self.raw.get(self.pos..).ok_or(Error::Incomplete)?;
    let end = rest
      .windows(CRLF.len())
      .position(|win| win == CRLF)
      .ok_or(Error::Incomplete)?;
    let line = &rest[..end];
    self.pos += end + CRLF.len();
    Ok(line)
  }

  fn read_bytes(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self.pos.checked_add(len).ok_or(Error::Length)?;
    let raw = self.raw.get(self.pos..end).ok_or(Error::Incomplete)?;
    self.pos = end;
    Ok(raw)
  }

  fn expect_crlf(&mut self) -> Result<()> {
    if self
      .raw
      .get(self.pos..)
      .is_some_and(|rest| rest.starts_with(CRLF))
    {
      self.pos += CRLF.len();
      Ok(())
    } else if self.raw.len() < self.pos + CRLF.len() {
      Err(Error::Incomplete)
    } else {
      Err(Error::Length)
    }
  }

  fn parse_len(&mut self) -> Result<Option<usize>> {
    let raw = parse_i64(self.read_line()?)?;
    if raw < 0 {
      return Ok(None);
    }
    usize::try_from(raw).map(Some).map_err(|_| Error::Length)
  }

  fn parse_bulk(&mut self) -> Result<Option<&'a [u8]>> {
    let Some(len) = self.parse_len()? else {
      return Ok(None);
    };
    let raw = self.read_bytes(len)?;
    self.expect_crlf()?;
    Ok(Some(raw))
  }

  fn parse_array(&mut self, depth: usize) -> Result<Option<RespArray<'a>>> {
    let Some(cnt) = self.parse_len()? else {
      return Ok(None);
    };
    if cnt > self.remaining() {
      return Err(Error::Length);
    }
    let mut item_li = Vec::with_capacity(cnt);
    for _ in 0..cnt {
      item_li.push(self.parse(depth + 1)?);
    }
    Ok(Some(item_li))
  }

  fn parse_map(&mut self, depth: usize) -> Result<Option<RespMap<'a>>> {
    let Some(cnt) = self.parse_len()? else {
      return Ok(None);
    };
    if cnt.saturating_mul(2) > self.remaining() {
      return Err(Error::Length);
    }
    let mut pair_li = Vec::with_capacity(cnt);
    for _ in 0..cnt {
      pair_li.push((self.parse(depth + 1)?, self.parse(depth + 1)?));
    }
    Ok(Some(pair_li))
  }

  fn parse_push(&mut self, depth: usize) -> Result<RespArray<'a>> {
    self.parse_array(depth)?.ok_or(Error::Length)
  }

  fn parse_bool(&mut self) -> Result<RespFrame<'a>> {
    let raw = self.next_byte()?;
    self.expect_crlf()?;
    match raw {
      b't' => Ok(RespFrame::Bool(true)),
      b'f' => Ok(RespFrame::Bool(false)),
      other => Err(Error::TypeByte(other)),
    }
  }

  fn parse_double(&mut self) -> Result<RespFrame<'a>> {
    let raw = self.read_line()?;
    match raw {
      b"nan" => Ok(RespFrame::Double(f64::NAN)),
      b"inf" => Ok(RespFrame::Double(f64::INFINITY)),
      b"-inf" => Ok(RespFrame::Double(f64::NEG_INFINITY)),
      _ => {
        let text = str::from_utf8(raw).map_err(|_| Error::Double)?;
        let value = text.parse::<f64>().map_err(|_| Error::Double)?;
        Ok(RespFrame::Double(value))
      }
    }
  }

  fn parse_verbatim(&mut self) -> Result<&'a [u8]> {
    let Some(len) = self.parse_len()? else {
      return Err(Error::Length);
    };
    let raw = self.read_bytes(len)?;
    self.expect_crlf()?;
    Ok(raw)
  }

  #[inline]
  fn remaining(&self) -> usize {
    self.raw.len().saturating_sub(self.pos)
  }
}

fn parse_i64(raw: &[u8]) -> Result<i64> {
  let text = str::from_utf8(raw).map_err(|_| Error::Integer)?;
  text.parse::<i64>().map_err(|_| Error::Integer)
}
