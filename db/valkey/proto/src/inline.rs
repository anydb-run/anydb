//! Inline command parsing and the mixed RESP/inline request decoder.
//!
//! A Valkey client request is either a RESP multibulk array whose first byte is
//! `*` or an inline line terminated by `\r\n` or `\n`. [`RequestDecoder`] picks
//! the form per request, so a pipelined batch may freely mix both.
//!
//! [`parse_inline`] mirrors Valkey's `sdssplitargs`: single and double quotes,
//! `\xNN` hexadecimal escapes and the `\n \r \t \b \a` shorthands inside double
//! quotes, and `\'` inside single quotes. A token without any quote is returned
//! as a borrow into the input line; only tokens that need unescaping allocate.

use hio_buf::LocalBuf;

use crate::{
  INLINE_MAX_BYTES,
  command::CmdArgLi,
  error::{Error, Result},
  frame::{RespCmdCursor, RespDecoder, RespFrame},
  frame_cmd::{CmdLimit, parse_resp_cmd},
};

/// One command argument, borrowed from the request buffer or unescaped inline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CmdArg<'a> {
  /// Zero-copy slice of the request buffer.
  Borrowed(&'a [u8]),
  /// Unescaped inline token that no longer maps to one contiguous slice.
  Owned(Vec<u8>),
}

impl CmdArg<'_> {
  /// Argument bytes regardless of storage.
  #[inline]
  #[must_use]
  pub fn as_bytes(&self) -> &[u8] {
    match self {
      Self::Borrowed(raw) => raw,
      Self::Owned(raw) => raw,
    }
  }
}

/// One decoded inbound request.
#[derive(Debug, Clone, PartialEq)]
pub enum Request<'a> {
  /// A complete RESP2 or RESP3 frame.
  Frame(RespFrame<'a>),
  /// An inline command line split, with arguments in wire order.
  Inline(Vec<CmdArg<'a>>),
}

/// Splits one inline command line into arguments.
///
/// The line may include its trailing `\r\n` or `\n`; at most one terminator is
/// stripped. Blank-only lines yield an empty argument list. Raw NUL bytes and
/// unbalanced quotes fail with [`Error::Inline`] (binary NUL payloads are
/// passed via `\x00` inside double quotes), and a line longer than
/// [`INLINE_MAX_BYTES`] fails with [`Error::InlineTooLong`].
pub fn parse_inline(line: &[u8]) -> Result<Vec<CmdArg<'_>>> {
  let mut arg_li = Vec::new();
  parse_inline_with(line, |arg| arg_li.push(arg))?;
  Ok(arg_li)
}

/// Splits one inline command line directly into a reusable [`CmdArgLi`] buffer.
pub(crate) fn parse_inline_into<'a>(line: &'a [u8], out: &mut CmdArgLi<'a>) -> Result<()> {
  out.clear();
  parse_inline_with(line, |arg| out.push(arg))
}

fn parse_inline_with<'a>(line: &'a [u8], mut push: impl FnMut(CmdArg<'a>)) -> Result<()> {
  let line = strip_terminator(line);
  if line.len() > INLINE_MAX_BYTES {
    return Err(Error::InlineTooLong);
  }
  if line.contains(&0) {
    return Err(Error::Inline);
  }
  let mut idx = 0;
  while idx < line.len() {
    while idx < line.len() && is_blank(line[idx]) {
      idx += 1;
    }
    if idx >= line.len() {
      break;
    }
    let (arg, next) = parse_token(line, idx)?;
    push(arg);
    idx = next;
  }
  Ok(())
}

/// Parses one token starting at `start`, returning it and the next byte index.
fn parse_token(line: &[u8], start: usize) -> Result<(CmdArg<'_>, usize)> {
  let mut idx = start;
  let mut lit_end = start;
  let mut owned: Option<Vec<u8>> = None;
  let mut in_double = false;
  let mut in_single = false;
  loop {
    if idx >= line.len() {
      if in_double || in_single {
        return Err(Error::Inline);
      }
      break;
    }
    let byte = line[idx];
    if in_double {
      if byte == b'\\' {
        let Some(&esc) = line.get(idx + 1) else {
          return Err(Error::Inline);
        };
        if esc == b'x' {
          if idx + 3 >= line.len() || !is_hex(line[idx + 2]) || !is_hex(line[idx + 3]) {
            return Err(Error::Inline);
          }
          let decoded = hex_val(line[idx + 2]) * 16 + hex_val(line[idx + 3]);
          push_byte(&mut owned, line, start, lit_end, decoded);
          idx += 4;
        } else {
          push_byte(&mut owned, line, start, lit_end, unescape(esc));
          idx += 2;
        }
      } else if byte == b'"' {
        materialize(&mut owned, line, start, lit_end);
        idx += 1;
        if idx < line.len() && !is_blank(line[idx]) {
          return Err(Error::Inline);
        }
        break;
      } else {
        push_byte(&mut owned, line, start, lit_end, byte);
        idx += 1;
      }
    } else if in_single {
      if byte == b'\\' && idx + 1 < line.len() && line[idx + 1] == b'\'' {
        push_byte(&mut owned, line, start, lit_end, b'\'');
        idx += 2;
      } else if byte == b'\'' {
        materialize(&mut owned, line, start, lit_end);
        idx += 1;
        if idx < line.len() && !is_blank(line[idx]) {
          return Err(Error::Inline);
        }
        break;
      } else {
        push_byte(&mut owned, line, start, lit_end, byte);
        idx += 1;
      }
    } else {
      match byte {
        _ if is_blank(byte) => {
          idx += 1;
          break;
        }
        b'"' => {
          if idx > start {
            return Err(Error::Inline);
          }
          materialize(&mut owned, line, start, lit_end);
          in_double = true;
          idx += 1;
        }
        b'\'' => {
          if idx > start {
            return Err(Error::Inline);
          }
          materialize(&mut owned, line, start, lit_end);
          in_single = true;
          idx += 1;
        }
        _ => {
          push_literal(&mut owned, &mut lit_end, idx, byte);
          idx += 1;
        }
      }
    }
  }
  let arg = match owned {
    Some(raw) => CmdArg::Owned(raw),
    None => CmdArg::Borrowed(&line[start..lit_end]),
  };
  Ok((arg, idx))
}

/// Appends one literal byte, keeping the borrowed prefix contiguous.
fn push_literal(owned: &mut Option<Vec<u8>>, lit_end: &mut usize, idx: usize, byte: u8) {
  match owned {
    Some(raw) => raw.push(byte),
    None => *lit_end = idx + 1,
  }
}

/// Appends one decoded byte, copying the borrowed prefix on first use.
fn push_byte(owned: &mut Option<Vec<u8>>, line: &[u8], start: usize, lit_end: usize, byte: u8) {
  match owned {
    Some(raw) => raw.push(byte),
    None => {
      let mut raw = line[start..lit_end].to_vec();
      raw.push(byte);
      *owned = Some(raw);
    }
  }
}

/// Switches a token to owned storage without appending anything.
fn materialize(owned: &mut Option<Vec<u8>>, line: &[u8], start: usize, lit_end: usize) {
  if owned.is_none() {
    *owned = Some(line[start..lit_end].to_vec());
  }
}

/// Strips at most one inline line terminator.
fn strip_terminator(line: &[u8]) -> &[u8] {
  if let Some(stripped) = line.strip_suffix(b"\r\n") {
    stripped
  } else {
    line.strip_suffix(b"\n").unwrap_or(line)
  }
}

/// Whitespace skipped between inline arguments, matching C `isspace`.
const fn is_blank(byte: u8) -> bool {
  matches!(byte, b' ' | b'\t' | b'\n' | b'\x0b' | b'\x0c' | b'\r')
}

const fn is_hex(byte: u8) -> bool {
  byte.is_ascii_hexdigit()
}

fn hex_val(byte: u8) -> u8 {
  match byte {
    b'0'..=b'9' => byte - b'0',
    _ => byte.to_ascii_lowercase() - b'a' + 10,
  }
}

const fn unescape(byte: u8) -> u8 {
  match byte {
    b'n' => b'\n',
    b'r' => b'\r',
    b't' => b'\t',
    b'b' => 8,
    b'a' => 7,
    other => other,
  }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum CursorMode {
  #[default]
  Idle,
  Inline {
    scanned: usize,
  },
  Multibulk,
}

/// Connection-scoped incremental parse cursor persisted across
/// [`Error::Incomplete`] reads for both RESP multibulk and inline commands.
#[derive(Debug, Clone, Default)]
pub struct RequestCursor {
  leading_skip: usize,
  mode: CursorMode,
  resp: RespCmdCursor,
}

impl RequestCursor {
  /// Creates an idle cursor ready for the next request.
  #[inline]
  #[must_use]
  pub const fn new() -> Self {
    Self {
      leading_skip: 0,
      mode: CursorMode::Idle,
      resp: RespCmdCursor::new(),
    }
  }

  /// Resets the cursor to idle while preserving allocated span capacity.
  #[inline]
  pub fn reset(&mut self) {
    self.leading_skip = 0;
    self.mode = CursorMode::Idle;
    self.resp.reset();
  }

  /// Returns the inner RESP multibulk cursor for diagnostics and testing.
  #[inline]
  #[must_use]
  pub const fn resp(&self) -> &RespCmdCursor {
    &self.resp
  }
}

/// Decodes a pipelined stream of RESP arrays and inline command lines.
///
/// A partial request leaves [`Self::position`] unchanged and returns
/// [`Error::Incomplete`], so the session can append bytes and retry. Blank
/// inline lines are skipped.
#[derive(Debug, Clone)]
pub struct RequestDecoder<'a> {
  raw: &'a [u8],
  pos: usize,
}

impl<'a> RequestDecoder<'a> {
  /// Wraps the currently received bytes.
  #[inline]
  #[must_use]
  pub const fn new(raw: &'a [u8]) -> Self {
    Self { raw, pos: 0 }
  }

  /// Wraps a frozen `hio_buf` receive buffer without copying it.
  #[inline]
  #[must_use]
  pub fn from_buf(buf: &'a LocalBuf) -> Self {
    Self::new(buf.as_slice())
  }

  /// Bytes consumed by every request decoded so far.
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

  /// Decodes the next request, or `None` at the buffer end.
  ///
  /// A partial request returns [`Error::Incomplete`] and leaves the position
  /// at the request start, even when blank inline lines preceded it, so the
  /// caller can append bytes and retry from the same offset.
  pub fn next_request(&mut self) -> Result<Option<Request<'a>>> {
    let start = self.pos;
    match self.decode_request() {
      Err(Error::Incomplete) => {
        self.pos = start;
        Err(Error::Incomplete)
      }
      other => other,
    }
  }

  fn decode_request(&mut self) -> Result<Option<Request<'a>>> {
    loop {
      let Some(rest) = self.raw.get(self.pos..) else {
        return Ok(None);
      };
      if rest.is_empty() {
        return Ok(None);
      }
      let ws = rest
        .iter()
        .take_while(|&&b| matches!(b, b' ' | b'\t'))
        .count();
      if rest.get(ws) == Some(&b'*') {
        self.pos += ws;
        let mut decoder = RespDecoder::new(&rest[ws..]);
        let Some(frame) = decoder.next_frame()? else {
          return Ok(None);
        };
        self.pos += decoder.position();
        return Ok(Some(Request::Frame(frame)));
      }
      let Some(nl) = rest.iter().position(|&byte| byte == b'\n') else {
        // A trailing CR may be the first half of the line terminator, so it
        // does not count against the payload limit yet.
        let pending = rest.len() - usize::from(rest.last() == Some(&b'\r'));
        if pending > INLINE_MAX_BYTES {
          return Err(Error::InlineTooLong);
        }
        return Err(Error::Incomplete);
      };
      // Include the terminator so `parse_inline` strips a full CRLF instead
      // of leaving the CR to inflate the measured payload length.
      let arg_li = parse_inline(&rest[..=nl])?;
      self.pos += nl + 1;
      if arg_li.is_empty() {
        continue;
      }
      return Ok(Some(Request::Inline(arg_li)));
    }
  }

  /// Decodes the next command directly into a reusable [`CmdArgLi`] slot buffer,
  /// persisting incremental progress in `cursor` across [`Error::Incomplete`].
  pub fn next_cmd_into(
    &mut self,
    cursor: &mut RequestCursor,
    out: &mut CmdArgLi<'a>,
  ) -> Result<bool> {
    self.next_cmd_into_limited(cursor, out, CmdLimit::DEFAULT)
  }

  /// Decodes the next command into `out` while enforcing `limit` on argument
  /// count and bulk payload length.
  pub fn next_cmd_into_limited(
    &mut self,
    cursor: &mut RequestCursor,
    out: &mut CmdArgLi<'a>,
    limit: CmdLimit,
  ) -> Result<bool> {
    let start = self.pos;
    let mut off = start
      .checked_add(cursor.leading_skip)
      .ok_or(Error::Length)?;
    loop {
      let Some(rest) = self.raw.get(off..) else {
        self.pos = off.min(self.raw.len());
        cursor.reset();
        return Ok(false);
      };
      if rest.is_empty() {
        self.pos = off;
        cursor.reset();
        return Ok(false);
      }
      match cursor.mode {
        CursorMode::Idle => {
          let ws = rest
            .iter()
            .take_while(|&&b| matches!(b, b' ' | b'\t'))
            .count();
          if ws > INLINE_MAX_BYTES {
            cursor.reset();
            return Err(Error::InlineTooLong);
          }
          if ws == rest.len() {
            cursor.leading_skip = off - start;
            cursor.mode = CursorMode::Idle;
            self.pos = start;
            return Err(Error::Incomplete);
          }
          if rest[ws] == b'*' {
            off += ws;
            cursor.resp.reset();
            match parse_resp_cmd(&rest[ws..], &mut cursor.resp, out, limit) {
              Ok(used) => {
                self.pos = off + used;
                cursor.reset();
                return Ok(true);
              }
              Err(Error::Incomplete) => {
                cursor.leading_skip = off - start;
                cursor.mode = CursorMode::Multibulk;
                self.pos = start;
                return Err(Error::Incomplete);
              }
              Err(err) => {
                cursor.reset();
                return Err(err);
              }
            }
          }
          let Some(nl) = rest.iter().position(|&byte| byte == b'\n') else {
            let pending = rest.len() - usize::from(rest.last() == Some(&b'\r'));
            if pending > INLINE_MAX_BYTES {
              cursor.reset();
              return Err(Error::InlineTooLong);
            }
            cursor.leading_skip = off - start;
            cursor.mode = CursorMode::Inline {
              scanned: rest.len(),
            };
            self.pos = start;
            return Err(Error::Incomplete);
          };
          parse_inline_into(&rest[..=nl], out).inspect_err(|_| cursor.reset())?;
          if out.len() > limit.max_agg {
            out.clear();
            cursor.reset();
            return Err(Error::Length);
          }
          off += nl + 1;
          if !out.is_empty() {
            self.pos = off;
            cursor.reset();
            return Ok(true);
          }
        }
        CursorMode::Inline { scanned } => {
          let search_from = scanned.min(rest.len());
          let Some(rel_nl) = rest[search_from..].iter().position(|&byte| byte == b'\n') else {
            let pending = rest.len() - usize::from(rest.last() == Some(&b'\r'));
            if pending > INLINE_MAX_BYTES {
              cursor.reset();
              return Err(Error::InlineTooLong);
            }
            cursor.mode = CursorMode::Inline {
              scanned: rest.len(),
            };
            self.pos = start;
            return Err(Error::Incomplete);
          };
          let nl = search_from + rel_nl;
          parse_inline_into(&rest[..=nl], out).inspect_err(|_| cursor.reset())?;
          if out.len() > limit.max_agg {
            out.clear();
            cursor.reset();
            return Err(Error::Length);
          }
          off += nl + 1;
          cursor.leading_skip = off - start;
          cursor.mode = CursorMode::Idle;
          if !out.is_empty() {
            self.pos = off;
            cursor.reset();
            return Ok(true);
          }
        }
        CursorMode::Multibulk => match parse_resp_cmd(rest, &mut cursor.resp, out, limit) {
          Ok(used) => {
            self.pos = off + used;
            cursor.reset();
            return Ok(true);
          }
          Err(Error::Incomplete) => {
            self.pos = start;
            return Err(Error::Incomplete);
          }
          Err(err) => {
            cursor.reset();
            return Err(err);
          }
        },
      }
    }
  }
}
