use byte_hex::hex_digit;
use memchr::{memchr, memchr2};

use crate::{
  Error, Result,
  rfc2047::{Charset, decode_charset, decode_rfc2047},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LineMode {
  PermissiveEmail,
  StrictCrlf,
}

#[derive(Default)]
pub(crate) struct HeaderLineBuf {
  pub(crate) line_buf: Vec<u8>,
  pub(crate) pending_cr: bool,
  pub(crate) total_byte: usize,
}

impl HeaderLineBuf {
  pub(crate) fn reset(&mut self) {
    self.line_buf.clear();
    self.pending_cr = false;
    self.total_byte = 0;
  }

  #[inline]
  pub(crate) fn charge_total(&mut self, add: usize, max_total: usize) -> Result<()> {
    self.total_byte = self.total_byte.saturating_add(add);
    if self.total_byte > max_total {
      return Err(Error::HeaderTooLarge { limit: max_total });
    }
    Ok(())
  }

  pub(crate) fn push_bytes(
    &mut self,
    data: &[u8],
    max_line: usize,
    max_total: usize,
  ) -> Result<()> {
    if self.line_buf.len().saturating_add(data.len()) > max_line {
      return Err(Error::HeaderLineTooLong { limit: max_line });
    }
    self.charge_total(data.len(), max_total)?;
    self.line_buf.extend_from_slice(data);
    Ok(())
  }

  /// Advances one chunk toward the next header line ending and returns
  /// `(consumed_bytes, line_ready)`.
  pub(crate) fn step_chunk(
    &mut self,
    data: &[u8],
    max_line: usize,
    max_total: usize,
    mode: LineMode,
  ) -> Result<(usize, bool)> {
    let Some(&first) = data.first() else {
      return Ok((0, false));
    };
    if self.pending_cr {
      self.pending_cr = false;
      if first == b'\n' {
        self.charge_total(1, max_total)?;
        return Ok((1, true));
      }
      return match mode {
        LineMode::StrictCrlf => Err(Error::MalformedHeader("bare carriage return in header")),
        LineMode::PermissiveEmail => Ok((0, true)),
      };
    }

    let Some(rel) = memchr2(b'\r', b'\n', data) else {
      self.push_bytes(data, max_line, max_total)?;
      return Ok((data.len(), false));
    };

    if let Some(head) = data.get(..rel)
      && !head.is_empty()
    {
      self.push_bytes(head, max_line, max_total)?;
    }
    let Some(&hit) = data.get(rel) else {
      return Err(Error::MalformedHeader("invalid header line terminator"));
    };
    if hit == b'\n' {
      return match mode {
        LineMode::StrictCrlf => Err(Error::MalformedHeader("bare newline in header")),
        LineMode::PermissiveEmail => {
          self.charge_total(1, max_total)?;
          Ok((rel + 1, true))
        }
      };
    }

    self.charge_total(1, max_total)?;
    match data.get(rel + 1).copied() {
      Some(b'\n') => {
        self.charge_total(1, max_total)?;
        Ok((rel + 2, true))
      }
      Some(_) => match mode {
        LineMode::StrictCrlf => Err(Error::MalformedHeader("bare carriage return in header")),
        LineMode::PermissiveEmail => Ok((rel + 1, true)),
      },
      None => {
        self.pending_cr = true;
        Ok((rel + 1, false))
      }
    }
  }
}

#[inline]
pub(crate) fn trim_start_wsp(mut raw: &[u8]) -> &[u8] {
  while let Some((&b, rest)) = raw.split_first() {
    if matches!(b, b' ' | b'\t') {
      raw = rest;
    } else {
      break;
    }
  }
  raw
}

#[inline]
pub(crate) fn trim_wsp(raw: &[u8]) -> &[u8] {
  let mut s = trim_start_wsp(raw);
  while let Some((&b, rest)) = s.split_last() {
    if matches!(b, b' ' | b'\t') {
      s = rest;
    } else {
      break;
    }
  }
  s
}

#[inline]
pub(crate) fn split_header_colon(line: &[u8]) -> Result<(&[u8], &[u8])> {
  let Some(colon) = memchr(b':', line) else {
    return Err(Error::MalformedHeader("missing colon separator"));
  };
  if colon == 0 {
    return Err(Error::MalformedHeader("empty header name"));
  }
  Ok((&line[..colon], trim_wsp(&line[colon + 1..])))
}

/// Parsed `Content-Type` header metadata.
pub(crate) struct ContentType {
  pub(crate) media_type: String,
  pub(crate) boundary: Option<String>,
  pub(crate) charset: Charset,
  pub(crate) name: Option<String>,
}

impl Default for ContentType {
  fn default() -> Self {
    Self {
      media_type: String::from("text/plain"),
      boundary: None,
      charset: Charset::Utf8,
      name: None,
    }
  }
}

/// Parsed `Content-Disposition` header metadata.
#[derive(Default)]
pub(crate) struct ContentDisposition {
  pub(crate) kind: Option<String>,
  pub(crate) file_name: Option<String>,
}

/// Parse a `Content-Type` header value.
pub(crate) fn parse_content_type(val: &str) -> ContentType {
  let (main, param_li) = split_header_param(val);
  let media_type = if main.is_empty() {
    String::from("text/plain")
  } else {
    main.to_ascii_lowercase()
  };

  let mut boundary = None;
  let mut charset = Charset::Utf8;
  let mut name = None;
  let mut name_ext = None;

  for (k, v, is_ext) in param_li {
    if k.eq_ignore_ascii_case("boundary") {
      boundary = Some(v);
    } else if k.eq_ignore_ascii_case("charset") {
      charset = Charset::from_name(v.as_bytes());
    } else if k.eq_ignore_ascii_case("name") {
      if is_ext {
        name_ext = decode_rfc2231_value(&v);
      } else {
        name = Some(decode_rfc2047(&v));
      }
    }
  }

  ContentType {
    media_type,
    boundary,
    charset,
    name: name_ext.or(name),
  }
}

/// Parse a `Content-Disposition` header value.
pub(crate) fn parse_content_disposition(val: &str) -> ContentDisposition {
  let (main, param_li) = split_header_param(val);
  let kind = if main.is_empty() {
    None
  } else {
    Some(main.to_ascii_lowercase())
  };

  let mut file_name = None;
  let mut file_name_ext = None;

  for (k, v, is_ext) in param_li {
    if k.eq_ignore_ascii_case("filename") {
      if is_ext {
        file_name_ext = decode_rfc2231_value(&v);
      } else {
        file_name = Some(decode_rfc2047(&v));
      }
    }
  }

  ContentDisposition {
    kind,
    file_name: file_name_ext.or(file_name),
  }
}

/// Split an address-list header (`To`, `Cc`) on commas outside quoted strings.
pub(crate) fn parse_address_list(val: &str) -> Vec<String> {
  let mut out = Vec::new();
  let mut in_quote = false;
  let mut escape = false;
  let mut start = 0usize;
  let raw = val.as_bytes();

  for (idx, &b) in raw.iter().enumerate() {
    if escape {
      escape = false;
      continue;
    }
    if in_quote {
      if b == b'\\' {
        escape = true;
      } else if b == b'"' {
        in_quote = false;
      }
    } else if b == b'"' {
      in_quote = true;
    } else if b == b',' {
      let item = val[start..idx].trim();
      if !item.is_empty() {
        out.push(decode_rfc2047(item));
      }
      start = idx + 1;
    }
  }

  let tail = val[start..].trim();
  if !tail.is_empty() {
    out.push(decode_rfc2047(tail));
  }
  out
}

/// Split a header value into the main token and `(name, value, is_rfc2231)` pairs.
fn split_header_param(val: &str) -> (&str, Vec<(String, String, bool)>) {
  let raw = val.as_bytes();
  let mut in_quote = false;
  let mut escape = false;
  let mut split_li = Vec::new();

  for (idx, &b) in raw.iter().enumerate() {
    if escape {
      escape = false;
      continue;
    }
    if in_quote {
      if b == b'\\' {
        escape = true;
      } else if b == b'"' {
        in_quote = false;
      }
    } else if b == b'"' {
      in_quote = true;
    } else if b == b';' {
      split_li.push(idx);
    }
  }

  let Some(&first_semi) = split_li.first() else {
    return (val.trim(), Vec::new());
  };
  let main = val[..first_semi].trim();

  let mut param_li = Vec::with_capacity(split_li.len());
  split_li.push(raw.len());
  for win in split_li.windows(2) {
    let semi = win[0];
    let seg_end = win[1];
    let seg = val[semi + 1..seg_end].trim();
    let Some(eq) = memchr(b'=', seg.as_bytes()) else {
      continue;
    };
    let raw_key = seg[..eq].trim();
    let raw_val = seg[eq + 1..].trim();
    let (key, is_ext) = if let Some(stripped) = raw_key.strip_suffix('*') {
      (stripped.to_ascii_lowercase(), true)
    } else {
      (raw_key.to_ascii_lowercase(), false)
    };
    let parsed_val = unquote(raw_val);
    param_li.push((key, parsed_val, is_ext));
  }

  (main, param_li)
}

fn unquote(raw: &str) -> String {
  if raw.len() >= 2 && raw.starts_with('"') && raw.ends_with('"') {
    let inner = &raw[1..raw.len() - 1];
    let mut out = String::with_capacity(inner.len());
    let mut escape = false;
    for ch in inner.chars() {
      if escape {
        out.push(ch);
        escape = false;
      } else if ch == '\\' {
        escape = true;
      } else {
        out.push(ch);
      }
    }
    out
  } else {
    raw.to_owned()
  }
}

/// Decode an RFC 2231 extended parameter value such as `UTF-8''%E6%B5%8B%E8%AF%95.txt`.
fn decode_rfc2231_value(raw: &str) -> Option<String> {
  let raw_byte = raw.as_bytes();
  let q1 = memchr(b'\'', raw_byte)?;
  let q2_rel = memchr(b'\'', &raw_byte[q1 + 1..])?;
  let q2 = q1 + 1 + q2_rel;
  let charset = &raw_byte[..q1];
  let encoded = &raw_byte[q2 + 1..];

  let mut decoded = Vec::with_capacity(encoded.len());
  let mut idx = 0usize;
  while idx < encoded.len() {
    if encoded[idx] == b'%'
      && idx + 2 < encoded.len()
      && let (Some(hi), Some(lo)) = (hex_digit(encoded[idx + 1]), hex_digit(encoded[idx + 2]))
    {
      decoded.push((hi << 4) | lo);
      idx += 3;
      continue;
    }
    decoded.push(encoded[idx]);
    idx += 1;
  }

  Some(decode_charset(charset, &decoded))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TransferEncoding {
  Identity,
  Base64,
  QuotedPrintable,
}

impl TransferEncoding {
  pub(crate) fn from_header(val: &str) -> Self {
    let trimmed = val.trim();
    if trimmed.eq_ignore_ascii_case("base64") {
      Self::Base64
    } else if trimmed.eq_ignore_ascii_case("quoted-printable") {
      Self::QuotedPrintable
    } else {
      Self::Identity
    }
  }
}

/// Streaming decoder that decodes transfer-encoding and normalizes plain-text
/// bytes into a bounded, valid UTF-8 snippet with identical output across any
/// chunk split.
pub(crate) struct SnippetCollector {
  max_byte: usize,
  buf: Vec<u8>,
  pending_ws: bool,
  full: bool,
  encoding: TransferEncoding,
  charset: Charset,
  b64_buf: [u8; 4],
  b64_len: u8,
  qp_state: QpState,
  utf8_pend: [u8; 4],
  utf8_len: u8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QpState {
  Normal,
  AfterEq,
  AfterEqHex(u8),
  AfterEqCr,
}

impl SnippetCollector {
  pub(crate) fn new(max_byte: usize) -> Self {
    Self {
      max_byte,
      buf: Vec::with_capacity(max_byte.min(256)),
      pending_ws: false,
      full: max_byte == 0,
      encoding: TransferEncoding::Identity,
      charset: Charset::Utf8,
      b64_buf: [0; 4],
      b64_len: 0,
      qp_state: QpState::Normal,
      utf8_pend: [0; 4],
      utf8_len: 0,
    }
  }

  pub(crate) fn is_active_empty(&self) -> bool {
    self.buf.is_empty() && !self.full
  }

  pub(crate) fn reset_part(&mut self, encoding: TransferEncoding, charset: Charset) {
    self.encoding = encoding;
    self.charset = charset;
    self.b64_len = 0;
    self.qp_state = QpState::Normal;
    self.utf8_len = 0;
  }

  pub(crate) fn push_raw(&mut self, data: &[u8]) {
    if self.full {
      return;
    }
    match self.encoding {
      TransferEncoding::Identity => {
        for &b in data {
          self.push_decoded_byte(b);
          if self.full {
            return;
          }
        }
      }
      TransferEncoding::Base64 => {
        for &b in data {
          if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
            continue;
          }
          self.b64_buf[usize::from(self.b64_len)] = b;
          self.b64_len += 1;
          if self.b64_len == 4 {
            let mut decoded = [0u8; 3];
            if let Ok(n) = byte_b64::decode_slice(&self.b64_buf, &mut decoded) {
              for &db in &decoded[..n] {
                self.push_decoded_byte(db);
                if self.full {
                  self.b64_len = 0;
                  return;
                }
              }
            }
            self.b64_len = 0;
          }
        }
      }
      TransferEncoding::QuotedPrintable => {
        for &b in data {
          match self.qp_state {
            QpState::Normal => {
              if b == b'=' {
                self.qp_state = QpState::AfterEq;
              } else {
                self.push_decoded_byte(b);
              }
            }
            QpState::AfterEq => {
              if b == b'\r' {
                self.qp_state = QpState::AfterEqCr;
              } else if b == b'\n' {
                self.qp_state = QpState::Normal;
              } else if let Some(hi) = hex_digit(b) {
                self.qp_state = QpState::AfterEqHex(hi);
              } else {
                self.qp_state = QpState::Normal;
                self.push_decoded_byte(b'=');
                if !self.full {
                  self.push_decoded_byte(b);
                }
              }
            }
            QpState::AfterEqHex(hi) => {
              self.qp_state = QpState::Normal;
              if let Some(lo) = hex_digit(b) {
                self.push_decoded_byte((hi << 4) | lo);
              } else {
                self.push_decoded_byte(b'=');
                if !self.full {
                  let ch = if hi < 10 { b'0' + hi } else { b'A' + (hi - 10) };
                  self.push_decoded_byte(ch);
                }
                if !self.full {
                  self.push_decoded_byte(b);
                }
              }
            }
            QpState::AfterEqCr => {
              self.qp_state = QpState::Normal;
              if b != b'\n' {
                self.push_decoded_byte(b);
              }
            }
          }
          if self.full {
            return;
          }
        }
      }
    }
  }

  pub(crate) fn finish_part(&mut self) {
    if self.full {
      return;
    }
    if self.encoding == TransferEncoding::Base64 && self.b64_len > 0 {
      let mut padded = [b'='; 4];
      let len = usize::from(self.b64_len);
      padded[..len].copy_from_slice(&self.b64_buf[..len]);
      self.b64_len = 0;
      let mut decoded = [0u8; 3];
      if let Ok(n) = byte_b64::decode_slice(&padded, &mut decoded) {
        for &db in &decoded[..n] {
          self.push_decoded_byte(db);
          if self.full {
            break;
          }
        }
      }
    }
    self.flush_utf8_tail();
  }

  pub(crate) fn into_string(mut self) -> String {
    self.flush_utf8_tail();
    match String::from_utf8(self.buf) {
      Ok(s) => s,
      Err(err) => String::from_utf8_lossy(err.as_bytes()).into_owned(),
    }
  }

  fn push_decoded_byte(&mut self, b: u8) {
    match self.charset {
      Charset::Latin1 => self.push_char(char::from(b)),
      Charset::Ascii => {
        if b < 0x80 {
          self.push_char(char::from(b));
        } else {
          self.push_char('\u{FFFD}');
        }
      }
      Charset::Utf8 => self.push_utf8_byte(b),
    }
  }

  fn push_utf8_byte(&mut self, b: u8) {
    if self.utf8_len == 0 && b < 0x80 {
      self.push_char(char::from(b));
      return;
    }
    self.utf8_pend[usize::from(self.utf8_len)] = b;
    self.utf8_len += 1;

    loop {
      if self.utf8_len == 0 || self.full {
        return;
      }
      let len = usize::from(self.utf8_len);
      let pend = self.utf8_pend;
      match str::from_utf8(&pend[..len]) {
        Ok(s) => {
          for ch in s.chars() {
            self.push_char(ch);
            if self.full {
              self.utf8_len = 0;
              return;
            }
          }
          self.utf8_len = 0;
          return;
        }
        Err(err) => {
          let valid = err.valid_up_to();
          if valid > 0 {
            if let Ok(s) = str::from_utf8(&pend[..valid]) {
              for ch in s.chars() {
                self.push_char(ch);
                if self.full {
                  self.utf8_len = 0;
                  return;
                }
              }
            }
            self.shift_utf8_pend(valid);
            continue;
          }
          if err.error_len().is_some() {
            // Invalid byte sequence: emit replacement char and drop 1 byte.
            self.push_char('\u{FFFD}');
            self.shift_utf8_pend(1);
            continue;
          }
          // Incomplete trailing UTF-8 sequence: wait for next byte.
          return;
        }
      }
    }
  }

  fn flush_utf8_tail(&mut self) {
    if self.utf8_len > 0 && !self.full {
      self.utf8_len = 0;
      self.push_char('\u{FFFD}');
    }
  }

  fn shift_utf8_pend(&mut self, drop_cnt: usize) {
    let len = usize::from(self.utf8_len);
    let remain = len.saturating_sub(drop_cnt);
    self.utf8_pend.copy_within(drop_cnt..len, 0);
    self.utf8_len = remain as u8;
  }

  fn push_char(&mut self, ch: char) {
    if self.full {
      return;
    }
    if matches!(ch, ' ' | '\t' | '\r' | '\n') {
      if !self.buf.is_empty() {
        self.pending_ws = true;
      }
      return;
    }

    let mut enc = [0u8; 4];
    let s = ch.encode_utf8(&mut enc);
    let need = s.len() + usize::from(self.pending_ws);
    if self.buf.len() + need > self.max_byte {
      self.full = true;
      return;
    }
    if self.pending_ws {
      self.buf.push(b' ');
      self.pending_ws = false;
    }
    self.buf.extend_from_slice(s.as_bytes());
  }
}
