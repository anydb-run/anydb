use byte_hex::hex_digit;
use memchr::memchr;

/// Decode RFC 2047 encoded words (`=?charset?B?...?=` and `=?charset?Q?...?=`)
/// in a single pass without regular expressions.
///
/// Linear whitespace between adjacent successfully decoded encoded words is
/// folded away per RFC 2047 section 6.2. Malformed words are preserved verbatim.
pub fn decode_rfc2047(input: &str) -> String {
  let raw = input.as_bytes();
  let mut out = String::with_capacity(input.len());
  let mut pos = 0usize;
  let mut prev_encoded = false;
  let mut ws_start: Option<usize> = None;

  while pos < raw.len() {
    let Some(rel) = memchr(b'=', &raw[pos..]) else {
      flush_ws(input, &mut ws_start, &mut out);
      out.push_str(&input[pos..]);
      break;
    };

    let eq = pos + rel;
    if eq > pos {
      let gap = &input[pos..eq];
      if prev_encoded && gap.bytes().all(is_lws) {
        if ws_start.is_none() {
          ws_start = Some(pos);
        }
      } else {
        flush_ws(input, &mut ws_start, &mut out);
        out.push_str(gap);
      }
      pos = eq;
    }

    if let Some((decoded, end)) = try_decode_word(raw, pos) {
      ws_start = None;
      out.push_str(&decoded);
      pos = end;
      prev_encoded = true;
    } else {
      flush_ws(input, &mut ws_start, &mut out);
      out.push('=');
      pos += 1;
      prev_encoded = false;
    }
  }

  flush_ws(input, &mut ws_start, &mut out);
  out
}

fn flush_ws(input: &str, ws_start: &mut Option<usize>, out: &mut String) {
  if let Some(start) = ws_start.take() {
    let mut end = start;
    let raw = input.as_bytes();
    while end < raw.len() && is_lws(raw[end]) {
      end += 1;
    }
    out.push_str(&input[start..end]);
  }
}

#[inline]
const fn is_lws(b: u8) -> bool {
  matches!(b, b' ' | b'\t' | b'\r' | b'\n')
}

fn try_decode_word(raw: &[u8], start: usize) -> Option<(String, usize)> {
  if raw.len() - start < 8 || raw[start] != b'=' || raw[start + 1] != b'?' {
    return None;
  }

  let cs_start = start + 2;
  let cs_rel = memchr(b'?', &raw[cs_start..])?;
  let cs_end = cs_start + cs_rel;
  if cs_end == cs_start {
    return None;
  }
  let charset = &raw[cs_start..cs_end];
  if charset.iter().any(|&b| is_lws(b) || b >= 0x80) {
    return None;
  }

  let enc_idx = cs_end + 1;
  if enc_idx + 1 >= raw.len() || raw[enc_idx + 1] != b'?' {
    return None;
  }
  let enc = raw[enc_idx].to_ascii_uppercase();
  if enc != b'B' && enc != b'Q' {
    return None;
  }

  let text_start = enc_idx + 2;
  let text_rel = memchr(b'?', &raw[text_start..])?;
  let text_end = text_start + text_rel;
  if text_end + 1 >= raw.len() || raw[text_end + 1] != b'=' {
    return None;
  }

  let text = &raw[text_start..text_end];
  if text.iter().any(|&b| is_lws(b)) {
    return None;
  }

  let byte_li = if enc == b'B' {
    byte_b64::decode(text).ok()?
  } else {
    decode_q(text)?
  };

  Some((decode_charset(charset, &byte_li), text_end + 2))
}

fn decode_q(raw: &[u8]) -> Option<Vec<u8>> {
  let mut out = Vec::with_capacity(raw.len());
  let mut idx = 0usize;
  while idx < raw.len() {
    match raw[idx] {
      b'_' => {
        out.push(b' ');
        idx += 1;
      }
      b'=' => {
        if idx + 2 >= raw.len() {
          return None;
        }
        let hi = hex_digit(raw[idx + 1])?;
        let lo = hex_digit(raw[idx + 2])?;
        out.push((hi << 4) | lo);
        idx += 3;
      }
      b => {
        out.push(b);
        idx += 1;
      }
    }
  }
  Some(out)
}

pub(crate) fn decode_charset(charset: &[u8], byte_li: &[u8]) -> String {
  // Strip optional RFC 2231 language tag (e.g., "UTF-8*en").
  let base = memchr(b'*', charset).map_or(charset, |i| &charset[..i]);
  match Charset::from_name(base) {
    Charset::Latin1 => {
      let mut out = String::with_capacity(byte_li.len());
      for &b in byte_li {
        out.push(char::from(b));
      }
      out
    }
    Charset::Ascii => {
      let mut out = String::with_capacity(byte_li.len());
      for &b in byte_li {
        if b < 0x80 {
          out.push(char::from(b));
        } else {
          out.push('\u{FFFD}');
        }
      }
      out
    }
    Charset::Utf8 => String::from_utf8_lossy(byte_li).into_owned(),
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Charset {
  Utf8,
  Ascii,
  Latin1,
}

impl Charset {
  pub(crate) fn from_name(name: &[u8]) -> Self {
    let base = memchr(b'*', name).map_or(name, |i| &name[..i]);
    if base.eq_ignore_ascii_case(b"us-ascii") || base.eq_ignore_ascii_case(b"ascii") {
      Self::Ascii
    } else if base.eq_ignore_ascii_case(b"iso-8859-1")
      || base.eq_ignore_ascii_case(b"iso8859-1")
      || base.eq_ignore_ascii_case(b"iso_8859-1")
      || base.eq_ignore_ascii_case(b"latin1")
      || base.eq_ignore_ascii_case(b"latin-1")
    {
      Self::Latin1
    } else {
      Self::Utf8
    }
  }
}
