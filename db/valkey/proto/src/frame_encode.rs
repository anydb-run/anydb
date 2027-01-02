//! RESP2/RESP3 buffer encoder and wire validation helpers.

use hio_buf::LocalBufMut;
use zmij::Buffer as ZmijBuffer;

use super::{CRLF, MAX_AGGREGATE_LEN, MAX_BULK_LEN, MAX_DEPTH, RespFrame, RespMap, RespVersion};
use crate::error::{Error, Result};

/// Encodes one frame into a fresh byte vector.
pub fn encode_vec(frame: &RespFrame<'_>, version: RespVersion) -> Result<Vec<u8>> {
  let mut out = LocalBufMut::new();
  encode(frame, version, &mut out)?;
  Ok(out.as_slice().to_vec())
}

/// Encodes one frame into `out` using the negotiated dialect.
///
/// Encoding is strict: a RESP3-only frame for a RESP2 peer fails with
/// [`Error::Resp2Only`] instead of silently degrading. Use the crate's
/// `put_*` reply writers when a response must downgrade for RESP2.
pub fn encode(frame: &RespFrame<'_>, version: RespVersion, out: &mut LocalBufMut) -> Result<()> {
  encode_depth(frame, version, out, 0)
}

fn encode_depth(
  frame: &RespFrame<'_>,
  version: RespVersion,
  out: &mut LocalBufMut,
  depth: usize,
) -> Result<()> {
  if depth >= MAX_DEPTH {
    return Err(Error::Depth);
  }
  match frame {
    RespFrame::Simple(raw) => {
      reject_crlf(raw)?;
      out.put_u8(b'+');
      out.put_slice(raw);
      out.put_slice(CRLF);
    }
    RespFrame::Error(raw) => {
      reject_crlf(raw)?;
      out.put_u8(b'-');
      out.put_slice(raw);
      out.put_slice(CRLF);
    }
    RespFrame::Integer(raw) => {
      out.put_u8(b':');
      put_i64(*raw, out);
      out.put_slice(CRLF);
    }
    RespFrame::Bulk(raw) => put_bulk(*raw, out)?,
    RespFrame::Array(raw) => match raw {
      Some(item_li) => {
        out.put_u8(b'*');
        put_agg_len(item_li.len(), out)?;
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
        Some(pair_li) => put_pair_list(b'%', pair_li, version, out, depth)?,
        None => out.put_slice(b"%-1\r\n"),
      }
    }
    RespFrame::Set(raw) => {
      require_resp3(version)?;
      match raw {
        Some(item_li) => {
          out.put_u8(b'~');
          put_agg_len(item_li.len(), out)?;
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
      out.put_u8(b',');
      put_double_text(*raw, out);
      out.put_slice(CRLF);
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
      reject_crlf(raw)?;
      validate_bignum(raw)?;
      out.put_u8(b'(');
      out.put_slice(raw);
      out.put_slice(CRLF);
    }
    RespFrame::Verbatim(raw) => {
      require_resp3(version)?;
      validate_verbatim(raw)?;
      out.put_u8(b'=');
      put_bulk_len(raw.len(), out)?;
      out.put_slice(CRLF);
      out.put_slice(raw);
      out.put_slice(CRLF);
    }
    RespFrame::BlobError(raw) => {
      require_resp3(version)?;
      out.put_u8(b'!');
      put_bulk_len(raw.len(), out)?;
      out.put_slice(CRLF);
      out.put_slice(raw);
      out.put_slice(CRLF);
    }
    RespFrame::Attribute(pair_li) => {
      require_resp3(version)?;
      put_pair_list(b'|', pair_li, version, out, depth)?;
    }
    RespFrame::Push(item_li) => {
      require_resp3(version)?;
      out.put_u8(b'>');
      put_agg_len(item_li.len(), out)?;
      out.put_slice(CRLF);
      for item in item_li {
        encode_depth(item, version, out, depth + 1)?;
      }
    }
  }
  Ok(())
}

fn put_bulk(raw: Option<&[u8]>, out: &mut LocalBufMut) -> Result<()> {
  match raw {
    Some(bytes) => {
      out.put_u8(b'$');
      put_bulk_len(bytes.len(), out)?;
      out.put_slice(CRLF);
      out.put_slice(bytes);
      out.put_slice(CRLF);
    }
    None => out.put_slice(b"$-1\r\n"),
  }
  Ok(())
}

fn put_pair_list(
  tag: u8,
  pair_li: &RespMap<'_>,
  version: RespVersion,
  out: &mut LocalBufMut,
  depth: usize,
) -> Result<()> {
  out.put_u8(tag);
  put_agg_len(pair_li.len(), out)?;
  out.put_slice(CRLF);
  for (key, value) in pair_li {
    encode_depth(key, version, out, depth + 1)?;
    encode_depth(value, version, out, depth + 1)?;
  }
  Ok(())
}

/// Validates the RESP3 verbatim framing: 3 ASCII graphic non-colon tag bytes plus `:`.
pub(crate) fn validate_verbatim(raw: &[u8]) -> Result<()> {
  if raw.len() < 4 || raw[3] != b':' {
    return Err(Error::Length);
  }
  if !raw[..3].iter().all(|&b| b.is_ascii_graphic() && b != b':') {
    return Err(Error::Length);
  }
  Ok(())
}

/// Validates the RESP3 big-number grammar (`[+-]?[0-9]+`).
pub(crate) fn validate_bignum(raw: &[u8]) -> Result<()> {
  let digits = match raw.split_first() {
    Some((b'-' | b'+', rest)) => rest,
    _ => raw,
  };
  if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
    return Err(Error::Integer);
  }
  Ok(())
}

/// Rejects CR or LF inside a payload that is not length-prefixed.
///
/// Simple strings, simple errors and big numbers end at the first CRLF, so a
/// payload carrying either byte would let a caller inject an extra frame.
pub(crate) fn reject_crlf(raw: &[u8]) -> Result<()> {
  if raw.iter().any(|&byte| byte == b'\r' || byte == b'\n') {
    Err(Error::Newline)
  } else {
    Ok(())
  }
}

#[inline]
fn require_resp3(version: RespVersion) -> Result<()> {
  if version == RespVersion::Resp3 {
    Ok(())
  } else {
    Err(Error::Resp2Only)
  }
}

pub(crate) fn put_bulk_len(len: usize, out: &mut LocalBufMut) -> Result<()> {
  if len > MAX_BULK_LEN {
    return Err(Error::Length);
  }
  put_len(len, out)
}

pub(crate) fn put_agg_len(len: usize, out: &mut LocalBufMut) -> Result<()> {
  if len > MAX_AGGREGATE_LEN {
    return Err(Error::Length);
  }
  put_len(len, out)
}

fn put_len(len: usize, out: &mut LocalBufMut) -> Result<()> {
  let raw = i64::try_from(len).map_err(|_| Error::Length)?;
  put_i64(raw, out);
  Ok(())
}

/// Writes a signed decimal integer without an intermediate allocation.
pub(crate) fn put_i64(raw: i64, out: &mut LocalBufMut) {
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

/// Formats a double into `buf` using the shared RESP2/RESP3 textual form.
pub(crate) fn format_double_text(raw: f64, buf: &mut ZmijBuffer) -> &[u8] {
  if raw.is_nan() {
    b"nan"
  } else if raw.is_infinite() {
    if raw.is_sign_negative() {
      b"-inf"
    } else {
      b"inf"
    }
  } else if raw == 0.0 {
    if raw.is_sign_negative() { b"-0" } else { b"0" }
  } else {
    let text = buf.format_finite(raw);
    text.strip_suffix(".0").unwrap_or(text).as_bytes()
  }
}

/// Writes the textual form shared by RESP2 bulk doubles and RESP3 doubles.
pub(crate) fn put_double_text(raw: f64, out: &mut LocalBufMut) {
  let mut buf = ZmijBuffer::new();
  out.put_slice(format_double_text(raw, &mut buf));
}
