//! RESP2/RESP3 buffer encoder and wire validation helpers.

use hio_buf::LocalBufMut;
use zmij::Buffer as ZmijBuffer;

use super::{CRLF, MAX_AGGREGATE_LEN, MAX_BULK_LEN, MAX_DEPTH, RespFrame, RespMap, RespVersion};
use crate::{
  error::{Error, Result},
  scan::find_cr_or_lf,
};

const DEC_DIGITS_LUT: &[u8; 200] = b"\
00010203040506070809\
10111213141516171819\
20212223242526272829\
30313233343536373839\
40414243444546474849\
50515253545556575859\
60616263646566676869\
70717273747576777879\
80818283848586878889\
90919293949596979899";

#[inline]
fn write_u64_back(mut rest: u64, buf: &mut [u8], mut idx: usize) -> usize {
  while rest >= 100 {
    let d = usize::from((rest % 100).to_le_bytes()[0]) * 2;
    rest /= 100;
    idx -= 2;
    buf[idx] = DEC_DIGITS_LUT[d];
    buf[idx + 1] = DEC_DIGITS_LUT[d + 1];
  }
  if rest >= 10 {
    let d = usize::from(rest.to_le_bytes()[0]) * 2;
    idx -= 2;
    buf[idx] = DEC_DIGITS_LUT[d];
    buf[idx + 1] = DEC_DIGITS_LUT[d + 1];
  } else {
    idx -= 1;
    buf[idx] = b'0' + rest.to_le_bytes()[0];
  }
  idx
}

/// Formats an unsigned 64-bit decimal integer into `buf` without heap allocation.
#[inline]
#[must_use]
pub fn format_u64(raw: u64, buf: &mut [u8; 20]) -> &[u8] {
  let end = buf.len();
  let idx = write_u64_back(raw, buf, end);
  &buf[idx..]
}

/// Formats a signed 64-bit decimal integer into `buf` without heap allocation.
#[inline]
#[must_use]
pub fn format_i64(raw: i64, buf: &mut [u8; 20]) -> &[u8] {
  let end = buf.len();
  let mut idx = write_u64_back(raw.unsigned_abs(), buf, end);
  if raw < 0 {
    idx -= 1;
    buf[idx] = b'-';
  }
  &buf[idx..]
}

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
      put_prefixed_i64(b':', *raw, out);
    }
    RespFrame::Bulk(raw) => put_bulk(*raw, out)?,
    RespFrame::Array(raw) => match raw {
      Some(item_li) => {
        put_prefixed_agg(b'*', item_li.len(), out)?;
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
          put_prefixed_agg(b'~', item_li.len(), out)?;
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
      put_prefixed_bulk_payload(b'=', raw, out)?;
    }
    RespFrame::BlobError(raw) => {
      require_resp3(version)?;
      put_prefixed_bulk_payload(b'!', raw, out)?;
    }
    RespFrame::Attribute(pair_li) => {
      require_resp3(version)?;
      put_pair_list(b'|', pair_li, version, out, depth)?;
    }
    RespFrame::Push(item_li) => {
      require_resp3(version)?;
      put_prefixed_agg(b'>', item_li.len(), out)?;
      for item in item_li {
        encode_depth(item, version, out, depth + 1)?;
      }
    }
  }
  Ok(())
}

fn put_bulk(raw: Option<&[u8]>, out: &mut LocalBufMut) -> Result<()> {
  match raw {
    Some(bytes) => put_prefixed_bulk_payload(b'$', bytes, out),
    None => {
      out.put_slice(b"$-1\r\n");
      Ok(())
    }
  }
}

fn put_pair_list(
  tag: u8,
  pair_li: &RespMap<'_>,
  version: RespVersion,
  out: &mut LocalBufMut,
  depth: usize,
) -> Result<()> {
  put_prefixed_agg(tag, pair_li.len(), out)?;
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
  if find_cr_or_lf(raw).is_some() {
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

/// Writes `<tag><raw>\r\n` in a single buffer copy.
#[inline]
pub(crate) fn put_prefixed_i64(tag: u8, raw: i64, out: &mut LocalBufMut) {
  let mut buf = [0_u8; 23];
  buf[21] = b'\r';
  buf[22] = b'\n';
  let mut idx = write_u64_back(raw.unsigned_abs(), &mut buf, 21);
  if raw < 0 {
    idx -= 1;
    buf[idx] = b'-';
  }
  idx -= 1;
  buf[idx] = tag;
  out.put_slice(&buf[idx..]);
}

#[inline]
fn format_prefixed_len(tag: u8, len: usize, buf: &mut [u8; 23]) -> &[u8] {
  buf[21] = b'\r';
  buf[22] = b'\n';
  let mut idx = write_u64_back(len as u64, buf, 21);
  idx -= 1;
  buf[idx] = tag;
  &buf[idx..]
}

#[inline]
pub(crate) fn put_prefixed_agg(tag: u8, len: usize, out: &mut LocalBufMut) -> Result<()> {
  if len > MAX_AGGREGATE_LEN {
    return Err(Error::Length);
  }
  let mut buf = [0_u8; 23];
  out.put_slice(format_prefixed_len(tag, len, &mut buf));
  Ok(())
}

#[inline]
pub(crate) fn put_prefixed_bulk_payload(
  tag: u8,
  payload: &[u8],
  out: &mut LocalBufMut,
) -> Result<()> {
  if payload.len() > MAX_BULK_LEN {
    return Err(Error::Length);
  }
  let mut buf = [0_u8; 23];
  let hdr = format_prefixed_len(tag, payload.len(), &mut buf);
  out.reserve(hdr.len() + payload.len() + CRLF.len());
  out.put_slice(hdr);
  out.put_slice(payload);
  out.put_slice(CRLF);
  Ok(())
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
