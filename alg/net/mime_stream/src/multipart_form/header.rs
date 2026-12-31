use byte_hex::hex_digit;
use memchr::memchr;

use crate::{Error, Result};

const MAX_BOUNDARY_BYTE: usize = 70;

pub(super) struct FormDisposition {
  pub(super) name: String,
  pub(super) file_name: Option<String>,
}

struct StrictParam<'a> {
  key: &'a str,
  val: String,
  is_ext: bool,
  quoted: bool,
}

#[inline]
pub(super) const fn is_http_tchar(b: u8) -> bool {
  matches!(
    b,
    b'0'..=b'9'
      | b'a'..=b'z'
      | b'A'..=b'Z'
      | b'!'
      | b'#'
      | b'$'
      | b'%'
      | b'&'
      | b'\''
      | b'*'
      | b'+'
      | b'-'
      | b'.'
      | b'^'
      | b'_'
      | b'`'
      | b'|'
      | b'~'
  )
}

#[inline]
const fn is_rfc2046_bchar(b: u8) -> bool {
  b.is_ascii_alphanumeric()
    || matches!(
      b,
      b'\'' | b'(' | b')' | b'+' | b'_' | b',' | b'-' | b'.' | b'/' | b':' | b'=' | b'?' | b' '
    )
}

#[inline]
pub(super) fn has_raw_header_ctl(bytes: &[u8]) -> bool {
  bytes.iter().any(|&b| (b < 0x20 && b != b'\t') || b == 0x7F)
}

#[inline]
fn has_ascii_ctl(bytes: &[u8]) -> bool {
  bytes.iter().any(|&b| b < 0x20 || b == 0x7F)
}

#[inline]
fn trim_start_http_ows(raw: &str) -> &str {
  raw.trim_start_matches([' ', '\t'])
}

#[inline]
fn trim_http_ows(raw: &str) -> &str {
  raw.trim_matches([' ', '\t'])
}

/// Validates an HTTP `multipart/form-data` boundary against RFC 2046 section 5.1.1.
pub(super) fn validate_boundary(boundary: &str) -> Result<()> {
  if boundary.is_empty() {
    return Err(Error::MalformedMime("empty multipart boundary"));
  }
  if boundary.len() > MAX_BOUNDARY_BYTE {
    return Err(Error::MalformedMime("multipart boundary exceeds 70 bytes"));
  }
  let raw = boundary.as_bytes();
  if raw.last().copied() == Some(b' ') {
    return Err(Error::MalformedMime("multipart boundary ends with space"));
  }
  if !raw.iter().all(|&b| is_rfc2046_bchar(b)) {
    return Err(Error::MalformedMime("invalid byte in multipart boundary"));
  }
  Ok(())
}

fn record_unique_param<'a>(
  seen: &mut Vec<(&'a str, bool)>,
  key: &'a str,
  is_ext: bool,
) -> Result<()> {
  if seen
    .iter()
    .any(|&(k, ext)| ext == is_ext && k.eq_ignore_ascii_case(key))
  {
    return Err(Error::MalformedHeader("duplicate header parameter"));
  }
  seen.push((key, is_ext));
  Ok(())
}

fn validate_plain_param_val(
  val: &str,
  quoted: bool,
  unquoted_err: &'static str,
  ctl_err: &'static str,
) -> Result<()> {
  if !quoted && !val.bytes().all(is_http_tchar) {
    return Err(Error::MalformedHeader(unquoted_err));
  }
  if has_ascii_ctl(val.as_bytes()) {
    return Err(Error::MalformedHeader(ctl_err));
  }
  Ok(())
}

/// Extracts and strictly validates the boundary from `Content-Type: multipart/form-data`.
pub(super) fn parse_http_content_type_boundary(val: &str) -> Result<String> {
  let (main, param_li) = split_strict_http_params(val)
    .map_err(|_| Error::MalformedMime("invalid multipart Content-Type header"))?;
  if !main.eq_ignore_ascii_case("multipart/form-data") {
    return Err(Error::MalformedMime("expected multipart/form-data"));
  }

  let mut boundary: Option<String> = None;
  let mut seen_keys: Vec<(&str, bool)> = Vec::with_capacity(param_li.len());

  for param in param_li {
    if record_unique_param(&mut seen_keys, param.key, param.is_ext).is_err() {
      if param.key.eq_ignore_ascii_case("boundary") {
        return Err(Error::MalformedMime("duplicate multipart boundary"));
      }
      return Err(Error::MalformedMime("duplicate Content-Type parameter"));
    }

    if param.key.eq_ignore_ascii_case("boundary") {
      if param.is_ext {
        return Err(Error::MalformedMime(
          "extended multipart boundary is not allowed",
        ));
      }
      validate_boundary(&param.val)?;
      boundary = Some(param.val);
    }
  }

  boundary.ok_or(Error::MalformedMime("missing multipart boundary"))
}

/// Strictly parses an HTTP `multipart/form-data` `Content-Disposition` header.
pub(super) fn parse_http_form_disposition(val: &str) -> Result<FormDisposition> {
  let (main, param_li) = split_strict_http_params(val)?;
  if !main.eq_ignore_ascii_case("form-data") {
    return Err(Error::MalformedHeader("expected form-data disposition"));
  }

  let mut field_name: Option<String> = None;
  let mut file_name: Option<String> = None;
  let mut file_name_ext: Option<String> = None;
  let mut seen_keys: Vec<(&str, bool)> = Vec::with_capacity(param_li.len());

  for param in param_li {
    record_unique_param(&mut seen_keys, param.key, param.is_ext)?;

    if param.key.eq_ignore_ascii_case("name") {
      if param.is_ext {
        return Err(Error::MalformedHeader(
          "extended form-data name parameter is not allowed",
        ));
      }
      if param.val.is_empty() {
        return Err(Error::MalformedHeader("missing form-data field name"));
      }
      validate_plain_param_val(
        &param.val,
        param.quoted,
        "invalid unquoted form-data name",
        "control character in form-data field name",
      )?;
      field_name = Some(param.val);
    } else if param.key.eq_ignore_ascii_case("filename") {
      if param.is_ext {
        if param.quoted {
          return Err(Error::MalformedHeader(
            "extended form-data filename* must not be quoted",
          ));
        }
        let decoded = decode_rfc5987_strict(&param.val)?;
        if has_ascii_ctl(decoded.as_bytes()) {
          return Err(Error::MalformedHeader(
            "control character in form-data filename",
          ));
        }
        file_name_ext = Some(decoded);
      } else {
        validate_plain_param_val(
          &param.val,
          param.quoted,
          "invalid unquoted form-data filename",
          "control character in form-data filename",
        )?;
        file_name = Some(param.val);
      }
    }
  }

  let Some(name) = field_name else {
    return Err(Error::MalformedHeader("missing form-data field name"));
  };
  Ok(FormDisposition {
    name,
    file_name: file_name_ext.or(file_name),
  })
}

fn next_param_tail(after_val: &str) -> Result<&str> {
  let rest = trim_start_http_ows(after_val);
  if rest.is_empty() {
    return Ok("");
  }
  let Some(next) = rest.strip_prefix(';') else {
    return Err(Error::MalformedHeader(
      "unexpected characters after header parameter",
    ));
  };
  if trim_start_http_ows(next).is_empty() {
    return Err(Error::MalformedHeader("empty trailing header parameter"));
  }
  Ok(next)
}

fn parse_quoted_param_val(quoted_body: &str) -> Result<(String, &str)> {
  let mut out = String::new();
  let mut escape = false;
  let mut closed_at: Option<usize> = None;
  for (idx, ch) in quoted_body.char_indices() {
    if escape {
      escape = false;
      out.push(ch);
    } else if ch == '\\' {
      escape = true;
    } else if ch == '"' {
      closed_at = Some(idx);
      break;
    } else {
      out.push(ch);
    }
  }
  if escape {
    return Err(Error::MalformedHeader(
      "unterminated escape in quoted parameter",
    ));
  }
  let Some(end_rel) = closed_at else {
    return Err(Error::MalformedHeader("unterminated quoted parameter"));
  };
  let next = next_param_tail(&quoted_body[end_rel + 1..])?;
  Ok((out, next))
}

fn split_strict_http_params(val: &str) -> Result<(&str, Vec<StrictParam<'_>>)> {
  if has_raw_header_ctl(val.as_bytes()) {
    return Err(Error::MalformedHeader("control character in header value"));
  }
  let trimmed = trim_http_ows(val);
  let (main, mut rest) = match memchr(b';', trimmed.as_bytes()) {
    Some(semi) => (trim_http_ows(&trimmed[..semi]), &trimmed[semi + 1..]),
    None => (trimmed, ""),
  };
  if main.is_empty() {
    return Err(Error::MalformedHeader("empty header media type"));
  }

  let mut param_li = Vec::new();
  while !rest.is_empty() {
    rest = trim_start_http_ows(rest);
    if rest.is_empty() {
      return Err(Error::MalformedHeader("empty trailing header parameter"));
    }

    let Some(eq) = memchr(b'=', rest.as_bytes()) else {
      return Err(Error::MalformedHeader("header parameter missing '='"));
    };
    let raw_key = trim_http_ows(&rest[..eq]);
    let (key, is_ext) = match raw_key.strip_suffix('*') {
      Some(base) => (base, true),
      None => (raw_key, false),
    };
    if key.is_empty() || !key.bytes().all(is_http_tchar) {
      return Err(Error::MalformedHeader("invalid header parameter name"));
    }

    let after_eq = trim_start_http_ows(&rest[eq + 1..]);
    let (parsed_val, quoted, next_rest) = if let Some(quoted_body) = after_eq.strip_prefix('"') {
      let (out, next) = parse_quoted_param_val(quoted_body)?;
      (out, true, next)
    } else {
      let (raw_val, next) = match memchr(b';', after_eq.as_bytes()) {
        Some(semi) => (
          trim_http_ows(&after_eq[..semi]),
          next_param_tail(&after_eq[semi..])?,
        ),
        None => (trim_http_ows(after_eq), ""),
      };
      if raw_val.is_empty()
        || !raw_val
          .bytes()
          .all(|b| b > 0x20 && b < 0x7F && !matches!(b, b'"' | b'\\' | b';'))
      {
        return Err(Error::MalformedHeader(
          "invalid unquoted header parameter value",
        ));
      }
      (raw_val.to_owned(), false, next)
    };
    rest = next_rest;
    param_li.push(StrictParam {
      key,
      val: parsed_val,
      is_ext,
      quoted,
    });
  }

  Ok((main, param_li))
}

fn decode_rfc5987_strict(raw: &str) -> Result<String> {
  let raw_byte = raw.as_bytes();
  let Some(q1) = memchr(b'\'', raw_byte) else {
    return Err(Error::MalformedHeader(
      "missing charset in extended parameter",
    ));
  };
  let Some(q2_rel) = memchr(b'\'', &raw_byte[q1 + 1..]) else {
    return Err(Error::MalformedHeader(
      "missing language delimiter in extended parameter",
    ));
  };
  let q2 = q1 + 1 + q2_rel;
  let charset = &raw_byte[..q1];
  if charset.is_empty() || !charset.iter().all(|&b| b.is_ascii_graphic()) {
    return Err(Error::MalformedHeader(
      "invalid charset in extended parameter",
    ));
  }
  let encoded = &raw_byte[q2 + 1..];

  let mut decoded = Vec::with_capacity(encoded.len());
  let mut idx = 0usize;
  while let Some(&b) = encoded.get(idx) {
    if b == b'%' {
      let (Some(&hi_b), Some(&lo_b)) = (encoded.get(idx + 1), encoded.get(idx + 2)) else {
        return Err(Error::MalformedHeader(
          "truncated percent-encoding in extended parameter",
        ));
      };
      let (Some(hi), Some(lo)) = (hex_digit(hi_b), hex_digit(lo_b)) else {
        return Err(Error::MalformedHeader(
          "invalid percent-encoding in extended parameter",
        ));
      };
      decoded.push((hi << 4) | lo);
      idx += 3;
      continue;
    }
    decoded.push(b);
    idx += 1;
  }

  if charset.eq_ignore_ascii_case(b"utf-8") || charset.eq_ignore_ascii_case(b"utf8") {
    String::from_utf8(decoded)
      .map_err(|_| Error::MalformedHeader("invalid utf-8 in extended parameter"))
  } else if charset.eq_ignore_ascii_case(b"us-ascii") || charset.eq_ignore_ascii_case(b"ascii") {
    if decoded.iter().any(|&b| b >= 0x80) {
      return Err(Error::MalformedHeader("non-ascii byte in ascii parameter"));
    }
    String::from_utf8(decoded)
      .map_err(|_| Error::MalformedHeader("invalid ascii in extended parameter"))
  } else if charset.eq_ignore_ascii_case(b"iso-8859-1")
    || charset.eq_ignore_ascii_case(b"iso8859-1")
    || charset.eq_ignore_ascii_case(b"iso_8859-1")
    || charset.eq_ignore_ascii_case(b"latin1")
    || charset.eq_ignore_ascii_case(b"latin-1")
  {
    let mut out = String::with_capacity(decoded.len());
    for b in decoded {
      out.push(char::from(b));
    }
    Ok(out)
  } else {
    Err(Error::MalformedHeader(
      "unsupported charset in extended parameter",
    ))
  }
}
