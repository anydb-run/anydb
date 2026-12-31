//! RFC 5321 SMTP command line, envelope path, and ESMTP parameter codecs.

use alloc::{borrow::ToOwned, string::String};

use crate::{
  addr::{MAX_ADDR_BYTE, is_valid_mailbox},
  line::{has_disallowed_ctl, strip_strict_line},
};

/// RFC 5321 §4.5.3.1.4 maximum SMTP command line byte length including CRLF.
pub const MAX_CMD_LINE_BYTE: usize = 512;

/// Strict `MAIL FROM` parameter validation errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MailParamErr {
  /// Parameter syntax is invalid or duplicated.
  BadSyntax,
  /// Declared `SIZE` exceeds the server limit or integer range.
  MsgTooLarge,
  /// An unrecognized or unsupported ESMTP parameter was supplied.
  UnsupportedParam,
}

/// Splits an SMTP command line into its uppercase ASCII-alphabetic verb and argument tail,
/// enforcing [`MAX_CMD_LINE_BYTE`] (512 bytes per RFC 5321 §4.5.3.1.4) and strict CRLF.
pub fn parse_cmd_line(line: &str) -> Option<(String, &str)> {
  parse_cmd_line_with_limit(line, MAX_CMD_LINE_BYTE)
}

/// Splits an SMTP command line with an explicit maximum byte length `max_len`.
///
/// Requires strict `\r\n` termination, an ASCII-alphabetic verb without leading whitespace,
/// and rejects bare `\r`, bare `\n`, `\0`, or other unexpected ASCII control characters.
pub fn parse_cmd_line_with_limit(line: &str, max_len: usize) -> Option<(String, &str)> {
  if line.len() > max_len {
    return None;
  }
  let body = strip_strict_line(line, true, true)?;
  if body.is_empty() {
    return None;
  }
  let mut split_at = None;
  for (idx, b) in body.bytes().enumerate() {
    if b == b' ' || b == b'\t' {
      split_at = Some(idx);
      break;
    }
  }
  match split_at {
    Some(idx) => {
      let verb = &body[..idx];
      if verb.is_empty() || !verb.bytes().all(|b| b.is_ascii_alphabetic()) {
        return None;
      }
      let arg = body[idx..].trim();
      Some((verb.to_ascii_uppercase(), arg))
    }
    None => {
      if !body.bytes().all(|b| b.is_ascii_alphabetic()) {
        None
      } else {
        Some((body.to_ascii_uppercase(), ""))
      }
    }
  }
}

/// Finds the byte offsets `(open, close)` of `<...>` while respecting quoted strings.
fn find_envelope_end(raw: &str) -> Option<(usize, usize)> {
  let open = raw.find('<')?;
  let bytes = raw.as_bytes();
  let mut idx = open + 1;
  let mut in_quotes = false;
  let mut escaped = false;
  while idx < bytes.len() {
    let b = bytes[idx];
    if escaped {
      escaped = false;
      idx += 1;
      continue;
    }
    if in_quotes {
      if b == b'\\' {
        escaped = true;
      } else if b == b'"' {
        in_quotes = false;
      }
      idx += 1;
      continue;
    }
    if b == b'"' {
      in_quotes = true;
    } else if b == b'>' {
      return Some((open, idx));
    } else if b == b'<' {
      return None;
    }
    idx += 1;
  }
  None
}

/// Parses an RFC 5321 envelope address from `MAIL FROM:<...>` or `RCPT TO:<...>`.
///
/// `keyword` must be `"FROM"` or `"TO"` (matched case-insensitively). When
/// `allow_empty` is `true`, the null reverse-path `<>` parses to `Some("")`.
/// Supports quoted local-parts, domainless `<postmaster>`, and `[IPv4]`/`[IPv6:...]` literals.
pub fn parse_envelope_addr(arg: &str, keyword: &str, allow_empty: bool) -> Option<String> {
  if has_disallowed_ctl(arg, false) {
    return None;
  }
  let trimmed = arg.trim();
  let kw_len = keyword.len();
  if trimmed.len() <= kw_len
    || !trimmed
      .get(..kw_len)
      .is_some_and(|prefix| prefix.eq_ignore_ascii_case(keyword))
  {
    return None;
  }
  let after_kw = trimmed[kw_len..].trim_start();
  let after_colon = after_kw.strip_prefix(':')?.trim_start();
  if !after_colon.starts_with('<') {
    return None;
  }
  let (open, close) = find_envelope_end(after_colon)?;
  if open != 0 {
    return None;
  }
  let addr = &after_colon[1..close];

  if addr.is_empty() {
    return allow_empty.then(String::new);
  }
  if addr.len() > MAX_ADDR_BYTE {
    return None;
  }
  if addr.eq_ignore_ascii_case("postmaster") && keyword.eq_ignore_ascii_case("TO") {
    return Some(addr.to_owned());
  }
  if !is_valid_mailbox(addr) {
    return None;
  }
  Some(addr.to_owned())
}

/// Parses and validates all ESMTP `MAIL FROM` parameters following `<...>`.
pub fn parse_mail_params(arg: &str, max_msg_byte: usize) -> Result<Option<usize>, MailParamErr> {
  if has_disallowed_ctl(arg, false) {
    return Err(MailParamErr::BadSyntax);
  }
  let Some((_open, close)) = find_envelope_end(arg) else {
    return Err(MailParamErr::BadSyntax);
  };
  let tail = arg[close + 1..].trim();
  if tail.is_empty() {
    return Ok(None);
  }
  let mut declared_size: Option<usize> = None;
  let mut seen_body = false;
  for token in tail.split(' ').filter(|part| !part.is_empty()) {
    if token
      .get(..5)
      .is_some_and(|prefix| prefix.eq_ignore_ascii_case("SIZE="))
    {
      if declared_size.is_some() {
        return Err(MailParamErr::BadSyntax);
      }
      let digits = &token[5..];
      if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(MailParamErr::BadSyntax);
      }
      let Ok(parsed) = digits.parse::<u64>() else {
        return Err(MailParamErr::MsgTooLarge);
      };
      let Ok(size) = usize::try_from(parsed) else {
        return Err(MailParamErr::MsgTooLarge);
      };
      if size > max_msg_byte {
        return Err(MailParamErr::MsgTooLarge);
      }
      declared_size = Some(size);
    } else if token
      .get(..5)
      .is_some_and(|prefix| prefix.eq_ignore_ascii_case("BODY="))
    {
      if seen_body {
        return Err(MailParamErr::BadSyntax);
      }
      let body_val = &token[5..];
      if !body_val.eq_ignore_ascii_case("7BIT") && !body_val.eq_ignore_ascii_case("8BITMIME") {
        return Err(MailParamErr::BadSyntax);
      }
      seen_body = true;
    } else {
      return Err(MailParamErr::UnsupportedParam);
    }
  }
  Ok(declared_size)
}

/// Returns `true` when `RCPT TO` carries unsupported trailing parameters, control bytes,
/// or a malformed/unclosed `<...>` envelope path.
///
/// Callers should validate the address with [`parse_envelope_addr`] first to distinguish
/// envelope syntax errors from unsupported `RCPT` parameters.
pub fn has_rcpt_params(arg: &str) -> bool {
  if has_disallowed_ctl(arg, false) {
    return true;
  }
  let Some((_open, close)) = find_envelope_end(arg) else {
    return true;
  };
  !arg[close + 1..].trim().is_empty()
}

/// Extracts and validates an optional ESMTP `SIZE=<bytes>` parameter from a `MAIL FROM` argument.
///
/// Delegates to [`parse_mail_params`] so invalid/duplicate/overflowing `SIZE` tokens,
/// control characters, and unsupported ESMTP parameters are rejected consistently.
pub fn extract_size_param(arg: &str) -> Option<usize> {
  parse_mail_params(arg, usize::MAX).ok().flatten()
}
