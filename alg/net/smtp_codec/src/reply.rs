//! SMTP reply parsing, CRLF injection sanitization, formatting, and EHLO capabilities.

use alloc::{format, string::String, vec::Vec};

use crate::line::strip_strict_line;

/// Capabilities parsed from a remote server's `EHLO` response.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EhloCaps {
  /// Remote server advertised `STARTTLS`.
  pub starttls: bool,
  /// Remote server advertised `SIZE` (`Some(0)` if unparameterized, `Some(n)` if bounded).
  pub size_limit: Option<usize>,
  /// Remote server advertised `8BITMIME`.
  pub eight_bit_mime: bool,
}

/// Parses ESMTP capabilities from the joined lines of an `EHLO` reply body.
pub fn parse_ehlo_caps(reply_text: &str) -> EhloCaps {
  let mut caps = EhloCaps::default();
  for line in reply_text.lines().skip(1) {
    let trimmed = line.trim();
    if trimmed.eq_ignore_ascii_case("STARTTLS") {
      caps.starttls = true;
    } else if trimmed.eq_ignore_ascii_case("8BITMIME") {
      caps.eight_bit_mime = true;
    } else if trimmed.eq_ignore_ascii_case("SIZE") {
      caps.size_limit = Some(0);
    } else if trimmed
      .get(..5)
      .is_some_and(|prefix| prefix.eq_ignore_ascii_case("SIZE "))
      && let Ok(limit) = trimmed[5..].trim().parse::<usize>()
    {
      caps.size_limit = Some(limit);
    }
  }
  caps
}

/// Returns whether an `EHLO` multi-line reply advertises `STARTTLS`.
pub fn ehlo_has_starttls(reply_text: &str) -> bool {
  parse_ehlo_caps(reply_text).starttls
}

/// Parses one SMTP reply line into `(code, has_more, text)`.
///
/// Continuation lines (`250-...`) return `has_more = true`; final lines
/// (`250 ...` or `250`) return `has_more = false`. Rejects bare `\r`, bare `\n`,
/// embedded line breaks, NUL bytes, and unexpected ASCII control characters.
pub fn parse_reply_code(line: &str) -> Option<(u16, bool, &str)> {
  let trimmed = strip_strict_line(line, false, true)?;
  let byte_li = trimmed.as_bytes();
  if byte_li.len() < 3 {
    return None;
  }
  if !byte_li[0].is_ascii_digit() || !byte_li[1].is_ascii_digit() || !byte_li[2].is_ascii_digit() {
    return None;
  }
  let code = u16::from(byte_li[0] - b'0') * 100
    + u16::from(byte_li[1] - b'0') * 10
    + u16::from(byte_li[2] - b'0');
  if byte_li.len() == 3 {
    return Some((code, false, ""));
  }
  match byte_li[3] {
    b'-' => Some((code, true, &trimmed[4..])),
    b' ' => Some((code, false, &trimmed[4..])),
    _ => None,
  }
}

/// Removes CR/LF and control characters from dynamic reply text to prevent injection.
pub fn sanitize_reply_msg(msg: &str) -> String {
  let mut out = String::with_capacity(msg.len());
  for ch in msg.chars() {
    if ch == '\r' || ch == '\n' {
      out.push(' ');
    } else if !ch.is_control() {
      out.push(ch);
    }
  }
  out
}

/// Formats a single-line SMTP reply terminated by CRLF.
pub fn format_reply_line(code: u16, msg: &str) -> Vec<u8> {
  let clean = sanitize_reply_msg(msg);
  if clean.is_empty() {
    format!("{code}\r\n").into_bytes()
  } else {
    format!("{code} {clean}\r\n").into_bytes()
  }
}

/// Normalizes a callback-supplied 4xx status code into the valid temporary range.
pub const fn normalize_temp_code(code: u16) -> u16 {
  if code >= 400 && code < 500 { code } else { 450 }
}

/// Normalizes a callback-supplied 5xx status code into the valid permanent range.
pub const fn normalize_perm_code(code: u16) -> u16 {
  if code >= 500 && code < 600 { code } else { 550 }
}

/// Normalizes a delivery failure status code into `[400, 600)`.
pub const fn normalize_deliver_err_code(code: u16) -> u16 {
  if code >= 400 && code < 600 { code } else { 451 }
}
