//! Shared mail recipient-list CSV splitting and RFC 3834 auto-reply guards.

use alloc::{collections::BTreeSet, format, string::String, vec::Vec};
use core::str;

use crate::{
  addr::split_mailbox_norm,
  header::{TopHeaderIter, has_ctl_or_nul},
};

/// Splits a comma-separated header value while respecting quoted strings and backslash escapes.
pub fn split_csv_respecting_quotes(raw: &str) -> Vec<&str> {
  let mut out = Vec::new();
  let mut in_quotes = false;
  let mut escaped = false;
  let mut start = 0usize;
  for (idx, b) in raw.bytes().enumerate() {
    if escaped {
      escaped = false;
      continue;
    }
    if b == b'\\' && in_quotes {
      escaped = true;
      continue;
    }
    if b == b'"' {
      in_quotes = !in_quotes;
      continue;
    }
    if b == b',' && !in_quotes {
      out.push(&raw[start..idx]);
      start = idx + 1;
    }
  }
  out.push(&raw[start..]);
  out
}

/// Extracts the mailbox part from `addr` or `Display Name <addr>`.
pub fn extract_header_mailbox(raw: &str) -> &str {
  let trimmed = raw.trim();
  if trimmed.ends_with('>')
    && let Some(lt) = trimmed.rfind('<')
  {
    return &trimmed[lt + 1..trimmed.len() - 1];
  }
  trimmed
}

/// Parses, normalizes, and deduplicates recipients across CSV address lists in arrival order.
///
/// Returns `None` when any non-empty entry is not a valid RFC 5321 mailbox or contains
/// CR, LF, or NUL control bytes.
pub fn collect_csv_mailbox_norm<'a, I>(csv_li: I) -> Option<Vec<String>>
where
  I: IntoIterator<Item = &'a str>,
{
  let mut seen = BTreeSet::new();
  let mut out = Vec::new();
  for csv in csv_li {
    for part in split_csv_respecting_quotes(csv) {
      if has_ctl_or_nul(part) {
        return None;
      }
      let trimmed = part.trim();
      if trimmed.is_empty() {
        continue;
      }
      let mailbox = extract_header_mailbox(trimmed);
      let (local, domain) = split_mailbox_norm(mailbox)?;
      let norm = format!("{local}@{domain}");
      if seen.insert(norm.clone()) {
        out.push(norm);
      }
    }
  }
  Some(out)
}

/// Header source accepted by RFC 3834 auto-reply suppression checks.
pub trait AutoReplyHeaders {
  /// Visits each `(name, value)` header pair, stopping once `visit` returns `true`.
  fn visit_headers(&self, visit: &mut dyn FnMut(&str, &str) -> bool) -> bool;
}

impl AutoReplyHeaders for [u8] {
  fn visit_headers(&self, visit: &mut dyn FnMut(&str, &str) -> bool) -> bool {
    for hdr in TopHeaderIter::new(self) {
      let Ok(name) = str::from_utf8(hdr.name) else {
        continue;
      };
      let Ok(value) = str::from_utf8(hdr.value) else {
        continue;
      };
      if visit(name, value) {
        return true;
      }
    }
    false
  }
}

impl<const N: usize> AutoReplyHeaders for [u8; N] {
  fn visit_headers(&self, visit: &mut dyn FnMut(&str, &str) -> bool) -> bool {
    self.as_slice().visit_headers(visit)
  }
}

impl<'a> AutoReplyHeaders for [(&'a str, &'a str)] {
  fn visit_headers(&self, visit: &mut dyn FnMut(&str, &str) -> bool) -> bool {
    for &(name, value) in self {
      if visit(name, value) {
        return true;
      }
    }
    false
  }
}

impl<'a, const N: usize> AutoReplyHeaders for [(&'a str, &'a str); N] {
  fn visit_headers(&self, visit: &mut dyn FnMut(&str, &str) -> bool) -> bool {
    self.as_slice().visit_headers(visit)
  }
}

fn sender_is_null(sender: &str) -> bool {
  sender
    .trim()
    .trim_start_matches('<')
    .trim_end_matches('>')
    .is_empty()
}

fn header_suppresses_auto_reply(name: &str, value: &str) -> bool {
  if name.eq_ignore_ascii_case("auto-submitted") {
    let main = value
      .split_once(';')
      .map_or(value, |(token, _)| token)
      .trim();
    !main.is_empty() && !main.eq_ignore_ascii_case("no")
  } else if name.eq_ignore_ascii_case("x-auto-response-suppress") {
    value
      .split([',', ';'])
      .any(|token| token.trim().eq_ignore_ascii_case("all"))
  } else if name.eq_ignore_ascii_case("precedence") {
    matches!(
      value.trim().to_ascii_lowercase().as_str(),
      "bulk" | "junk" | "list"
    )
  } else if name.eq_ignore_ascii_case("list-id") || name.eq_ignore_ascii_case("list-unsubscribe") {
    !value.trim().is_empty()
  } else if name.eq_ignore_ascii_case("return-path") {
    value
      .trim()
      .strip_prefix('<')
      .and_then(|rest| rest.strip_suffix('>'))
      .is_some_and(|inner| inner.trim().is_empty())
  } else {
    false
  }
}

/// Returns `true` when RFC 3834 or Null Reverse-Path auto-reply suppression applies.
///
/// `headers` may be a raw RFC 5322 message (`&[u8]`) or a slice/array of
/// `(name, value)` header pairs.
pub fn should_suppress_auto_reply<H>(sender: &str, headers: &H) -> bool
where
  H: AutoReplyHeaders + ?Sized,
{
  if sender_is_null(sender) {
    return true;
  }
  headers.visit_headers(&mut |name, value| header_suppresses_auto_reply(name, value))
}

/// Iterator-based form of [`should_suppress_auto_reply`] over `(name, value)` pairs.
pub fn should_suppress_auto_reply_iter<'a, I>(sender: &str, header_li: I) -> bool
where
  I: IntoIterator<Item = (&'a str, &'a str)>,
{
  if sender_is_null(sender) {
    return true;
  }
  header_li
    .into_iter()
    .any(|(name, value)| header_suppresses_auto_reply(name, value))
}

/// Raw-message form of [`should_suppress_auto_reply`].
pub fn should_suppress_auto_reply_raw(sender: &str, raw_eml: &[u8]) -> bool {
  should_suppress_auto_reply(sender, raw_eml)
}
