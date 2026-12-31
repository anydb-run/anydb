//! RFC 5321 mailbox validation, domain normalization, and address splitting.

use alloc::{borrow::ToOwned, format, string::String};
use core::{
  net::{Ipv4Addr, Ipv6Addr},
  str::FromStr,
};

/// RFC 5321 §4.5.3.1.1 maximum local-part byte length.
pub const MAX_LOCAL_BYTE: usize = 64;
/// RFC 5321 §4.5.3.1.2 maximum domain byte length.
pub const MAX_DOMAIN_BYTE: usize = 255;
/// RFC 5321 §4.5.3.1.3 maximum reverse/forward-path mailbox length.
pub const MAX_ADDR_BYTE: usize = 254;
/// RFC 1035 maximum normalized hostname byte length without trailing root dot.
const MAX_HOST_BYTE: usize = 253;

/// Splits a non-empty quoted RFC 5321 local-part (`"..."@domain`) into `(local, domain)`.
fn split_quoted_local(addr: &str) -> Option<(&str, &str)> {
  let bytes = addr.as_bytes();
  if bytes.first() != Some(&b'"') {
    return None;
  }
  let mut idx = 1usize;
  let mut escaped = false;
  while idx < bytes.len() {
    let b = bytes[idx];
    if !(0x20..=0x7e).contains(&b) {
      return None;
    }
    if escaped {
      escaped = false;
      idx += 1;
      continue;
    }
    if b == b'\\' {
      escaped = true;
      idx += 1;
      continue;
    }
    if b == b'"' {
      if idx > 1 && idx + 1 < bytes.len() && bytes[idx + 1] == b'@' {
        let at = idx + 1;
        return Some((&addr[..at], &addr[at + 1..]));
      }
      return None;
    }
    idx += 1;
  }
  None
}

/// Returns `true` when `local` satisfies RFC 5321 unquoted `Dot-string` syntax.
fn is_valid_unquoted_local(local: &str) -> bool {
  if local.is_empty() || local.starts_with('.') || local.ends_with('.') || local.contains("..") {
    return false;
  }
  local.bytes().all(|b| {
    b.is_ascii_alphanumeric()
      || matches!(
        b,
        b'!'
          | b'#'
          | b'$'
          | b'%'
          | b'&'
          | b'\''
          | b'*'
          | b'+'
          | b'-'
          | b'/'
          | b'='
          | b'?'
          | b'^'
          | b'_'
          | b'`'
          | b'{'
          | b'|'
          | b'}'
          | b'~'
          | b'.'
      )
  })
}

/// Validates RFC 1035 / RFC 5321 hostname label syntax (case-insensitive ASCII).
fn has_valid_domain_labels(domain: &str) -> bool {
  if domain.starts_with('.') || domain.ends_with('.') || domain.contains("..") {
    return false;
  }
  let mut label_cnt = 0usize;
  for label in domain.split('.') {
    if label.is_empty() || label.len() > 63 || label.starts_with('-') || label.ends_with('-') {
      return false;
    }
    if !label
      .bytes()
      .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
      return false;
    }
    label_cnt += 1;
  }
  label_cnt >= 1
}

/// Validates an RFC 5321 mailbox address (ASCII-only until SMTPUTF8 support lands).
pub fn is_valid_mailbox(addr: &str) -> bool {
  if addr.is_empty() || addr.len() > MAX_ADDR_BYTE {
    return false;
  }
  let (local, domain) = if addr.as_bytes().first() == Some(&b'"') {
    let Some(parts) = split_quoted_local(addr) else {
      return false;
    };
    parts
  } else {
    let Some((l, d)) = addr.split_once('@') else {
      return false;
    };
    if !is_valid_unquoted_local(l) {
      return false;
    }
    (l, d)
  };

  if local.is_empty()
    || local.len() > MAX_LOCAL_BYTE
    || domain.is_empty()
    || domain.len() > MAX_DOMAIN_BYTE
  {
    return false;
  }
  is_valid_domain_or_literal(domain)
}

/// Validates an RFC 5321 domain name or `[IPv4]`/`[IPv6:...]` address literal.
pub fn is_valid_domain_or_literal(domain: &str) -> bool {
  if domain.is_empty() || domain.len() > MAX_DOMAIN_BYTE {
    return false;
  }
  if let Some(inner) = domain.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
    if inner
      .get(..5)
      .is_some_and(|prefix| prefix.eq_ignore_ascii_case("IPv6:"))
    {
      return Ipv6Addr::from_str(&inner[5..]).is_ok();
    }
    return Ipv4Addr::from_str(inner).is_ok();
  }
  has_valid_domain_labels(domain)
}

/// Normalizes a DNS domain name to lowercase, stripping at most one trailing root dot.
pub fn normalize_domain(raw: &str) -> Option<String> {
  let trimmed = raw.strip_suffix('.').unwrap_or(raw);
  if trimmed.is_empty() || trimmed.len() > MAX_HOST_BYTE {
    return None;
  }
  if !has_valid_domain_labels(trimmed) {
    return None;
  }
  Some(trimmed.to_ascii_lowercase())
}

/// Normalizes either a DNS domain name or an RFC 5321 `[IPv4]` / `[IPv6:...]` address literal.
fn normalize_domain_or_literal(domain: &str) -> Option<String> {
  if domain.is_empty() || domain.len() > MAX_DOMAIN_BYTE {
    return None;
  }
  if let Some(inner) = domain.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
    if inner
      .get(..5)
      .is_some_and(|prefix| prefix.eq_ignore_ascii_case("IPv6:"))
    {
      let ip = Ipv6Addr::from_str(&inner[5..]).ok()?;
      return Some(format!("[IPv6:{ip}]"));
    }
    let ip = Ipv4Addr::from_str(inner).ok()?;
    return Some(format!("[{ip}]"));
  }
  normalize_domain(domain)
}

/// Splits and normalizes an email address into `(local_norm, domain_norm)` under RFC 5321 rules.
///
/// Accepts optional surrounding whitespace and `<...>` angle brackets. Unquoted local-parts are
/// folded to ASCII lowercase, while quoted local-parts (`"..."`) preserve their original case.
/// DNS domains strip at most one trailing root dot and fold to lowercase; `[IPv4]` and
/// `[IPv6:...]` address literals are validated and canonicalized.
pub fn split_mailbox_norm(raw: &str) -> Option<(String, String)> {
  let trimmed = raw.trim();
  let stripped = trimmed
    .strip_prefix('<')
    .and_then(|inner| inner.strip_suffix('>'))
    .unwrap_or(trimmed)
    .trim();
  let (local_norm, domain) = if stripped.as_bytes().first() == Some(&b'"') {
    let (local, domain) = split_quoted_local(stripped)?;
    (local.to_owned(), domain)
  } else {
    let (local, domain) = stripped.split_once('@')?;
    if !is_valid_unquoted_local(local) {
      return None;
    }
    (local.to_ascii_lowercase(), domain)
  };
  if local_norm.is_empty() || local_norm.len() > MAX_LOCAL_BYTE {
    return None;
  }
  let domain_norm = normalize_domain_or_literal(domain)?;
  if local_norm.len() + 1 + domain_norm.len() > MAX_ADDR_BYTE {
    return None;
  }
  Some((local_norm, domain_norm))
}

/// Extracts the domain portion of an email address, if present.
pub fn split_email_domain(addr: &str) -> Option<&str> {
  let (_local, domain) = addr.rsplit_once('@')?;
  (!domain.is_empty()).then_some(domain)
}
