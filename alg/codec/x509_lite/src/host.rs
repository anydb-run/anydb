//! TLS host name validation, normalization, and wildcard matching helpers.

#[cfg(feature = "alloc")]
use alloc::{borrow::Cow, format, string::String};

const MAX_DNS_HOST_LEN: usize = 253;
const MAX_DNS_LABEL_LEN: usize = 63;

/// Checks whether `raw` is a valid exact DNS hostname (no wildcard, no trailing dot).
#[must_use]
pub fn is_valid_dns_host(raw: &[u8]) -> bool {
  if raw.is_empty() || raw.len() > MAX_DNS_HOST_LEN {
    return false;
  }
  let mut label_len = 0_usize;
  let mut prev_hyphen = false;
  let mut label_all_digit = true;
  for &byte in raw {
    match byte {
      b'.' => {
        if label_len == 0 || label_len > MAX_DNS_LABEL_LEN || prev_hyphen {
          return false;
        }
        label_len = 0;
        prev_hyphen = false;
        label_all_digit = true;
      }
      b'0'..=b'9' => {
        label_len += 1;
        if label_len > MAX_DNS_LABEL_LEN {
          return false;
        }
        prev_hyphen = false;
      }
      b'a'..=b'z' | b'A'..=b'Z' => {
        label_len += 1;
        if label_len > MAX_DNS_LABEL_LEN {
          return false;
        }
        prev_hyphen = false;
        label_all_digit = false;
      }
      b'-' => {
        if label_len == 0 || label_len >= MAX_DNS_LABEL_LEN {
          return false;
        }
        label_len += 1;
        prev_hyphen = true;
        label_all_digit = false;
      }
      _ => return false,
    }
  }
  label_len > 0 && label_len <= MAX_DNS_LABEL_LEN && !prev_hyphen && !label_all_digit
}

/// Returns `true` when `raw` is a valid exact or single-label wildcard TLS host name.
#[must_use]
pub fn is_valid_tls_host(raw: &str) -> bool {
  let trimmed = raw.trim();
  let trimmed = trimmed.strip_suffix('.').unwrap_or(trimmed);
  if trimmed.is_empty() || trimmed.len() > MAX_DNS_HOST_LEN {
    return false;
  }
  let check_part = trimmed.strip_prefix("*.").unwrap_or(trimmed);
  if check_part.is_empty() || check_part.starts_with('.') || check_part.ends_with('.') {
    return false;
  }
  let mut last_label = "";
  let mut label_cnt = 0_usize;
  for label in check_part.split('.') {
    if label.is_empty() || label.len() > MAX_DNS_LABEL_LEN {
      return false;
    }
    if label.starts_with('-') || label.ends_with('-') {
      return false;
    }
    if !label
      .bytes()
      .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
      return false;
    }
    last_label = label;
    label_cnt += 1;
  }
  if trimmed.starts_with("*.") && label_cnt < 2 {
    return false;
  }
  if label_cnt >= 2 && last_label.bytes().all(|b| b.is_ascii_digit()) {
    return false;
  }
  true
}

/// Returns the parent of a single-label child for wildcard certificate lookup.
#[must_use]
pub fn wildcard_suffix(host: &str) -> Option<&str> {
  if !is_valid_dns_host(host.as_bytes()) {
    return None;
  }
  let (_, suffix) = host.split_once('.')?;
  suffix.contains('.').then_some(suffix)
}

/// Normalizes a request host into its lowercase cache key without validating DNS labels.
#[cfg(feature = "alloc")]
#[must_use]
pub fn norm_host(host: Option<&str>) -> Cow<'_, str> {
  let Some(host) = host else {
    return Cow::Borrowed("");
  };
  let host = host.strip_suffix('.').unwrap_or(host);
  if !host.as_bytes().iter().any(u8::is_ascii_uppercase) {
    Cow::Borrowed(host)
  } else {
    Cow::Owned(host.to_ascii_lowercase())
  }
}

/// Normalizes an exact or single-label wildcard TLS host name (`*.example.org`).
#[cfg(feature = "alloc")]
#[must_use]
pub fn normalize_tls_host(raw: &str) -> Option<String> {
  if !is_valid_tls_host(raw) {
    return None;
  }
  let trimmed = raw.trim();
  let trimmed = trimmed.strip_suffix('.').unwrap_or(trimmed);
  Some(trimmed.to_ascii_lowercase())
}

/// Derives the single-label wildcard pattern `*.parent` for an exact host name.
#[cfg(feature = "alloc")]
#[must_use]
pub fn wildcard_host_for(host_norm: &str) -> Option<String> {
  if host_norm.starts_with("*.") {
    return None;
  }
  let (_, parent) = host_norm.split_once('.')?;
  if !parent.contains('.') {
    return None;
  }
  Some(format!("*.{parent}"))
}
