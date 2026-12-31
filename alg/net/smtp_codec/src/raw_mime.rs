//! Shared raw RFC 5322 outbound MIME sender parsing and reserved header rejection.

use alloc::{format, string::String, vec::Vec};
use core::str::from_utf8;

use crate::{
  addr::split_mailbox_norm,
  header::TopHeaderIter,
  mail::{collect_csv_mailbox_norm, extract_header_mailbox, split_csv_respecting_quotes},
};

/// Header name carrying internal envelope `Bcc` recipients.
pub const ENVELOPE_BCC_HEADER: &str = "x-anydb-envelope-bcc";
/// Header name marking an outbound payload as raw RFC 5322 / MIME.
pub const RAW_MIME_MARKER_HEADER: &str = "x-anydb-raw-mime";

/// Sender domain parsed from one raw MIME `From` or `Sender` header field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawSenderDomain {
  /// Lowercased header field name (`from` or `sender`).
  pub header: String,
  /// Normalized domain of the sender mailbox.
  pub domain: String,
}

/// Returns `true` when `name` is reserved for outbound raw MIME envelope,
/// loop-prevention, or authentication use.
#[must_use]
pub fn is_reserved_raw_mime_header(name: &str) -> bool {
  let trimmed = name.trim();
  trimmed.eq_ignore_ascii_case("bcc")
    || trimmed.eq_ignore_ascii_case("resent-from")
    || trimmed.eq_ignore_ascii_case("resent-sender")
    || trimmed.eq_ignore_ascii_case("delivered-to")
    || trimmed.eq_ignore_ascii_case("dkim-signature")
    || trimmed.eq_ignore_ascii_case("x-anydb-loop")
    || trimmed.eq_ignore_ascii_case(ENVELOPE_BCC_HEADER)
    || trimmed.eq_ignore_ascii_case(RAW_MIME_MARKER_HEADER)
    || trimmed
      .get(..4)
      .is_some_and(|prefix| prefix.eq_ignore_ascii_case("arc-"))
}

/// Rejects reserved envelope, loop-prevention, and authentication headers in raw MIME bytes.
pub fn reject_reserved_raw_mime_headers(raw: &[u8]) -> Result<(), String> {
  for hdr in TopHeaderIter::new(raw) {
    let name = from_utf8(hdr.name).map_err(|_| String::from("non-UTF8 header name in raw MIME"))?;
    if is_reserved_raw_mime_header(name) {
      return Err(format!("reserved header in raw MIME email: {name}"));
    }
  }
  Ok(())
}

fn unfold_header_value(value: &[u8]) -> Result<String, String> {
  let text = from_utf8(value).map_err(|_| String::from("non-UTF8 header value in raw MIME"))?;
  let mut out = String::with_capacity(text.len());
  for raw_line in text.split('\n') {
    let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
    let part = line.trim();
    if part.is_empty() {
      continue;
    }
    if !out.is_empty() {
      out.push(' ');
    }
    out.push_str(part);
  }
  Ok(out)
}

/// Collects normalized sender domains from raw MIME `From` and `Sender` headers.
///
/// Returns an error when a `From` header is missing or any sender mailbox is malformed.
pub fn collect_raw_sender_domains(raw: &[u8]) -> Result<Vec<RawSenderDomain>, String> {
  let mut domain_li = Vec::new();
  let mut from_cnt = 0usize;
  for hdr in TopHeaderIter::new(raw) {
    let name = from_utf8(hdr.name).map_err(|_| String::from("non-UTF8 header name in raw MIME"))?;
    let is_from = name.eq_ignore_ascii_case("from");
    let is_sender = name.eq_ignore_ascii_case("sender");
    if !is_from && !is_sender {
      continue;
    }
    let value = unfold_header_value(hdr.value)?;
    if is_sender && value.is_empty() {
      continue;
    }
    let header = name.to_ascii_lowercase();
    for part in split_csv_respecting_quotes(&value) {
      let trimmed = part.trim();
      if trimmed.is_empty() {
        continue;
      }
      let mailbox = extract_header_mailbox(trimmed);
      let (_, domain) = split_mailbox_norm(mailbox)
        .ok_or_else(|| String::from("invalid mailbox in raw MIME sender header"))?;
      if is_from {
        from_cnt += 1;
      }
      domain_li.push(RawSenderDomain {
        header: header.clone(),
        domain,
      });
    }
  }
  if from_cnt == 0 {
    return Err(String::from("raw MIME email requires a From header"));
  }
  Ok(domain_li)
}

/// Returns `true` when `name` carries outbound envelope recipients (`Cc` or envelope `Bcc`).
#[must_use]
pub fn is_outbound_recipient_header(name: &str) -> bool {
  name.eq_ignore_ascii_case("cc") || name.eq_ignore_ascii_case(ENVELOPE_BCC_HEADER)
}

/// Collects normalized outbound envelope recipients from `to` plus `Cc` and envelope `Bcc` headers.
///
/// Returns `None` when any non-empty entry is not a valid mailbox or contains control bytes.
pub fn collect_outbound_recipients<'a, I>(to: &'a str, header_li: I) -> Option<Vec<String>>
where
  I: IntoIterator<Item = (&'a str, &'a str)>,
{
  let mut csv_li: Vec<&str> = Vec::new();
  csv_li.push(to);
  for (name, val) in header_li {
    if is_outbound_recipient_header(name) {
      csv_li.push(val);
    }
  }
  collect_csv_mailbox_norm(csv_li)
}
