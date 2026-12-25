//! ARF/FBL parser (`ML26`), submit header sanitizer (`ML12`, `ML22`) and bounded memory budget (`ML13`).

use core::{cell::Cell, fmt::Write as _, net::IpAddr, str::from_utf8};
use std::rc::Rc;

use crate::{
  auth::MailPrincipal,
  authcheck::extract_mailbox_addresses,
  error::{Error, Result},
  util::{format_rfc2822_utc, sanitize_header_value, split_mailbox},
};

/// Default inline spool buffer cap (256 KiB) before spilling streaming chunks to disk (`ML13`).
pub const INLINE_SPOOL_CAP_BYTE: usize = 256 * 1024;

/// Shared per-core byte budget guarding against concurrent large-message heap exhaustion (`ML13`).
#[derive(Debug, Clone)]
pub struct MemBudget {
  used: Rc<Cell<usize>>,
  limit: usize,
}

impl MemBudget {
  /// Creates a per-core memory budget capped at `limit_byte`.
  #[must_use]
  pub fn new(limit_byte: usize) -> Self {
    Self {
      used: Rc::new(Cell::new(0)),
      limit: limit_byte,
    }
  }

  /// Returns current reserved bytes across in-flight transactions on this core.
  #[must_use]
  pub fn used_byte(&self) -> usize {
    self.used.get()
  }

  /// Returns configured budget ceiling in bytes.
  #[must_use]
  pub fn limit_byte(&self) -> usize {
    self.limit
  }

  /// Updates the configured ceiling while preserving active reservations.
  pub fn set_limit(&mut self, limit_byte: usize) {
    self.limit = limit_byte;
  }

  /// Reserves an additional `bytes` against the shared budget.
  pub fn reserve(&self, delta: usize) -> Result<MemReservation> {
    let cur = self.used.get();
    let next = cur.checked_add(delta).ok_or(Error::TooLarge)?;
    if self.limit > 0 && next > self.limit {
      return Err(Error::TooLarge);
    }
    self.used.set(next);
    Ok(MemReservation {
      used: Rc::clone(&self.used),
      bytes: delta,
    })
  }
}

/// RAII reservation returning held bytes to [`MemBudget`] on drop (`abort_tx` / cancel / commit).
#[derive(Debug)]
pub struct MemReservation {
  used: Rc<Cell<usize>>,
  bytes: usize,
}

impl MemReservation {
  /// Creates an empty zero-byte reservation tied to `budget`.
  #[must_use]
  pub fn empty(budget: &MemBudget) -> Self {
    Self {
      used: Rc::clone(&budget.used),
      bytes: 0,
    }
  }

  /// Expands this reservation by `delta` bytes under `limit`.
  pub fn grow(&mut self, delta: usize, limit: usize) -> Result<()> {
    if delta == 0 {
      return Ok(());
    }
    let cur = self.used.get();
    let next = cur.checked_add(delta).ok_or(Error::TooLarge)?;
    if limit > 0 && next > limit {
      return Err(Error::TooLarge);
    }
    self.used.set(next);
    self.bytes = self.bytes.saturating_add(delta);
    Ok(())
  }

  /// Releases held bytes eagerly when spilling inline heap bytes to temp disk.
  pub fn release_all(&mut self) {
    if self.bytes > 0 {
      self.used.set(self.used.get().saturating_sub(self.bytes));
      self.bytes = 0;
    }
  }
}

impl Drop for MemReservation {
  fn drop(&mut self) {
    self.release_all();
  }
}

/// Parsed RFC 5965 Abuse Reporting Format (`ARF` / `FBL`) fields (`ML26`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArfReport {
  /// Feedback classification (`abuse`, `fraud`, `opt-out`, `not-spam`, etc.).
  pub feedback_type: String,
  /// Original `MAIL FROM` captured by the reporter.
  pub original_mail_from: Option<String>,
  /// Complaining recipient addresses (`Original-Rcpt-To`).
  pub original_rcpt_to_li: Vec<String>,
  /// Reported sender source IP address.
  pub source_ip: Option<IpAddr>,
  /// Reported originating domain.
  pub reported_domain: Option<String>,
}

fn split_headers_and_body(raw: &[u8]) -> (Vec<&[u8]>, usize) {
  let mut lines = Vec::new();
  let mut start = 0usize;
  let mut idx = 0usize;
  let mut body_offset = raw.len();

  while idx < raw.len() {
    if raw[idx] == b'\n' {
      let line_end = if idx > start && raw[idx - 1] == b'\r' {
        idx - 1
      } else {
        idx
      };
      if line_end == start {
        body_offset = idx + 1;
        break;
      }
      lines.push(&raw[start..idx + 1]);
      start = idx + 1;
    }
    idx += 1;
  }

  let mut hdr_slices = Vec::new();
  let mut acc_start = 0usize;
  let mut acc_end = 0usize;
  let mut off = 0usize;
  let mut in_hdr = false;
  for line in lines {
    let is_cont = line.first().is_some_and(|&b| b == b' ' || b == b'\t');
    if is_cont && in_hdr {
      acc_end += line.len();
    } else {
      if in_hdr {
        hdr_slices.push(&raw[acc_start..acc_end]);
      }
      acc_start = off;
      acc_end = off + line.len();
      in_hdr = true;
    }
    off += line.len();
  }
  if in_hdr {
    hdr_slices.push(&raw[acc_start..acc_end]);
  }
  (hdr_slices, body_offset)
}

fn header_name_value(hdr: &[u8]) -> Option<(&[u8], &str)> {
  let mut s = hdr;
  while s.last().is_some_and(|&b| b == b'\r' || b == b'\n') {
    s = &s[..s.len() - 1];
  }
  let colon = s.iter().position(|&b| b == b':')?;
  let mut name = &s[..colon];
  while name.first().is_some_and(u8::is_ascii_whitespace) {
    name = &name[1..];
  }
  while name.last().is_some_and(u8::is_ascii_whitespace) {
    name = &name[..name.len() - 1];
  }
  let val = from_utf8(&s[colon + 1..]).ok()?;
  Some((name, val))
}

/// Counts top-level `Received` headers for mail routing loop enforcement (`ML22`).
#[must_use]
pub fn count_received_headers(raw_eml: &[u8]) -> usize {
  let (hdrs, _) = split_headers_and_body(raw_eml);
  hdrs
    .into_iter()
    .filter(|hdr| {
      header_name_value(hdr)
        .is_some_and(|(name, _)| name.eq_ignore_ascii_case(b"received"))
    })
    .count()
}

fn canonical_base_mailbox(addr: &str) -> Result<Option<(String, String)>> {
  let clean = addr.trim().trim_start_matches('<').trim_end_matches('>');
  let Some((local, dom)) = split_mailbox(clean)? else {
    return Ok(None);
  };
  let base_local = local.split('+').next().unwrap_or("").to_owned();
  if base_local.is_empty() {
    return Ok(None);
  }
  Ok(Some((base_local, dom)))
}

/// Enforces `ML12` sender ownership on both `MAIL FROM` and RFC 5322 `From:` header.
pub fn verify_submit_sender_ownership(
  principal: &MailPrincipal,
  envelope_from: &str,
  raw_eml: &[u8],
) -> Result<()> {
  let Some((acct_base, acct_dom)) = canonical_base_mailbox(&principal.mailbox)? else {
    return Err(Error::PermissionDenied);
  };
  let Some((env_base, env_dom)) = canonical_base_mailbox(envelope_from)? else {
    return Err(Error::PermissionDenied);
  };
  if env_base != acct_base || env_dom != acct_dom {
    return Err(Error::PermissionDenied);
  }

  let (hdrs, _) = split_headers_and_body(raw_eml);
  let mut from_addrs = Vec::new();
  for hdr in hdrs {
    if let Some((name, val)) = header_name_value(hdr)
      && name.eq_ignore_ascii_case(b"from")
    {
      from_addrs.extend(extract_mailbox_addresses(val));
    }
  }
  if from_addrs.is_empty() {
    return Err(Error::PermissionDenied);
  }
  for addr in from_addrs {
    let Some((hdr_base, hdr_dom)) = canonical_base_mailbox(&addr)? else {
      return Err(Error::PermissionDenied);
    };
    if hdr_base != acct_base || hdr_dom != acct_dom {
      return Err(Error::PermissionDenied);
    }
  }
  Ok(())
}

/// Normalizes an authenticated submission message (`ML22`):
/// 1. Strips all top-level `Bcc` headers.
/// 2. Synthesizes missing `Date` and `Message-ID` headers.
/// 3. Prepends an RFC 5321 `Received` trace header.
#[must_use]
pub fn prepare_submit_message(
  raw_eml: &[u8],
  helo: &str,
  hostname: &str,
  sender: &str,
  now_ms: u64,
  msg_seq: u64,
) -> Vec<u8> {
  let (hdrs, body_offset) = split_headers_and_body(raw_eml);
  let mut has_date = false;
  let mut has_msg_id = false;
  let mut kept_hdr_bytes = Vec::with_capacity(body_offset);
  for hdr in &hdrs {
    if let Some((name, _)) = header_name_value(hdr) {
      if name.eq_ignore_ascii_case(b"bcc") {
        continue;
      }
      if name.eq_ignore_ascii_case(b"date") {
        has_date = true;
      } else if name.eq_ignore_ascii_case(b"message-id") {
        has_msg_id = true;
      }
    }
    kept_hdr_bytes.extend_from_slice(hdr);
    if !hdr.ends_with(b"\n") {
      kept_hdr_bytes.extend_from_slice(b"\r\n");
    }
  }

  let date_str = format_rfc2822_utc(now_ms);
  let clean_helo = sanitize_header_value(helo);
  let clean_host = sanitize_header_value(hostname);
  let host_use = if clean_host.is_empty() {
    "mail.localhost"
  } else {
    clean_host.as_str()
  };
  let helo_use = if clean_helo.is_empty() {
    "client"
  } else {
    clean_helo.as_str()
  };
  let sender_dom = split_mailbox(sender)
    .ok()
    .flatten()
    .map(|(_, d)| d)
    .unwrap_or_else(|| host_use.to_owned());

  let mut prefix = String::new();
  let _ = write!(
    prefix,
    "Received: from {helo_use} by {host_use} with ESMTPSA id {msg_seq:x};\r\n\t{date_str}\r\n"
  );
  if !has_date {
    let _ = write!(prefix, "Date: {date_str}\r\n");
  }
  if !has_msg_id {
    let _ = write!(prefix, "Message-ID: <sub-{msg_seq:x}-{now_ms}@{sender_dom}>\r\n");
  }

  let body_slice = if body_offset <= raw_eml.len() {
    &raw_eml[body_offset..]
  } else {
    b""
  };
  let mut out = Vec::with_capacity(prefix.len() + kept_hdr_bytes.len() + 2 + body_slice.len());
  out.extend_from_slice(prefix.as_bytes());
  out.extend_from_slice(&kept_hdr_bytes);
  out.extend_from_slice(b"\r\n");
  out.extend_from_slice(body_slice);
  out
}

/// Extracts `report-type=feedback-report` RFC 5965 metadata when `raw_eml` is an ARF/FBL message.
#[must_use]
pub fn parse_arf_feedback(raw_eml: &[u8]) -> Option<ArfReport> {
  let (hdrs, body_offset) = split_headers_and_body(raw_eml);
  let mut content_type_val = None;
  for hdr in hdrs {
    if let Some((name, val)) = header_name_value(hdr)
      && name.eq_ignore_ascii_case(b"content-type")
    {
      content_type_val = Some(val.to_owned());
      break;
    }
  }
  let ct = content_type_val?;
  let ct_lower = ct.to_ascii_lowercase();
  if !ct_lower.contains("multipart/report") || !ct_lower.contains("feedback-report") {
    return None;
  }
  let boundary = extract_boundary(&ct)?;
  let body = from_utf8(raw_eml.get(body_offset..)?).ok()?;
  let delim = format!("--{boundary}");
  for part in body.split(&delim).skip(1) {
    let part = part.trim_start_matches(['\r', '\n']);
    if part.starts_with("--") || part.is_empty() {
      continue;
    }
    let Some((part_hdr, part_body)) = split_str_part(part) else {
      continue;
    };
    if !part_hdr
      .to_ascii_lowercase()
      .contains("message/feedback-report")
    {
      continue;
    }
    let mut feedback_type = None;
    let mut orig_from = None;
    let mut orig_rcpt_li = Vec::new();
    let mut source_ip = None;
    let mut reported_domain = None;

    for raw_line in part_body.lines() {
      let line = raw_line.trim_end_matches('\r');
      let Some((k, v)) = line.split_once(':') else {
        continue;
      };
      let key = k.trim();
      let val = v.trim();
      if key.eq_ignore_ascii_case("feedback-type") && !val.is_empty() {
        feedback_type = Some(val.to_ascii_lowercase());
      } else if key.eq_ignore_ascii_case("original-mail-from") && !val.is_empty() {
        orig_from = extract_mailbox_addresses(val).into_iter().next();
      } else if key.eq_ignore_ascii_case("original-rcpt-to") && !val.is_empty() {
        orig_rcpt_li.extend(extract_mailbox_addresses(val));
      } else if key.eq_ignore_ascii_case("source-ip") && !val.is_empty() {
        source_ip = val.parse::<IpAddr>().ok();
      } else if key.eq_ignore_ascii_case("reported-domain") && !val.is_empty() {
        reported_domain = anydb_mail_core::normalize_domain(val).ok();
      }
    }

    if let Some(ft) = feedback_type {
      return Some(ArfReport {
        feedback_type: ft,
        original_mail_from: orig_from,
        original_rcpt_to_li: orig_rcpt_li,
        source_ip,
        reported_domain,
      });
    }
  }
  None
}

fn split_str_part(part: &str) -> Option<(&str, &str)> {
  if let Some(idx) = part.find("\r\n\r\n") {
    return Some((&part[..idx], &part[idx + 4..]));
  }
  if let Some(idx) = part.find("\n\n") {
    return Some((&part[..idx], &part[idx + 2..]));
  }
  None
}

fn extract_boundary(ct: &str) -> Option<String> {
  for param in ct.split(';') {
    let Some((k, v)) = param.split_once('=') else {
      continue;
    };
    if k.trim().eq_ignore_ascii_case("boundary") {
      let cleaned = v.trim().trim_matches('"');
      if !cleaned.is_empty() {
        return Some(cleaned.to_owned());
      }
    }
  }
  None
}
