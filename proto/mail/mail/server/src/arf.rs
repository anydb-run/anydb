//! ARF/FBL parser (`ML26`, `RV38_02`), submit header sanitizer (`ML12`, `ML22`) and bounded memory budget (`ML13`).

use core::{cell::Cell, fmt::Write as _, net::IpAddr, str::from_utf8};
use std::rc::Rc;

use mime_stream::{MimeParser, ParsedMail, ParserCfg};
use smtp_codec::split_mailbox_norm;

use crate::{
  auth::MailPrincipal,
  authcheck::{extract_mailbox_addresses, parse_mailbox_addresses},
  error::{Error, Result},
  util::{format_rfc2822_utc, header_value_str, sanitize_header_value, split_header_lines},
};

/// Default inline spool buffer cap (256 KiB) before spilling streaming chunks asynchronously (`ML13`, `RV38_01`).
pub const INLINE_SPOOL_CAP_BYTE: usize = 256 * 1024;
/// Maximum recipients accepted from a single ARF feedback report (`RV38_02`).
pub const MAX_ARF_RCPTS_PER_MSG: usize = 64;

/// Shared per-core byte budget guarding against concurrent large-message heap exhaustion (`ML13`, `RV38_01`).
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

  /// Releases `delta` bytes back to [`MemBudget`] when a chunk has flushed to async `ObjStore`.
  pub fn release_bytes(&mut self, delta: usize) {
    let drop_amt = self.bytes.min(delta);
    if drop_amt > 0 {
      self.used.set(self.used.get().saturating_sub(drop_amt));
      self.bytes -= drop_amt;
    }
  }

  /// Releases all held bytes eagerly.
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
  /// Complaining recipient addresses (`Original-Rcpt-To`), capped at `MAX_ARF_RCPTS_PER_MSG`.
  pub original_rcpt_to_li: Vec<String>,
  /// Reported sender source IP address.
  pub source_ip: Option<IpAddr>,
  /// Reported originating domain.
  pub reported_domain: Option<String>,
}

/// Counts top-level `Received` headers for mail routing loop enforcement (`ML22`).
#[must_use]
pub fn count_received_headers(raw_eml: &[u8]) -> usize {
  let (hdrs, ..) = split_header_lines(raw_eml);
  hdrs
    .into_iter()
    .filter(|hdr| hdr.name.eq_ignore_ascii_case(b"received"))
    .count()
}

fn canonical_base_mailbox(addr: &str) -> Result<Option<(String, String)>> {
  let clean = addr.trim().trim_start_matches('<').trim_end_matches('>');
  let Some((local, dom)) = split_mailbox_norm(clean) else {
    return Ok(None);
  };
  let base_local = local.split('+').next().unwrap_or("").to_owned();
  if base_local.is_empty() {
    return Ok(None);
  }
  Ok(Some((base_local, dom)))
}

/// Enforces `ML12` envelope `MAIL FROM` ownership against `MailPrincipal` (supporting `+tag` sub-addressing).
pub fn verify_submit_envelope_sender(principal: &MailPrincipal, envelope_from: &str) -> Result<()> {
  let Some((acct_base, acct_dom)) = canonical_base_mailbox(&principal.mailbox)? else {
    return Err(Error::PermissionDenied);
  };
  let Some((env_base, env_dom)) = canonical_base_mailbox(envelope_from)? else {
    return Err(Error::PermissionDenied);
  };
  if env_base != acct_base || env_dom != acct_dom {
    return Err(Error::PermissionDenied);
  }
  Ok(())
}

/// Extracts RFC 5322 `From:` header mailbox addresses strictly for submission (`ML12`).
///
/// Fails closed with [`Error::PermissionDenied`] when no `From:` header is present,
/// multiple `From:` headers exist, or any `From:` header is non-UTF-8 or malformed.
pub fn extract_from_header_addresses(raw_eml: &[u8]) -> Result<Vec<String>> {
  let (hdrs, ..) = split_header_lines(raw_eml);
  let mut from_addrs: Option<Vec<String>> = None;
  for hdr in hdrs {
    if !hdr.name.eq_ignore_ascii_case(b"from") {
      continue;
    }
    if from_addrs.is_some() {
      return Err(Error::PermissionDenied);
    }
    let val = header_value_str(&hdr).ok_or(Error::PermissionDenied)?;
    let addrs = parse_mailbox_addresses(val).ok_or(Error::PermissionDenied)?;
    if addrs.is_empty() {
      return Err(Error::PermissionDenied);
    }
    from_addrs = Some(addrs);
  }
  from_addrs.ok_or(Error::PermissionDenied)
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
  let (hdrs, body_offset, _) = split_header_lines(raw_eml);
  let mut has_date = false;
  let mut has_msg_id = false;
  let mut kept_hdr_bytes = Vec::with_capacity(body_offset);
  for hdr in &hdrs {
    if hdr.name.eq_ignore_ascii_case(b"bcc") {
      continue;
    }
    if hdr.name.eq_ignore_ascii_case(b"date") {
      has_date = true;
    } else if hdr.name.eq_ignore_ascii_case(b"message-id") {
      has_msg_id = true;
    }
    kept_hdr_bytes.extend_from_slice(hdr.raw_with_eol);
    if !hdr.raw_with_eol.ends_with(b"\n") {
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
  let sender_dom = split_mailbox_norm(sender)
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
    let _ = write!(
      prefix,
      "Message-ID: <sub-{msg_seq:x}-{now_ms}@{sender_dom}>\r\n"
    );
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

/// Extracts `report-type=feedback-report` RFC 5965 metadata using an existing [`ParsedMail`] (`RV58_01`).
#[must_use]
pub fn parse_arf_feedback_parsed(raw_eml: &[u8], parsed: &ParsedMail) -> Option<ArfReport> {
  let (hdrs, ..) = split_header_lines(raw_eml);
  let mut content_type_val = None;
  for hdr in hdrs {
    if hdr.name.eq_ignore_ascii_case(b"content-type") {
      content_type_val = header_value_str(&hdr);
      break;
    }
  }
  let ct = content_type_val?;
  if !is_feedback_report_content_type(ct) {
    return None;
  }

  for part in &parsed.attachment_li {
    if part.content_type == "message/feedback-report" {
      let start = usize::try_from(part.offset).ok()?;
      let len = usize::try_from(part.len).ok()?;
      let end = start.checked_add(len)?;
      let part_body = raw_eml.get(start..end)?;
      if let Some(report) = parse_arf_part_body(part_body) {
        return Some(report);
      }
    }
  }
  None
}

/// Extracts `report-type=feedback-report` RFC 5965 metadata via [`MimeParser`] (`ML26`, `RV38_02`, `RV44_06`).
#[must_use]
pub fn parse_arf_feedback(raw_eml: &[u8]) -> Option<ArfReport> {
  let (hdrs, ..) = split_header_lines(raw_eml);
  let mut content_type_val = None;
  for hdr in hdrs {
    if hdr.name.eq_ignore_ascii_case(b"content-type") {
      content_type_val = header_value_str(&hdr);
      break;
    }
  }
  let ct = content_type_val?;
  if !is_feedback_report_content_type(ct) {
    return None;
  }

  let mut parser = MimeParser::new(ParserCfg::default());
  parser.feed(raw_eml).ok()?;
  let parsed = parser.finish().ok()?;
  parse_arf_feedback_parsed(raw_eml, &parsed)
}

fn parse_arf_part_body(part_body_bytes: &[u8]) -> Option<ArfReport> {
  let part_body = from_utf8(part_body_bytes).ok()?;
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
      for addr in extract_mailbox_addresses(val) {
        if orig_rcpt_li.len() >= MAX_ARF_RCPTS_PER_MSG {
          break;
        }
        orig_rcpt_li.push(addr);
      }
    } else if key.eq_ignore_ascii_case("source-ip") && !val.is_empty() {
      source_ip = val.parse::<IpAddr>().ok();
    } else if key.eq_ignore_ascii_case("reported-domain") && !val.is_empty() {
      reported_domain = anydb_mail_core::normalize_domain(val).ok();
    }
  }

  feedback_type.map(|ft| ArfReport {
    feedback_type: ft,
    original_mail_from: orig_from,
    original_rcpt_to_li: orig_rcpt_li,
    source_ip,
    reported_domain,
  })
}

fn is_feedback_report_content_type(ct: &str) -> bool {
  let bytes = ct.as_bytes();
  let mut in_quote = false;
  let mut escape = false;
  let mut start = 0usize;
  let mut is_first = true;
  let mut is_multipart_report = false;
  let mut is_feedback_report = false;

  for (idx, &b) in bytes.iter().enumerate() {
    if escape {
      escape = false;
      continue;
    }
    if in_quote {
      if b == b'\\' {
        escape = true;
      } else if b == b'"' {
        in_quote = false;
      }
      continue;
    }
    if b == b'"' {
      in_quote = true;
      continue;
    }
    if b == b';' {
      let seg = ct[start..idx].trim();
      if is_first {
        is_multipart_report = seg.eq_ignore_ascii_case("multipart/report");
        is_first = false;
      } else if is_report_type_feedback(seg) {
        is_feedback_report = true;
      }
      start = idx + 1;
    }
  }
  let tail = ct[start..].trim();
  if is_first {
    is_multipart_report = tail.eq_ignore_ascii_case("multipart/report");
  } else if is_report_type_feedback(tail) {
    is_feedback_report = true;
  }
  is_multipart_report && is_feedback_report
}

fn is_report_type_feedback(param: &str) -> bool {
  let Some((k, v)) = param.split_once('=') else {
    return false;
  };
  if !k.trim().eq_ignore_ascii_case("report-type") {
    return false;
  }
  let v = v.trim();
  let unquoted = v
    .strip_prefix('"')
    .and_then(|s| s.strip_suffix('"'))
    .unwrap_or(v);
  unquoted.eq_ignore_ascii_case("feedback-report")
}
