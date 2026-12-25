//! Shared verified-domain resolution helpers.

use core::str::from_utf8;

use anydb_mail_core::{AttachmentInput, normalize_domain};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;
use mime_stream::ParsedMail;

use crate::{
  MailPlane,
  error::{Error, Result},
};

/// Unfolded top-level RFC 5322 header slice referencing original message bytes.
#[derive(Debug, Clone, Copy)]
pub(crate) struct HeaderSlice<'a> {
  pub(crate) name: &'a [u8],
  pub(crate) raw_with_eol: &'a [u8],
  pub(crate) value: &'a [u8],
}

/// Splits unfolded top-level RFC 5322 headers and returns `(headers, body_start_offset, sep_offset)`.
///
/// `sep_offset` points to the blank separator line (`raw.len()` when absent), while
/// `body_start_offset` points right after the separator (`raw.len()` when absent).
pub(crate) fn split_header_lines(raw: &[u8]) -> (Vec<HeaderSlice<'_>>, usize, usize) {
  let mut idx = 0usize;
  let mut sep_offset = raw.len();
  let mut body_offset = raw.len();
  let mut lines: Vec<&[u8]> = Vec::new();
  let mut start = 0usize;

  while idx < raw.len() {
    if raw[idx] == b'\n' {
      let line_end = if idx > start && raw[idx - 1] == b'\r' {
        idx - 1
      } else {
        idx
      };
      if line_end == start {
        sep_offset = start;
        body_offset = idx + 1;
        break;
      }
      lines.push(&raw[start..idx + 1]);
      start = idx + 1;
    }
    idx += 1;
  }

  let mut out: Vec<HeaderSlice<'_>> = Vec::new();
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
        push_header_slice(&raw[acc_start..acc_end], &mut out);
      }
      acc_start = off;
      acc_end = off + line.len();
      in_hdr = true;
    }
    off += line.len();
  }
  if in_hdr {
    push_header_slice(&raw[acc_start..acc_end], &mut out);
  }
  (out, body_offset, sep_offset)
}

fn push_header_slice<'a>(slice: &'a [u8], out: &mut Vec<HeaderSlice<'a>>) {
  let mut trimmed = slice;
  while trimmed.last().is_some_and(|&b| b == b'\r' || b == b'\n') {
    trimmed = &trimmed[..trimmed.len() - 1];
  }
  let Some(colon) = trimmed.iter().position(|&b| b == b':') else {
    return;
  };
  let mut name = &trimmed[..colon];
  while name.first().is_some_and(u8::is_ascii_whitespace) {
    name = &name[1..];
  }
  while name.last().is_some_and(u8::is_ascii_whitespace) {
    name = &name[..name.len() - 1];
  }
  out.push(HeaderSlice {
    name,
    raw_with_eol: slice,
    value: &trimmed[colon + 1..],
  });
}

/// Decodes a header value slice as UTF-8 when valid.
#[inline]
pub(crate) fn header_value_str<'a>(hdr: &HeaderSlice<'a>) -> Option<&'a str> {
  from_utf8(hdr.value).ok()
}

/// Resolves one verified domain name to its owning tenant and domain id.
pub async fn lookup_global_domain<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  domain_norm: &str,
) -> Result<Option<(TenantId, u64)>> {
  Ok(plane.find_domain_global(domain_norm).await?)
}

/// Splits and normalizes an email address into `(local_norm, domain_norm)`.
pub fn split_mailbox(addr: &str) -> Result<Option<(String, String)>> {
  let trimmed = addr.trim();
  let Some((local, domain)) = trimmed.rsplit_once('@') else {
    return Ok(None);
  };
  let local_norm = local.trim().to_ascii_lowercase();
  if local_norm.is_empty() || local_norm.len() > 64 {
    return Ok(None);
  }
  let Ok(domain_norm) = normalize_domain(domain) else {
    return Ok(None);
  };
  Ok(Some((local_norm, domain_norm)))
}

/// Strips CR, LF and NUL octets from a header value to prevent header injection.
#[must_use]
pub fn sanitize_header_value(raw: &str) -> String {
  raw
    .chars()
    .filter(|&ch| !matches!(ch, '\r' | '\n' | '\0'))
    .collect()
}

/// Formats a millisecond Unix timestamp as an RFC 5322 UTC `Date` string.
#[must_use]
pub fn format_rfc2822_utc(now_ms: u64) -> String {
  const WEEKDAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
  const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
  ];

  let secs = now_ms / 1_000;
  let day_secs = secs % 86_400;
  let hour = day_secs / 3_600;
  let min = (day_secs % 3_600) / 60;
  let sec = day_secs % 60;

  let days_since_epoch = i64::try_from(secs / 86_400).unwrap_or(0);
  let wday = WEEKDAYS[usize::try_from(days_since_epoch.rem_euclid(7)).unwrap_or(0)];

  // Howard Hinnant civil-from-days algorithm in pure integer arithmetic.
  let z = days_since_epoch + 719_468;
  let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
  let doe = z - era * 146_097;
  let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
  let y = yoe + era * 400;
  let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  let mp = (5 * doy + 2) / 153;
  let day = doy - (153 * mp + 2) / 5 + 1;
  let month_idx = if mp < 10 { mp + 3 } else { mp - 9 };
  let year = y + i64::from(month_idx <= 2);
  let mon = MONTHS[usize::try_from(month_idx - 1).unwrap_or(0)];

  format!("{wday}, {day:02} {mon} {year:04} {hour:02}:{min:02}:{sec:02} +0000")
}

fn content_type_code(content_type: &str) -> u16 {
  if content_type.eq_ignore_ascii_case("text/plain") {
    1
  } else if content_type.eq_ignore_ascii_case("text/html") {
    2
  } else {
    3
  }
}

fn disposition_code(disposition: Option<&str>) -> u8 {
  if disposition.is_some_and(|value| value.eq_ignore_ascii_case("inline")) {
    1
  } else if disposition.is_some_and(|value| value.eq_ignore_ascii_case("attachment")) {
    2
  } else {
    0
  }
}

pub(crate) fn build_attachments<'a>(
  raw: &'a [u8],
  parsed: &'a ParsedMail,
) -> Result<Vec<AttachmentInput<'a>>> {
  let mut attachments = Vec::with_capacity(parsed.attachment_li.len());
  for meta in &parsed.attachment_li {
    let start = usize::try_from(meta.offset).unwrap_or(usize::MAX);
    let len = usize::try_from(meta.len).unwrap_or(usize::MAX);
    let end = start.saturating_add(len);
    if start > raw.len() || end > raw.len() {
      return Err(Error::Config("attachment range exceeds raw message"));
    }
    attachments.push(AttachmentInput {
      file_name: meta.file_name.as_deref().unwrap_or("attachment.bin"),
      content_type_code: content_type_code(&meta.content_type),
      content_type_raw: Some(meta.content_type.as_str()),
      disposition: disposition_code(meta.disposition.as_deref()),
      data: &raw[start..end],
    });
  }
  Ok(attachments)
}
