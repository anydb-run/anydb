//! Shared verified-domain resolution helpers.

use core::str::from_utf8;

use anydb_mail_core::AttachmentInput;
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;
use mime_stream::ParsedMail;
use smtp_codec::{HeaderField, TopHeaderIter};

use crate::{
  MailPlane,
  error::{Error, Result},
};

/// Unfolded top-level RFC 5322 header slice referencing original message bytes.
pub(crate) type HeaderSlice<'a> = HeaderField<'a>;

/// Splits unfolded top-level RFC 5322 headers and returns `(headers, body_start_offset, sep_offset)`.
///
/// `sep_offset` points to the blank separator line (`raw.len()` when absent), while
/// `body_start_offset` points right after the separator (`raw.len()` when absent).
pub(crate) fn split_header_lines(raw: &[u8]) -> (Vec<HeaderSlice<'_>>, usize, usize) {
  let iter = TopHeaderIter::new(raw);
  let body_offset = iter.body_offset();
  let sep_offset = iter.sep_offset();
  (iter.collect(), body_offset, sep_offset)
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

/// Generates one non-zero 64-bit causal trace identifier from the OS CSPRNG.
pub(crate) fn new_trace_id() -> Result<u64> {
  let mut buf = [0_u8; 8];
  getrandom::fill(&mut buf).map_err(|_| Error::Config("os entropy failure"))?;
  Ok(u64::from_le_bytes(buf).max(1))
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
  let mut out = String::with_capacity(31);
  let _ = civil_date::format_rfc2822_utc(now_ms, &mut out);
  out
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
