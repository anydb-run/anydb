//! Worker inbound header collection, validation, normalization, and reply DKIM signing helpers.

use core::{fmt::Write as _, str};

use anydb_mail_core::MailPlane;
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_worker::HeaderItem;
#[cfg(feature = "send")]
use mail_auth_core::DkimSigner;
use smtp_codec::{
  is_valid_rfc5322_header_name, reject_ctl_or_nul, split_mailbox_norm, validate_raw_mime,
};

#[cfg(feature = "send")]
use crate::outbound::dkim_material_for;
use crate::{
  error::{Error, Result},
  util::{header_value_str, sanitize_header_value, split_header_lines},
};

pub(super) fn collect_event_headers(raw_eml: &[u8]) -> Vec<HeaderItem> {
  let (headers, ..) = split_header_lines(raw_eml);
  let mut out = Vec::with_capacity(headers.len());
  for hdr in headers {
    let name = str::from_utf8(hdr.name).unwrap_or("").trim();
    if name.is_empty() {
      continue;
    }
    let val = header_value_str(&hdr).unwrap_or("").trim();
    out.push(HeaderItem::new(name, val));
  }
  out
}

fn is_valid_header_name(name: &str) -> bool {
  is_valid_rfc5322_header_name(name) && name.len() <= 128
}

// Headers a worker hook may never inject through either generated message path.
fn is_reserved_reply_header(name: &str) -> bool {
  name.eq_ignore_ascii_case("delivered-to")
    || name.eq_ignore_ascii_case("x-anydb-loop")
    || name.eq_ignore_ascii_case("received")
    || name.eq_ignore_ascii_case("authentication-results")
    || name.eq_ignore_ascii_case("dkim-signature")
    || name.eq_ignore_ascii_case("arc-seal")
    || name.eq_ignore_ascii_case("arc-message-signature")
    || name.eq_ignore_ascii_case("arc-authentication-results")
    || name.eq_ignore_ascii_case("return-path")
    || name.eq_ignore_ascii_case("bcc")
    || name.eq_ignore_ascii_case("sender")
    || name.eq_ignore_ascii_case("message-id")
    || name.eq_ignore_ascii_case("x-auto-response-suppress")
    || name.eq_ignore_ascii_case("x-anydb-envelope-bcc")
    || name.eq_ignore_ascii_case("x-anydb-raw-mime")
}

// `Forward` also forbids the headers that the reply path rewrites itself.
fn is_reserved_forward_header(name: &str) -> bool {
  is_reserved_reply_header(name)
    || ["from", "auto-submitted", "precedence"]
      .iter()
      .any(|hdr| name.eq_ignore_ascii_case(hdr))
}

fn validate_reply_from_header(value: &str, domain_norm: &str) -> Result<()> {
  let bad = || Error::Config("invalid From header in worker reply");
  reject_ctl_or_nul("From", value).map_err(|_| bad())?;
  let trimmed = value.trim();
  if trimmed.is_empty() || trimmed.contains(',') {
    return Err(bad());
  }
  // Accept an optional display name in front of an angle-addr mailbox.
  let Some((mailbox, _)) = trimmed
    .split_once('<')
    .map_or(Some((trimmed, "")), |(_, rest)| rest.split_once('>'))
    .filter(|(_, tail)| tail.trim().is_empty())
  else {
    return Err(bad());
  };
  let from_domain = split_mailbox_norm(mailbox).ok_or_else(bad)?.1;
  if !from_domain.eq_ignore_ascii_case(domain_norm) {
    return Err(Error::Config("cross-domain From header in worker reply"));
  }
  Ok(())
}

pub(super) fn validate_worker_reply_headers(reply_body: &[u8], domain_norm: &str) -> Result<()> {
  validate_raw_mime(reply_body).map_err(|_| Error::Config("invalid worker reply MIME"))?;
  let (headers, ..) = split_header_lines(reply_body);
  let mut from_count = 0usize;
  for hdr in headers {
    let name = str::from_utf8(hdr.name)
      .map_err(|_| Error::Config("invalid worker reply header"))?
      .trim();
    if is_reserved_reply_header(name) {
      return Err(Error::Config("reserved header in worker reply"));
    }
    if name.eq_ignore_ascii_case("from") {
      from_count += 1;
      if from_count > 1 {
        return Err(Error::Config("multiple From headers in worker reply"));
      }
      let value =
        header_value_str(&hdr).ok_or(Error::Config("invalid From header in worker reply"))?;
      validate_reply_from_header(value, domain_norm)?;
    }
  }
  Ok(())
}

pub(super) fn prepend_worker_forward_headers(
  raw_eml: &[u8],
  header_li: &[HeaderItem],
) -> Result<Vec<u8>> {
  if header_li.is_empty() {
    return Ok(raw_eml.to_vec());
  }
  let mut prefix = String::new();
  for item in header_li {
    let name = item.name.trim();
    if !is_valid_header_name(name) || is_reserved_forward_header(name) {
      return Err(Error::Config("invalid worker forward header"));
    }
    reject_ctl_or_nul(name, &item.val)
      .map_err(|_| Error::Config("invalid worker forward header"))?;
    let cleaned_val = sanitize_header_value(item.val.trim());
    let _ = write!(prefix, "{name}: {cleaned_val}\r\n");
  }
  let mut out = Vec::with_capacity(prefix.len() + raw_eml.len());
  out.extend_from_slice(prefix.as_bytes());
  out.extend_from_slice(raw_eml);
  Ok(out)
}

fn extract_raw_header_value(raw_eml: &[u8], target_name: &[u8]) -> Option<String> {
  let (headers, ..) = split_header_lines(raw_eml);
  for hdr in headers {
    if hdr.name.eq_ignore_ascii_case(target_name)
      && let Some(val) = header_value_str(&hdr)
    {
      let trimmed = sanitize_header_value(val.trim());
      if !trimmed.is_empty() {
        return Some(trimmed);
      }
    }
  }
  None
}

fn format_references_value(orig_refs: Option<&str>, orig_msg_id: Option<&str>) -> Option<String> {
  let mut tokens: Vec<&str> = Vec::new();
  if let Some(refs) = orig_refs {
    for token in refs.split_whitespace() {
      if !token.is_empty() && !tokens.contains(&token) {
        tokens.push(token);
      }
    }
  }
  if let Some(mid) = orig_msg_id
    && !tokens.contains(&mid)
  {
    tokens.push(mid);
  }
  (!tokens.is_empty()).then(|| tokens.join(" "))
}

pub(super) fn normalize_reply_headers(orig_raw: &[u8], reply_body: &[u8]) -> Vec<u8> {
  let (reply_hdrs, _, sep_offset) = split_header_lines(reply_body);
  let has_in_reply_to = reply_hdrs
    .iter()
    .any(|h| h.name.eq_ignore_ascii_case(b"in-reply-to"));
  let has_references = reply_hdrs
    .iter()
    .any(|h| h.name.eq_ignore_ascii_case(b"references"));
  let has_generated_headers = reply_hdrs.iter().any(|h| {
    h.name.eq_ignore_ascii_case(b"auto-submitted") || h.name.eq_ignore_ascii_case(b"precedence")
  });

  let orig_msg_id = extract_raw_header_value(orig_raw, b"message-id");
  let orig_refs = extract_raw_header_value(orig_raw, b"references");

  let mut prefix = String::new();
  if !has_in_reply_to && let Some(ref mid) = orig_msg_id {
    let _ = write!(prefix, "In-Reply-To: {mid}\r\n");
  }
  if !has_references
    && let Some(refs_val) = format_references_value(orig_refs.as_deref(), orig_msg_id.as_deref())
  {
    let _ = write!(prefix, "References: {refs_val}\r\n");
  }
  // Always enforce `Auto-Submitted: auto-replied`, overriding any worker-supplied value.
  prefix.push_str("Auto-Submitted: auto-replied\r\n");
  // Always enforce bulk precedence so replies can never trigger auto-reply ping-pong.
  prefix.push_str("Precedence: bulk\r\n");
  if !has_generated_headers {
    let mut out = Vec::with_capacity(prefix.len() + reply_body.len());
    out.extend_from_slice(prefix.as_bytes());
    out.extend_from_slice(reply_body);
    return out;
  }
  let mut out = Vec::with_capacity(prefix.len() + reply_body.len());
  out.extend_from_slice(prefix.as_bytes());
  for hdr in reply_hdrs {
    if hdr.name.eq_ignore_ascii_case(b"auto-submitted")
      || hdr.name.eq_ignore_ascii_case(b"precedence")
    {
      continue;
    }
    out.extend_from_slice(hdr.raw_with_eol);
    if !hdr.raw_with_eol.ends_with(b"\n") {
      out.extend_from_slice(b"\r\n");
    }
  }
  if sep_offset < reply_body.len() {
    out.extend_from_slice(&reply_body[sep_offset..]);
  } else {
    out.extend_from_slice(b"\r\n");
  }
  out
}

#[cfg(feature = "send")]
pub(super) async fn sign_reply_dkim<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  sender_domain: &str,
  reply_raw: Vec<u8>,
  now_ms: u64,
) -> Result<Vec<u8>> {
  let Some(mat) = dkim_material_for(plane, sender_domain)
    .await?
    .into_iter()
    .next()
  else {
    return Ok(reply_raw);
  };
  let sig = DkimSigner::new(&mat.domain, &mat.selector, mat.key)
    .with_timestamp(now_ms / 1_000)
    .sign(&reply_raw)
    .map_err(|_| Error::Config("reply DKIM signing failed"))?;
  let mut combined = Vec::with_capacity(sig.len() + 2 + reply_raw.len());
  combined.extend_from_slice(sig.as_bytes());
  combined.extend_from_slice(b"\r\n");
  combined.extend_from_slice(&reply_raw);
  Ok(combined)
}

#[cfg(not(feature = "send"))]
pub(super) async fn sign_reply_dkim<S: KvStore + Clone, O: ObjStore>(
  _plane: &MailPlane<S, O>,
  _sender_domain: &str,
  reply_raw: Vec<u8>,
  _now_ms: u64,
) -> Result<Vec<u8>> {
  Ok(reply_raw)
}
