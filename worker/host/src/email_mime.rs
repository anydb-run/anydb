//! Cloudflare-compatible MIME email message builders and header injection guards.

use anydb_spi_worker::{
  EMAIL_HDR_ENVELOPE_BCC, EMAIL_HDR_RAW_MIME, HeaderItem, WorkerErr, WorkerResult,
};
use ihash::{HashSet, HashSetExt};
use smtp_codec::split_mailbox_norm;

const MAX_SMTP_LINE_LEN: usize = 998;

/// Structured display-name + mailbox address matching `EmailAddress` in `email.d.ts`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmailAddress {
  /// Optional human-readable display name.
  pub name: Option<Box<str>>,
  /// Validated `local@domain` address.
  pub email: Box<str>,
}

impl EmailAddress {
  /// Builds an address without a display name after validating mailbox syntax and control bytes.
  pub fn new(email: impl Into<Box<str>>) -> WorkerResult<Self> {
    let raw: Box<str> = email.into();
    reject_ctl_or_nul("email", &raw)?;
    let (local, domain) = split_mailbox_norm(&raw)
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("invalid mailbox address")))?;
    Ok(Self {
      name: None,
      email: format!("{local}@{domain}").into_boxed_str(),
    })
  }

  /// Builds an address with an explicit display name and mailbox address.
  pub fn with_name(name: impl Into<Box<str>>, email: impl Into<Box<str>>) -> WorkerResult<Self> {
    let name_box: Box<str> = name.into();
    reject_ctl_or_nul("address.name", &name_box)?;
    let mut addr = Self::new(email)?;
    let trimmed = name_box.trim();
    if !trimmed.is_empty() {
      addr.name = Some(Box::from(trimmed));
    }
    Ok(addr)
  }

  /// Parses either `user@example.com` or `Display Name <user@example.com>`.
  pub fn parse(raw: &str) -> WorkerResult<Self> {
    reject_ctl_or_nul("address", raw)?;
    let trimmed = raw.trim();
    if trimmed.ends_with('>')
      && let Some(lt) = trimmed.rfind('<')
    {
      let display = trimmed[..lt].trim().trim_matches('"').trim();
      let mailbox = &trimmed[lt + 1..trimmed.len() - 1];
      return if display.is_empty() {
        Self::new(mailbox)
      } else {
        Self::with_name(display, mailbox)
      };
    }
    Self::new(trimmed)
  }

  /// Formats an RFC 5322 address value (`email` or `"Display" <email>`).
  pub fn format_header(&self) -> WorkerResult<String> {
    reject_ctl_or_nul("email", &self.email)?;
    let Some(name) = &self.name else {
      return Ok(self.email.to_string());
    };
    reject_ctl_or_nul("address.name", name)?;
    let trimmed = name.trim();
    if trimmed.is_empty() {
      return Ok(self.email.to_string());
    }
    let escaped = escape_quoted_param(trimmed);
    Ok(format!("\"{escaped}\" <{}>", self.email))
  }
}

/// Disposition of a MIME attachment matching `EmailAttachment` in `email.d.ts`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EmailAttachmentDisposition {
  /// Inline MIME part referenced by `cid:<content_id>`.
  Inline {
    /// Content-ID token (without outer angle brackets).
    content_id: Box<str>,
  },
  /// Standalone downloadable attachment part.
  Attachment,
}

/// One attachment part attached via `EmailMessageBuilder` or `EmailReplyMessageBuilder`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmailAttachment {
  /// Inline vs attachment disposition.
  pub disposition: EmailAttachmentDisposition,
  /// Attachment filename presented in `Content-Disposition`.
  pub filename: Box<str>,
  /// MIME media type (for example `application/pdf` or `image/png`).
  pub content_type: Box<str>,
  /// Raw attachment payload bytes (encoded as base64 in MIME output).
  pub content: Vec<u8>,
}

/// Reply composition fields matching `EmailReplyMessageBuilder` in `email.d.ts`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmailReplyMessageBuilder {
  /// Sender address of the reply.
  pub from: EmailAddress,
  /// Reply subject line.
  pub subject: Box<str>,
  /// Optional explicit `Reply-To` address.
  pub reply_to: Option<EmailAddress>,
  /// Extra RFC 5322 headers.
  pub header_li: Vec<HeaderItem>,
  /// Optional `text/plain` body.
  pub text: Option<Box<str>>,
  /// Optional `text/html` body.
  pub html: Option<Box<str>>,
  /// Optional inline or file attachments.
  pub attachment_li: Vec<EmailAttachment>,
}

/// Full outbound composition fields matching `EmailMessageBuilder` in `email.d.ts`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmailMessageBuilder {
  /// Sender address.
  pub from: EmailAddress,
  /// Primary `To` recipients.
  pub to: Vec<EmailAddress>,
  /// Carbon-copy `Cc` recipients.
  pub cc: Vec<EmailAddress>,
  /// Blind carbon-copy `Bcc` recipients (kept out of MIME headers).
  pub bcc: Vec<EmailAddress>,
  /// Optional explicit `Reply-To` address.
  pub reply_to: Option<EmailAddress>,
  /// Subject header.
  pub subject: Box<str>,
  /// Extra RFC 5322 headers.
  pub header_li: Vec<HeaderItem>,
  /// Optional `text/plain` body.
  pub text: Option<Box<str>>,
  /// Optional `text/html` body.
  pub html: Option<Box<str>>,
  /// Optional inline or file attachments.
  pub attachment_li: Vec<EmailAttachment>,
}

/// Validated, serialized MIME email output ready for outbound dispatch or reply submission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BuiltMimeMessage {
  /// Normalized sender mailbox (`local@domain`).
  pub from: Box<str>,
  /// Formatted `To` header value (or normalized envelope targets when `To` is empty).
  pub to_header: Box<str>,
  /// Normalized, deduplicated SMTP envelope recipients (`to` + `cc` + `bcc`).
  pub envelope_rcpt_li: Vec<Box<str>>,
  /// Normalized, deduplicated `To` recipient mailboxes.
  pub to_rcpt_li: Vec<Box<str>>,
  /// Normalized, deduplicated `Cc` recipient mailboxes.
  pub cc_rcpt_li: Vec<Box<str>>,
  /// Normalized, deduplicated `Bcc` recipient mailboxes.
  pub bcc_rcpt_li: Vec<Box<str>>,
  /// Validated `Subject` header value.
  pub subject: Box<str>,
  /// Non-envelope RFC 5322 / MIME headers (never includes `Bcc`).
  pub header_li: Vec<HeaderItem>,
  /// Serialized MIME body bytes (matching the `Content-Type` header in `header_li`).
  pub body: Vec<u8>,
  /// Complete RFC 5322 + MIME message bytes.
  pub raw_eml: Vec<u8>,
}

/// Rejects CR, LF, and NUL bytes in any header-derived string to block header injection.
pub fn reject_ctl_or_nul(field_name: &str, value: &str) -> WorkerResult<()> {
  smtp_codec::reject_ctl_or_nul(field_name, value)
    .map_err(|msg| WorkerErr::EmailDenied(msg.into_boxed_str()))
}

/// Validates RFC 5322 header field name characters (printable US-ASCII excluding `:`).
pub fn validate_rfc5322_header_name(name: &str) -> WorkerResult<()> {
  smtp_codec::validate_rfc5322_header_name(name)
    .map_err(|msg| WorkerErr::EmailDenied(msg.into_boxed_str()))
}

fn is_reserved_mime_header(name: &str) -> bool {
  matches!(
    name.to_ascii_lowercase().as_str(),
    "from"
      | "to"
      | "cc"
      | "bcc"
      | "subject"
      | "reply-to"
      | "in-reply-to"
      | "references"
      | "auto-submitted"
      | "mime-version"
      | "content-type"
      | "content-transfer-encoding"
      | "content-disposition"
      | EMAIL_HDR_ENVELOPE_BCC
      | EMAIL_HDR_RAW_MIME
  )
}

fn escape_quoted_param(raw: &str) -> String {
  let mut out = String::with_capacity(raw.len());
  for ch in raw.chars() {
    if matches!(ch, '\\' | '"') {
      out.push('\\');
    }
    out.push(ch);
  }
  out
}

fn normalize_text_crlf(raw: &str) -> Vec<u8> {
  let bytes = raw.as_bytes();
  let mut out = Vec::with_capacity(bytes.len() + 16);
  let mut idx = 0usize;
  while idx < bytes.len() {
    match bytes[idx] {
      b'\r' => {
        out.extend_from_slice(b"\r\n");
        if bytes.get(idx + 1) == Some(&b'\n') {
          idx += 2;
        } else {
          idx += 1;
        }
      }
      b'\n' => {
        out.extend_from_slice(b"\r\n");
        idx += 1;
      }
      b => {
        out.push(b);
        idx += 1;
      }
    }
  }
  out
}

fn needs_base64_transfer(crlf_bytes: &[u8]) -> bool {
  if crlf_bytes.contains(&0) {
    return true;
  }
  crlf_bytes
    .split(|&b| b == b'\n')
    .any(|line| line.len() > MAX_SMTP_LINE_LEN)
}

fn format_address_list(
  field: &str,
  addr_li: &[EmailAddress],
  seen_all: &mut HashSet<String>,
) -> WorkerResult<(String, Vec<Box<str>>)> {
  let mut formatted_li = Vec::with_capacity(addr_li.len());
  let mut rcpt_li = Vec::with_capacity(addr_li.len());
  let mut seen_group: HashSet<String> = HashSet::new();
  for addr in addr_li {
    let formatted = addr.format_header()?;
    let Some((local, domain)) = split_mailbox_norm(&addr.email) else {
      return Err(WorkerErr::EmailDenied(
        format!("invalid mailbox in {field}").into_boxed_str(),
      ));
    };
    let norm = format!("{local}@{domain}");
    if seen_group.insert(norm.clone()) {
      formatted_li.push(formatted);
    }
    if seen_all.insert(norm.clone()) {
      rcpt_li.push(norm.into_boxed_str());
    }
  }
  Ok((formatted_li.join(", "), rcpt_li))
}

fn write_text_part(out: &mut Vec<u8>, media_type: &str, text: &str) {
  let normalized = normalize_text_crlf(text);
  let use_b64 = needs_base64_transfer(&normalized);
  out.extend_from_slice(format!("Content-Type: {media_type}; charset=\"utf-8\"\r\n").as_bytes());
  if use_b64 {
    out.extend_from_slice(b"Content-Transfer-Encoding: base64\r\n\r\n");
    byte_b64::write_folded(&normalized, out, 76, 76, b"\r\n");
  } else {
    out.extend_from_slice(b"Content-Transfer-Encoding: 8bit\r\n\r\n");
    out.extend_from_slice(&normalized);
  }
  if !out.ends_with(b"\r\n") {
    out.extend_from_slice(b"\r\n");
  }
}

fn append_alternative_body(
  out: &mut Vec<u8>,
  boundary: &str,
  text: Option<&str>,
  html: Option<&str>,
) {
  if let Some(plain) = text {
    out.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
    write_text_part(out, "text/plain", plain);
  }
  if let Some(markup) = html {
    out.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
    write_text_part(out, "text/html", markup);
  }
  out.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
}

fn validate_attachment(att: &EmailAttachment) -> WorkerResult<()> {
  reject_ctl_or_nul("attachment.filename", &att.filename)?;
  reject_ctl_or_nul("attachment.content_type", &att.content_type)?;
  if att.filename.trim().is_empty() {
    return Err(WorkerErr::EmailDenied(Box::from(
      "attachment filename must be non-empty",
    )));
  }
  if att.content_type.trim().is_empty() || !att.content_type.contains('/') {
    return Err(WorkerErr::EmailDenied(Box::from(
      "attachment content_type must be a valid media type",
    )));
  }
  if let EmailAttachmentDisposition::Inline { content_id } = &att.disposition {
    reject_ctl_or_nul("attachment.content_id", content_id)?;
    if content_id.trim().is_empty() {
      return Err(WorkerErr::EmailDenied(Box::from(
        "inline attachment requires non-empty content_id",
      )));
    }
  }
  Ok(())
}

fn append_attachment_part(
  out: &mut Vec<u8>,
  boundary: &str,
  att: &EmailAttachment,
) -> WorkerResult<()> {
  validate_attachment(att)?;
  let escaped_name = escape_quoted_param(att.filename.trim());
  out.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
  out.extend_from_slice(
    format!(
      "Content-Type: {}; name=\"{escaped_name}\"\r\n",
      att.content_type.trim()
    )
    .as_bytes(),
  );
  match &att.disposition {
    EmailAttachmentDisposition::Inline { content_id } => {
      let cid = content_id
        .trim()
        .trim_start_matches('<')
        .trim_end_matches('>');
      out.extend_from_slice(
        format!("Content-Disposition: inline; filename=\"{escaped_name}\"\r\n").as_bytes(),
      );
      out.extend_from_slice(format!("Content-ID: <{cid}>\r\n").as_bytes());
    }
    EmailAttachmentDisposition::Attachment => {
      out.extend_from_slice(
        format!("Content-Disposition: attachment; filename=\"{escaped_name}\"\r\n").as_bytes(),
      );
    }
  }
  out.extend_from_slice(b"Content-Transfer-Encoding: base64\r\n\r\n");
  byte_b64::write_folded(&att.content, out, 76, 76, b"\r\n");
  out.extend_from_slice(b"\r\n");
  Ok(())
}

struct MimePayload {
  content_type: Box<str>,
  transfer_encoding: Option<Box<str>>,
  body: Vec<u8>,
}

fn next_boundary_entropy(boundary_seed: u64) -> WorkerResult<(u64, u64)> {
  let mut raw = [0u8; 16];
  getrandom::fill(&mut raw)
    .map_err(|_| WorkerErr::EmailDenied(Box::from("os entropy failure for mime boundary")))?;
  let hi = u64::from_le_bytes([
    raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
  ]);
  let lo = u64::from_le_bytes([
    raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15],
  ]);
  Ok((hi ^ boundary_seed, lo))
}

fn build_mime_payload(
  text: Option<&str>,
  html: Option<&str>,
  attachment_li: &[EmailAttachment],
  boundary_seed: u64,
) -> WorkerResult<MimePayload> {
  if text.is_none() && html.is_none() && attachment_li.is_empty() {
    return Err(WorkerErr::EmailDenied(Box::from(
      "email builder requires at least one of text, html, or attachments",
    )));
  }

  if attachment_li.is_empty() {
    match (text, html) {
      (Some(plain), None) => {
        let normalized = normalize_text_crlf(plain);
        let (encoding, body) = if needs_base64_transfer(&normalized) {
          let mut body = Vec::new();
          byte_b64::write_folded(&normalized, &mut body, 76, 76, b"\r\n");
          ("base64", body)
        } else {
          ("8bit", normalized)
        };
        return Ok(MimePayload {
          content_type: Box::from("text/plain; charset=\"utf-8\""),
          transfer_encoding: Some(Box::from(encoding)),
          body,
        });
      }
      (None, Some(markup)) => {
        let normalized = normalize_text_crlf(markup);
        let (encoding, body) = if needs_base64_transfer(&normalized) {
          let mut body = Vec::new();
          byte_b64::write_folded(&normalized, &mut body, 76, 76, b"\r\n");
          ("base64", body)
        } else {
          ("8bit", normalized)
        };
        return Ok(MimePayload {
          content_type: Box::from("text/html; charset=\"utf-8\""),
          transfer_encoding: Some(Box::from(encoding)),
          body,
        });
      }
      (Some(plain), Some(markup)) => {
        let (hi, lo) = next_boundary_entropy(boundary_seed)?;
        let alt_boundary = format!("anydb-alt-{hi:016x}{lo:016x}");
        let mut body = Vec::with_capacity(plain.len() + markup.len() + 256);
        append_alternative_body(&mut body, &alt_boundary, Some(plain), Some(markup));
        return Ok(MimePayload {
          content_type: format!("multipart/alternative; boundary=\"{alt_boundary}\"")
            .into_boxed_str(),
          transfer_encoding: None,
          body,
        });
      }
      (None, None) => {
        return Err(WorkerErr::EmailDenied(Box::from(
          "email builder requires body content",
        )));
      }
    }
  }

  let (mix_hi, mix_lo) = next_boundary_entropy(boundary_seed)?;
  let mix_boundary = format!("anydb-mix-{mix_hi:016x}{mix_lo:016x}");
  let mut body = Vec::with_capacity(512);
  match (text, html) {
    (Some(plain), Some(markup)) => {
      let (alt_hi, alt_lo) = next_boundary_entropy(boundary_seed)?;
      let alt_boundary = format!("anydb-alt-{alt_hi:016x}{alt_lo:016x}");
      body.extend_from_slice(format!("--{mix_boundary}\r\n").as_bytes());
      body.extend_from_slice(
        format!("Content-Type: multipart/alternative; boundary=\"{alt_boundary}\"\r\n\r\n")
          .as_bytes(),
      );
      append_alternative_body(&mut body, &alt_boundary, Some(plain), Some(markup));
    }
    (Some(plain), None) => {
      body.extend_from_slice(format!("--{mix_boundary}\r\n").as_bytes());
      write_text_part(&mut body, "text/plain", plain);
    }
    (None, Some(markup)) => {
      body.extend_from_slice(format!("--{mix_boundary}\r\n").as_bytes());
      write_text_part(&mut body, "text/html", markup);
    }
    (None, None) => {}
  }
  for att in attachment_li {
    append_attachment_part(&mut body, &mix_boundary, att)?;
  }
  body.extend_from_slice(format!("--{mix_boundary}--\r\n").as_bytes());
  Ok(MimePayload {
    content_type: format!("multipart/mixed; boundary=\"{mix_boundary}\"").into_boxed_str(),
    transfer_encoding: None,
    body,
  })
}

fn validate_custom_headers(header_li: &[HeaderItem]) -> WorkerResult<()> {
  for hdr in header_li {
    validate_rfc5322_header_name(&hdr.name)?;
    reject_ctl_or_nul(&hdr.name, &hdr.val)?;
    if is_reserved_mime_header(&hdr.name) {
      return Err(WorkerErr::EmailDenied(
        format!("custom header cannot override {}", hdr.name).into_boxed_str(),
      ));
    }
  }
  Ok(())
}

fn assemble_raw_eml(
  from_hdr: &str,
  to_hdr: &str,
  subject: &str,
  header_li: &[HeaderItem],
  body: &[u8],
) -> Vec<u8> {
  let mut raw = Vec::with_capacity(256 + body.len());
  raw.extend_from_slice(format!("From: {from_hdr}\r\n").as_bytes());
  if !to_hdr.is_empty() {
    raw.extend_from_slice(format!("To: {to_hdr}\r\n").as_bytes());
  }
  raw.extend_from_slice(format!("Subject: {subject}\r\n").as_bytes());
  for hdr in header_li {
    raw.extend_from_slice(format!("{}: {}\r\n", hdr.name, hdr.val).as_bytes());
  }
  raw.extend_from_slice(b"\r\n");
  raw.extend_from_slice(body);
  raw
}

impl EmailMessageBuilder {
  /// Validates all fields, rejects header injection, and builds RFC 5322 + MIME output.
  pub fn build(&self, boundary_seed: u64) -> WorkerResult<BuiltMimeMessage> {
    self.build_with_system_headers(boundary_seed, &[])
  }

  fn build_with_system_headers(
    &self,
    boundary_seed: u64,
    system_header_li: &[HeaderItem],
  ) -> WorkerResult<BuiltMimeMessage> {
    let from_hdr = self.from.format_header()?;
    let (from_local, from_domain) = split_mailbox_norm(&self.from.email)
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("invalid sender mailbox address")))?;
    let from_norm = format!("{from_local}@{from_domain}").into_boxed_str();
    reject_ctl_or_nul("subject", &self.subject)?;
    validate_custom_headers(&self.header_li)?;
    for hdr in system_header_li {
      validate_rfc5322_header_name(&hdr.name)?;
      reject_ctl_or_nul(&hdr.name, &hdr.val)?;
    }

    let mut seen_all: HashSet<String> = HashSet::new();
    let (to_hdr, to_rcpt_li) = format_address_list("to", &self.to, &mut seen_all)?;
    let (cc_hdr, cc_rcpt_li) = format_address_list("cc", &self.cc, &mut seen_all)?;
    let (_bcc_hdr, bcc_rcpt_li) = format_address_list("bcc", &self.bcc, &mut seen_all)?;
    if to_rcpt_li.is_empty() && cc_rcpt_li.is_empty() && bcc_rcpt_li.is_empty() {
      return Err(WorkerErr::EmailDenied(Box::from(
        "outbound email requires at least one of to, cc, or bcc",
      )));
    }

    let mut envelope_rcpt_li =
      Vec::with_capacity(to_rcpt_li.len() + cc_rcpt_li.len() + bcc_rcpt_li.len());
    envelope_rcpt_li.extend(to_rcpt_li.iter().cloned());
    envelope_rcpt_li.extend(cc_rcpt_li.iter().cloned());
    envelope_rcpt_li.extend(bcc_rcpt_li.iter().cloned());

    let mut header_li = Vec::with_capacity(self.header_li.len() + system_header_li.len() + 5);
    if !cc_hdr.is_empty() {
      header_li.push(HeaderItem::new("Cc", cc_hdr));
    }
    if let Some(reply_to) = &self.reply_to {
      header_li.push(HeaderItem::new("Reply-To", reply_to.format_header()?));
    }
    header_li.extend(system_header_li.iter().cloned());
    header_li.extend(self.header_li.iter().cloned());

    let mime = build_mime_payload(
      self.text.as_deref(),
      self.html.as_deref(),
      &self.attachment_li,
      boundary_seed,
    )?;
    header_li.push(HeaderItem::new("MIME-Version", "1.0"));
    header_li.push(HeaderItem::new("Content-Type", mime.content_type));
    if let Some(encoding) = mime.transfer_encoding {
      header_li.push(HeaderItem::new("Content-Transfer-Encoding", encoding));
    }

    let raw_eml = assemble_raw_eml(&from_hdr, &to_hdr, &self.subject, &header_li, &mime.body);
    Ok(BuiltMimeMessage {
      from: from_norm,
      to_header: to_hdr.into_boxed_str(),
      envelope_rcpt_li,
      to_rcpt_li,
      cc_rcpt_li,
      bcc_rcpt_li,
      subject: self.subject.clone(),
      header_li,
      body: mime.body,
      raw_eml,
    })
  }
}

/// Normalizes a `Message-ID` header value into `<...>` form after validating control bytes.
fn normalize_message_id(raw: &str) -> WorkerResult<Option<String>> {
  reject_ctl_or_nul("message-id", raw)?;
  let trimmed = raw.trim();
  if trimmed.is_empty() {
    return Ok(None);
  }
  if trimmed.starts_with('<') && trimmed.ends_with('>') {
    Ok(Some(trimmed.to_owned()))
  } else {
    Ok(Some(format!("<{trimmed}>")))
  }
}

/// Computes `References` for a reply without duplicating `in_reply_to`.
fn build_references_header(
  orig_refs: Option<&str>,
  in_reply_to: Option<&str>,
) -> WorkerResult<Option<String>> {
  let mut tokens = Vec::new();
  if let Some(refs) = orig_refs {
    reject_ctl_or_nul("references", refs)?;
    for tok in refs.split_whitespace() {
      if !tok.is_empty() && !tokens.iter().any(|existing| existing == tok) {
        tokens.push(tok.to_owned());
      }
    }
  }
  if let Some(id) = in_reply_to
    && !tokens.iter().any(|existing| existing == id)
  {
    tokens.push(id.to_owned());
  }
  Ok((!tokens.is_empty()).then(|| tokens.join(" ")))
}

impl EmailReplyMessageBuilder {
  /// Builds an RFC 5322 + MIME reply targeting `orig_from` with automatic
  /// `In-Reply-To`, `References`, and `Auto-Submitted: auto-replied` headers.
  pub fn build_reply(
    &self,
    orig_from: &str,
    orig_message_id: Option<&str>,
    orig_references: Option<&str>,
    boundary_seed: u64,
  ) -> WorkerResult<BuiltMimeMessage> {
    let to_addr = EmailAddress::parse(orig_from)?;
    let mut system_header_li = Vec::with_capacity(3);
    if let Some(id) = orig_message_id.and_then(|raw| normalize_message_id(raw).transpose()) {
      let id = id?;
      system_header_li.push(HeaderItem::new("In-Reply-To", id.clone()));
      if let Some(refs) = build_references_header(orig_references, Some(&id))? {
        system_header_li.push(HeaderItem::new("References", refs));
      }
    } else if let Some(refs) = build_references_header(orig_references, None)? {
      system_header_li.push(HeaderItem::new("References", refs));
    }
    system_header_li.push(HeaderItem::new("Auto-Submitted", "auto-replied"));

    EmailMessageBuilder {
      from: self.from.clone(),
      to: vec![to_addr],
      cc: Vec::new(),
      bcc: Vec::new(),
      reply_to: self.reply_to.clone(),
      subject: self.subject.clone(),
      header_li: self.header_li.clone(),
      text: self.text.clone(),
      html: self.html.clone(),
      attachment_li: self.attachment_li.clone(),
    }
    .build_with_system_headers(boundary_seed, &system_header_li)
  }
}
