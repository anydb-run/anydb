use memchr::memchr2;

use crate::{Error, Result};

/// Canonical RFC 5322 mail builder with strict CRLF header-injection defense.
#[derive(Debug, Default, Clone)]
pub struct MailBuilder {
  from: Option<String>,
  to_li: Vec<String>,
  cc_li: Vec<String>,
  subject: Option<String>,
  date: Option<String>,
  message_id: Option<String>,
  reply_to: Option<String>,
  references: Option<String>,
  received_li: Vec<String>,
  header_li: Vec<(String, String)>,
  body: String,
}

impl MailBuilder {
  pub fn new() -> Self {
    Self::default()
  }

  pub fn from(mut self, val: &str) -> Result<Self> {
    check_no_crlf(val)?;
    self.from = Some(val.to_owned());
    Ok(self)
  }

  pub fn to(mut self, val: &str) -> Result<Self> {
    check_no_crlf(val)?;
    self.to_li.push(val.to_owned());
    Ok(self)
  }

  pub fn cc(mut self, val: &str) -> Result<Self> {
    check_no_crlf(val)?;
    self.cc_li.push(val.to_owned());
    Ok(self)
  }

  pub fn subject(mut self, val: &str) -> Result<Self> {
    check_no_crlf(val)?;
    self.subject = Some(val.to_owned());
    Ok(self)
  }

  pub fn date(mut self, val: &str) -> Result<Self> {
    check_no_crlf(val)?;
    self.date = Some(val.to_owned());
    Ok(self)
  }

  pub fn message_id(mut self, val: &str) -> Result<Self> {
    check_no_crlf(val)?;
    self.message_id = Some(val.to_owned());
    Ok(self)
  }

  pub fn reply_to(mut self, val: &str) -> Result<Self> {
    check_no_crlf(val)?;
    self.reply_to = Some(val.to_owned());
    Ok(self)
  }

  pub fn references(mut self, val: &str) -> Result<Self> {
    check_no_crlf(val)?;
    self.references = Some(val.to_owned());
    Ok(self)
  }

  pub fn received(mut self, val: &str) -> Result<Self> {
    check_no_crlf(val)?;
    self.received_li.push(val.to_owned());
    Ok(self)
  }

  pub fn header(mut self, name: &str, val: &str) -> Result<Self> {
    check_header_name(name)?;
    check_no_crlf(val)?;
    self.header_li.push((name.to_owned(), val.to_owned()));
    Ok(self)
  }

  pub fn body_text(mut self, text: &str) -> Self {
    self.body.clear();
    self.body.push_str(text);
    self
  }

  /// Serialize into canonical CRLF-delimited RFC 5322 bytes.
  pub fn finish(self) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(256 + self.body.len());

    for val in &self.received_li {
      write_header(&mut out, "Received", val);
    }
    if let Some(val) = &self.from {
      write_header(&mut out, "From", val);
    }
    if !self.to_li.is_empty() {
      write_header_joined(&mut out, "To", &self.to_li);
    }
    if !self.cc_li.is_empty() {
      write_header_joined(&mut out, "Cc", &self.cc_li);
    }
    if let Some(val) = &self.reply_to {
      write_header(&mut out, "Reply-To", val);
    }
    if let Some(val) = &self.subject {
      write_header(&mut out, "Subject", val);
    }
    if let Some(val) = &self.date {
      write_header(&mut out, "Date", val);
    }
    if let Some(val) = &self.message_id {
      write_header(&mut out, "Message-ID", val);
    }
    if let Some(val) = &self.references {
      write_header(&mut out, "References", val);
    }

    let mut has_mime_version = false;
    let mut has_content_type = false;
    for (name, val) in &self.header_li {
      if name.eq_ignore_ascii_case("MIME-Version") {
        has_mime_version = true;
      } else if name.eq_ignore_ascii_case("Content-Type") {
        has_content_type = true;
      }
      write_header(&mut out, name, val);
    }

    if !has_mime_version {
      write_header(&mut out, "MIME-Version", "1.0");
    }
    if !has_content_type {
      write_header(&mut out, "Content-Type", "text/plain; charset=utf-8");
    }

    out.extend_from_slice(b"\r\n");
    write_canonical_body(&mut out, self.body.as_bytes());
    Ok(out)
  }
}

#[inline]
fn check_no_crlf(val: &str) -> Result<()> {
  if memchr2(b'\r', b'\n', val.as_bytes()).is_some() {
    return Err(Error::CrlfInjection);
  }
  Ok(())
}

fn check_header_name(name: &str) -> Result<()> {
  if memchr2(b'\r', b'\n', name.as_bytes()).is_some() {
    return Err(Error::CrlfInjection);
  }
  if name.is_empty() {
    return Err(Error::MalformedHeader("empty header name"));
  }
  if !name
    .bytes()
    .all(|b| (0x21..=0x7E).contains(&b) && b != b':')
  {
    return Err(Error::MalformedHeader("invalid header name character"));
  }
  Ok(())
}

#[inline]
fn write_header(out: &mut Vec<u8>, name: &str, val: &str) {
  out.extend_from_slice(name.as_bytes());
  out.extend_from_slice(b": ");
  out.extend_from_slice(val.as_bytes());
  out.extend_from_slice(b"\r\n");
}

fn write_header_joined(out: &mut Vec<u8>, name: &str, val_li: &[String]) {
  out.extend_from_slice(name.as_bytes());
  out.extend_from_slice(b": ");
  for (idx, val) in val_li.iter().enumerate() {
    if idx > 0 {
      out.extend_from_slice(b", ");
    }
    out.extend_from_slice(val.as_bytes());
  }
  out.extend_from_slice(b"\r\n");
}

fn write_canonical_body(out: &mut Vec<u8>, body: &[u8]) {
  let mut pos = 0usize;
  while pos < body.len() {
    let Some(rel) = memchr2(b'\r', b'\n', &body[pos..]) else {
      out.extend_from_slice(&body[pos..]);
      break;
    };
    let hit = pos + rel;
    out.extend_from_slice(&body[pos..hit]);
    out.extend_from_slice(b"\r\n");
    if body[hit] == b'\r' && body.get(hit + 1) == Some(&b'\n') {
      pos = hit + 2;
    } else {
      pos = hit + 1;
    }
  }
}
