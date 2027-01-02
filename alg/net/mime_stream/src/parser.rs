use memchr::memchr2;

use crate::{
  Error, Result,
  header::{
    ContentDisposition, ContentType, HeaderLineBuf, LineMode, SnippetCollector, TransferEncoding,
    parse_address_list, parse_content_disposition, parse_content_type, split_header_colon,
    trim_start_wsp,
  },
  rfc2047::decode_rfc2047,
};

pub const DEFAULT_MAX_HEADER_LINE_BYTE: usize = 8 * 1024;
pub const DEFAULT_MAX_HEADER_TOTAL_BYTE: usize = 64 * 1024;
pub const DEFAULT_MAX_NEST_DEPTH: usize = 8;
pub const DEFAULT_MAX_SNIPPET_BYTE: usize = 256;

/// Limits applied by [`MimeParser`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParserCfg {
  pub max_header_line_byte: usize,
  pub max_header_total_byte: usize,
  pub max_nest_depth: usize,
  pub max_snippet_byte: usize,
}

impl Default for ParserCfg {
  fn default() -> Self {
    Self {
      max_header_line_byte: DEFAULT_MAX_HEADER_LINE_BYTE,
      max_header_total_byte: DEFAULT_MAX_HEADER_TOTAL_BYTE,
      max_nest_depth: DEFAULT_MAX_NEST_DEPTH,
      max_snippet_byte: DEFAULT_MAX_SNIPPET_BYTE,
    }
  }
}

/// Byte-accurate metadata for an attachment part inside the raw stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentMeta {
  /// Zero-based leaf MIME part index in stream order.
  pub part_idx: usize,
  pub file_name: Option<String>,
  pub content_type: String,
  pub disposition: Option<String>,
  /// Exact byte offset of the first body byte in the original stream.
  pub offset: u64,
  /// Exact body byte length excluding the CRLF/LF preceding the boundary.
  pub len: u64,
}

/// Parsed RFC 5322 envelope, text snippet, and attachment offset index.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParsedMail {
  pub from: Option<String>,
  pub to_li: Vec<String>,
  pub cc_li: Vec<String>,
  pub subject: Option<String>,
  pub date: Option<String>,
  pub message_id: Option<String>,
  pub in_reply_to: Option<String>,
  /// Top-level `References` chain with folded continuation lines expanded.
  pub references: Option<String>,
  pub auto_submitted: Option<String>,
  pub received_cnt: usize,
  pub snippet: String,
  pub attachment_li: Vec<AttachmentMeta>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Section {
  Header,
  Body,
  Epilogue,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BodyLineState {
  LineStart,
  InLine,
  AfterCr,
  DelimAfterCr {
    stack_idx: usize,
    closing: bool,
    end: u64,
  },
}

struct OpenAttachment {
  part_idx: usize,
  file_name: Option<String>,
  content_type: String,
  disposition: Option<String>,
  offset: u64,
}

#[derive(Default)]
struct PartHeaderAcc {
  content_type: Option<String>,
  content_disposition: Option<String>,
  content_transfer_encoding: Option<String>,
}

impl PartHeaderAcc {
  fn clear(&mut self) {
    self.content_type = None;
    self.content_disposition = None;
    self.content_transfer_encoding = None;
  }
}

/// Single-pass streaming RFC 5322 and MIME finite state machine parser.
pub struct MimeParser {
  cfg: ParserCfg,
  mail: ParsedMail,
  section: Section,
  in_top_header: bool,
  pos: u64,
  saw_any_byte: bool,

  // Header accumulation state.
  header_line: HeaderLineBuf,
  header_acc: Vec<u8>,
  has_header_acc: bool,
  part_header: PartHeaderAcc,

  // Multipart stack and body boundary scanning state.
  boundary_stack: Vec<Vec<u8>>,
  body_line: BodyLineState,
  prefix_buf: Vec<u8>,
  eol_buf: [u8; 2],
  eol_len: u8,
  eol_start: u64,

  // Current leaf part tracking.
  next_part_idx: usize,
  open_attachment: Option<OpenAttachment>,
  collect_snippet: bool,
  snippet: SnippetCollector,
}

impl MimeParser {
  pub fn new(cfg: ParserCfg) -> Self {
    Self {
      cfg,
      mail: ParsedMail::default(),
      section: Section::Header,
      in_top_header: true,
      pos: 0,
      saw_any_byte: false,
      header_line: HeaderLineBuf::default(),
      header_acc: Vec::new(),
      has_header_acc: false,
      part_header: PartHeaderAcc::default(),
      boundary_stack: Vec::new(),
      body_line: BodyLineState::LineStart,
      prefix_buf: Vec::new(),
      eol_buf: [0; 2],
      eol_len: 0,
      eol_start: 0,
      next_part_idx: 0,
      open_attachment: None,
      collect_snippet: false,
      snippet: SnippetCollector::new(cfg.max_snippet_byte),
    }
  }

  /// Feed an arbitrary byte chunk into the parser.
  pub fn feed(&mut self, chunk: &[u8]) -> Result<()> {
    if chunk.is_empty() {
      return Ok(());
    }
    self.saw_any_byte = true;

    let mut idx = 0usize;
    while idx < chunk.len() {
      let consumed = match self.section {
        Section::Header => self.feed_header(&chunk[idx..])?,
        Section::Body | Section::Epilogue => self.feed_body(&chunk[idx..]),
      };
      idx += consumed;
    }
    Ok(())
  }

  /// Finalize the stream and return the parsed mail summary.
  pub fn finish(mut self) -> Result<ParsedMail> {
    if !self.saw_any_byte {
      return Ok(self.mail);
    }

    match self.section {
      Section::Header => {
        if self.header_line.pending_cr || !self.header_line.line_buf.is_empty() {
          self.header_line.pending_cr = false;
          self.finish_header_line()?;
        }
        self.finish_header_section()?;
        // If headers ended right at EOF, close any zero-length open attachment.
        self.close_attachment_at(self.pos);
        self.finish_snippet_part();
      }
      Section::Body | Section::Epilogue => match self.body_line {
        BodyLineState::DelimAfterCr { end, .. } => {
          self.close_attachment_at(end);
          self.finish_snippet_part();
        }
        BodyLineState::LineStart => {
          if !self.prefix_buf.is_empty() && self.match_boundary_exact().is_some() {
            let end = self.current_body_end();
            self.close_attachment_at(end);
            self.finish_snippet_part();
          } else {
            self.flush_pending_body_prefix();
            self.close_attachment_at(self.pos);
            self.finish_snippet_part();
          }
        }
        BodyLineState::InLine | BodyLineState::AfterCr => {
          self.flush_pending_body_prefix();
          self.close_attachment_at(self.pos);
          self.finish_snippet_part();
        }
      },
    }

    self.mail.snippet = self.snippet.into_string();
    Ok(self.mail)
  }

  fn feed_header(&mut self, data: &[u8]) -> Result<usize> {
    let (consumed, line_ready) = self.header_line.step_chunk(
      data,
      self.cfg.max_header_line_byte,
      self.cfg.max_header_total_byte,
      LineMode::PermissiveEmail,
    )?;
    self.pos += consumed as u64;
    if line_ready {
      self.finish_header_line()?;
    }
    Ok(consumed)
  }

  fn finish_header_line(&mut self) -> Result<()> {
    if self.header_line.line_buf.is_empty() {
      self.finish_header_section()?;
      return Ok(());
    }

    let is_folded = matches!(
      self.header_line.line_buf.first().copied(),
      Some(b' ' | b'\t')
    );
    if is_folded {
      if !self.has_header_acc {
        return Err(Error::MalformedHeader("unexpected folded header line"));
      }
      // Replace folded CRLF+WSP with a single space to preserve word separation.
      let trimmed = trim_start_wsp(&self.header_line.line_buf);
      if !trimmed.is_empty() {
        self.header_acc.push(b' ');
        self.header_acc.extend_from_slice(trimmed);
      }
      self.header_line.line_buf.clear();
      return Ok(());
    }

    self.flush_header_acc()?;
    self.header_acc.clear();
    self
      .header_acc
      .extend_from_slice(&self.header_line.line_buf);
    self.has_header_acc = true;
    self.header_line.line_buf.clear();
    Ok(())
  }

  fn flush_header_acc(&mut self) -> Result<()> {
    if !self.has_header_acc {
      return Ok(());
    }
    self.has_header_acc = false;

    let (name, raw_val) = split_header_colon(&self.header_acc)?;
    let val = String::from_utf8_lossy(raw_val);

    if self.in_top_header {
      if name.eq_ignore_ascii_case(b"From") {
        self.mail.from = Some(decode_rfc2047(&val));
        return Ok(());
      } else if name.eq_ignore_ascii_case(b"To") {
        self.mail.to_li.extend(parse_address_list(&val));
        return Ok(());
      } else if name.eq_ignore_ascii_case(b"Cc") {
        self.mail.cc_li.extend(parse_address_list(&val));
        return Ok(());
      } else if name.eq_ignore_ascii_case(b"Subject") {
        self.mail.subject = Some(decode_rfc2047(&val));
        return Ok(());
      } else if name.eq_ignore_ascii_case(b"Date") {
        self.mail.date = Some(val.into_owned());
        return Ok(());
      } else if name.eq_ignore_ascii_case(b"Message-ID") {
        self.mail.message_id = Some(val.into_owned());
        return Ok(());
      } else if name.eq_ignore_ascii_case(b"In-Reply-To") {
        self.mail.in_reply_to = Some(val.into_owned());
        return Ok(());
      } else if name.eq_ignore_ascii_case(b"References") {
        self.mail.references = Some(val.into_owned());
        return Ok(());
      } else if name.eq_ignore_ascii_case(b"Auto-Submitted") {
        self.mail.auto_submitted = Some(val.into_owned());
        return Ok(());
      } else if name.eq_ignore_ascii_case(b"Received") {
        self.mail.received_cnt += 1;
        return Ok(());
      }
    }

    if name.eq_ignore_ascii_case(b"Content-Type") {
      self.part_header.content_type = Some(val.into_owned());
    } else if name.eq_ignore_ascii_case(b"Content-Disposition") {
      self.part_header.content_disposition = Some(val.into_owned());
    } else if name.eq_ignore_ascii_case(b"Content-Transfer-Encoding") {
      self.part_header.content_transfer_encoding = Some(val.into_owned());
    }

    Ok(())
  }

  fn finish_header_section(&mut self) -> Result<()> {
    self.flush_header_acc()?;

    let ct = self
      .part_header
      .content_type
      .as_deref()
      .map_or_else(ContentType::default, parse_content_type);
    let cd = self
      .part_header
      .content_disposition
      .as_deref()
      .map_or_else(ContentDisposition::default, parse_content_disposition);
    let cte = self
      .part_header
      .content_transfer_encoding
      .as_deref()
      .map_or(TransferEncoding::Identity, TransferEncoding::from_header);
    self.part_header.clear();
    self.in_top_header = false;
    self.eol_len = 0;
    self.prefix_buf.clear();
    self.body_line = BodyLineState::LineStart;

    if ct.media_type.starts_with("multipart/") {
      let Some(boundary) = ct.boundary else {
        return Err(Error::MalformedMime("missing multipart boundary"));
      };
      if boundary.is_empty() {
        return Err(Error::MalformedMime("empty multipart boundary"));
      }
      if self.boundary_stack.len() >= self.cfg.max_nest_depth {
        return Err(Error::MaxNestDepth {
          limit: self.cfg.max_nest_depth,
        });
      }
      let mut delim = Vec::with_capacity(boundary.len() + 2);
      delim.extend_from_slice(b"--");
      delim.extend_from_slice(boundary.as_bytes());
      self.boundary_stack.push(delim);
      self.collect_snippet = false;
      self.section = Section::Epilogue;
      return Ok(());
    }

    let part_idx = self.next_part_idx;
    self.next_part_idx += 1;
    let file_name = cd.file_name.or(ct.name);
    let is_attachment = cd.kind.as_deref() == Some("attachment")
      || file_name.is_some()
      || (ct.media_type != "text/plain" && ct.media_type != "text/html");

    if is_attachment {
      self.open_attachment = Some(OpenAttachment {
        part_idx,
        file_name,
        content_type: ct.media_type,
        disposition: cd.kind,
        offset: self.pos,
      });
      self.collect_snippet = false;
    } else if ct.media_type == "text/plain" && self.snippet.is_active_empty() {
      self.snippet.reset_part(cte, ct.charset);
      self.collect_snippet = true;
    } else {
      self.collect_snippet = false;
    }

    self.section = Section::Body;
    Ok(())
  }

  fn feed_body(&mut self, data: &[u8]) -> usize {
    let mut idx = 0usize;
    while idx < data.len() {
      match self.body_line {
        BodyLineState::DelimAfterCr {
          stack_idx,
          closing,
          end,
        } => {
          if data[idx] == b'\n' {
            idx += 1;
            self.pos += 1;
          }
          self.on_boundary_hit(stack_idx, closing, end);
          return idx;
        }
        BodyLineState::AfterCr => {
          if data[idx] == b'\n' {
            self.eol_buf[1] = b'\n';
            self.eol_len = 2;
            idx += 1;
            self.pos += 1;
          }
          self.body_line = BodyLineState::LineStart;
        }
        BodyLineState::LineStart => {
          if self.boundary_stack.is_empty() {
            self.flush_pending_body_prefix();
            self.body_line = BodyLineState::InLine;
            continue;
          }
          let b = data[idx];
          idx += 1;
          self.pos += 1;

          if b == b'\r' || b == b'\n' {
            if let Some((stack_idx, closing)) = self.match_boundary_exact() {
              let end = if self.eol_len > 0 {
                self.eol_start
              } else {
                (self.pos - 1).saturating_sub(self.prefix_buf.len() as u64)
              };
              if b == b'\r' {
                self.body_line = BodyLineState::DelimAfterCr {
                  stack_idx,
                  closing,
                  end,
                };
              } else {
                self.on_boundary_hit(stack_idx, closing, end);
                return idx;
              }
            } else {
              self.flush_pending_body_prefix();
              self.eol_buf[0] = b;
              self.eol_len = 1;
              self.eol_start = self.pos - 1;
              self.body_line = if b == b'\r' {
                BodyLineState::AfterCr
              } else {
                BodyLineState::LineStart
              };
            }
            continue;
          }

          self.prefix_buf.push(b);
          if !self.could_match_any_boundary() {
            self.flush_pending_body_prefix();
            self.body_line = BodyLineState::InLine;
          }
        }
        BodyLineState::InLine => {
          let rest = &data[idx..];
          if self.boundary_stack.is_empty() {
            self.emit_body(rest);
            self.pos += rest.len() as u64;
            return data.len();
          }
          if let Some(rel) = memchr2(b'\r', b'\n', rest) {
            if rel > 0 {
              self.emit_body(&rest[..rel]);
            }
            let hit = rest[rel];
            self.eol_buf[0] = hit;
            self.eol_len = 1;
            self.eol_start = self.pos + rel as u64;
            self.pos += (rel + 1) as u64;
            idx += rel + 1;
            self.body_line = if hit == b'\r' {
              BodyLineState::AfterCr
            } else {
              BodyLineState::LineStart
            };
          } else {
            self.emit_body(rest);
            self.pos += rest.len() as u64;
            return data.len();
          }
        }
      }
    }
    idx
  }

  fn could_match_any_boundary(&self) -> bool {
    let pref = &self.prefix_buf;
    self.boundary_stack.iter().any(|delim| {
      if pref.len() <= delim.len() {
        delim.starts_with(pref)
      } else if pref.starts_with(delim) {
        let rest = &pref[delim.len()..];
        let rest = rest
          .strip_prefix(b"--")
          .unwrap_or_else(|| if rest == b"-" { b"" } else { rest });
        rest.len() <= crate::MAX_BOUNDARY_LWS_BYTE
          && rest.iter().all(|&b| matches!(b, b' ' | b'\t'))
      } else {
        false
      }
    })
  }

  fn match_boundary_exact(&self) -> Option<(usize, bool)> {
    let pref = &self.prefix_buf;
    for (stack_idx, delim) in self.boundary_stack.iter().enumerate().rev() {
      let Some(after) = pref.strip_prefix(delim.as_slice()) else {
        continue;
      };
      if let Some(tail) = after.strip_prefix(b"--") {
        if tail.len() <= crate::MAX_BOUNDARY_LWS_BYTE
          && tail.iter().all(|&b| matches!(b, b' ' | b'\t'))
        {
          return Some((stack_idx, true));
        }
      } else if after.len() <= crate::MAX_BOUNDARY_LWS_BYTE
        && after.iter().all(|&b| matches!(b, b' ' | b'\t'))
      {
        return Some((stack_idx, false));
      }
    }
    None
  }

  fn on_boundary_hit(&mut self, stack_idx: usize, closing: bool, end: u64) {
    self.close_attachment_at(end);
    self.finish_snippet_part();

    self.prefix_buf.clear();
    self.eol_len = 0;
    self.body_line = BodyLineState::LineStart;
    self.header_line.reset();
    self.header_acc.clear();
    self.has_header_acc = false;
    self.part_header.clear();

    if closing {
      self.boundary_stack.truncate(stack_idx);
      self.section = Section::Epilogue;
    } else {
      self.boundary_stack.truncate(stack_idx + 1);
      self.section = Section::Header;
    }
  }

  #[inline]
  fn current_body_end(&self) -> u64 {
    if self.eol_len > 0 {
      self.eol_start
    } else {
      self.pos.saturating_sub(self.prefix_buf.len() as u64)
    }
  }

  fn close_attachment_at(&mut self, end: u64) {
    if let Some(open) = self.open_attachment.take() {
      let len = end.saturating_sub(open.offset);
      self.mail.attachment_li.push(AttachmentMeta {
        part_idx: open.part_idx,
        file_name: open.file_name,
        content_type: open.content_type,
        disposition: open.disposition,
        offset: open.offset,
        len,
      });
    }
  }

  fn finish_snippet_part(&mut self) {
    if self.collect_snippet {
      self.collect_snippet = false;
      self.snippet.finish_part();
    }
  }

  fn flush_pending_body_prefix(&mut self) {
    if self.eol_len > 0 {
      let len = usize::from(self.eol_len);
      self.eol_len = 0;
      if self.section == Section::Body && self.collect_snippet {
        self.snippet.push_raw(&self.eol_buf[..len]);
      }
    }
    if !self.prefix_buf.is_empty() {
      if self.section == Section::Body && self.collect_snippet {
        self.snippet.push_raw(&self.prefix_buf);
      }
      self.prefix_buf.clear();
    }
  }

  #[inline]
  fn emit_body(&mut self, data: &[u8]) {
    if self.section == Section::Body && self.collect_snippet {
      self.snippet.push_raw(data);
    }
  }
}
