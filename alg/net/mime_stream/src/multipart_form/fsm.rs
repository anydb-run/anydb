use std::mem;

use memchr::memchr;

use super::{
  ActivePart, BodySlice, FormEvent, FormFileMeta, FormState, MultipartFormParser,
  header::{has_raw_header_ctl, is_http_tchar, parse_http_form_disposition},
};
use crate::{
  Error, Result,
  header::{LineMode, split_header_colon},
};

const MAX_BOUNDARY_LWS_BYTE: usize = 128;

impl MultipartFormParser {
  pub(super) fn charge_preamble(&mut self, add: usize) -> Result<()> {
    self.preamble_byte = self.preamble_byte.saturating_add(add);
    if self.preamble_byte > self.cfg.max_preamble_byte {
      return Err(Error::MalformedMime("missing multipart boundary"));
    }
    Ok(())
  }

  pub(super) fn step_preamble(
    &mut self,
    chunk: &[u8],
    pos: &mut usize,
    mut at_line_start: bool,
    mut pending_cr: bool,
  ) -> Result<()> {
    let first_delim_len = self.delim.len().saturating_sub(2);
    while let Some(&b) = chunk.get(*pos) {
      if at_line_start {
        let expected = self.delim.get(2 + self.tail.len()).copied();
        if expected == Some(b) {
          self.tail.push(b);
          *pos += 1;
          if self.tail.len() == first_delim_len {
            self.suffix_buf.clear();
            self.suffix_buf.extend_from_slice(&self.tail);
            self.tail.clear();
            self.state = FormState::BoundarySuffix {
              from_preamble: true,
              dash_pending: 0,
              lws_len: 0,
              pending_cr: false,
            };
            return Ok(());
          }
          continue;
        }
        let discarded = self.tail.len().saturating_add(1);
        self.tail.clear();
        self.charge_preamble(discarded)?;
        *pos += 1;
        at_line_start = false;
        pending_cr = b == b'\r';
        continue;
      }

      if pending_cr {
        pending_cr = false;
        self.charge_preamble(1)?;
        *pos += 1;
        if b == b'\n' {
          at_line_start = true;
        } else if b == b'\r' {
          pending_cr = true;
        } else {
          at_line_start = false;
        }
        continue;
      }

      let Some(rest) = chunk.get(*pos..) else {
        break;
      };
      let Some(rel) = memchr(b'\r', rest) else {
        self.charge_preamble(rest.len())?;
        *pos = chunk.len();
        break;
      };
      self.charge_preamble(rel + 1)?;
      *pos += rel + 1;
      pending_cr = true;
    }
    self.state = FormState::Preamble {
      at_line_start,
      pending_cr,
    };
    Ok(())
  }

  pub(super) fn step_boundary_suffix(
    &mut self,
    chunk: &[u8],
    pos: &mut usize,
    from_preamble: bool,
    mut dash_pending: u8,
    mut lws_len: usize,
    mut pending_cr: bool,
  ) -> Result<Option<FormEvent<'static>>> {
    while let Some(&b) = chunk.get(*pos) {
      if pending_cr {
        if b == b'\n' {
          *pos += 1;
          return self.complete_boundary(from_preamble, dash_pending == 2);
        }
        return self.abort_boundary_suffix(from_preamble, true, b, pos);
      }

      if dash_pending == 1 {
        if b == b'-' {
          self.suffix_buf.push(b);
          dash_pending = 2;
          *pos += 1;
          continue;
        }
        return self.abort_boundary_suffix(from_preamble, false, b, pos);
      }

      if dash_pending == 0 && lws_len == 0 && b == b'-' {
        self.suffix_buf.push(b);
        dash_pending = 1;
        *pos += 1;
        continue;
      }

      if matches!(b, b' ' | b'\t') && lws_len < MAX_BOUNDARY_LWS_BYTE {
        self.suffix_buf.push(b);
        lws_len += 1;
        *pos += 1;
        continue;
      }

      if b == b'\r' {
        pending_cr = true;
        *pos += 1;
        continue;
      }

      if from_preamble && b == b'\n' {
        return Err(Error::MalformedMime(
          "invalid multipart boundary line ending",
        ));
      }

      return self.abort_boundary_suffix(from_preamble, false, b, pos);
    }

    self.state = FormState::BoundarySuffix {
      from_preamble,
      dash_pending,
      lws_len,
      pending_cr,
    };
    Ok(None)
  }

  fn complete_boundary(
    &mut self,
    from_preamble: bool,
    closing: bool,
  ) -> Result<Option<FormEvent<'static>>> {
    if from_preamble && closing {
      return Err(Error::MalformedMime("missing multipart boundary"));
    }
    self.suffix_buf.clear();
    if closing {
      self.state = FormState::Epilogue;
    } else {
      self.reset_part_header();
      self.state = FormState::PartHeader;
    }
    Ok(self.take_active_part_event())
  }

  fn abort_boundary_suffix(
    &mut self,
    from_preamble: bool,
    had_pending_cr: bool,
    b: u8,
    pos: &mut usize,
  ) -> Result<Option<FormEvent<'static>>> {
    if from_preamble {
      let mut discarded = self.suffix_buf.len().saturating_add(1);
      if had_pending_cr {
        discarded = discarded.saturating_add(1);
      }
      self.suffix_buf.clear();
      self.charge_preamble(discarded)?;
      *pos += 1;
      self.state = FormState::Preamble {
        at_line_start: false,
        pending_cr: b == b'\r',
      };
      return Ok(None);
    }

    self.emit_buf.clear();
    mem::swap(&mut self.emit_buf, &mut self.suffix_buf);
    if had_pending_cr {
      self.emit_buf.push(b'\r');
    }
    if b == b'\r' {
      self.tail.clear();
      self.tail.push(b'\r');
    } else {
      self.emit_buf.push(b);
    }
    *pos += 1;
    self.state = FormState::PartBody;
    Ok(None)
  }

  pub(super) fn step_part_header(
    &mut self,
    chunk: &[u8],
    pos: &mut usize,
  ) -> Result<Option<FormEvent<'static>>> {
    let Some(rest) = chunk.get(*pos..) else {
      return Ok(None);
    };
    let (consumed, line_ready) = self.header_line.step_chunk(
      rest,
      self.cfg.max_header_line_byte,
      self.cfg.max_header_total_byte,
      LineMode::StrictCrlf,
    )?;
    *pos += consumed;
    if line_ready {
      return self.finish_part_header_line();
    }
    Ok(None)
  }

  fn finish_part_header_line(&mut self) -> Result<Option<FormEvent<'static>>> {
    if self.header_line.line_buf.is_empty() {
      return self.finish_part_headers();
    }
    if matches!(
      self.header_line.line_buf.first().copied(),
      Some(b' ' | b'\t')
    ) {
      return Err(Error::MalformedHeader("obsolete folded header line"));
    }

    let (name, raw_val) = split_header_colon(&self.header_line.line_buf)?;
    if !name.iter().copied().all(is_http_tchar) {
      return Err(Error::MalformedHeader("invalid header name"));
    }
    if has_raw_header_ctl(raw_val) {
      return Err(Error::MalformedHeader("control character in header value"));
    }

    if name.eq_ignore_ascii_case(b"Content-Disposition") {
      if self.cur_disposition.is_some() {
        return Err(Error::MalformedHeader(
          "duplicate Content-Disposition header",
        ));
      }
      let val = str::from_utf8(raw_val)
        .map_err(|_| Error::MalformedHeader("invalid utf-8 in Content-Disposition"))?;
      self.cur_disposition = Some(val.to_owned());
    } else if name.eq_ignore_ascii_case(b"Content-Type") {
      if self.cur_content_type.is_some() {
        return Err(Error::MalformedHeader("duplicate Content-Type header"));
      }
      let val = str::from_utf8(raw_val)
        .map_err(|_| Error::MalformedHeader("invalid utf-8 in Content-Type"))?;
      self.cur_content_type = Some(val.to_owned());
    }

    self.header_line.line_buf.clear();
    Ok(None)
  }

  fn finish_part_headers(&mut self) -> Result<Option<FormEvent<'static>>> {
    let next_parts = self.part_count.saturating_add(1);
    if next_parts > self.cfg.max_part_count {
      return Err(Error::TooManyParts {
        limit: self.cfg.max_part_count,
      });
    }
    self.part_count = next_parts;

    let disp_raw = self
      .cur_disposition
      .take()
      .ok_or(Error::MalformedHeader("missing Content-Disposition header"))?;
    let cd = parse_http_form_disposition(&disp_raw)?;
    let content_type = self.cur_content_type.take();
    self.reset_part_header();
    self.state = FormState::PartBody;

    if let Some(file_name) = cd.file_name {
      self.active_part = Some(ActivePart::File);
      Ok(Some(FormEvent::FileStart(FormFileMeta {
        name: cd.name,
        file_name,
        content_type,
      })))
    } else {
      let next_total = self.text_total_byte.checked_add(cd.name.len());
      let Some(updated) = next_total else {
        return Err(Error::FormTextTooLarge {
          limit: self.cfg.max_text_total_byte,
        });
      };
      if updated > self.cfg.max_text_total_byte {
        return Err(Error::FormTextTooLarge {
          limit: self.cfg.max_text_total_byte,
        });
      }
      self.text_total_byte = updated;
      self.text_buf.clear();
      self.active_part = Some(ActivePart::Text { name: cd.name });
      Ok(None)
    }
  }

  fn reset_part_header(&mut self) {
    self.header_line.reset();
    self.cur_disposition = None;
    self.cur_content_type = None;
  }

  pub(super) fn step_part_body(&mut self, chunk: &[u8], pos: &mut usize) -> Result<BodySlice> {
    if !self.tail.is_empty() {
      let Some(rest) = chunk.get(*pos..) else {
        return Ok(BodySlice::NeedMore);
      };
      let need = self.delim.len().saturating_sub(self.tail.len());
      let take = need.min(rest.len());
      let k = self.tail.len();
      let mut mismatch = None;
      if let (Some(rest_win), Some(delim_win)) = (rest.get(..take), self.delim.get(k..k + take)) {
        for (m, (&rb, &db)) in rest_win.iter().zip(delim_win.iter()).enumerate() {
          if rb != db {
            mismatch = Some((m, rb));
            break;
          }
        }
      }
      if let Some((m, bad)) = mismatch {
        self.emit_buf.clear();
        mem::swap(&mut self.emit_buf, &mut self.tail);
        if let Some(prefix) = rest.get(..m) {
          self.emit_buf.extend_from_slice(prefix);
        }
        if bad == b'\r' {
          self.tail.push(b'\r');
        } else {
          self.emit_buf.push(bad);
        }
        *pos += m + 1;
        return Ok(match self.flush_emit_buf_as_event()? {
          Some(slice) => slice,
          None => BodySlice::Continue,
        });
      }

      if let Some(matched) = rest.get(..take) {
        self.tail.extend_from_slice(matched);
      }
      *pos += take;
      if self.tail.len() == self.delim.len() {
        self.suffix_buf.clear();
        mem::swap(&mut self.suffix_buf, &mut self.tail);
        self.state = FormState::BoundarySuffix {
          from_preamble: false,
          dash_pending: 0,
          lws_len: 0,
          pending_cr: false,
        };
        return Ok(BodySlice::Continue);
      }
      return Ok(BodySlice::NeedMore);
    }

    let start = *pos;
    let Some(rest) = chunk.get(start..) else {
      return Ok(BodySlice::NeedMore);
    };
    let mut scan = 0usize;
    while let Some(tail_slice) = rest.get(scan..) {
      let Some((&first, _)) = tail_slice.split_first() else {
        break;
      };
      if first != b'\r' {
        let Some(next_cr) = memchr(b'\r', tail_slice) else {
          scan = rest.len();
          break;
        };
        scan += next_cr;
        continue;
      }
      if tail_slice.starts_with(&self.delim) || self.delim.starts_with(tail_slice) {
        break;
      }
      scan += 1;
    }

    if scan > 0 {
      *pos = start + scan;
      if let Some(data) = rest.get(..scan) {
        return self.accept_body_slice(start, start + scan, data);
      }
    }

    let Some(at_cr) = chunk.get(*pos..) else {
      return Ok(BodySlice::NeedMore);
    };
    if at_cr.is_empty() {
      return Ok(BodySlice::NeedMore);
    }
    if at_cr.starts_with(&self.delim) {
      self.suffix_buf.clear();
      self.suffix_buf.extend_from_slice(&self.delim);
      *pos += self.delim.len();
      self.state = FormState::BoundarySuffix {
        from_preamble: false,
        dash_pending: 0,
        lws_len: 0,
        pending_cr: false,
      };
      return Ok(BodySlice::Continue);
    }
    self.tail.extend_from_slice(at_cr);
    *pos = chunk.len();
    Ok(BodySlice::NeedMore)
  }

  fn accept_body_slice(&mut self, start: usize, end: usize, data: &[u8]) -> Result<BodySlice> {
    match &self.active_part {
      Some(ActivePart::File) => Ok(BodySlice::Chunk { start, end }),
      Some(ActivePart::Text { .. }) => {
        self.push_text_bytes(data)?;
        Ok(BodySlice::Continue)
      }
      None => Ok(BodySlice::Continue),
    }
  }

  pub(super) fn flush_emit_buf_as_event(&mut self) -> Result<Option<BodySlice>> {
    match &self.active_part {
      Some(ActivePart::File) => {
        if self.emit_buf.is_empty() {
          Ok(None)
        } else {
          Ok(Some(BodySlice::EmitBuf))
        }
      }
      Some(ActivePart::Text { .. }) => {
        let len = self.emit_buf.len();
        let next_total = self
          .text_total_byte
          .saturating_add(self.text_buf.len())
          .saturating_add(len);
        if next_total > self.cfg.max_text_total_byte {
          return Err(Error::FormTextTooLarge {
            limit: self.cfg.max_text_total_byte,
          });
        }
        self.text_buf.extend_from_slice(&self.emit_buf);
        self.emit_buf.clear();
        Ok(None)
      }
      None => {
        self.emit_buf.clear();
        Ok(None)
      }
    }
  }

  fn push_text_bytes(&mut self, data: &[u8]) -> Result<()> {
    let next_total = self
      .text_total_byte
      .saturating_add(self.text_buf.len())
      .saturating_add(data.len());
    if next_total > self.cfg.max_text_total_byte {
      return Err(Error::FormTextTooLarge {
        limit: self.cfg.max_text_total_byte,
      });
    }
    self.text_buf.extend_from_slice(data);
    Ok(())
  }
}
