//! Streaming PostgreSQL text and CSV `COPY` decoder and encoder.

use std::borrow::Cow;

use record_boundary::Scanner;

use crate::error::{Error, Result};

/// Decoded field from a text or CSV `COPY` record.
///
/// `None` represents SQL `NULL`. Plain unescaped fields borrow directly from
/// the input buffer (`Cow::Borrowed`), while fields requiring unescaping use
/// `Cow::Owned`.
pub type CopyField<'a> = Option<Cow<'a, [u8]>>;

/// Format configuration for text and CSV `COPY` encoding and decoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TextCopyOpt<'a> {
  /// `true` for CSV mode, `false` for PostgreSQL text mode.
  pub csv: bool,
  /// Column delimiter byte.
  pub delimiter: u8,
  /// Unquoted/unescaped `NULL` token bytes.
  pub null_bytes: &'a [u8],
  /// CSV quote byte (ignored in text mode).
  pub quote: u8,
  /// CSV escape byte (ignored in text mode, which always uses `b'\\'`).
  pub escape: u8,
  /// Whether to skip the first framed record as a header line.
  pub header: bool,
}

impl Default for TextCopyOpt<'_> {
  fn default() -> Self {
    Self::text()
  }
}

impl TextCopyOpt<'_> {
  /// Returns the default PostgreSQL text `COPY` options (`\t` delimiter, `\N` null).
  #[must_use]
  pub const fn text() -> Self {
    Self {
      csv: false,
      delimiter: b'\t',
      null_bytes: br"\N",
      quote: b'"',
      escape: b'\\',
      header: false,
    }
  }

  /// Returns the default PostgreSQL CSV `COPY` options (`,` delimiter, empty null, `"` quote/escape).
  #[must_use]
  pub const fn csv() -> Self {
    Self {
      csv: true,
      delimiter: b',',
      null_bytes: b"",
      quote: b'"',
      escape: b'"',
      header: false,
    }
  }
}

/// Reusable row buffer for allocation-free text and CSV record decoding.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TextRowBuf {
  pub(crate) data: Vec<u8>,
  pub(crate) span_li: Vec<Option<(usize, usize)>>,
}

impl TextRowBuf {
  /// Creates an empty reusable row buffer.
  #[must_use]
  pub const fn new() -> Self {
    Self {
      data: Vec::new(),
      span_li: Vec::new(),
    }
  }

  /// Clears all decoded fields while retaining allocated capacity.
  pub fn clear(&mut self) {
    self.data.clear();
    self.span_li.clear();
  }

  /// Returns the number of fields in the decoded row.
  #[must_use]
  pub const fn len(&self) -> usize {
    self.span_li.len()
  }

  /// Returns `true` when the row holds zero fields.
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.span_li.is_empty()
  }

  /// Returns the decoded bytes of column `idx`, or `None` for SQL `NULL` or out-of-bounds.
  #[must_use]
  pub fn field(&self, idx: usize) -> Option<&[u8]> {
    let (start, end) = (*self.span_li.get(idx)?)?;
    self.data.get(start..end)
  }

  /// Iterates over decoded fields in column order (`None` for SQL `NULL`).
  pub fn iter(&self) -> impl Iterator<Item = Option<&[u8]>> {
    self
      .span_li
      .iter()
      .map(|span| span.and_then(|(start, end)| self.data.get(start..end)))
  }
}

/// Static-dispatch sink shared by borrowed (`CopyField`) and pooled (`TextRowBuf`) decoders.
pub(crate) trait FieldSink<'a> {
  type Mark: Copy;

  fn clear_row(&mut self);
  fn begin_field(&mut self, input_start: usize) -> Self::Mark;
  fn skip_leading(&mut self, mark: &mut Self::Mark, new_input_start: usize);
  fn materialize_buf(
    &mut self,
    mark: Self::Mark,
    line: &'a [u8],
    prefix_end: usize,
  ) -> &mut Vec<u8>;
  fn push_byte(&mut self, byte: u8);
  fn field_bytes(&self, mark: Self::Mark, line: &'a [u8], borrowed_end: usize) -> &[u8];
  fn finish_null(&mut self, mark: Self::Mark);
  fn finish_value(&mut self, mark: Self::Mark, line: &'a [u8], borrowed_end: usize);
}

struct BorrowFieldSink<'row, 'a> {
  out: &'row mut Vec<CopyField<'a>>,
  scratch: Option<Vec<u8>>,
}

impl<'row, 'a> BorrowFieldSink<'row, 'a> {
  fn new(out: &'row mut Vec<CopyField<'a>>) -> Self {
    Self { out, scratch: None }
  }
}

impl<'a> FieldSink<'a> for BorrowFieldSink<'_, 'a> {
  type Mark = usize;

  fn clear_row(&mut self) {
    self.out.clear();
    self.scratch = None;
  }

  fn begin_field(&mut self, input_start: usize) -> usize {
    self.scratch = None;
    input_start
  }

  fn skip_leading(&mut self, mark: &mut usize, new_input_start: usize) {
    *mark = new_input_start;
  }

  fn materialize_buf(&mut self, mark: usize, line: &'a [u8], prefix_end: usize) -> &mut Vec<u8> {
    self
      .scratch
      .get_or_insert_with(|| line[mark..prefix_end].to_vec())
  }

  fn push_byte(&mut self, byte: u8) {
    if let Some(buf) = self.scratch.as_mut() {
      buf.push(byte);
    }
  }

  fn field_bytes(&self, mark: usize, line: &'a [u8], borrowed_end: usize) -> &[u8] {
    self.scratch.as_deref().unwrap_or(&line[mark..borrowed_end])
  }

  fn finish_null(&mut self, _mark: usize) {
    self.scratch = None;
    self.out.push(None);
  }

  fn finish_value(&mut self, mark: usize, line: &'a [u8], borrowed_end: usize) {
    if let Some(buf) = self.scratch.take() {
      self.out.push(Some(Cow::Owned(buf)));
    } else {
      self
        .out
        .push(Some(Cow::Borrowed(&line[mark..borrowed_end])));
    }
  }
}

impl<'a> FieldSink<'a> for TextRowBuf {
  type Mark = usize;

  fn clear_row(&mut self) {
    self.clear();
  }

  fn begin_field(&mut self, _input_start: usize) -> usize {
    self.data.len()
  }

  fn skip_leading(&mut self, _mark: &mut usize, _new_input_start: usize) {}

  fn materialize_buf(&mut self, _mark: usize, _line: &'a [u8], _prefix_end: usize) -> &mut Vec<u8> {
    &mut self.data
  }

  fn push_byte(&mut self, byte: u8) {
    self.data.push(byte);
  }

  fn field_bytes(&self, mark: usize, _line: &'a [u8], _borrowed_end: usize) -> &[u8] {
    &self.data[mark..]
  }

  fn finish_null(&mut self, mark: usize) {
    self.data.truncate(mark);
    self.span_li.push(None);
  }

  fn finish_value(&mut self, mark: usize, _line: &'a [u8], _borrowed_end: usize) {
    self.span_li.push(Some((mark, self.data.len())));
  }
}

/// Incremental text and CSV `COPY` decoder backed by [`record_boundary::Scanner`].
#[derive(Debug, Clone)]
pub struct TextCopyDecoder {
  csv: bool,
  pub(crate) delimiter: u8,
  pub(crate) null_bytes: Vec<u8>,
  pub(crate) quote: u8,
  pub(crate) escape: u8,
  header: bool,
  pub(crate) force_null_col_li: Vec<u32>,
  pub(crate) force_not_null_col_li: Vec<u32>,
  scanner: Scanner,
  pos: usize,
  scan_pos: usize,
  header_done: bool,
  ended: bool,
}

impl TextCopyDecoder {
  /// Creates a streaming text or CSV decoder for `opt`.
  #[must_use]
  pub fn new(opt: TextCopyOpt<'_>) -> Self {
    let scanner = if opt.csv {
      Scanner::csv(opt.delimiter, opt.quote, opt.escape)
    } else {
      Scanner::text(b'\\')
    };
    Self {
      csv: opt.csv,
      delimiter: opt.delimiter,
      null_bytes: opt.null_bytes.to_vec(),
      quote: opt.quote,
      escape: opt.escape,
      header: opt.header,
      force_null_col_li: Vec::new(),
      force_not_null_col_li: Vec::new(),
      scanner,
      pos: 0,
      scan_pos: 0,
      header_done: false,
      ended: false,
    }
  }

  /// Marks zero-based column indices where quoted `NULL` strings still decode as `NULL` in CSV.
  #[must_use]
  pub fn with_force_null(mut self, col_idx_li: &[u32]) -> Self {
    self.force_null_col_li = build_sorted_cols(col_idx_li);
    self
  }

  /// Marks zero-based column indices where unquoted `NULL` strings decode as literal text in CSV.
  #[must_use]
  pub fn with_force_not_null(mut self, col_idx_li: &[u32]) -> Self {
    self.force_not_null_col_li = build_sorted_cols(col_idx_li);
    self
  }

  /// Returns a borrowed view of the active format options.
  #[must_use]
  pub fn opt(&self) -> TextCopyOpt<'_> {
    TextCopyOpt {
      csv: self.csv,
      delimiter: self.delimiter,
      null_bytes: &self.null_bytes,
      quote: self.quote,
      escape: self.escape,
      header: self.header,
    }
  }

  /// Returns `true` after a standalone `\.` end-of-data marker has been encountered in text mode.
  #[must_use]
  pub const fn ended(&self) -> bool {
    self.ended
  }

  /// Returns the number of consumed bytes from the start of the caller's buffer.
  #[must_use]
  pub const fn consumed(&self) -> usize {
    self.pos
  }

  /// Resets both the record start and incremental scan cursor after manual buffer compaction.
  ///
  /// The caller must drop `drained` bytes from the front of the same buffer previously
  /// scanned by this decoder and must not discard unconsumed bytes ahead of `consumed()`.
  pub fn reset_cursor(&mut self, drained: usize) {
    self.pos = self.pos.saturating_sub(drained);
    self.scan_pos = self.scan_pos.saturating_sub(drained);
  }

  /// Drains all consumed bytes from `buf` and shifts internal scan offsets accordingly.
  ///
  /// Returns the number of drained bytes. The caller must pass the same staging buffer
  /// previously fed to this decoder.
  pub fn drain_consumed(&mut self, buf: &mut Vec<u8>) -> usize {
    let drained = self.pos.min(buf.len());
    if drained > 0 {
      buf.drain(..drained);
      self.reset_cursor(drained);
    }
    drained
  }

  /// Decodes the next complete `\n`-terminated record into `out_field_li`.
  ///
  /// Plain fields borrow from `buf`; escaped or CR-normalized fields use owned vectors.
  /// Returns `Ok(false)` when no complete record is available yet or after `\.` ends the stream.
  pub fn next_record_into<'a>(
    &mut self,
    buf: &'a [u8],
    out_field_li: &mut Vec<CopyField<'a>>,
  ) -> Result<bool> {
    let mut sink = BorrowFieldSink::new(out_field_li);
    self.step_with(buf, false, &mut sink)
  }

  /// Decodes the next record at end-of-stream, accepting a final record without trailing `\n`.
  pub fn next_record_final_into<'a>(
    &mut self,
    buf: &'a [u8],
    out_field_li: &mut Vec<CopyField<'a>>,
  ) -> Result<bool> {
    let mut sink = BorrowFieldSink::new(out_field_li);
    self.step_with(buf, true, &mut sink)
  }

  /// Decodes the next complete `\n`-terminated record into `out`, reusing `out`'s buffers.
  pub fn next_record_buf_into(&mut self, buf: &[u8], out: &mut TextRowBuf) -> Result<bool> {
    self.step_with(buf, false, out)
  }

  /// Decodes the next record at end-of-stream into `out`, reusing `out`'s buffers.
  pub fn next_record_final_buf_into(&mut self, buf: &[u8], out: &mut TextRowBuf) -> Result<bool> {
    self.step_with(buf, true, out)
  }

  fn next_framed_body<'a>(&mut self, buf: &'a [u8], final_chunk: bool) -> Option<&'a [u8]> {
    if self.ended || self.pos >= buf.len() {
      return None;
    }
    let record_end = if self.scan_pos < buf.len() {
      if let Some(n) = self.scanner.feed(&buf[self.scan_pos..]) {
        let end = self.scan_pos.saturating_add(n);
        self.scan_pos = end;
        end
      } else {
        self.scan_pos = buf.len();
        if !final_chunk {
          return None;
        }
        self.scanner.reset();
        buf.len()
      }
    } else {
      if !final_chunk {
        return None;
      }
      self.scanner.reset();
      buf.len()
    };
    let record = &buf[self.pos..record_end];
    self.pos = record_end;
    let body = record.strip_suffix(b"\n").unwrap_or(record);
    if !self.csv && (body == b"\\." || body == b"\\.\r") {
      self.ended = true;
      return None;
    }
    Some(body)
  }

  fn step_with<'a, S: FieldSink<'a>>(
    &mut self,
    buf: &'a [u8],
    final_chunk: bool,
    sink: &mut S,
  ) -> Result<bool> {
    sink.clear_row();
    loop {
      let Some(body) = self.next_framed_body(buf, final_chunk) else {
        return Ok(false);
      };
      if self.header && !self.header_done {
        if self.csv {
          self.decode_csv_with(body, sink)?;
          sink.clear_row();
        }
        self.header_done = true;
        continue;
      }
      if self.csv {
        self.decode_csv_with(body, sink)?;
      } else {
        self.decode_text_with(body, sink)?;
      }
      return Ok(true);
    }
  }

  fn decode_text_with<'a, S: FieldSink<'a>>(&self, line: &'a [u8], sink: &mut S) -> Result<()> {
    let mut pos = 0_usize;
    let delimiter = self.delimiter;
    let can_fast_null = !self.null_bytes.is_empty() && !self.null_bytes.contains(&delimiter);
    loop {
      let field_start = pos;
      if can_fast_null
        && let Some(rest) = line.get(pos..)
        && rest.starts_with(&self.null_bytes)
      {
        let after = pos.saturating_add(self.null_bytes.len());
        match line.get(after) {
          None => {
            let mark = sink.begin_field(field_start);
            sink.finish_null(mark);
            break;
          }
          Some(&b) if b == delimiter => {
            let mark = sink.begin_field(field_start);
            sink.finish_null(mark);
            pos = after.saturating_add(1);
            continue;
          }
          _ => {}
        }
      }
      let mark = sink.begin_field(field_start);
      let field_end;
      let hit_delim;
      loop {
        let Some(&byte) = line.get(pos) else {
          field_end = pos;
          hit_delim = false;
          break;
        };
        if byte == delimiter {
          field_end = pos;
          pos = pos.saturating_add(1);
          hit_delim = true;
          break;
        }
        if byte == b'\r' {
          let _ = sink.materialize_buf(mark, line, pos);
          pos = pos.saturating_add(1);
          continue;
        }
        if byte == b'\\' {
          let esc_pos = pos;
          pos = pos.saturating_add(1);
          let buf = sink.materialize_buf(mark, line, esc_pos);
          pos = match decode_text_escape(line, pos, buf) {
            Ok(next_pos) => next_pos,
            Err(err) => {
              sink.clear_row();
              return Err(err);
            }
          };
          continue;
        }
        sink.push_byte(byte);
        pos = pos.saturating_add(1);
      }
      let raw_slice = &line[field_start..field_end];
      if text_raw_eq(raw_slice, &self.null_bytes) {
        sink.finish_null(mark);
      } else {
        sink.finish_value(mark, line, field_end);
      }
      if !hit_delim {
        break;
      }
    }
    Ok(())
  }
}

/// Decodes one backslash escape starting right after `b'\\'` and returns the new cursor.
fn decode_text_escape(line: &[u8], mut pos: usize, out: &mut Vec<u8>) -> Result<usize> {
  let Some(&next) = line.get(pos) else {
    out.push(b'\\');
    return Ok(pos);
  };
  pos = pos.saturating_add(1);
  match next {
    b'n' => out.push(b'\n'),
    b'r' => out.push(b'\r'),
    b't' => out.push(b'\t'),
    b'b' => out.push(8),
    b'f' => out.push(12),
    b'v' => out.push(11),
    b'\\' => out.push(b'\\'),
    b'x' => {
      let mut value = 0_u8;
      for _ in 0..2 {
        let Some(&raw) = line.get(pos) else {
          return Err(Error::InvalidEscape);
        };
        let Some(digit) = pg_bytea::hex_digit(raw) else {
          return Err(Error::InvalidEscape);
        };
        value = (value << 4) | digit;
        pos = pos.saturating_add(1);
      }
      out.push(value);
    }
    first @ b'0'..=b'7' => {
      let mut value = u16::from(first - b'0');
      let mut digit_cnt = 1_usize;
      while digit_cnt < 3 {
        let Some(&raw) = line.get(pos) else {
          break;
        };
        if !(b'0'..=b'7').contains(&raw) {
          break;
        }
        value = value * 8 + u16::from(raw - b'0');
        if value > 0xFF {
          return Err(Error::InvalidEscape);
        }
        pos = pos.saturating_add(1);
        digit_cnt += 1;
      }
      out.push(value as u8);
    }
    other => out.push(other),
  }
  Ok(pos)
}

/// Compares a raw text field to `null_bytes`, ignoring unescaped `\r` bytes.
fn text_raw_eq(raw: &[u8], null_bytes: &[u8]) -> bool {
  if raw.len() == null_bytes.len() {
    return raw == null_bytes;
  }
  if raw.len() < null_bytes.len() || !raw.contains(&b'\r') {
    return false;
  }
  raw
    .iter()
    .copied()
    .filter(|&byte| byte != b'\r')
    .eq(null_bytes.iter().copied())
}

fn build_sorted_cols(col_idx_li: &[u32]) -> Vec<u32> {
  if col_idx_li.is_empty() {
    return Vec::new();
  }
  let mut sorted = col_idx_li.to_vec();
  sorted.sort_unstable();
  sorted.dedup();
  sorted
}
