mod fsm;
mod header;

use std::{error::Error as StdError, fmt, mem, result};

use crate::{
  DEFAULT_MAX_HEADER_LINE_BYTE, DEFAULT_MAX_HEADER_TOTAL_BYTE, Error, Result, header::HeaderLineBuf,
};

/// Default total byte budget across all non-file text fields (`64 KiB`).
pub const DEFAULT_MAX_FORM_TEXT_BYTE: usize = 64 * 1024;

/// Default maximum number of parts accepted in a single multipart form stream.
pub const DEFAULT_MAX_FORM_PART_COUNT: usize = 1024;

/// Limits enforced by [`MultipartFormParser`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MultipartFormCfg {
  pub max_header_line_byte: usize,
  pub max_header_total_byte: usize,
  pub max_text_total_byte: usize,
  pub max_preamble_byte: usize,
  pub max_part_count: usize,
}

impl Default for MultipartFormCfg {
  fn default() -> Self {
    Self {
      max_header_line_byte: DEFAULT_MAX_HEADER_LINE_BYTE,
      max_header_total_byte: DEFAULT_MAX_HEADER_TOTAL_BYTE,
      max_text_total_byte: DEFAULT_MAX_FORM_TEXT_BYTE,
      max_preamble_byte: DEFAULT_MAX_HEADER_TOTAL_BYTE,
      max_part_count: DEFAULT_MAX_FORM_PART_COUNT,
    }
  }
}

/// Metadata emitted at the start of a file part (`Content-Disposition` with `filename`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FormFileMeta {
  pub name: String,
  pub file_name: String,
  pub content_type: Option<String>,
}

/// Incremental event yielded by [`MultipartFormParser::next_event`].
#[derive(Debug, PartialEq, Eq)]
pub enum FormEvent<'a> {
  /// Parser needs additional bytes from the stream.
  NeedMore,
  /// Completed non-file form field within `max_text_total_byte`.
  TextField { name: String, value: Vec<u8> },
  /// Opening of a file field before any payload slices are emitted.
  FileStart(FormFileMeta),
  /// Zero-copy or rollback-tail payload slice for the active file field.
  FileData(&'a [u8]),
  /// Closing boundary of the active file field.
  FileEnd,
  /// Closing `--boundary--` delimiter was reached.
  Finished,
}

/// Error returned by [`MultipartFormParser::feed`] and [`MultipartFormParser::finish`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MultipartFormErr<E> {
  Parse(Error),
  Sink(E),
}

impl<E: fmt::Display> fmt::Display for MultipartFormErr<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Parse(err) => err.fmt(f),
      Self::Sink(err) => write!(f, "multipart sink error: {err}"),
    }
  }
}

impl<E: StdError + 'static> StdError for MultipartFormErr<E> {
  fn source(&self) -> Option<&(dyn StdError + 'static)> {
    match self {
      Self::Parse(err) => Some(err),
      Self::Sink(err) => Some(err),
    }
  }
}

impl<E> From<Error> for MultipartFormErr<E> {
  fn from(err: Error) -> Self {
    Self::Parse(err)
  }
}

/// Synchronous sink driven by [`MultipartFormParser::feed`] and [`MultipartFormParser::finish`].
pub trait MultipartFormSink {
  type Error;

  /// Receives one completed non-file form field.
  fn on_text_field(&mut self, name: &str, value: &[u8]) -> result::Result<(), Self::Error>;

  /// Receives metadata for a newly opened file field.
  fn on_file_start(&mut self, meta: FormFileMeta) -> result::Result<(), Self::Error>;

  /// Receives one streamed payload slice belonging to the open file field.
  fn on_file_chunk(&mut self, chunk: &[u8]) -> result::Result<(), Self::Error>;

  /// Signals the closing boundary of the open file field.
  fn on_file_end(&mut self) -> result::Result<(), Self::Error>;
}

/// Extracts and validates the boundary token from a `Content-Type: multipart/form-data` header.
pub fn parse_multipart_form_boundary(content_type: &str) -> Result<String> {
  header::parse_http_content_type_boundary(content_type)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct BoundarySuffixState {
  pub(super) from_preamble: bool,
  pub(super) dash_pending: u8,
  pub(super) lws_len: usize,
  pub(super) pending_cr: bool,
}

impl BoundarySuffixState {
  pub(super) const fn new(from_preamble: bool) -> Self {
    Self {
      from_preamble,
      dash_pending: 0,
      lws_len: 0,
      pending_cr: false,
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FormState {
  Preamble {
    at_line_start: bool,
    pending_cr: bool,
  },
  BoundarySuffix(BoundarySuffixState),
  PartHeader,
  PartBody,
  Epilogue,
}

pub(super) enum ActivePart {
  Text { name: String },
  File,
}

pub(super) enum BodySlice {
  EmitBuf,
  Chunk { start: usize, end: usize },
  NeedMore,
  Continue,
}

/// No-IO single-pass streaming RFC 7578 `multipart/form-data` parser.
///
/// Non-file fields are accumulated against a strict total byte budget while
/// file fields stream directly from caller chunks without whole-file buffering.
pub struct MultipartFormParser {
  pub(super) cfg: MultipartFormCfg,
  /// Full middle delimiter bytes: `\r\n--<boundary>`.
  pub(super) delim: Vec<u8>,
  pub(super) state: FormState,
  pub(super) preamble_byte: usize,

  // Boundary prefix holdback and false-match rollback buffers.
  pub(super) tail: Vec<u8>,
  pub(super) suffix_buf: Vec<u8>,
  pub(super) emit_buf: Vec<u8>,

  // Part header state.
  pub(super) header_line: HeaderLineBuf,
  pub(super) cur_disposition: Option<String>,
  pub(super) cur_content_type: Option<String>,

  // Active part state and bounded text accumulation.
  pub(super) part_count: usize,
  pub(super) active_part: Option<ActivePart>,
  pub(super) text_buf: Vec<u8>,
  pub(super) text_total_byte: usize,
}

impl MultipartFormParser {
  /// Constructs a parser for an already extracted multipart `boundary`.
  pub fn new(boundary: &str, cfg: MultipartFormCfg) -> Result<Self> {
    header::validate_boundary(boundary)?;
    let mut delim = Vec::with_capacity(4 + boundary.len());
    delim.extend_from_slice(b"\r\n--");
    delim.extend_from_slice(boundary.as_bytes());
    Ok(Self {
      cfg,
      delim,
      state: FormState::Preamble {
        at_line_start: true,
        pending_cr: false,
      },
      preamble_byte: 0,
      tail: Vec::new(),
      suffix_buf: Vec::new(),
      emit_buf: Vec::new(),
      header_line: HeaderLineBuf::default(),
      cur_disposition: None,
      cur_content_type: None,
      part_count: 0,
      active_part: None,
      text_buf: Vec::new(),
      text_total_byte: 0,
    })
  }

  /// Constructs a parser directly from an HTTP `Content-Type` header value.
  pub fn from_content_type(content_type: &str, cfg: MultipartFormCfg) -> Result<Self> {
    let boundary = parse_multipart_form_boundary(content_type)?;
    Self::new(&boundary, cfg)
  }

  /// Returns `true` once the closing `--boundary--` delimiter has been consumed.
  #[must_use]
  pub const fn is_finished(&self) -> bool {
    matches!(self.state, FormState::Epilogue)
  }

  /// Feeds one input chunk synchronously into `sink`.
  pub fn feed<S: MultipartFormSink>(
    &mut self,
    chunk: &[u8],
    sink: &mut S,
  ) -> result::Result<(), MultipartFormErr<S::Error>> {
    let mut pos = 0usize;
    loop {
      match self
        .next_event(chunk, &mut pos)
        .map_err(MultipartFormErr::Parse)?
      {
        FormEvent::NeedMore | FormEvent::Finished => return Ok(()),
        FormEvent::TextField { name, value } => {
          sink
            .on_text_field(&name, &value)
            .map_err(MultipartFormErr::Sink)?;
        }
        FormEvent::FileStart(meta) => {
          sink.on_file_start(meta).map_err(MultipartFormErr::Sink)?;
        }
        FormEvent::FileData(data) => {
          if !data.is_empty() {
            sink.on_file_chunk(data).map_err(MultipartFormErr::Sink)?;
          }
        }
        FormEvent::FileEnd => {
          sink.on_file_end().map_err(MultipartFormErr::Sink)?;
        }
      }
    }
  }

  /// Finalizes the stream after all input chunks have been fed into [`Self::feed`].
  pub fn finish<S: MultipartFormSink>(
    mut self,
    sink: &mut S,
  ) -> result::Result<(), MultipartFormErr<S::Error>> {
    loop {
      match self.finish_events().map_err(MultipartFormErr::Parse)? {
        FormEvent::Finished => return Ok(()),
        FormEvent::TextField { name, value } => {
          sink
            .on_text_field(&name, &value)
            .map_err(MultipartFormErr::Sink)?;
        }
        FormEvent::FileEnd => {
          sink.on_file_end().map_err(MultipartFormErr::Sink)?;
        }
        _ => {
          return Err(MultipartFormErr::Parse(Error::MalformedMime(
            "unclosed multipart stream",
          )));
        }
      }
    }
  }

  /// Pulls the next event starting at `chunk[*pos..]` and advances `*pos`.
  pub fn next_event<'a>(&'a mut self, chunk: &'a [u8], pos: &mut usize) -> Result<FormEvent<'a>> {
    loop {
      match self.state {
        FormState::Epilogue => {
          *pos = chunk.len();
          return Ok(FormEvent::Finished);
        }
        FormState::Preamble {
          at_line_start,
          pending_cr,
        } => {
          if *pos >= chunk.len() {
            return Ok(FormEvent::NeedMore);
          }
          self.step_preamble(chunk, pos, at_line_start, pending_cr)?;
        }
        FormState::BoundarySuffix(suffix) => {
          if *pos >= chunk.len() {
            return Ok(FormEvent::NeedMore);
          }
          if let Some(ev) = self.step_boundary_suffix(chunk, pos, suffix)? {
            return Ok(ev);
          }
          if matches!(self.state, FormState::PartBody)
            && !self.emit_buf.is_empty()
            && let Some(BodySlice::EmitBuf) = self.flush_emit_buf_as_event()?
          {
            return Ok(FormEvent::FileData(&self.emit_buf));
          }
        }
        FormState::PartHeader => {
          if *pos >= chunk.len() {
            return Ok(FormEvent::NeedMore);
          }
          if let Some(ev) = self.step_part_header(chunk, pos)? {
            return Ok(ev);
          }
        }
        FormState::PartBody => {
          if *pos >= chunk.len() {
            return Ok(FormEvent::NeedMore);
          }
          match self.step_part_body(chunk, pos)? {
            BodySlice::EmitBuf => return Ok(FormEvent::FileData(&self.emit_buf)),
            BodySlice::Chunk { start, end } => {
              let Some(slice) = chunk.get(start..end) else {
                return Err(Error::MalformedMime("invalid multipart body slice"));
              };
              return Ok(FormEvent::FileData(slice));
            }
            BodySlice::NeedMore => return Ok(FormEvent::NeedMore),
            BodySlice::Continue => {}
          }
        }
      }
    }
  }

  /// Flushes end-of-stream state after the caller has fed the final input chunk.
  pub fn finish_events(&mut self) -> Result<FormEvent<'static>> {
    match self.state {
      FormState::Epilogue => Ok(FormEvent::Finished),
      FormState::BoundarySuffix(BoundarySuffixState {
        from_preamble: false,
        dash_pending: 2,
        pending_cr: false,
        ..
      }) => {
        self.suffix_buf.clear();
        self.state = FormState::Epilogue;
        if let Some(ev) = self.take_active_part_event() {
          return Ok(ev);
        }
        Ok(FormEvent::Finished)
      }
      _ => Err(Error::MalformedMime("unclosed multipart stream")),
    }
  }

  pub(super) fn take_active_part_event(&mut self) -> Option<FormEvent<'static>> {
    self.active_part.take().map(|part| match part {
      ActivePart::Text { name } => {
        let value = mem::take(&mut self.text_buf);
        self.text_total_byte = self.text_total_byte.saturating_add(value.len());
        FormEvent::TextField { name, value }
      }
      ActivePart::File => FormEvent::FileEnd,
    })
  }
}
