//! Find LF-terminated records across arbitrary byte chunks, without buffering.
//! Framing is independent of field decoding, validation and end-of-input policy.
#![no_std]
#![forbid(unsafe_code)]

use core::iter::from_fn;

use memchr::{memchr, memchr2};

#[derive(Clone, Copy, Debug)]
enum Mode {
  Text,
  Csv { delimiter: u8, quote: u8 },
}

#[derive(Clone, Copy, Debug, Default)]
enum Phase {
  #[default]
  Start,
  Plain,
  Quoted,
  Escape,
  Pending,
}

/// A reusable byte scanner. Each input byte must be fed only once.
#[derive(Clone, Debug)]
pub struct Scanner {
  mode: Mode,
  escape: u8,
  phase: Phase,
}

impl Scanner {
  /// Text mode skips the byte following each escape byte, including a newline.
  pub const fn text(escape: u8) -> Self {
    Self {
      mode: Mode::Text,
      escape,
      phase: Phase::Start,
    }
  }

  /// In CSV mode a quote opens only at field start. A doubled quote is an
  /// escape if quote and escape are equal. CR is ignored outside quoted fields.
  pub const fn csv(delimiter: u8, quote: u8, escape: u8) -> Self {
    Self {
      mode: Mode::Csv { delimiter, quote },
      escape,
      phase: Phase::Start,
    }
  }

  /// Forget partial input while retaining the dialect.
  #[inline]
  pub fn reset(&mut self) {
    self.phase = Phase::Start;
  }

  /// Consume up to the first unescaped, unquoted LF. The returned length
  /// includes LF and is relative to this chunk. On success the scanner resets.
  /// On None the whole chunk was consumed and the next call continues the record.
  #[inline]
  pub fn feed(&mut self, chunk: &[u8]) -> Option<usize> {
    if chunk.is_empty() {
      return None;
    }
    let end = match self.mode {
      Mode::Text => self.text_end(chunk),
      Mode::Csv { delimiter, quote } => self.csv_end(chunk, delimiter, quote),
    }?;
    self.reset();
    Some(end)
  }

  /// Split a complete buffer into borrowed records, including line endings.
  /// Yield an unterminated final fragment unchanged. No field validation is done.
  pub fn split(mut self, mut raw: &[u8]) -> impl Iterator<Item = &[u8]> {
    from_fn(move || {
      if raw.is_empty() {
        return None;
      }
      let len = self.feed(raw).unwrap_or(raw.len());
      let (record, rest) = raw.split_at(len);
      raw = rest;
      Some(record)
    })
  }

  fn text_end(&mut self, chunk: &[u8]) -> Option<usize> {
    let mut pos = usize::from(matches!(self.phase, Phase::Escape));
    self.phase = Phase::Start;
    loop {
      pos += memchr2(b'\n', self.escape, &chunk[pos..])?;
      if chunk[pos] == b'\n' {
        return Some(pos + 1);
      }
      if pos + 1 == chunk.len() {
        self.phase = Phase::Escape;
        return None;
      }
      pos += 2;
    }
  }

  #[inline]
  fn csv_end(&mut self, chunk: &[u8], delimiter: u8, quote: u8) -> Option<usize> {
    let mut pos = 0;
    while pos < chunk.len() {
      match self.phase {
        Phase::Start | Phase::Plain => {
          // Skip entire unquoted runs, regardless of the number of columns.
          let run = &chunk[pos..];
          let stop = memchr2(b'\n', quote, run).unwrap_or(run.len());
          pos += stop;
          if quote != b'\n' && chunk.get(pos) == Some(&b'\n') {
            return Some(pos + 1);
          }
          // Outside quotes, CR does not change the field-start state.
          let start = run[..stop]
            .iter()
            .rev()
            .find(|&&b| b != b'\r' || b == delimiter)
            .map_or(matches!(self.phase, Phase::Start), |&b| b == delimiter);
          if pos == chunk.len() {
            self.phase = if start { Phase::Start } else { Phase::Plain };
            return None;
          }
          self.phase = if start {
            Phase::Quoted
          } else if quote == b'\n' {
            return Some(pos + 1);
          } else if delimiter == quote {
            Phase::Start
          } else {
            Phase::Plain
          };
          pos += 1;
        }
        Phase::Quoted => {
          if self.escape == quote {
            pos += match &chunk[pos..] {
              [a, ..] if *a == quote => 1,
              [_, b, ..] if *b == quote => 2,
              rest => memchr(quote, rest)? + 1,
            };
            self.phase = Phase::Pending;
          } else {
            pos += memchr2(quote, self.escape, &chunk[pos..])?;
            self.phase = if chunk[pos] == quote {
              Phase::Plain
            } else {
              Phase::Escape
            };
            pos += 1;
          }
        }
        Phase::Escape => {
          self.phase = Phase::Quoted;
          pos += 1;
        }
        Phase::Pending => {
          if chunk[pos] == quote {
            self.phase = Phase::Quoted;
            pos += 1;
          } else {
            self.phase = Phase::Plain;
          }
        }
      }
    }
    None
  }
}
