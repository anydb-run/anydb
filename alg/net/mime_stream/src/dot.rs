use memchr::{memchr, memchr2};

use crate::{Error, Result};

/// SMTP RFC 5321 section 4.5.2 streaming dot-stuffing state machine.
///
/// Bare CR (`\r` not followed by `\n`) and bare LF (`\n` not preceded by `\r`)
/// are normalized to strict `\r\n` boundaries so outbound payloads never emit
/// smuggleable line endings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DotStuffer {
  at_line_start: bool,
  saw_cr: bool,
}

impl Default for DotStuffer {
  fn default() -> Self {
    Self::new()
  }
}

impl DotStuffer {
  pub const fn new() -> Self {
    Self {
      at_line_start: true,
      saw_cr: false,
    }
  }

  /// Stuff leading dots on each line and normalize any bare CR/LF to `\r\n`
  /// while appending wire bytes into `out`.
  pub fn push(&mut self, input: &[u8], out: &mut Vec<u8>) {
    let mut pos = 0usize;
    while pos < input.len() {
      if self.saw_cr {
        let b = input[pos];
        out.push(b'\n');
        self.saw_cr = false;
        self.at_line_start = true;
        if b == b'\n' {
          pos += 1;
        }
        continue;
      }

      if self.at_line_start {
        let b = input[pos];
        if b == b'.' {
          out.push(b'.');
          out.push(b'.');
          self.at_line_start = false;
          pos += 1;
          continue;
        }
        if b == b'\n' {
          out.extend_from_slice(b"\r\n");
          pos += 1;
          continue;
        }
        if b == b'\r' {
          out.push(b'\r');
          self.at_line_start = false;
          self.saw_cr = true;
          pos += 1;
          continue;
        }
        self.at_line_start = false;
      }

      if let Some(rel) = memchr2(b'\r', b'\n', &input[pos..]) {
        let hit = pos + rel;
        out.extend_from_slice(&input[pos..hit]);
        if input[hit] == b'\r' {
          out.push(b'\r');
          self.saw_cr = true;
        } else {
          out.extend_from_slice(b"\r\n");
          self.at_line_start = true;
        }
        pos = hit + 1;
      } else {
        out.extend_from_slice(&input[pos..]);
        break;
      }
    }
  }

  /// Append the SMTP end-of-data terminator ending with `\r\n.\r\n`.
  ///
  /// When the preceding bytes already ended with a newline, only `.\r\n` is
  /// appended so empty and CRLF-terminated payloads round-trip cleanly.
  pub fn finish(&mut self, out: &mut Vec<u8>) {
    if self.at_line_start {
      out.extend_from_slice(b".\r\n");
    } else if self.saw_cr {
      out.extend_from_slice(b"\n.\r\n");
    } else {
      out.extend_from_slice(b"\r\n.\r\n");
    }
    self.at_line_start = true;
    self.saw_cr = false;
  }
}

/// Step result returned by [`DotUnstuffer::push`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DotStep {
  /// More input is required before reaching the terminating dot line.
  NeedMore { consumed: usize },
  /// Terminating dot line reached; `consumed` is the byte count taken from
  /// the latest `input` slice.
  Done { consumed: usize },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UnstuffState {
  /// Only entered at byte 0 or immediately after a complete `\r\n`.
  LineStart,
  AfterDot,
  AfterDotCr,
  InLine,
  AfterCr,
  Done,
}

/// SMTP RFC 5321 section 4.5.2 streaming dot-unstuffing state machine.
///
/// Enforces strict `\r\n.\r\n` framing and rejects bare `\r` or bare `\n`
/// smuggling sequences (`.\n`, `\r.\r\n`, `\n.\r\n`, `\r\n.\n`, bare `\r`/`\n`
/// in body). When smuggling is detected, the machine latches `smuggle_detected`
/// and keeps draining input until a genuine `\r\n.\r\n` before returning
/// [`Error::InvalidDotStream`] so the SMTP session stays synchronized.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DotUnstuffer {
  state: UnstuffState,
  smuggle_detected: bool,
}

impl Default for DotUnstuffer {
  fn default() -> Self {
    Self::new()
  }
}

impl DotUnstuffer {
  pub const fn new() -> Self {
    Self {
      state: UnstuffState::LineStart,
      smuggle_detected: false,
    }
  }

  /// Returns `true` if a bare CR/LF or non-CRLF terminator anomaly has been seen.
  #[inline]
  pub const fn smuggle_detected(&self) -> bool {
    self.smuggle_detected
  }

  /// Remove dot-stuffing and stop immediately after the strict `\r\n.\r\n`
  /// terminator (or `.\r\n` for an empty payload).
  pub fn push(&mut self, input: &[u8], out: &mut Vec<u8>) -> Result<DotStep> {
    let mut pos = 0usize;
    while pos < input.len() {
      match self.state {
        UnstuffState::Done => {
          if self.smuggle_detected {
            return Err(Error::InvalidDotStream);
          }
          return Ok(DotStep::Done { consumed: pos });
        }
        UnstuffState::LineStart => {
          let b = input[pos];
          pos += 1;
          match b {
            b'.' => self.state = UnstuffState::AfterDot,
            b'\r' => {
              if !self.smuggle_detected {
                out.push(b'\r');
              }
              self.state = UnstuffState::AfterCr;
            }
            b'\n' => {
              // Bare LF at line start: latch smuggling without entering LineStart.
              self.smuggle_detected = true;
              self.state = UnstuffState::InLine;
            }
            _ => {
              if !self.smuggle_detected {
                out.push(b);
              }
              self.state = UnstuffState::InLine;
            }
          }
        }
        UnstuffState::AfterDot => {
          let b = input[pos];
          pos += 1;
          match b {
            b'\r' => self.state = UnstuffState::AfterDotCr,
            b'\n' => {
              // Bare LF after leading dot (`.\n` or `\r\n.\n`): reject smuggling
              // and keep draining until a legitimate `\r\n.\r\n`.
              self.smuggle_detected = true;
              self.state = UnstuffState::InLine;
            }
            _ => {
              // RFC 5321 section 4.5.2: drop the leading stuffed dot.
              if !self.smuggle_detected {
                out.push(b);
              }
              self.state = UnstuffState::InLine;
            }
          }
        }
        UnstuffState::AfterDotCr => {
          let b = input[pos];
          pos += 1;
          if b == b'\n' {
            self.state = UnstuffState::Done;
            if self.smuggle_detected {
              return Err(Error::InvalidDotStream);
            }
            return Ok(DotStep::Done { consumed: pos });
          }
          // Bare CR after dot (`.\rX`).
          self.smuggle_detected = true;
          self.state = if b == b'\r' {
            UnstuffState::AfterCr
          } else {
            UnstuffState::InLine
          };
        }
        UnstuffState::AfterCr => {
          let b = input[pos];
          pos += 1;
          if b == b'\n' {
            if !self.smuggle_detected {
              out.push(b'\n');
            }
            self.state = UnstuffState::LineStart;
          } else if b == b'\r' {
            // Bare CR followed by another CR.
            self.smuggle_detected = true;
          } else {
            // Bare CR followed by non-LF (such as `\r.\r\n`): consume byte into
            // InLine so it can never enter LineStart and terminate DATA.
            self.smuggle_detected = true;
            self.state = UnstuffState::InLine;
          }
        }
        UnstuffState::InLine => {
          if self.smuggle_detected {
            // Fast-skip until next `\r` so we still detect a valid `\r\n.\r\n` terminator.
            if let Some(rel) = memchr(b'\r', &input[pos..]) {
              self.state = UnstuffState::AfterCr;
              pos += rel + 1;
            } else {
              pos = input.len();
            }
          } else if let Some(rel) = memchr2(b'\r', b'\n', &input[pos..]) {
            let hit = pos + rel;
            if input[hit] == b'\r' {
              out.extend_from_slice(&input[pos..=hit]);
              self.state = UnstuffState::AfterCr;
            } else {
              // Bare LF in line body: latch smuggling without entering LineStart.
              self.smuggle_detected = true;
              self.state = UnstuffState::InLine;
            }
            pos = hit + 1;
          } else {
            out.extend_from_slice(&input[pos..]);
            pos = input.len();
          }
        }
      }
    }

    if self.state == UnstuffState::Done {
      if self.smuggle_detected {
        Err(Error::InvalidDotStream)
      } else {
        Ok(DotStep::Done { consumed: pos })
      }
    } else {
      Ok(DotStep::NeedMore { consumed: pos })
    }
  }
}
