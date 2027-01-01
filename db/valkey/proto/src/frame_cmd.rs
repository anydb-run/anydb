//! Incremental zero-allocation RESP multibulk command parser.

use crate::{
  INLINE_MAX_BYTES,
  command::CmdArgLi,
  error::{Error, Result},
  frame::{CRLF, MAX_AGGREGATE_LEN, MAX_BULK_LEN, parse_i64},
  inline::CmdArg,
};

const INLINE_STACK_SPANS: usize = 8;

/// Persistent incremental parse state for one in-flight RESP multibulk command.
///
/// All offsets are relative to the start of the incomplete command frame, so
/// unconsumed bytes may be compacted to index `0` across reads without
/// invalidating saved argument spans or the resume offset.
#[derive(Debug, Clone, Default)]
pub struct RespCmdCursor {
  pos: usize,
  remaining: Option<usize>,
  bulk_len: Option<usize>,
  spans: Vec<(usize, usize)>,
}

impl RespCmdCursor {
  /// Creates an idle cursor.
  #[inline]
  #[must_use]
  pub const fn new() -> Self {
    Self {
      pos: 0,
      remaining: None,
      bulk_len: None,
      spans: Vec::new(),
    }
  }

  /// Resets the cursor for the next command while retaining span capacity.
  #[inline]
  pub fn reset(&mut self) {
    self.pos = 0;
    self.remaining = None;
    self.bulk_len = None;
    self.spans.clear();
  }

  /// Remaining aggregate elements awaiting completion, if header was parsed.
  #[inline]
  #[must_use]
  pub const fn remaining(&self) -> Option<usize> {
    self.remaining
  }

  /// Expected bulk payload length for the in-flight element, if known.
  #[inline]
  #[must_use]
  pub const fn bulk_len(&self) -> Option<usize> {
    self.bulk_len
  }

  /// Byte offset from the incomplete frame start where scanning will resume.
  #[inline]
  #[must_use]
  pub const fn offset(&self) -> usize {
    self.pos
  }
}

#[inline]
fn find_crlf(raw: &[u8]) -> Option<usize> {
  let limit = raw.len().min(INLINE_MAX_BYTES + CRLF.len());
  raw[..limit].windows(CRLF.len()).position(|win| win == CRLF)
}

fn parse_len_bytes(line: &[u8], limit: usize) -> Result<Option<usize>> {
  let raw = parse_i64(line)?;
  match raw {
    -1 => Ok(None),
    raw if raw < -1 => Err(Error::Length),
    raw => {
      let val = usize::try_from(raw).map_err(|_| Error::Length)?;
      if val > limit {
        return Err(Error::Length);
      }
      Ok(Some(val))
    }
  }
}

fn collect_remaining_spans(
  rest: &[u8],
  mut pos: usize,
  count: usize,
  spans: &mut Vec<(usize, usize)>,
) {
  for _ in 0..count {
    let Some(&tag) = rest.get(pos) else {
      break;
    };
    let Some(rel_end) = rest.get(pos + 1..).and_then(find_crlf) else {
      break;
    };
    if tag == b'+' {
      let arg_start = pos + 1;
      let arg_end = arg_start + rel_end;
      spans.push((arg_start, arg_end));
      pos = arg_end + CRLF.len();
    } else if tag == b'$' {
      let line = &rest[pos + 1..pos + 1 + rel_end];
      let Ok(Some(len)) = parse_len_bytes(line, MAX_BULK_LEN) else {
        break;
      };
      let arg_start = pos + 1 + rel_end + CRLF.len();
      let Some(arg_end) = arg_start.checked_add(len) else {
        break;
      };
      spans.push((arg_start, arg_end));
      pos = arg_end + CRLF.len();
    } else {
      break;
    }
  }
}

struct PendingState {
  pos: usize,
  remaining: usize,
  bulk_len: Option<usize>,
  stack_spans: [(usize, usize); INLINE_STACK_SPANS],
  stack_cnt: usize,
}

fn save_incomplete(
  rest: &[u8],
  cursor: &mut RespCmdCursor,
  out: &mut CmdArgLi<'_>,
  resuming: bool,
  state: &PendingState,
) {
  cursor.pos = state.pos;
  cursor.remaining = Some(state.remaining);
  cursor.bulk_len = state.bulk_len;
  if !resuming {
    cursor.spans.clear();
    let completed = out.len();
    let take_stack = completed.min(state.stack_cnt);
    cursor
      .spans
      .extend_from_slice(&state.stack_spans[..take_stack]);
    if completed > take_stack && take_stack == INLINE_STACK_SPANS {
      let resume_pos = state.stack_spans[INLINE_STACK_SPANS - 1].1 + CRLF.len();
      collect_remaining_spans(
        rest,
        resume_pos,
        completed - INLINE_STACK_SPANS,
        &mut cursor.spans,
      );
    }
    out.clear();
  }
}

/// Parses one RESP command array starting at `rest[0]` into `out`, persisting
/// incremental progress in `cursor` when `rest` ends mid-frame.
pub(crate) fn parse_resp_cmd<'a>(
  rest: &'a [u8],
  cursor: &mut RespCmdCursor,
  out: &mut CmdArgLi<'a>,
) -> Result<usize> {
  let resuming = cursor.remaining.is_some();
  let (mut pos, mut remaining, mut bulk_len) = match cursor.remaining {
    Some(rem) => (cursor.pos, rem, cursor.bulk_len),
    None => {
      let Some(&first) = rest.first() else {
        return Err(Error::Incomplete);
      };
      if first != b'*' {
        return match first {
          b'+' | b'-' | b':' | b'$' | b'%' | b'~' | b'#' | b',' | b'_' | b'(' | b'=' | b'!'
          | b'|' | b'>' => Err(Error::Command),
          other => Err(Error::TypeByte(other)),
        };
      }
      let after_tag = &rest[1..];
      let Some(rel_end) = find_crlf(after_tag) else {
        let pending = after_tag.len() - usize::from(after_tag.last() == Some(&b'\r'));
        if pending > INLINE_MAX_BYTES {
          out.clear();
          cursor.reset();
          return Err(Error::Length);
        }
        return Err(Error::Incomplete);
      };
      let Some(cnt) = parse_len_bytes(&rest[1..1 + rel_end], MAX_AGGREGATE_LEN)? else {
        return Err(Error::Command);
      };
      let header_end = 1 + rel_end + CRLF.len();
      if cnt == 0 {
        out.clear();
        cursor.reset();
        return Ok(header_end);
      }
      out.prepare_slots(cnt);
      (header_end, cnt, None)
    }
  };

  let mut stack_spans = [(0_usize, 0_usize); INLINE_STACK_SPANS];
  let mut stack_cnt = 0_usize;

  while remaining > 0 {
    if let Some(len) = bulk_len {
      let Some(need) = len.checked_add(CRLF.len()) else {
        out.clear();
        cursor.reset();
        return Err(Error::Length);
      };
      let tail = rest.get(pos..).unwrap_or(&[]);
      if tail.len() < need {
        save_incomplete(
          rest,
          cursor,
          out,
          resuming,
          &PendingState {
            pos,
            remaining,
            bulk_len: Some(len),
            stack_spans,
            stack_cnt,
          },
        );
        return Err(Error::Incomplete);
      }
      if &tail[len..need] != CRLF {
        out.clear();
        cursor.reset();
        return Err(Error::Length);
      }
      let arg_start = pos;
      let arg_end = pos + len;
      pos += need;
      bulk_len = None;
      remaining -= 1;
      if resuming {
        cursor.spans.push((arg_start, arg_end));
      } else {
        out.push(CmdArg::Borrowed(&rest[arg_start..arg_end]));
        if stack_cnt < stack_spans.len() {
          stack_spans[stack_cnt] = (arg_start, arg_end);
          stack_cnt += 1;
        }
      }
      continue;
    }

    let Some(&tag) = rest.get(pos) else {
      save_incomplete(
        rest,
        cursor,
        out,
        resuming,
        &PendingState {
          pos,
          remaining,
          bulk_len: None,
          stack_spans,
          stack_cnt,
        },
      );
      return Err(Error::Incomplete);
    };

    match tag {
      b'$' => {
        let after_tag = rest.get(pos + 1..).unwrap_or(&[]);
        let Some(rel_end) = find_crlf(after_tag) else {
          let pending = after_tag.len() - usize::from(after_tag.last() == Some(&b'\r'));
          if pending > INLINE_MAX_BYTES {
            out.clear();
            cursor.reset();
            return Err(Error::Length);
          }
          save_incomplete(
            rest,
            cursor,
            out,
            resuming,
            &PendingState {
              pos,
              remaining,
              bulk_len: None,
              stack_spans,
              stack_cnt,
            },
          );
          return Err(Error::Incomplete);
        };
        let len_res = parse_len_bytes(&after_tag[..rel_end], MAX_BULK_LEN);
        let len = match len_res {
          Ok(Some(len)) => len,
          Ok(None) => {
            out.clear();
            cursor.reset();
            return Err(Error::Command);
          }
          Err(err) => {
            out.clear();
            cursor.reset();
            return Err(err);
          }
        };
        pos += 1 + rel_end + CRLF.len();
        bulk_len = Some(len);
      }
      b'+' => {
        let after_tag = rest.get(pos + 1..).unwrap_or(&[]);
        let Some(rel_end) = find_crlf(after_tag) else {
          let pending = after_tag.len() - usize::from(after_tag.last() == Some(&b'\r'));
          if pending > INLINE_MAX_BYTES {
            out.clear();
            cursor.reset();
            return Err(Error::Length);
          }
          save_incomplete(
            rest,
            cursor,
            out,
            resuming,
            &PendingState {
              pos,
              remaining,
              bulk_len: None,
              stack_spans,
              stack_cnt,
            },
          );
          return Err(Error::Incomplete);
        };
        if rel_end > INLINE_MAX_BYTES {
          out.clear();
          cursor.reset();
          return Err(Error::Length);
        }
        let arg_start = pos + 1;
        let arg_end = arg_start + rel_end;
        pos = arg_end + CRLF.len();
        remaining -= 1;
        if resuming {
          cursor.spans.push((arg_start, arg_end));
        } else {
          out.push(CmdArg::Borrowed(&rest[arg_start..arg_end]));
          if stack_cnt < stack_spans.len() {
            stack_spans[stack_cnt] = (arg_start, arg_end);
            stack_cnt += 1;
          }
        }
      }
      b'-' | b':' | b'*' | b'%' | b'~' | b'#' | b',' | b'_' | b'(' | b'=' | b'!' | b'|' | b'>' => {
        out.clear();
        cursor.reset();
        return Err(Error::Command);
      }
      other => {
        out.clear();
        cursor.reset();
        return Err(Error::TypeByte(other));
      }
    }
  }

  if resuming {
    out.prepare_slots(cursor.spans.len());
    for &(start, end) in &cursor.spans {
      out.push(CmdArg::Borrowed(&rest[start..end]));
    }
  }
  cursor.reset();
  Ok(pos)
}
