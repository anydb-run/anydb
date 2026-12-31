//! Reply frame length accounting, output-limit checks, and sink helpers.

use anydb_valkey_proto::{
  self as proto, Error, RespFrame, RespMap, RespVersion, put_error, put_reply_frame,
};
use hio_buf::LocalBufMut;

use crate::{Failure, ReplySink, Result};

fn add_len(left: usize, right: usize) -> proto::Result<usize> {
  left.checked_add(right).ok_or(Error::Length)
}

fn digits_len(mut value: u64) -> usize {
  let mut digits = 1;
  while value >= 10 {
    value /= 10;
    digits += 1;
  }
  digits
}

fn header_len(count: usize) -> proto::Result<usize> {
  let head = add_len(1, digits_len(count as u64))?;
  add_len(head, 2)
}

fn bulk_len(body: usize) -> proto::Result<usize> {
  let head = header_len(body)?;
  add_len(add_len(head, body)?, 2)
}

fn item_seq_len(
  items: &[RespFrame<'_>],
  version: RespVersion,
  depth: usize,
) -> proto::Result<usize> {
  let mut total = 0;
  for item in items {
    total = add_len(total, frame_len(item, version, depth)?)?;
  }
  Ok(total)
}

fn pair_seq_len(pairs: &RespMap<'_>, version: RespVersion, depth: usize) -> proto::Result<usize> {
  let mut total = 0;
  for (key, value) in pairs {
    total = add_len(total, frame_len(key, version, depth)?)?;
    total = add_len(total, frame_len(value, version, depth)?)?;
  }
  Ok(total)
}

fn frame_len(frame: &RespFrame<'_>, version: RespVersion, depth: usize) -> proto::Result<usize> {
  if depth > proto::MAX_DEPTH {
    return Err(Error::Depth);
  }
  match frame {
    RespFrame::Simple(raw) | RespFrame::Error(raw) => {
      if raw.iter().any(|&byte| byte == b'\r' || byte == b'\n') {
        return Err(Error::Newline);
      }
      Ok(raw.len() + 3)
    }
    RespFrame::Integer(value) => {
      let digits = digits_len(value.unsigned_abs());
      let sign = if *value < 0 { 1 } else { 0 };
      Ok(1 + sign + digits + 2)
    }
    RespFrame::Bulk(raw) => match raw {
      Some(body) => bulk_len(body.len()),
      None => Ok(5),
    },
    RespFrame::Null => Ok(if version == RespVersion::Resp3 { 3 } else { 5 }),
    RespFrame::Bool(_) => Ok(4),
    RespFrame::Double(value) => {
      let mut scratch = LocalBufMut::new();
      proto::put_double(&mut scratch, version, *value)?;
      Ok(scratch.len())
    }
    RespFrame::BigNumber(raw) => {
      if raw.iter().any(|&byte| byte == b'\r' || byte == b'\n') {
        return Err(Error::Newline);
      }
      if version == RespVersion::Resp3 {
        Ok(raw.len() + 3)
      } else {
        bulk_len(raw.len())
      }
    }
    RespFrame::Verbatim(raw) => {
      if raw.len() < 4 || raw[3] != b':' {
        return Err(Error::Length);
      }
      if version == RespVersion::Resp3 {
        let head = add_len(1, digits_len(raw.len() as u64))?;
        let head = add_len(head, 2)?;
        add_len(add_len(head, raw.len())?, 2)
      } else {
        bulk_len(raw.len() - 4)
      }
    }
    RespFrame::BlobError(raw) => {
      if version == RespVersion::Resp3 {
        let head = add_len(1, digits_len(raw.len() as u64))?;
        let head = add_len(head, 2)?;
        add_len(add_len(head, raw.len())?, 2)
      } else {
        Ok(raw.len() + 3)
      }
    }
    RespFrame::Array(None) => Ok(5),
    RespFrame::Array(Some(items)) => {
      let head = header_len(items.len())?;
      add_len(head, item_seq_len(items, version, depth + 1)?)
    }
    RespFrame::Set(None) => Ok(5),
    RespFrame::Set(Some(items)) => {
      let head = header_len(items.len())?;
      add_len(head, item_seq_len(items, version, depth + 1)?)
    }
    RespFrame::Map(None) => Ok(5),
    RespFrame::Map(Some(pairs)) => {
      let count = if version == RespVersion::Resp2 {
        pairs.len().checked_mul(2).ok_or(Error::Length)?
      } else {
        pairs.len()
      };
      let head = header_len(count)?;
      add_len(head, pair_seq_len(pairs, version, depth + 1)?)
    }
    RespFrame::Push(items) => {
      let head = header_len(items.len())?;
      add_len(head, item_seq_len(items, version, depth + 1)?)
    }
    RespFrame::Attribute(pairs) => {
      if version == RespVersion::Resp3 {
        let head = header_len(pairs.len())?;
        add_len(head, pair_seq_len(pairs, version, depth + 1)?)
      } else {
        Ok(0)
      }
    }
  }
}

impl ReplySink<'_> {
  pub(crate) fn fits(&self, len: usize) -> bool {
    fits_output_limit(len, self.max_output)
  }

  pub(crate) fn check_frame(&self, frame: &RespFrame<'_>, version: RespVersion) -> Result<()> {
    let len = frame_len(frame, version, 0)?;
    if !self.fits(len) {
      return Err(Failure::Oversize);
    }
    Ok(())
  }

  pub(crate) fn put_frame(&mut self, frame: &RespFrame<'_>, version: RespVersion) -> Result<()> {
    self.check_frame(frame, version)?;
    put_reply_frame(self.out, frame, version)?;
    Ok(())
  }

  pub(crate) fn put_error_frame(&mut self, text: &[u8]) -> proto::Result<bool> {
    let frame = RespFrame::Error(text);
    let len = frame_len(&frame, RespVersion::Resp2, 0)?;
    if !self.fits(len) {
      return Ok(false);
    }
    put_error(self.out, text)?;
    Ok(true)
  }
}

pub(crate) fn fits_output_limit(len: usize, max_output: usize) -> bool {
  len <= max_output
}
