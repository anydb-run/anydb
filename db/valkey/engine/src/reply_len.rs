//! Reply frame length accounting, output-limit checks, and sink helpers.

use anydb_valkey_proto::{
  self as proto, Error as ProtoError, RespFrame, RespVersion, put_bulk, put_integer,
  put_reply_frame_limited,
};

use crate::{Failure, ReplySink, Result};

pub(crate) const OK_WIRE_LEN: usize = 5;

#[inline]
pub(crate) fn digits_len(mut value: u64) -> usize {
  let mut digits = 1;
  while value >= 10 {
    value /= 10;
    digits += 1;
  }
  digits
}

#[inline]
pub(crate) fn header_len(count: usize) -> usize {
  1_usize
    .saturating_add(digits_len(count as u64))
    .saturating_add(2)
}

#[inline]
pub(crate) fn bulk_len(body: usize) -> usize {
  header_len(body).saturating_add(body).saturating_add(2)
}

#[inline]
pub(crate) fn int_wire_len(value: i64) -> usize {
  1 + usize::from(value < 0) + digits_len(value.unsigned_abs()) + 2
}

#[inline]
pub(crate) fn opt_bulk_wire_len(value: Option<&[u8]>) -> Result<usize> {
  let Some(body) = value else {
    return Ok(5);
  };
  let head = 1_usize
    .checked_add(digits_len(body.len() as u64))
    .and_then(|n| n.checked_add(2))
    .ok_or(Failure::Protocol(ProtoError::Length))?;
  head
    .checked_add(body.len())
    .and_then(|n| n.checked_add(2))
    .ok_or(Failure::Protocol(ProtoError::Length))
}

#[inline]
pub(crate) fn put_integer_checked(sink: &mut ReplySink<'_>, value: i64) -> Result<()> {
  if !sink.fits(int_wire_len(value)) {
    return Err(Failure::Oversize);
  }
  put_integer(sink.out, value)?;
  Ok(())
}

#[inline]
pub(crate) fn put_bulk_checked(sink: &mut ReplySink<'_>, value: Option<&[u8]>) -> Result<()> {
  let len = opt_bulk_wire_len(value)?;
  if !sink.fits(len) {
    return Err(Failure::Oversize);
  }
  put_bulk(sink.out, value)?;
  Ok(())
}

impl ReplySink<'_> {
  #[inline]
  pub(crate) fn fits(&self, len: usize) -> bool {
    fits_output_limit(len, self.max_output)
  }

  pub(crate) fn put_frame(&mut self, frame: &RespFrame<'_>, version: RespVersion) -> Result<()> {
    if !put_reply_frame_limited(self.out, frame, version, self.max_output)? {
      return Err(Failure::Oversize);
    }
    Ok(())
  }

  pub(crate) fn put_error_frame(&mut self, text: &[u8]) -> proto::Result<bool> {
    let frame = RespFrame::Error(text);
    put_reply_frame_limited(self.out, &frame, RespVersion::Resp2, self.max_output)
  }
}

#[inline]
pub(crate) fn fits_output_limit(len: usize, max_output: usize) -> bool {
  len <= max_output
}
