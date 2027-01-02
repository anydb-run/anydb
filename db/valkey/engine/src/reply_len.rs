//! Reply frame length accounting, output-limit checks, and sink helpers.

use anydb_valkey_proto::{self as proto, RespFrame, RespVersion, put_reply_frame_limited};

use crate::{Failure, ReplySink, Result};

pub(crate) fn digits_len(mut value: u64) -> usize {
  let mut digits = 1;
  while value >= 10 {
    value /= 10;
    digits += 1;
  }
  digits
}

pub(crate) fn header_len(count: usize) -> usize {
  1_usize
    .saturating_add(digits_len(count as u64))
    .saturating_add(2)
}

pub(crate) fn bulk_len(body: usize) -> usize {
  header_len(body).saturating_add(body).saturating_add(2)
}

impl ReplySink<'_> {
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

pub(crate) fn fits_output_limit(len: usize, max_output: usize) -> bool {
  len <= max_output
}
