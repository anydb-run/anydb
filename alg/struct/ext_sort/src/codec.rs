//! CRC32C-framed record codec and incremental frame decoder.

use anydb_alg_base::{
  crc32c::crc32c,
  varint::{Error as VarintError, decode_var_u64 as decode_var_u64_raw, push_var_u64},
};

use crate::{SortEntry, SortError};

#[inline]
fn decode_var_u64(raw: &[u8]) -> Result<Option<(u64, usize)>, SortError> {
  match decode_var_u64_raw(raw) {
    Ok(value) => Ok(Some(value)),
    Err(VarintError::Eof) => Ok(None),
    Err(VarintError::NonCanonical | VarintError::Overflow) => Err(SortError::CorruptRecord),
  }
}

/// Appends one framed record
/// `varint(k_len) || varint(v_len) || key || value || crc32c_le`.
pub fn encode_record(key: &[u8], value: &[u8], out: &mut Vec<u8>) {
  let start = out.len();
  push_var_u64(out, key.len() as u64);
  push_var_u64(out, value.len() as u64);
  out.extend_from_slice(key);
  out.extend_from_slice(value);
  let crc = crc32c(&out[start..]);
  out.extend_from_slice(&crc.to_le_bytes());
}

/// Appends a sequence of framed key/value records to `out`.
pub fn encode_batch<'a>(
  entries: impl IntoIterator<Item = (&'a [u8], &'a [u8])>,
  out: &mut Vec<u8>,
) {
  for (key, value) in entries {
    encode_record(key, value, out);
  }
}

/// One step of incremental frame decoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeStep {
  /// A fully verified record.
  Record(SortEntry),
  /// More bytes must be fed before the next record can be decoded.
  NeedMore,
  /// The stream reached a clean frame boundary at EOF.
  End,
}

/// Incremental decoder accepting arbitrarily split record chunks.
///
/// The decoder keeps the read cursor at the start of the pending record until
/// its CRC32C trailer is verified, so a corrupted record is never consumed.
#[derive(Debug, Clone)]
pub struct FrameDecoder {
  buf: Vec<u8>,
  pos: usize,
  eof: bool,
}

impl Default for FrameDecoder {
  fn default() -> Self {
    Self::new()
  }
}

impl FrameDecoder {
  /// Creates an empty decoder.
  pub fn new() -> Self {
    Self {
      buf: Vec::new(),
      pos: 0,
      eof: false,
    }
  }

  /// Creates an empty decoder whose buffer starts with `capacity` bytes.
  pub fn with_capacity(capacity: usize) -> Self {
    Self {
      buf: Vec::with_capacity(capacity),
      pos: 0,
      eof: false,
    }
  }

  /// Feeds one arbitrary chunk of bytes, possibly splitting a record.
  pub fn feed(&mut self, chunk: &[u8]) {
    if self.pos > 0 {
      let remaining = self.buf.len().saturating_sub(self.pos);
      self.buf.copy_within(self.pos.., 0);
      self.buf.truncate(remaining);
      self.pos = 0;
    }
    self.buf.extend_from_slice(chunk);
  }

  /// Marks the end of input so truncated frames report corruption.
  pub fn mark_eof(&mut self) {
    self.eof = true;
  }

  /// Returns whether EOF has been marked.
  pub fn is_eof(&self) -> bool {
    self.eof
  }

  /// Returns whether unread bytes remain buffered.
  pub fn has_buffered(&self) -> bool {
    self.pos < self.buf.len()
  }

  fn decode_len(&self, cursor: usize) -> Result<Option<(usize, usize)>, SortError> {
    let Some(slice) = self.buf.get(cursor..) else {
      return Err(SortError::CorruptRecord);
    };
    match decode_var_u64(slice)? {
      Some((value, used)) => {
        let len = usize::try_from(value).map_err(|_| SortError::CorruptRecord)?;
        Ok(Some((len, cursor + used)))
      }
      None => {
        if self.eof {
          Err(SortError::CorruptRecord)
        } else {
          Ok(None)
        }
      }
    }
  }

  /// Decodes the next complete record from buffered bytes.
  pub fn next_record(&mut self) -> Result<DecodeStep, SortError> {
    if self.pos == self.buf.len() {
      self.buf.clear();
      self.pos = 0;
      return Ok(if self.eof {
        DecodeStep::End
      } else {
        DecodeStep::NeedMore
      });
    }
    if self.pos > self.buf.len() {
      return Err(SortError::CorruptRecord);
    }
    let Some((k_len, vlen_start)) = self.decode_len(self.pos)? else {
      return Ok(DecodeStep::NeedMore);
    };
    let Some((v_len, payload_start)) = self.decode_len(vlen_start)? else {
      return Ok(DecodeStep::NeedMore);
    };
    let key_end = payload_start
      .checked_add(k_len)
      .ok_or(SortError::CorruptRecord)?;
    let payload_end = key_end.checked_add(v_len).ok_or(SortError::CorruptRecord)?;
    let record_end = payload_end.checked_add(4).ok_or(SortError::CorruptRecord)?;
    if record_end > self.buf.len() {
      if self.eof {
        return Err(SortError::CorruptRecord);
      }
      return Ok(DecodeStep::NeedMore);
    }
    let Some(record_bytes) = self.buf.get(self.pos..payload_end) else {
      return Err(SortError::CorruptRecord);
    };
    let computed = crc32c(record_bytes);
    let Some(crc_bytes) = self.buf.get(payload_end..record_end) else {
      return Err(SortError::CorruptRecord);
    };
    let stored_bytes: [u8; 4] = crc_bytes.try_into().map_err(|_| SortError::CorruptRecord)?;
    if computed != u32::from_le_bytes(stored_bytes) {
      return Err(SortError::CorruptRecord);
    }
    let key = self
      .buf
      .get(payload_start..key_end)
      .ok_or(SortError::CorruptRecord)?
      .to_vec();
    let value = self
      .buf
      .get(key_end..payload_end)
      .ok_or(SortError::CorruptRecord)?
      .to_vec();
    self.pos = record_end;
    Ok(DecodeStep::Record((key, value)))
  }
}
