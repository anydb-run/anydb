//! Ordered prefix-delta block builder.

use alloc::vec::Vec;
use core::cmp::Ordering;

use anydb_alg_base::varint::{push_var_u32, varint_len_u32};
use eliasfano::EliasFano;

use crate::{
  DEFAULT_RESTART_INTERVAL, FLAG_U16_RESTARTS, FOOTER_LEN, MAGIC, VERSION, error::Error,
  simd::common_prefix_len,
};

/// Builds a deterministic restart-point prefix-delta block from sorted key-value pairs.
#[derive(Debug, Clone)]
pub struct BlockBuilder {
  restart_interval: u16,
  data: Vec<u8>,
  restart_li: Vec<u32>,
  prev_key: Vec<u8>,
  entry_n: u32,
}

impl Default for BlockBuilder {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl BlockBuilder {
  /// Creates a builder with [`DEFAULT_RESTART_INTERVAL`].
  #[inline]
  pub fn new() -> Self {
    Self::with_restart_interval(DEFAULT_RESTART_INTERVAL)
  }

  /// Creates a builder with the given restart interval, clamping `0` to `1`.
  #[inline]
  pub fn with_restart_interval(restart_interval: u16) -> Self {
    Self {
      restart_interval: restart_interval.max(1),
      data: Vec::new(),
      restart_li: Vec::new(),
      prev_key: Vec::new(),
      entry_n: 0,
    }
  }

  /// Returns the number of entries pushed so far.
  #[inline]
  pub fn len(&self) -> usize {
    self.entry_n as usize
  }

  /// Returns `true` if no entries have been pushed.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.entry_n == 0
  }

  /// Returns the accumulated encoded entry-data byte length (`data.len()`).
  #[inline]
  pub fn data_len(&self) -> usize {
    self.data.len()
  }

  /// Returns the number of restart offsets recorded so far.
  #[inline]
  pub fn restart_count(&self) -> usize {
    self.restart_li.len()
  }

  /// Returns an accurate estimate of the serialized block byte size.
  #[inline]
  pub fn estimated_size(&self) -> usize {
    let restart_bytes = if self.data.len() <= u16::MAX as usize {
      self.restart_li.len().saturating_mul(2)
    } else {
      // Rough fallback only for jumbo >64 KiB blocks.
      self.restart_li.len().saturating_mul(4)
    };
    self
      .data
      .len()
      .saturating_add(restart_bytes)
      .saturating_add(FOOTER_LEN)
  }

  /// Appends a key-value pair; `key` must be strictly greater than the previous key.
  #[inline]
  pub fn push(&mut self, key: &[u8], val: &[u8]) -> Result<(), Error> {
    self.push_with_cmp(key, val, Ord::cmp)
  }

  /// Appends a key-value pair validated under custom total ordering `cmp`.
  ///
  /// Prefix delta compression still encodes the raw common prefix length with the
  /// previous key, while strict monotonic ordering is checked with `cmp`.
  pub fn push_with_cmp<F>(&mut self, key: &[u8], val: &[u8], mut cmp: F) -> Result<(), Error>
  where
    F: FnMut(&[u8], &[u8]) -> Ordering,
  {
    if self.entry_n > 0 && cmp(key, self.prev_key.as_slice()) != Ordering::Greater {
      return Err(Error::NotSorted);
    }
    if self.entry_n == u32::MAX {
      return Err(Error::InvalidLayout);
    }

    let is_restart = (self.entry_n as usize).is_multiple_of(self.restart_interval as usize);
    let shared_len = if is_restart {
      0
    } else {
      common_prefix_len(&self.prev_key, key)
    };
    let suffix = &key[shared_len..];

    let shared_u32 = u32::try_from(shared_len).map_err(|_| Error::InvalidLayout)?;
    let suffix_u32 = u32::try_from(suffix.len()).map_err(|_| Error::InvalidLayout)?;
    let val_u32 = u32::try_from(val.len()).map_err(|_| Error::InvalidLayout)?;

    let added = varint_len_u32(shared_u32)
      .checked_add(varint_len_u32(suffix_u32))
      .and_then(|n| n.checked_add(varint_len_u32(val_u32)))
      .and_then(|n| n.checked_add(suffix.len()))
      .and_then(|n| n.checked_add(val.len()))
      .ok_or(Error::InvalidLayout)?;

    let new_data_len = self
      .data
      .len()
      .checked_add(added)
      .ok_or(Error::InvalidLayout)?;
    if u32::try_from(new_data_len).is_err() {
      return Err(Error::InvalidLayout);
    }

    if is_restart {
      self.restart_li.push(self.data.len() as u32);
    }

    self.data.reserve(added);
    push_var_u32(&mut self.data, shared_u32);
    push_var_u32(&mut self.data, suffix_u32);
    push_var_u32(&mut self.data, val_u32);
    self.data.extend_from_slice(suffix);
    self.data.extend_from_slice(val);

    self.prev_key.truncate(shared_len);
    self.prev_key.extend_from_slice(suffix);
    self.entry_n += 1;
    Ok(())
  }

  /// Finalizes the block and appends its wire representation to `out`.
  pub fn finish_into(self, out: &mut Vec<u8>) -> Result<(), Error> {
    let (restart_len, flags) = if self.data.len() <= u16::MAX as usize {
      let r_len = self.restart_li.len() * 2;
      out.reserve(self.data.len() + r_len + FOOTER_LEN);
      out.extend_from_slice(&self.data);
      for &off in &self.restart_li {
        out.extend_from_slice(&(off as u16).to_le_bytes());
      }
      (r_len, FLAG_U16_RESTARTS)
    } else {
      let ef = EliasFano::from_sorted_u32(&self.restart_li).map_err(|_| Error::InvalidLayout)?;
      let ef_len = ef.bytes();
      u32::try_from(ef_len).map_err(|_| Error::InvalidLayout)?;
      out.reserve(self.data.len() + ef_len + FOOTER_LEN);
      out.extend_from_slice(&self.data);
      ef.encode_to(out);
      (ef_len, 0)
    };

    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&VERSION.to_le_bytes());
    out.extend_from_slice(&self.restart_interval.to_le_bytes());
    out.extend_from_slice(&self.entry_n.to_le_bytes());
    out.extend_from_slice(&(self.data.len() as u32).to_le_bytes());
    out.extend_from_slice(&(restart_len as u32).to_le_bytes());
    out.extend_from_slice(&flags.to_le_bytes());
    Ok(())
  }

  /// Finalizes the block into a new byte vector.
  pub fn finish(self) -> Result<Vec<u8>, Error> {
    let mut out = Vec::new();
    self.finish_into(&mut out)?;
    Ok(out)
  }
}
