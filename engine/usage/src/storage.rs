//! Storage checkpoint baseline folded from expired raw hourly rows.

use anydb_base::RawUsageDelta;

use crate::{Error, Result, bucket::CHECKPOINT_VALUE_LEN};

/// Folded database level storage baseline.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StorageCheckpoint {
  /// Exclusive hour up to which expired raw rows were folded in.
  pub as_of_hour: u64,
  /// Closed logical storage bytes at `as_of_hour`.
  pub closing_byte: u64,
}

impl StorageCheckpoint {
  /// Encodes the checkpoint as 16 fixed little-endian bytes.
  #[inline]
  #[must_use]
  pub fn encode(self) -> [u8; CHECKPOINT_VALUE_LEN] {
    let mut out = [0_u8; CHECKPOINT_VALUE_LEN];
    out[..8].copy_from_slice(&self.as_of_hour.to_le_bytes());
    out[8..].copy_from_slice(&self.closing_byte.to_le_bytes());
    out
  }

  /// Decodes one 16-byte checkpoint value.
  ///
  /// # Errors
  ///
  /// Returns [`Error::CorruptValue`] when the width is not exactly 16 bytes.
  #[inline]
  pub fn decode(value: &[u8]) -> Result<Self> {
    if value.len() != CHECKPOINT_VALUE_LEN {
      return Err(Error::CorruptValue);
    }
    Ok(Self {
      as_of_hour: u64::from_le_bytes(
        value[..8]
          .try_into()
          .map_err(|_| Error::CorruptValue)?,
      ),
      closing_byte: u64::from_le_bytes(
        value[8..]
          .try_into()
          .map_err(|_| Error::CorruptValue)?,
      ),
    })
  }

  /// Folds one batch of expired raw rows into this checkpoint.
  ///
  /// Returns the previous checkpoint when nothing changed.
  ///
  /// # Errors
  ///
  /// Rejects a negative or overflowing closing byte count.
  pub fn fold_expired(
    mut self,
    cutoff_hour: u64,
    storage_byte_delta_sum: i64,
  ) -> Result<Self> {
    if cutoff_hour <= self.as_of_hour {
      return Ok(self);
    }
    let next = i128::from(self.closing_byte) + i128::from(storage_byte_delta_sum);
    if next < 0 || next > i128::from(u64::MAX) {
      return Err(Error::CorruptValue);
    }
    self.closing_byte = u64::try_from(next).map_err(|_| Error::CorruptValue)?;
    self.as_of_hour = self.as_of_hour.max(cutoff_hour);
    Ok(self)
  }

  /// Folds expired hour rows that were not already folded before `as_of_hour`.
  ///
  /// Rows with `hour < self.as_of_hour` are skipped so a retried sweep after a
  /// failed delete cannot double count. Returns how many rows were folded.
  ///
  /// # Errors
  ///
  /// Rejects overflow or a negative resulting closing byte count.
  pub fn fold_hours(&mut self, hour_delta_li: &[(u64, i64)]) -> Result<usize> {
    let mut delta_sum = 0_i64;
    let mut max_hour = self.as_of_hour;
    let mut folded_cnt = 0_usize;
    for &(hour, delta) in hour_delta_li {
      if hour < self.as_of_hour {
        continue;
      }
      delta_sum = delta_sum.checked_add(delta).ok_or(Error::CorruptValue)?;
      max_hour = max_hour.max(hour);
      folded_cnt = folded_cnt.saturating_add(1);
    }
    if folded_cnt == 0 {
      return Ok(0);
    }
    let next = i128::from(self.closing_byte) + i128::from(delta_sum);
    if next < 0 || next > i128::from(u64::MAX) {
      return Err(Error::CorruptValue);
    }
    self.closing_byte = u64::try_from(next).map_err(|_| Error::CorruptValue)?;
    self.as_of_hour = max_hour.saturating_add(1);
    Ok(folded_cnt)
  }
}

/// Adds the storage component of `delta` into a checkpoint baseline.
///
/// # Errors
///
/// Rejects a negative or overflowing closing byte count.
pub fn fold_delta(
  checkpoint: StorageCheckpoint,
  cutoff_hour: u64,
  delta: RawUsageDelta,
) -> Result<StorageCheckpoint> {
  checkpoint.fold_expired(cutoff_hour, delta.storage_byte_delta)
}
