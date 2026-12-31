//! Savepoint-scoped scalar storage and row usage accounting.

use std::{
  mem::{replace, take},
  ops::{Deref, DerefMut},
};

use anydb_base::RawUsageDelta;
use anydb_spi_kv::KvStore;
use anydb_tuple::{COLOCATED_PREFIX, INDEX_TAG, PREFIX_LEN, ROW_TAG, TABLE_PREFIX};

use super::SqlTxn;

struct ReadScope<'a, B: KvStore> {
  txn: &'a mut SqlTxn<B>,
  previous: bool,
}

impl<B: KvStore> Deref for ReadScope<'_, B> {
  type Target = SqlTxn<B>;

  fn deref(&self) -> &Self::Target {
    self.txn
  }
}

impl<B: KvStore> DerefMut for ReadScope<'_, B> {
  fn deref_mut(&mut self) -> &mut Self::Target {
    self.txn
  }
}

impl<B: KvStore> Drop for ReadScope<'_, B> {
  fn drop(&mut self) {
    self.txn.meter_read = self.previous;
  }
}

impl<B: KvStore> SqlTxn<B> {
  /// Account for storage responses during a user-data probe. Nesting, errors
  /// and cancellation restore the previous scope without charging twice.
  pub fn meter_reads(&mut self) -> impl DerefMut<Target = Self> + '_ {
    let previous = replace(&mut self.meter_read, true);
    ReadScope {
      txn: self,
      previous,
    }
  }

  /// Scans merge local changes into the returned page. Only the visible
  /// committed rows count, even if an earlier version exists in storage.
  #[inline]
  pub(super) fn record_scan<'a>(&mut self, page: impl Iterator<Item = &'a (Vec<u8>, Vec<u8>)>) {
    if !self.meter_read {
      return;
    }
    let overlay = self.overlay().filter(|local| !local.is_empty());
    let delta = self.read_delta(page.filter_map(|(key, value)| {
      overlay
        .is_none_or(|local| !local.contains_key(key.as_slice()))
        .then_some((key.as_slice(), value.as_slice()))
    }));
    self.record_usage(delta);
  }

  /// Point reads already excluded overlay hits when assembling the request.
  #[inline]
  pub(super) fn record_read<'a>(&mut self, pair_li: impl Iterator<Item = (&'a [u8], &'a [u8])>) {
    if self.meter_read {
      self.record_usage(self.read_delta(pair_li));
    }
  }

  /// Only base rows count as user rows. Index hits add their logical bytes.
  #[inline]
  fn read_delta<'a>(&self, pair_li: impl Iterator<Item = (&'a [u8], &'a [u8])>) -> RawUsageDelta {
    let mut delta = RawUsageDelta::default();
    for (key, value) in pair_li {
      if self.is_flushed_key(key) {
        continue;
      }
      let tag = match key {
        [TABLE_PREFIX, ..] => key.get(PREFIX_LEN - 1),
        [COLOCATED_PREFIX, len, ..] => key.get(PREFIX_LEN + usize::from(*len)),
        _ => continue,
      };
      match tag.copied() {
        Some(ROW_TAG) => delta.read_row_cnt = delta.read_row_cnt.saturating_add(1),
        Some(INDEX_TAG) => {}
        _ => continue,
      }
      delta.read_byte = delta
        .read_byte
        .saturating_add(key.len() as u64)
        .saturating_add(value.len() as u64);
    }
    delta
  }

  /// Records one scalar storage and write-row change at the current depth.
  ///
  /// Consecutive changes at the same savepoint depth fold into one inline
  /// entry, so each DML row costs one scalar addition and no allocation.
  #[inline]
  pub fn record_usage_delta(&mut self, storage_byte_delta: i64, write_row_cnt: u64) {
    self.record_usage(RawUsageDelta::new(0, write_row_cnt, storage_byte_delta));
  }

  /// Records one raw scalar delta at the current savepoint depth.
  #[inline]
  pub fn record_usage(&mut self, delta: RawUsageDelta) {
    if delta.is_zero() {
      return;
    }
    self.usage_total.add(delta);
    let depth = u32::from(self.depth);
    if let Some(last) = self.usage_stack.last_mut()
      && last.0 == depth
    {
      last.1.add(delta);
      return;
    }
    self.usage_stack.push((depth, delta));
  }

  /// Uncommitted scalar usage of the whole transaction.
  #[inline]
  pub const fn usage_pending(&self) -> RawUsageDelta {
    self.usage_total
  }

  /// Rebuilds the running total after a savepoint truncation.
  fn recompute_usage_total(&mut self) {
    let mut total = RawUsageDelta::default();
    for &(_, delta) in &self.usage_stack {
      total.add(delta);
    }
    self.usage_total = total;
  }

  /// Retags usage entries of `depth` and below to `parent` after `RELEASE`.
  pub(super) fn release_usage_to(&mut self, depth: u16, parent: u16) {
    let depth = u32::from(depth);
    let parent = u32::from(parent);
    for entry in &mut self.usage_stack {
      if entry.0 >= depth {
        entry.0 = parent;
      }
    }
    let mut index = 1;
    while index < self.usage_stack.len() {
      if self.usage_stack[index - 1].0 == self.usage_stack[index].0 {
        let (_, delta) = self.usage_stack.remove(index);
        if let Some(prev) = self.usage_stack.get_mut(index - 1) {
          prev.1.add(delta);
        }
      } else {
        index += 1;
      }
    }
    self.recompute_usage_total();
  }

  /// Drops usage entries reversed by `ROLLBACK TO`.
  pub(super) fn discard_usage_from(&mut self, depth: u16) {
    let depth = u32::from(depth);
    self.usage_stack.retain(|entry| entry.0 < depth);
    self.recompute_usage_total();
  }

  /// Drains all uncommitted scalar usage into a commit delta in O(1).
  pub(super) fn take_usage(&mut self) -> RawUsageDelta {
    self.usage_stack.clear();
    take(&mut self.usage_total)
  }
}
