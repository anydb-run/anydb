//! Persistence boundary for encoded usage rows.
//!
//! Every method is scoped to one keyspace. TiKV API v2 forbids a distributed
//! transaction across keyspaces, so a flush writes each target independently
//! and a failure can be retried without double-counting an already committed
//! keyspace.

use core::{cell::RefCell, future::Future};

use anydb_base::KeyRange;
use anydb_tuple::KeyBuf;
use ihash::HashMap;

use crate::{
  bucket::{UsageRow, UsageTarget},
  codec::{USAGE_VALUE_LEN, decode_total_value, decode_value, encode_total_value, encode_value},
  error::Result,
};

/// Reads and writes encoded usage rows of one keyspace at a time.
pub trait UsageStore {
  /// Reads, merges and writes the deltas of exactly one keyspace.
  ///
  /// The implementation must add each delta to the value already stored under
  /// the same key; a blind overwrite loses the history of the bucket.
  fn merge_target(
    &self,
    target: UsageTarget,
    row_li: &[UsageRow],
  ) -> impl Future<Output = Result<()>>;

  /// Scans one half-open key range inside one keyspace.
  fn scan_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
  ) -> impl Future<Output = Result<Vec<UsageRow>>>;

  /// Deletes one half-open key range inside one keyspace.
  fn delete_range(&self, target: UsageTarget, range: &KeyRange)
  -> impl Future<Output = Result<()>>;
}

/// Merged rows of one in-core store keyed by target and logical key.
type StoreMap = HashMap<(UsageTarget, KeyBuf), [u8; USAGE_VALUE_LEN]>;

/// In-core usage row buffer used by tests and single-core tools.
///
/// Values are merged per `(target, key)` exactly like a TiKV read-modify-write,
/// so a repeated flush accumulates instead of overwriting.
#[derive(Debug, Default)]
pub struct MemoryUsageStore {
  entry_map: RefCell<StoreMap>,
}

impl MemoryUsageStore {
  /// Creates an empty store.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Copies the buffered rows in key order.
  #[must_use]
  pub fn row_li(&self) -> Vec<UsageRow> {
    let map = self.entry_map.borrow();
    let mut row_li: Vec<UsageRow> = map
      .iter()
      .map(|((target, key), value)| UsageRow {
        target: *target,
        key: key.clone(),
        value: *value,
      })
      .collect();
    row_li.sort_unstable_by(|left, right| {
      left
        .target
        .cmp(&right.target)
        .then_with(|| left.key.cmp(&right.key))
    });
    row_li
  }

  /// Number of buffered rows.
  #[must_use]
  pub fn len(&self) -> usize {
    self.entry_map.borrow().len()
  }

  /// Whether no row was buffered.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.entry_map.borrow().is_empty()
  }
}

impl UsageStore for MemoryUsageStore {
  async fn merge_target(&self, target: UsageTarget, row_li: &[UsageRow]) -> Result<()> {
    let mut map = self.entry_map.borrow_mut();
    for row in row_li {
      if row.target != target {
        continue;
      }
      match map.get_mut(&(target, row.key.clone())) {
        Some(existing) => merge_value(target, existing, &row.value)?,
        None => {
          map.insert((target, row.key.clone()), row.value);
        }
      }
    }
    Ok(())
  }

  async fn scan_range(&self, target: UsageTarget, range: &KeyRange) -> Result<Vec<UsageRow>> {
    let map = self.entry_map.borrow();
    let mut row_li: Vec<UsageRow> = map
      .iter()
      .filter(|((one, key), _)| *one == target && range.contains(key.as_slice()))
      .map(|((one, key), value)| UsageRow {
        target: *one,
        key: key.clone(),
        value: *value,
      })
      .collect();
    row_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    Ok(row_li)
  }

  async fn delete_range(&self, target: UsageTarget, range: &KeyRange) -> Result<()> {
    self
      .entry_map
      .borrow_mut()
      .retain(|(one, key), _| *one != target || !range.contains(key.as_slice()));
    Ok(())
  }
}

/// Merges one encoded delta into the stored value of the same key.
fn merge_value(
  target: UsageTarget,
  existing: &mut [u8; USAGE_VALUE_LEN],
  delta: &[u8; USAGE_VALUE_LEN],
) -> Result<()> {
  match target {
    UsageTarget::Engine(_) => {
      let mut base = decode_value(existing)?;
      base.merge(decode_value(delta)?);
      *existing = encode_value(&base);
    }
    UsageTarget::Sys => {
      let mut base = decode_total_value(existing)?;
      base.merge(decode_total_value(delta)?);
      *existing = encode_total_value(&base);
    }
  }
  Ok(())
}
