//! In-core usage store and liveness helpers shared by the integration tests.

pub mod clock_client;

use core::cell::RefCell;
use std::time::Instant;

use anydb_base::{KeyRange, TimeoutBudget};
use anydb_tuple::KeyBuf;
use anydb_usage::{Error, Result, UsageRow, UsageStore, UsageTarget};
use hio_sync::AbortToken;
use ihash::HashMap;

/// Fails immediately when the deadline already passed or the token aborted.
fn ensure_live(budget: TimeoutBudget, abort: &AbortToken) -> Result<()> {
  if abort.is_aborted() {
    return Err(Error::Canceled);
  }
  match budget.expired_kind(Instant::now()) {
    Some(kind) => Err(Error::Timeout(kind)),
    None => Ok(()),
  }
}

/// Blind-overwritten rows keyed by target and logical key.
type StoreMap = HashMap<(UsageTarget, KeyBuf), KeyBuf>;

/// In-core usage row buffer used by tests and single-core tools.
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
        value: value.clone(),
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
  async fn write_target(
    &self,
    target: UsageTarget,
    row_li: &[UsageRow],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    ensure_live(budget, abort)?;
    let mut map = self.entry_map.borrow_mut();
    for row in row_li {
      if row.target != target {
        continue;
      }
      map.insert((target, row.key.clone()), row.value.clone());
    }
    Ok(())
  }

  async fn scan_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Vec<UsageRow>> {
    ensure_live(budget, abort)?;
    let map = self.entry_map.borrow();
    let mut row_li: Vec<UsageRow> = map
      .iter()
      .filter(|((one, key), _)| *one == target && range.contains(key.as_slice()))
      .map(|((one, key), value)| UsageRow {
        target: *one,
        key: key.clone(),
        value: value.clone(),
      })
      .collect();
    row_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    Ok(row_li)
  }

  async fn delete_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    ensure_live(budget, abort)?;
    self
      .entry_map
      .borrow_mut()
      .retain(|(one, key), _| *one != target || !range.contains(key.as_slice()));
    Ok(())
  }
}
