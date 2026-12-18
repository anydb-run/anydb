//! In-core usage store and liveness helpers shared by the integration tests.

pub mod clock_client;

use core::cell::RefCell;
use std::time::Instant;

use anydb_base::{KeyRange, TimeoutBudget};
use anydb_tuple::KeyBuf;
use anydb_usage::{
  Error, FlushToken, Result, UsageRow, UsageStore, UsageTarget, decode_total_value, decode_value,
  encode_total_value, encode_value,
};
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt};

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

/// Merged rows keyed by target and logical key.
type StoreMap = HashMap<(UsageTarget, KeyBuf), KeyBuf>;
/// Committed idempotency sequence keyed by target and writer identity.
type SeqMap = HashMap<(UsageTarget, u64, u64), u64>;

/// In-core usage row buffer used by tests and single-core tools.
#[derive(Debug, Default)]
pub struct MemoryUsageStore {
  entry_map: RefCell<StoreMap>,
  seq_map: RefCell<SeqMap>,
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
  async fn merge_target(
    &self,
    target: UsageTarget,
    token: FlushToken,
    row_li: &[UsageRow],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    ensure_live(budget, abort)?;
    if row_li.is_empty() {
      return Ok(());
    }
    let seq_key = (target, token.node_id, token.boot_epoch);
    if self
      .seq_map
      .borrow()
      .get(&seq_key)
      .is_some_and(|committed| *committed >= token.seq)
    {
      return Ok(());
    }
    let mut staged: HashMap<KeyBuf, KeyBuf> = HashMap::new();
    {
      let map = self.entry_map.borrow();
      for row in row_li {
        if row.target != target {
          continue;
        }
        let base = match staged.get(&row.key) {
          Some(value) => Some(value.clone()),
          None => map.get(&(target, row.key.clone())).cloned(),
        };
        let value = match base {
          Some(mut value) => {
            merge_value(target, &mut value, &row.value)?;
            value
          }
          None => row.value.clone(),
        };
        staged.insert(row.key.clone(), value);
      }
    }
    let mut map = self.entry_map.borrow_mut();
    for (key, value) in staged {
      map.insert((target, key), value);
    }
    self.seq_map.borrow_mut().insert(seq_key, token.seq);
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

/// Merges one encoded delta into the stored value of the same key.
fn merge_value(target: UsageTarget, existing: &mut KeyBuf, delta: &[u8]) -> Result<()> {
  // An empty delta is an idempotent presence marker.
  if delta.is_empty() {
    existing.clear();
    return Ok(());
  }
  let value = match target {
    UsageTarget::Engine(_) => {
      let mut base = decode_value(existing)?;
      base.merge(decode_value(delta)?);
      encode_value(&base)?
    }
    UsageTarget::Sys => {
      let mut base = decode_total_value(existing)?;
      base.merge(decode_total_value(delta)?);
      encode_total_value(&base)
    }
  };
  existing.clear();
  existing.extend_from_slice(&value);
  Ok(())
}
