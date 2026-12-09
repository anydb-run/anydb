//! Persistence boundary for encoded usage rows.
//!
//! Every method is scoped to one keyspace. TiKV API v2 forbids a distributed
//! transaction across keyspaces, so a flush writes each target independently
//! and a failure can be retried without double-counting an already committed
//! keyspace. A [`FlushToken`] makes that retry strictly idempotent: replaying a
//! token whose sequence already committed is a no-op.

#[cfg(feature = "test-support")]
use core::cell::RefCell;
use core::future::Future;

use anydb_base::{KeyRange, TimeoutBudget};
#[cfg(feature = "test-support")]
use anydb_tuple::KeyBuf;
use hio_sync::AbortToken;
#[cfg(feature = "test-support")]
use ihash::{HashMap, HashMapExt};

#[cfg(feature = "test-support")]
use crate::cancel::ensure_live;
use crate::{
  bucket::{UsageRow, UsageTarget},
  codec::{USAGE_VALUE_LEN, decode_total_value, decode_value, encode_total_value, encode_value},
  error::Result,
};

/// Identity of one flush attempt bound to a target keyspace.
///
/// `seq` is monotonic per `(target, node_id, boot_epoch)`; a target that already
/// committed a sequence greater than or equal to `seq` skips the replay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlushToken {
  /// Cluster node identifier.
  pub node_id: u64,
  /// Boot epoch that makes a restarted process a fresh sequence writer.
  pub boot_epoch: u64,
  /// Monotonic batch sequence of this writer.
  pub seq: u64,
}

/// Reads and writes encoded usage rows of one keyspace at a time.
pub trait UsageStore {
  /// Reads, merges and writes the deltas of exactly one keyspace.
  ///
  /// The implementation must add each delta to the value already stored under
  /// the same key and skip a token whose sequence already committed.
  fn merge_target(
    &self,
    target: UsageTarget,
    token: FlushToken,
    row_li: &[UsageRow],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<()>>;

  /// Scans one half-open key range inside one keyspace.
  fn scan_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<Vec<UsageRow>>>;

  /// Deletes one half-open key range inside one keyspace.
  fn delete_range(
    &self,
    target: UsageTarget,
    range: &KeyRange,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<()>>;
}

/// Merged rows of one in-core store keyed by target and logical key.
#[cfg(feature = "test-support")]
type StoreMap = HashMap<(UsageTarget, KeyBuf), [u8; USAGE_VALUE_LEN]>;
/// Committed idempotency sequence keyed by target and writer identity.
#[cfg(feature = "test-support")]
type SeqMap = HashMap<(UsageTarget, u64, u64), u64>;

/// In-core usage row buffer used by tests and single-core tools.
///
/// Values are merged per `(target, key)` exactly like a TiKV read-modify-write,
/// so a repeated flush accumulates instead of overwriting. A batch is verified
/// into a staging map first, so a corrupt row never leaves a partial write.
#[cfg(feature = "test-support")]
#[derive(Debug, Default)]
pub struct MemoryUsageStore {
  entry_map: RefCell<StoreMap>,
  seq_map: RefCell<SeqMap>,
}

#[cfg(feature = "test-support")]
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

#[cfg(feature = "test-support")]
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
    let mut staged: HashMap<KeyBuf, [u8; USAGE_VALUE_LEN]> = HashMap::new();
    {
      let map = self.entry_map.borrow();
      for row in row_li {
        if row.target != target {
          continue;
        }
        let base = match staged.get(&row.key) {
          Some(value) => Some(*value),
          None => map.get(&(target, row.key.clone())).copied(),
        };
        let value = match base {
          Some(mut value) => {
            merge_value(target, &mut value, &row.value)?;
            value
          }
          None => row.value,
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
        value: *value,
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
pub(crate) fn merge_value(
  target: UsageTarget,
  existing: &mut [u8; USAGE_VALUE_LEN],
  delta: &[u8; USAGE_VALUE_LEN],
) -> Result<()> {
  let mut value = *delta;
  merge_value_with(target, existing, &mut value)?;
  *existing = value;
  Ok(())
}

/// Merges `delta` into `existing` and stores the result in `delta`.
fn merge_value_with(
  target: UsageTarget,
  existing: &[u8],
  delta: &mut [u8; USAGE_VALUE_LEN],
) -> Result<()> {
  match target {
    UsageTarget::Engine(_) => {
      let mut base = decode_value(existing)?;
      base.merge(decode_value(delta)?);
      *delta = encode_value(&base)?;
    }
    UsageTarget::Sys => {
      let mut base = decode_total_value(existing)?;
      base.merge(decode_total_value(delta)?);
      *delta = encode_total_value(&base);
    }
  }
  Ok(())
}
