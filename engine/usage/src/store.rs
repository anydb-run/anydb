//! Persistence boundary for encoded usage rows.
//!
//! Every method is scoped to one keyspace. TiKV API v2 forbids a distributed
//! transaction across keyspaces, so a flush writes each target independently
//! and a failure can be retried without double-counting an already committed
//! keyspace. A [`FlushToken`] makes that retry strictly idempotent: replaying a
//! token whose sequence already committed is a no-op.

use core::future::Future;

use anydb_base::{KeyRange, TimeoutBudget};
use anydb_tuple::KeyBuf;
use hio_sync::AbortToken;

use crate::{
  bucket::{UsageRow, UsageTarget},
  codec::{decode_total_value, decode_value, encode_total_value, encode_value},
  error::Result,
  sink::default_boot_epoch,
};

/// Identity of one flush attempt bound to a target keyspace.
///
/// Sequence numbers increase within one boot. A TiKV writer uses an ordered
/// start TSO for its epoch. New boots fence older ones in a single row.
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
  /// Allocate a stable identity once, before the first non-empty batch.
  /// Backends that recycle one progress row must override this with an
  /// ordered, cluster-wide epoch. Others may key by the full random identity.
  fn writer_epoch(&self) -> impl Future<Output = Result<u64>> {
    async { default_boot_epoch() }
  }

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

/// Merges one encoded delta into the stored value of the same key.
pub(crate) fn merge_value(target: UsageTarget, existing: &mut KeyBuf, delta: &[u8]) -> Result<()> {
  let merged = match target {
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
  existing.extend_from_slice(&merged);
  Ok(())
}
