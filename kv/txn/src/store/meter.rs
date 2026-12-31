//! Single-point commit-boundary namespace storage metering (`b't'`, `b'm'`, `b'o'`).

use core::{cell::RefCell, mem};

use anydb_spi_kv::WriteOp;
use bounded_dedup::BoundedDedup;

const DEFAULT_DEDUP_CAP: usize = 65_536;

/// Keyspace namespace classified at `kv/txn` commit boundary by leading key byte.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KvNamespace {
  /// Relational table / index data rows (`b't'`).
  TableData,
  /// Catalog schema and DDL metadata (`b'm'`).
  CatalogMeta,
  /// Object / S3 metadata entries (`b'o'`).
  ObjMeta,
}

impl KvNamespace {
  /// Classifies a logical key by its namespace prefix byte, ignoring internal/other keys.
  #[inline]
  #[must_use]
  pub const fn from_key(key: &[u8]) -> Option<Self> {
    match key.first().copied() {
      Some(b't') => Some(Self::TableData),
      Some(b'm') => Some(Self::CatalogMeta),
      Some(b'o') => Some(Self::ObjMeta),
      _ => None,
    }
  }
}

/// Signed net logical storage byte and row deltas emitted at a transaction commit boundary.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NamespaceUsageDelta {
  /// Signed net logical byte change across `b't'` table data keys and values.
  pub data_bytes: i64,
  /// Signed net logical byte change across `b'm'` catalog metadata keys and values.
  pub catalog_meta_bytes: i64,
  /// Signed net logical byte change across `b'o'` object metadata keys and values.
  pub obj_meta_bytes: i64,
  /// Signed net live row delta across classified namespaces (`+1` insert, `-1` delete, `0` overwrite).
  pub write_rows: i64,
}

impl NamespaceUsageDelta {
  /// Returns `true` when every counter is zero.
  #[inline]
  #[must_use]
  pub const fn is_zero(&self) -> bool {
    self.data_bytes == 0
      && self.catalog_meta_bytes == 0
      && self.obj_meta_bytes == 0
      && self.write_rows == 0
  }

  /// Accumulates `rhs` using saturating arithmetic.
  #[inline]
  pub fn add_assign(&mut self, rhs: Self) {
    self.data_bytes = self.data_bytes.saturating_add(rhs.data_bytes);
    self.catalog_meta_bytes = self
      .catalog_meta_bytes
      .saturating_add(rhs.catalog_meta_bytes);
    self.obj_meta_bytes = self.obj_meta_bytes.saturating_add(rhs.obj_meta_bytes);
    self.write_rows = self.write_rows.saturating_add(rhs.write_rows);
  }

  /// Records one committed KV write/delete operation against its optional prior live value.
  pub fn record_op(&mut self, key: &[u8], new_op: &WriteOp, prev_val: Option<&[u8]>) {
    match new_op {
      WriteOp::Put(val) => self.record_write(key, Some(val.len()), prev_val),
      WriteOp::Delete => self.record_write(key, None, prev_val),
    }
  }

  pub(crate) fn record_write(
    &mut self,
    key: &[u8],
    new_val_len: Option<usize>,
    prev_val: Option<&[u8]>,
  ) {
    let Some(ns) = KvNamespace::from_key(key) else {
      return;
    };
    let prev_bytes = prev_val.map_or(0_i64, |v| (key.len().saturating_add(v.len())) as i64);
    let (next_bytes, row_delta) = match new_val_len {
      Some(val_len) => {
        let next = (key.len().saturating_add(val_len)) as i64;
        let rows = if prev_val.is_some() { 0 } else { 1 };
        (next, rows)
      }
      None => {
        let rows = if prev_val.is_some() { -1 } else { 0 };
        (0, rows)
      }
    };
    let byte_delta = next_bytes.saturating_sub(prev_bytes);
    self.write_rows = self.write_rows.saturating_add(row_delta);
    match ns {
      KvNamespace::TableData => self.data_bytes = self.data_bytes.saturating_add(byte_delta),
      KvNamespace::CatalogMeta => {
        self.catalog_meta_bytes = self.catalog_meta_bytes.saturating_add(byte_delta);
      }
      KvNamespace::ObjMeta => {
        self.obj_meta_bytes = self.obj_meta_bytes.saturating_add(byte_delta);
      }
    }
  }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum DedupKey {
  Txn(u64),
  ShardTxn(u64, u64),
}

struct MeterInner {
  totals: NamespaceUsageDelta,
  commit_cnt: u64,
  seen: BoundedDedup<DedupKey>,
}

/// Idempotent, single-core `!Send` commit-boundary storage usage meter with zero cold allocation.
pub struct CommitUsageMeter {
  inner: RefCell<MeterInner>,
}

impl Default for CommitUsageMeter {
  fn default() -> Self {
    Self::new()
  }
}

impl CommitUsageMeter {
  /// Creates a commit usage meter with default bounded transaction deduplication capacity.
  #[must_use]
  pub fn new() -> Self {
    Self::with_dedup_cap(DEFAULT_DEDUP_CAP)
  }

  /// Creates a commit usage meter retaining up to `dedup_cap` recent `txn_id` entries.
  #[must_use]
  pub fn with_dedup_cap(dedup_cap: usize) -> Self {
    Self {
      inner: RefCell::new(MeterInner {
        totals: NamespaceUsageDelta::default(),
        commit_cnt: 0,
        seen: BoundedDedup::new(dedup_cap.max(1)),
      }),
    }
  }

  /// Applies a committed transaction delta idempotently keyed by `txn_id`.
  ///
  /// Returns `true` when applied, or `false` when `delta` was zero or `txn_id` was replayed.
  pub fn record_commit(&self, txn_id: u64, delta: NamespaceUsageDelta) -> bool {
    self.record_keyed(DedupKey::Txn(txn_id), delta)
  }

  /// Applies a participant shard commit delta idempotently keyed by `(shard_id, txn_id)`.
  ///
  /// Distinct shards under the same distributed transaction do not collide, while retries on the
  /// same shard remain deduplicated.
  pub fn record_shard_commit(
    &self,
    shard_id: u64,
    txn_id: u64,
    delta: NamespaceUsageDelta,
  ) -> bool {
    self.record_keyed(DedupKey::ShardTxn(shard_id, txn_id), delta)
  }

  /// Applies a non-zero single-shard point commit delta without transaction-id deduplication.
  ///
  /// Used by direct point operations (`put`, `delete`, `txn_delete_range`) that carry `txn_id = 0`.
  pub fn record_unkeyed_commit(&self, delta: NamespaceUsageDelta) -> bool {
    if delta.is_zero() {
      return false;
    }
    let mut inner = self.inner.borrow_mut();
    inner.totals.add_assign(delta);
    inner.commit_cnt = inner.commit_cnt.saturating_add(1);
    true
  }

  fn record_keyed(&self, key: DedupKey, delta: NamespaceUsageDelta) -> bool {
    if delta.is_zero() {
      return false;
    }
    let mut inner = self.inner.borrow_mut();
    if !inner.seen.insert(key) {
      return false;
    }
    inner.totals.add_assign(delta);
    inner.commit_cnt = inner.commit_cnt.saturating_add(1);
    true
  }

  /// Returns current accumulated namespace byte and row totals.
  #[must_use]
  pub fn snapshot(&self) -> NamespaceUsageDelta {
    self.inner.borrow().totals
  }

  /// Atomically extracts and resets the un-flushed `(totals, commit_cnt)` counters.
  ///
  /// Retains the bounded deduplication window so replayed `txn_id` commits remain idempotent.
  #[must_use]
  pub fn take_delta(&self) -> (NamespaceUsageDelta, u64) {
    let mut inner = self.inner.borrow_mut();
    let delta = mem::take(&mut inner.totals);
    let cnt = mem::take(&mut inner.commit_cnt);
    (delta, cnt)
  }

  /// Returns count of unique non-zero commits applied to this meter.
  #[must_use]
  pub fn commit_cnt(&self) -> u64 {
    self.inner.borrow().commit_cnt
  }
}
