//! Core `!Send` static-dispatch traits for KV storage, transactions, CDC, and usage.

use std::{future::Future, time::Instant};

use anydb_spi_type::Epoch;
use hlc_clock::HlcTs;

use crate::{
  error::KvResult,
  types::{
    CdcEvent, CommitRes, KeyRange, KvBatch, KvPair, LockMode, LockWaitPolicy, TenantUsage,
    WriteCond, WriteItem,
  },
};

/// Active MVCC transaction bound to one snapshot timestamp.
///
/// Implementations run single-threaded (`!Send`) on a shard worker core.
pub trait KvTxn {
  /// Snapshot timestamp observed by all reads in this transaction.
  fn start_ts(&self) -> HlcTs;

  /// Point read at the transaction snapshot.
  fn get(
    &self,
    key: &[u8],
    deadline: Option<Instant>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>>;

  /// Batched point read preserving input key order.
  fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<Instant>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>>;

  /// Forward or reverse bounded range scan at the transaction snapshot.
  fn scan(
    &self,
    range: &KeyRange,
    deadline: Option<Instant>,
  ) -> impl Future<Output = KvResult<Vec<KvPair>>>;

  /// Scans into a caller-owned contiguous [`KvBatch`] buffer, returning whether `limit` was hit.
  fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<Instant>,
  ) -> impl Future<Output = KvResult<bool>> {
    async move {
      let pair_li = self.scan(range, deadline).await?;
      let hit_limit = range.limit > 0 && pair_li.len() >= range.limit;
      for pair in &pair_li {
        out.push_pair(&pair.key, &pair.val);
      }
      Ok(hit_limit)
    }
  }

  /// Stages an unconditional put in the local write buffer.
  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()>;

  /// Stages a conditional put in the local write buffer.
  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()>;

  /// Stages a delete tombstone in the local write buffer.
  fn delete(&mut self, key: Vec<u8>) -> KvResult<()>;

  /// Stages a conditional delete in the local write buffer.
  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()>;

  /// Acquires pessimistic locks on `key_li` with the requested `mode` and `wait` policy.
  fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<Instant>,
  ) -> impl Future<Output = KvResult<()>>;

  /// Releases pessimistic locks held by this transaction on `key_li`.
  ///
  /// Supports sub-transaction `SAVEPOINT` / `ROLLBACK TO` lock release and
  /// exclusive-to-shared downgrade (unlock then re-acquire shared).
  fn unlock_keys(&mut self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<()>>;

  /// Commits all buffered mutations atomically (single-shard fast path or 2PC).
  fn commit(self, deadline: Option<Instant>) -> impl Future<Output = KvResult<CommitRes>>;

  /// Aborts the transaction and discards buffered writes.
  fn rollback(self) -> impl Future<Output = KvResult<()>>;
}

/// Storage-agnostic KV backend entrypoint.
///
/// Passing `deadline: None` avoids reading the wall clock on hot paths.
pub trait KvStore {
  /// Transaction handle returned by [`Self::begin`].
  type Txn: KvTxn;

  /// Current authoritative routing epoch of this store.
  fn epoch(&self) -> Epoch;

  /// Point read at the latest committed snapshot (or explicit `read_ts`).
  fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>>;

  /// Batched point read at the latest committed snapshot (or explicit `read_ts`).
  fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>>;

  /// Bounded forward or reverse range scan at `read_ts`.
  fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> impl Future<Output = KvResult<Vec<KvPair>>>;

  /// Scans into a caller-owned contiguous [`KvBatch`] buffer, returning whether `limit` was hit.
  fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<Instant>,
  ) -> impl Future<Output = KvResult<bool>> {
    async move {
      let pair_li = self.scan(range, read_ts, deadline).await?;
      let hit_limit = range.limit > 0 && pair_li.len() >= range.limit;
      for pair in &pair_li {
        out.push_pair(&pair.key, &pair.val);
      }
      Ok(hit_limit)
    }
  }

  /// Applies an atomic batch of conditional writes.
  fn write_batch(
    &self,
    item_li: &[WriteItem],
    deadline: Option<Instant>,
  ) -> impl Future<Output = KvResult<HlcTs>>;

  /// Deletes all keys in `[start, end)`, returning the number of removed keys.
  ///
  /// An empty `end` slice denotes an unbounded upper limit.
  fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<Instant>,
  ) -> impl Future<Output = KvResult<u64>>;

  /// Begins a new MVCC transaction with snapshot isolation.
  fn begin(&self, deadline: Option<Instant>) -> impl Future<Output = KvResult<Self::Txn>>;
}

/// Lightweight change-data-capture feed ordered by commit timestamp.
pub trait CdcSource {
  /// Polls committed events strictly after `after_ts`, bounded by `limit`.
  fn poll_cdc(
    &self,
    after_ts: HlcTs,
    limit: usize,
    deadline: Option<Instant>,
  ) -> impl Future<Output = KvResult<Vec<CdcEvent>>>;
}

/// Reporting sink for aggregated per-tenant KV usage metrics.
pub trait UsageSink {
  /// Records one aggregated tenant usage snapshot.
  fn report_usage(
    &self,
    usage: TenantUsage,
    deadline: Option<Instant>,
  ) -> impl Future<Output = KvResult<()>>;
}
