//! Core `!Send` static-dispatch traits for KV storage, transactions, CDC, and usage.

use core::future::Future;

use anydb_spi_type::{DeadlineMs, Epoch};
use hlc_clock::HlcTs;

use crate::{
  error::KvResult,
  types::{
    CdcCursor, CdcOldEvent, CdcOldPage, CdcOldValue, CdcPage, CommitRes, KeyRange, KvBatch, KvPair,
    LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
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
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>>;

  /// Batched point read preserving input key order.
  fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>>;

  /// Forward or reverse bounded range scan at the transaction snapshot.
  fn scan(
    &self,
    range: &KeyRange,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<KvPair>>> {
    async move {
      let mut batch = KvBatch::new();
      let _ = self.scan_into(range, &mut batch, deadline).await?;
      Ok(
        batch
          .iter()
          .map(|(key, val)| KvPair {
            key: key.to_vec(),
            val: val.to_vec(),
          })
          .collect(),
      )
    }
  }

  /// Clears `out` and scans matching entries into the contiguous [`KvBatch`] buffer.
  ///
  /// Unwritten entries remain beyond the last written key when [`ScanStatus::More`] is returned.
  fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<ScanStatus>>;

  /// Stages an unconditional put in the local write buffer.
  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()>;

  /// Stages a conditional put in the local write buffer.
  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()>;

  /// Stages a delete tombstone in the local write buffer.
  fn delete(&mut self, key: Vec<u8>) -> KvResult<()>;

  /// Stages a conditional delete in the local write buffer.
  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()>;

  /// Attaches a replication anti-loop `txn_source` tag (`0` for local writes).
  fn set_txn_source(&mut self, txn_source: u64);

  /// Acquires pessimistic locks on `key_li` with the requested `mode` and `wait` policy.
  ///
  /// Only [`LockMode::Exclusive`] updates the transaction's write-conflict baseline timestamp;
  /// [`LockMode::Shared`] never raises or exempts subsequent writes from snapshot (`start_ts`)
  /// write-conflict checks.
  fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<()>>;

  /// Releases pessimistic locks held by this transaction on `key_li`.
  ///
  /// Supports sub-transaction `SAVEPOINT` / `ROLLBACK TO` lock release and
  /// exclusive-to-shared downgrade (unlock then re-acquire shared).
  fn unlock_keys(&mut self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<()>>;

  /// Commits all buffered mutations atomically after verifying exact per-shard [`ShardFence`]s.
  /// If the decision cannot be established, return [`crate::KvErr::Undetermined`].
  /// Cancellation after submission does not imply abort.
  fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<CommitRes>>;

  /// Aborts the transaction and discards buffered writes.
  fn rollback(self) -> impl Future<Output = KvResult<()>>;
}

/// Storage-agnostic KV backend entrypoint.
///
/// Passing `deadline: None` avoids reading the monotonic clock on hot paths.
pub trait KvStore {
  /// Transaction handle returned by [`Self::begin`].
  type Txn: KvTxn;

  /// Current authoritative routing epoch of this store.
  fn epoch(&self) -> Epoch;

  /// Resolves the authoritative [`ShardFence`] governing `key`.
  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence>;

  /// Point read at the latest committed snapshot (or explicit `read_ts`).
  fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>>;

  /// Point read returning both the committed value and its exact [`crate::KeyVersion`].
  fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<VersionedVal>>>;

  /// Batched point read at the latest committed snapshot (or explicit `read_ts`).
  fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>>;

  /// Single-roundtrip unpinned batch read across one or more shards without a cross-RPC lease.
  fn batch_get_unpinned_fast(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
    self.batch_get(key_li, None, deadline)
  }

  /// Returns a fresh snapshot timestamp when the backend supports unpinned
  /// multi-step reads at an explicit `read_ts` via [`Self::batch_get_unpinned_at`].
  fn snapshot_ts(&self) -> KvResult<Option<HlcTs>> {
    Ok(None)
  }

  /// Single-roundtrip unpinned batch read at an explicit snapshot timestamp `read_ts`.
  fn batch_get_unpinned_at(
    &self,
    key_li: &[&[u8]],
    read_ts: HlcTs,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
    self.batch_get(key_li, Some(read_ts), deadline)
  }

  /// Bounded forward or reverse range scan at `read_ts`.
  fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<KvPair>>> {
    async move {
      let mut batch = KvBatch::new();
      let _ = self.scan_into(range, read_ts, &mut batch, deadline).await?;
      Ok(
        batch
          .iter()
          .map(|(key, val)| KvPair {
            key: key.to_vec(),
            val: val.to_vec(),
          })
          .collect(),
      )
    }
  }

  /// Clears `out` and scans matching entries at `read_ts` into the contiguous [`KvBatch`] buffer.
  ///
  /// Unwritten entries remain beyond the last written key when [`ScanStatus::More`] is returned.
  fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<ScanStatus>>;

  /// Applies an atomic batch after verifying exact per-shard [`ShardFence`]s before visibility.
  fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<HlcTs>>;

  /// Deletes all keys in `[start, end)` authorized by the fence governing `start`.
  ///
  /// `fence_li` only needs to contain the current [`ShardFence`] of the shard
  /// that owns `start`; any additional supplied fences are still validated. The
  /// backend derives and verifies the current fence of every shard touched by
  /// each deletion page, returning [`crate::KvErr::StaleEpoch`] when a shard
  /// epoch changes so the caller can retry.
  ///
  /// An empty `end` slice denotes an unbounded upper limit.
  fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<u64>>;

  /// Begins a new MVCC transaction with snapshot isolation.
  fn begin(&self, deadline: Option<DeadlineMs>) -> impl Future<Output = KvResult<Self::Txn>>;
}

/// Lightweight change-data-capture feed ordered by `(commit_ts, seq)`.
pub trait CdcSource {
  /// Returns `true` when `poll_cdc` yields logical keys already scoped to one
  /// keyspace rather than physical keys prefixed with `b'x' || keyspace_id`.
  #[inline]
  fn is_keyspace_scoped(&self) -> bool {
    true
  }

  /// Polls committed events strictly after `after`, bounded by `limit`.
  fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<CdcPage>>;

  /// Polls committed events strictly after `after`, resolving previous-row state
  /// only when `old_value` is requested.
  ///
  /// Sources that cannot resolve retained history leave the events marked
  /// [`CdcOldValue::Missing`] when `old_value` is `true` so the consumer fails
  /// explicitly instead of treating an overwrite as an insert.
  fn poll_cdc_with_old(
    &self,
    after: CdcCursor,
    limit: usize,
    old_value: bool,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<CdcOldPage>> {
    async move {
      let page = self.poll_cdc(after, limit, deadline).await?;
      let state = if old_value {
        CdcOldValue::Missing
      } else {
        CdcOldValue::NotRequested
      };
      let event_li = page
        .event_li
        .into_iter()
        .map(|event| CdcOldEvent {
          event,
          old_value: state.clone(),
        })
        .collect();
      Ok(CdcOldPage {
        event_li,
        next_cursor: page.next_cursor,
        has_more: page.has_more,
      })
    }
  }
}
