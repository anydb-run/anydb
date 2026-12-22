//! Org-test client whose HLC physical clock is independent of wall time.

use core::cell::Cell;
use std::time::Instant;

use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond,
  WriteItem,
};
use hio_exec::try_set_wall_clock_us;
use hlc_clock::HlcTs;

const HOUR_MS: u64 = 3_600_000;

thread_local! {
  /// Synthetic HLC physical millisecond of the current test thread.
  static CLOCK: Cell<u64> = const { Cell::new(1_000_000) };
  /// Number of live clients sharing [`CLOCK`] in the current test.
  static LIVE: Cell<usize> = const { Cell::new(0) };
}

/// Restores the synthetic HLC clock to a fresh cluster default.
pub fn reset_clock() {
  CLOCK.with(|clock| clock.set(1_000_000));
}

/// Moves the synthetic HLC clock to the given hour, never backwards.
///
/// The local wall clock can still be moved independently with
/// `try_set_wall_clock_us` to exercise a skewed node clock.
pub fn clock_hour(hour: u64) {
  CLOCK.with(|clock| {
    let target = hour.saturating_mul(HOUR_MS);
    clock.set(clock.get().max(target));
  });
  let _ = try_set_wall_clock_us(hour.saturating_mul(HOUR_MS).saturating_mul(1_000));
}

/// Transaction handle whose snapshot timestamp carries the synthetic clock's
/// physical millisecond while delegating MVCC state to [`ScopedMemKvTxn`].
pub struct ClockTxn {
  inner: ScopedMemKvTxn,
}

impl KvTxn for ClockTxn {
  fn start_ts(&self) -> HlcTs {
    HlcTs::new(CLOCK.with(Cell::get), self.inner.start_ts().logical)
  }

  async fn get(&self, key: &[u8], deadline: Option<Instant>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<Instant>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<Instant>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(self, deadline: Option<Instant>) -> KvResult<CommitRes> {
    self.inner.commit(deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

/// Mock store that stamps transaction timestamps from the synthetic test clock.
pub struct ClockClient {
  inner: ScopedMemKvStore,
}

impl Clone for ClockClient {
  fn clone(&self) -> Self {
    LIVE.with(|live| live.set(live.get().saturating_add(1)));
    Self {
      inner: self.inner.clone(),
    }
  }
}

impl Drop for ClockClient {
  fn drop(&mut self) {
    LIVE.with(|live| live.set(live.get().saturating_sub(1)));
  }
}

impl ClockClient {
  /// Binds a clock-controlled client to one keyspace and resets a fresh test clock.
  pub fn new(cluster: &MockKvCluster, keyspace: &str) -> KvResult<Self> {
    LIVE.with(|live| {
      if live.get() == 0 {
        reset_clock();
      }
      live.set(live.get().saturating_add(1));
    });
    Ok(Self {
      inner: cluster.scoped_by_name(keyspace)?,
    })
  }
}

impl KvStore for ClockClient {
  type Txn = ClockTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn write_batch(&self, item_li: &[WriteItem], deadline: Option<Instant>) -> KvResult<HlcTs> {
    self.inner.write_batch(item_li, deadline).await
  }

  async fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<Instant>,
  ) -> KvResult<u64> {
    self.inner.delete_range(start, end, deadline).await
  }

  async fn begin(&self, deadline: Option<Instant>) -> KvResult<Self::Txn> {
    Ok(ClockTxn {
      inner: self.inner.begin(deadline).await?,
    })
  }
}
