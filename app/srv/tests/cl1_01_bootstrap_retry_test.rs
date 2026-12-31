#![cfg(feature = "role-sql")]

//! Regression test for CL1_01 bootstrap retry classification of `KvErr::KeyLocked`.

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{collections::VecDeque, error::Error, rc::Rc};

use anydb_mock_kv::spi::{MemKvStore, MemKvTxn};
use anydb_net::Shutdown;
use anydb_spi_kv::{
  KeyRange, KvBatch, KvErr, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use anydb_srv::server::admin_uds::ensure_startup_bootstrap_wait_with;
use anydb_tenant::TenantPlane;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn Error>>;

#[derive(Clone)]
struct FaultBootstrapKv {
  inner: MemKvStore,
  injected: Rc<RefCell<VecDeque<KvErr>>>,
  get_calls: Rc<Cell<u32>>,
}

impl FaultBootstrapKv {
  fn new(err_li: Vec<KvErr>) -> Self {
    Self {
      inner: MemKvStore::new(),
      injected: Rc::new(RefCell::new(VecDeque::from(err_li))),
      get_calls: Rc::new(Cell::new(0)),
    }
  }

  fn pop_err(&self) -> Option<KvErr> {
    self.get_calls.set(self.get_calls.get().saturating_add(1));
    self.injected.borrow_mut().pop_front()
  }
}

impl KvStore for FaultBootstrapKv {
  type Txn = MemKvTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    if let Some(err) = self.pop_err() {
      return Err(err);
    }
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.inner.begin(deadline).await
  }
}

#[hio::test]
async fn key_locked_bootstrap_status_is_retried_as_transient() -> TestResult {
  let kv = FaultBootstrapKv::new(vec![KvErr::KeyLocked, KvErr::LockTimeout]);
  let calls = Rc::clone(&kv.get_calls);
  let plane = TenantPlane::new(kv)?;
  let stop = Shutdown::new();
  let ready =
    ensure_startup_bootstrap_wait_with(&plane, true, Duration::from_secs(2), &stop).await?;
  assert!(!ready);
  assert_eq!(
    calls.get(),
    3,
    "KeyLocked and LockTimeout must both be retried until convergence"
  );
  Ok(())
}

#[hio::test]
async fn key_locked_bootstrap_stays_bounded_and_does_not_fail_fast_fatally() -> TestResult {
  let kv = FaultBootstrapKv::new(vec![KvErr::KeyLocked; 64]);
  let calls = Rc::clone(&kv.get_calls);
  let plane = TenantPlane::new(kv)?;
  let stop = Shutdown::new();
  let err = ensure_startup_bootstrap_wait_with(&plane, true, Duration::from_millis(120), &stop)
    .await
    .err()
    .ok_or("repeated KeyLocked must exhaust the retry budget")?;
  assert!(
    err.to_string().contains("timed out"),
    "KeyLocked must not be classified as fatal: {err}"
  );
  assert!(
    err.to_string().contains("key locked"),
    "timeout must keep the last transient cause: {err}"
  );
  assert!(calls.get() > 1, "KeyLocked must be retried before timeout");
  Ok(())
}
