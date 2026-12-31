//! Regression tests verifying `hio_exec::timeout` follower cancellation in `BoundedAutoIdCache`.

pub mod support;

use std::{
  cell::Cell,
  error,
  time::{Duration, Instant},
};

use anydb_autoid::{
  AutoIdCfg, AutoIdErr, AutoIdKey, AutoIdKind, AutoIdStore, BoundedAutoIdCache, FetchReq,
  Result as AutoResult,
};
use anydb_base::{TimeoutBudget, TimeoutKind};
use hio::MockRuntime;
use hio_sync::Notify;
use support::MemAutoIdStore;

type TestResult = Result<(), Box<dyn error::Error>>;

struct SlowLeaderStore {
  inner: MemAutoIdStore,
  gate: Cell<bool>,
  entered: Notify,
  release: Notify,
}

impl SlowLeaderStore {
  fn new() -> Self {
    Self {
      inner: MemAutoIdStore::new(),
      gate: Cell::new(false),
      entered: Notify::new(),
      release: Notify::new(),
    }
  }

  fn gate_next(&self) {
    self.gate.set(true);
  }
}

impl AutoIdStore for SlowLeaderStore {
  async fn fetch_add(&self, req: FetchReq, budget: TimeoutBudget) -> AutoResult<(i64, i64, u64)> {
    if self.gate.get() {
      self.gate.set(false);
      self.entered.notify_one();
      self.release.notified().await;
    }
    self.inner.fetch_add(req, budget).await
  }

  async fn fetch_phys_extent(
    &self,
    key: AutoIdKey,
    first: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> AutoResult<(i64, i64, u64)> {
    self
      .inner
      .fetch_phys_extent(key, first, type_max, budget)
      .await
  }

  async fn rebase(
    &self,
    key: AutoIdKey,
    min_next_val: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> AutoResult<i64> {
    self.inner.rebase(key, min_next_val, type_max, budget).await
  }

  async fn force_rebase(
    &self,
    key: AutoIdKey,
    next_val: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> AutoResult<i64> {
    self
      .inner
      .force_rebase(key, next_val, type_max, budget)
      .await
  }

  async fn reset(
    &self,
    key: AutoIdKey,
    next_val: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> AutoResult<i64> {
    self.inner.reset(key, next_val, type_max, budget).await
  }

  async fn remove(&self, key: AutoIdKey, budget: TimeoutBudget) -> AutoResult<()> {
    self.inner.remove(key, budget).await
  }

  async fn remove_table(
    &self,
    org_id: u64,
    db_id: u64,
    table_id: u64,
    budget: TimeoutBudget,
  ) -> AutoResult<()> {
    self
      .inner
      .remove_table(org_id, db_id, table_id, budget)
      .await
  }

  // Drops every sequence watermark of one org.
  async fn remove_org(&self, org_id: u64, budget: TimeoutBudget) -> AutoResult<()> {
    self.inner.remove_org(org_id, budget).await
  }

  // Drops every sequence watermark of one (org, database) pair.
  async fn remove_db(&self, org_id: u64, db_id: u64, budget: TimeoutBudget) -> AutoResult<()> {
    self.inner.remove_db(org_id, db_id, budget).await
  }
}

#[test]
fn gv1_31_batch_follower_reports_earliest_txn_timeout_kind() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cache = BoundedAutoIdCache::new(SlowLeaderStore::new(), AutoIdCfg::default())?;
    let key = AutoIdKey::domain(AutoIdKind::Table, 1, 2, 10, 0);
    cache.store().gate_next();

    let now = Instant::now();
    let follower_budget = TimeoutBudget::new(
      Some(now + Duration::from_secs(5)),
      Some(now + Duration::from_millis(5)),
      None,
    );

    let (lead_res, follower_res) = hio::join(
      cache.alloc_batch_budget(key, AutoIdKind::Int8, 4, 0, TimeoutBudget::empty()),
      async {
        cache.store().entered.notified().await;
        let out = cache
          .alloc_batch_budget(key, AutoIdKind::Int8, 4, 0, follower_budget)
          .await;
        cache.store().release.notify_one();
        out
      },
    )
    .await;

    assert!(matches!(
      follower_res,
      Err(AutoIdErr::Timeout(TimeoutKind::Transaction))
    ));
    assert_eq!(lead_res?, 1..=4);
    assert_eq!(cache.store().inner.fetch_cnt(), 1);
    Ok::<(), AutoIdErr>(())
  }))?;
  Ok(())
}
