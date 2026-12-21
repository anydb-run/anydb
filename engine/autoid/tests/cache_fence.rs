//! Per-key reset fencing and follower statement-budget enforcement.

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
use anydb_base::TimeoutBudget;
use anydb_kv::KvError;
use hio::{MockRuntime, sync::Notify};
use support::MemAutoIdStore;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Store that parks one fetch until the test releases it.
struct GatedStore {
  inner: MemAutoIdStore,
  gate: Cell<bool>,
  entered: Notify,
  release: Notify,
}

impl GatedStore {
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

  fn fetch_cnt(&self) -> u64 {
    self.inner.fetch_cnt()
  }
}

impl AutoIdStore for GatedStore {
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

  async fn remove_org(&self, org_id: u64, budget: TimeoutBudget) -> AutoResult<()> {
    self.inner.remove_org(org_id, budget).await
  }

  async fn remove_db(&self, org_id: u64, db_id: u64, budget: TimeoutBudget) -> AutoResult<()> {
    self.inner.remove_db(org_id, db_id, budget).await
  }
}

fn key(seq_id: u64) -> AutoIdKey {
  AutoIdKey::column(1, 1, 0, u32::try_from(seq_id).expect("sequence id"))
}

#[test]
fn reset_of_one_key_keeps_an_unrelated_in_flight_refill() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = BoundedAutoIdCache::new(GatedStore::new(), AutoIdCfg::default())?;
    let store = cache.store();
    let reset = key(1);
    let hot = key(2);
    store.gate_next();
    let (hot_res, reset_res) = hio::join(
      cache.alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty()),
      async {
        store.entered.notified().await;
        let watermark = cache
          .rebase_budget(reset, AutoIdKind::Int8, 500, 0, TimeoutBudget::empty())
          .await;
        store.release.notify_one();
        watermark
      },
    )
    .await;
    assert_eq!(reset_res?, 500);
    // The reset fences only its own key. Refilling `hot` must not be discarded
    // and re-reserved, which would burn the whole in-flight segment.
    assert_eq!(hot_res?, 1);
    assert_eq!(store.fetch_cnt(), 1);
    assert!(
      cache
        .alloc_one_budget(reset, AutoIdKind::Int8, 0, TimeoutBudget::empty())
        .await?
        > 500
    );
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}

#[test]
fn single_flight_follower_observes_the_statement_budget() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cache = BoundedAutoIdCache::new(GatedStore::new(), AutoIdCfg::default())?;
    let store = cache.store();
    let hot = key(3);
    store.gate_next();
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(5)), None, None);
    let (lead_res, follower_res) = hio::join(
      cache.alloc_one_budget(hot, AutoIdKind::Int8, 0, TimeoutBudget::empty()),
      async {
        store.entered.notified().await;
        let follower = cache
          .alloc_one_budget(hot, AutoIdKind::Int8, 0, budget)
          .await;
        store.release.notify_one();
        follower
      },
    )
    .await;
    assert!(
      matches!(follower_res, Err(AutoIdErr::Kv(KvError::Timeout(_)))),
      "follower must not wait past its budget: {follower_res:?}"
    );
    assert_eq!(lead_res?, 1);
    Ok::<(), AutoIdErr>(())
  })?;
  Ok(())
}
