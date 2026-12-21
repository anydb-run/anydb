//! Deterministic in-memory auto-increment store shared by the integration tests.

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_autoid::{
  AutoIdCfg, AutoIdErr, AutoIdKey, AutoIdStore, BoundedAutoIdCache, FetchReq, Result as AutoResult,
};
use anydb_base::{TimeoutBudget, phys_extent_step_for};
use ihash::HashMap;

/// In-memory watermark table.
#[derive(Clone)]
pub struct MemAutoIdStore {
  state: Rc<RefCell<MemState>>,
}

#[derive(Default)]
struct MemState {
  water: HashMap<AutoIdKey, i64>,
  fetch_cnt: u64,
}

impl MemAutoIdStore {
  /// Creates an empty store.
  pub fn new() -> Self {
    Self {
      state: Rc::new(RefCell::new(MemState::default())),
    }
  }

  /// Number of `fetch_add` calls observed.
  pub fn fetch_cnt(&self) -> u64 {
    self.state.borrow().fetch_cnt
  }
}

impl Default for MemAutoIdStore {
  fn default() -> Self {
    Self::new()
  }
}

impl AutoIdStore for MemAutoIdStore {
  async fn fetch_add(&self, req: FetchReq, _budget: TimeoutBudget) -> AutoResult<(i64, i64, u64)> {
    if req.step == 0 {
      return Err(AutoIdErr::BadCount { count: 0 });
    }
    if req.min_count == 0 {
      return Err(AutoIdErr::EmptyBatch);
    }
    let min_count = i64::try_from(req.min_count).map_err(|_| AutoIdErr::BadCount {
      count: req.min_count,
    })?;
    let step = i64::try_from(req.step).map_err(|_| AutoIdErr::BadCount { count: req.step })?;
    let mut state = self.state.borrow_mut();
    state.fetch_cnt = state.fetch_cnt.saturating_add(1);
    let floor = req.first.saturating_sub(1);
    let current = state
      .water
      .get(&req.key)
      .copied()
      .unwrap_or(floor)
      .max(floor);
    if req.type_max.saturating_sub(current) < min_count {
      return Err(AutoIdErr::Overflow { max: req.type_max });
    }
    let end = current.saturating_add(step).min(req.type_max);
    if end <= current {
      return Err(AutoIdErr::Overflow { max: req.type_max });
    }
    state.water.insert(req.key, end);
    Ok((current + 1, end, 0))
  }

  async fn fetch_phys_extent(
    &self,
    key: AutoIdKey,
    first: i64,
    type_max: i64,
    _budget: TimeoutBudget,
  ) -> AutoResult<(i64, i64, u64)> {
    let mut state = self.state.borrow_mut();
    state.fetch_cnt = state.fetch_cnt.saturating_add(1);
    let floor = first.saturating_sub(1);
    let current = state.water.get(&key).copied().unwrap_or(floor).max(floor);
    let used = u64::try_from(current.saturating_sub(floor).max(0)).unwrap_or(u64::MAX);
    let step = phys_extent_step_for(used);
    if type_max.saturating_sub(current) < step {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    let end = current.saturating_add(step);
    state.water.insert(key, end);
    Ok((current + 1, end, 0))
  }

  async fn rebase(
    &self,
    key: AutoIdKey,
    min_next_val: i64,
    type_max: i64,
    _budget: TimeoutBudget,
  ) -> AutoResult<i64> {
    if min_next_val > type_max {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    let mut state = self.state.borrow_mut();
    let current = state.water.get(&key).copied().unwrap_or(0);
    let next = current.max(min_next_val);
    // Never materialize the default zero row of a sequence that was only
    // rebased to a non-positive watermark.
    if state.water.contains_key(&key) || next > 0 {
      state.water.insert(key, next);
    }
    Ok(next)
  }

  async fn force_rebase(
    &self,
    key: AutoIdKey,
    next_val: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> AutoResult<i64> {
    self.rebase(key, next_val, type_max, budget).await
  }

  async fn reset(
    &self,
    key: AutoIdKey,
    next_val: i64,
    type_max: i64,
    _budget: TimeoutBudget,
  ) -> AutoResult<i64> {
    if next_val > type_max {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    self.state.borrow_mut().water.insert(key, next_val);
    Ok(next_val)
  }

  async fn remove(&self, key: AutoIdKey, _budget: TimeoutBudget) -> AutoResult<()> {
    self.state.borrow_mut().water.remove(&key);
    Ok(())
  }

  async fn remove_table(
    &self,
    org_id: u64,
    db_id: u64,
    table_id: u64,
    _budget: TimeoutBudget,
  ) -> AutoResult<()> {
    self.state.borrow_mut().water.retain(|key, _| {
      !(key.org_id() == org_id
        && key.db_id() == db_id
        && key.is_column()
        && key.column_table_id() == table_id)
    });
    Ok(())
  }

  async fn remove_org(&self, org_id: u64, _budget: TimeoutBudget) -> AutoResult<()> {
    self
      .state
      .borrow_mut()
      .water
      .retain(|key, _| key.org_id() != org_id);
    Ok(())
  }

  async fn remove_db(&self, org_id: u64, db_id: u64, _budget: TimeoutBudget) -> AutoResult<()> {
    self
      .state
      .borrow_mut()
      .water
      .retain(|key, _| key.org_id() != org_id || key.db_id() != db_id);
    Ok(())
  }
}

/// In-memory store with deterministic pause and failure hooks for one call.
pub struct MockStore {
  inner: MemAutoIdStore,
  pause_after_fetch: Cell<bool>,
  fail_next_fetch: Cell<bool>,
}

impl MockStore {
  /// Creates an empty store with both hooks disarmed.
  pub fn new() -> Self {
    Self {
      inner: MemAutoIdStore::new(),
      pause_after_fetch: Cell::new(false),
      fail_next_fetch: Cell::new(false),
    }
  }

  /// Parks the next successful reservation after it reserved its window.
  pub fn pause_next_fetch(&self) {
    self.pause_after_fetch.set(true);
  }

  /// Fails the next reservation before it touches the watermark.
  pub fn fail_next_fetch(&self) {
    self.fail_next_fetch.set(true);
  }

  /// Number of `fetch_add` calls observed.
  pub fn fetch_cnt(&self) -> u64 {
    self.inner.fetch_cnt()
  }
}

impl Default for MockStore {
  fn default() -> Self {
    Self::new()
  }
}

impl AutoIdStore for MockStore {
  async fn fetch_add(&self, req: FetchReq, budget: TimeoutBudget) -> AutoResult<(i64, i64, u64)> {
    if self.fail_next_fetch.replace(false) {
      return Err(AutoIdErr::Config {
        reason: "injected fetch failure",
      });
    }
    let window = self.inner.fetch_add(req, budget).await?;
    if self.pause_after_fetch.replace(false) {
      hio::yield_now().await;
    }
    Ok(window)
  }

  async fn fetch_phys_extent(
    &self,
    key: AutoIdKey,
    first: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> AutoResult<(i64, i64, u64)> {
    if self.fail_next_fetch.replace(false) {
      return Err(AutoIdErr::Config {
        reason: "injected fetch failure",
      });
    }
    let window = self
      .inner
      .fetch_phys_extent(key, first, type_max, budget)
      .await?;
    if self.pause_after_fetch.replace(false) {
      hio::yield_now().await;
    }
    Ok(window)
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

/// Builds one column key with `table_id` zero so the sequence id survives.
pub fn column(org_id: u64, db_id: u64, seq_id: u64) -> AutoIdKey {
  AutoIdKey::column(
    org_id,
    db_id,
    0,
    u32::try_from(seq_id).expect("sequence id must fit a column id"),
  )
}

/// Builds one column key inside org 1, database 1.
pub fn key(seq_id: u64) -> AutoIdKey {
  column(1, 1, seq_id)
}

/// Builds a cache over [`MockStore`] with the default adaptive policy.
pub fn cache() -> AutoResult<BoundedAutoIdCache<MockStore>> {
  BoundedAutoIdCache::new(MockStore::new(), AutoIdCfg::default())
}

/// Default adaptive window TTL.
pub fn ttl() -> u64 {
  AutoIdCfg::default().ttl_ms
}
