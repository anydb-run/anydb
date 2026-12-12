//! Deterministic in-memory auto-increment store shared by the integration tests.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_autoid::{AutoIdErr, AutoIdKey, AutoIdStore, FetchReq, Result as AutoResult};
use anydb_base::TimeoutBudget;
use ihash::HashMap;

/// In-memory watermark table.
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
    _budget: TimeoutBudget,
  ) -> AutoResult<i64> {
    if next_val > type_max {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    let target = next_val.max(0);
    let mut state = self.state.borrow_mut();
    let current = state.water.get(&key).copied().unwrap_or(0);
    if current >= target {
      return Ok(current);
    }
    state.water.insert(key, target);
    Ok(target)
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
    let next = next_val.max(0);
    self.state.borrow_mut().water.insert(key, next);
    Ok(next)
  }

  async fn remove(&self, key: AutoIdKey, _budget: TimeoutBudget) -> AutoResult<()> {
    self.state.borrow_mut().water.remove(&key);
    Ok(())
  }

  async fn remove_table(
    &self,
    tenant_id: u64,
    db_id: u64,
    table_id: u64,
    _budget: TimeoutBudget,
  ) -> AutoResult<()> {
    self.state.borrow_mut().water.retain(|key, _| {
      !(key.tenant_id() == tenant_id
        && key.db_id() == db_id
        && key.is_column()
        && key.column_table_id() == table_id)
    });
    Ok(())
  }

  async fn remove_tenant(&self, tenant_id: u64, _budget: TimeoutBudget) -> AutoResult<()> {
    self
      .state
      .borrow_mut()
      .water
      .retain(|key, _| key.tenant_id() != tenant_id);
    Ok(())
  }

  async fn remove_db(&self, tenant_id: u64, db_id: u64, _budget: TimeoutBudget) -> AutoResult<()> {
    self
      .state
      .borrow_mut()
      .water
      .retain(|key, _| key.tenant_id() != tenant_id || key.db_id() != db_id);
    Ok(())
  }
}
