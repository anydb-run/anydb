//! Durable auto-increment watermark stores.
//!
//! [`TiKvAutoIdStore`] runs an optimistic read/prewrite/commit loop directly on
//! `SYS_AUTOID`, so a batch reservation never leaves the storage layer. The
//! commit itself is delegated to the single catalog transaction kernel, which
//! owns 1PC selection, `already_committed` detection and phase-two safety.
//! [`MemAutoIdStore`] models the same contract with a local map for deterministic
//! tests and single-node runs.

use core::future::Future;
use std::{cell::RefCell, rc::Rc, time::Instant};

use anydb_base::{TimeoutBudget, cas_backoff_wait};
use anydb_catalog::{
  autoid_key, autoid_table_end, autoid_table_prefix, autoid_tenant_end, autoid_tenant_prefix,
  commit_mutation_li_at, is_cas_conflict,
};
use anydb_kv::{GetReq, KvClient, KvError, MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use ihash::HashMap;

use crate::{
  error::{AutoIdErr, Result},
  model::AutoIdKey,
};

/// Conditional-update attempts before a watermark conflict is reported.
const MAX_CAS_ROUND: u32 = 16;
/// Rows deleted by one tenant or database purge transaction.
const PURGE_SCAN_LIMIT: u32 = 256;
/// Metrics label of an internal auto-increment request.
const REQUEST_SOURCE: &str = "internal_autoid";

/// One reservation request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FetchReq {
  /// Sequence identity.
  pub key: AutoIdKey,
  /// Requested window size.
  pub step: u64,
  /// Minimum identifiers the reservation must hold, or the call fails before
  /// advancing the durable watermark.
  pub min_count: u64,
  /// Smallest identifier this domain may hand out.
  pub first: i64,
  /// Largest identifier this domain can represent.
  pub type_max: i64,
}

impl FetchReq {
  /// Builds one reservation request.
  #[inline]
  pub const fn new(key: AutoIdKey, step: u64, min_count: u64, first: i64, type_max: i64) -> Self {
    Self {
      key,
      step,
      min_count,
      first,
      type_max,
    }
  }
}

/// Durable source of inclusive auto-increment windows.
///
/// `fetch_add` reserves `[start, end]` and advances the monotonic watermark to
/// `end`. `rebase` only raises the watermark, so an explicit identifier inserted
/// by the caller can never be handed out again. `force_rebase` rewrites it in
/// either direction for `TRUNCATE ... RESTART IDENTITY` and `setval`.
pub trait AutoIdStore {
  /// Reserves at most `step` values and returns the inclusive `(start, end)`.
  fn fetch_add(&self, req: FetchReq) -> impl Future<Output = Result<(i64, i64)>> + '_;

  /// Reserves identifiers under an explicit caller statement budget.
  fn fetch_add_budget(
    &self,
    req: FetchReq,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<(i64, i64)>> + '_ {
    self.fetch_add(req)
  }

  /// Reserves identifiers under an explicit caller statement budget and returns
  /// `(start, end, commit_ts)`.
  ///
  /// MVCC-backed stores return the committed TSO so delayed CDC invalidations
  /// from older commits cannot evict a newer reserved window. Non-MVCC stores
  /// default to `0`.
  fn fetch_add_versioned(
    &self,
    req: FetchReq,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<(i64, i64, u64)>> + '_ {
    async move {
      let (start, end) = self.fetch_add_budget(req, budget).await?;
      Ok((start, end, 0))
    }
  }

  /// Raises the monotonic watermark to at least `min_next_val`.
  fn rebase(
    &self,
    key: AutoIdKey,
    min_next_val: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<i64>> + '_;

  /// Rewrites the watermark exactly, including a downward reset.
  fn force_rebase(
    &self,
    key: AutoIdKey,
    next_val: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<i64>> + '_;

  /// Drops one sequence watermark.
  fn remove(&self, key: AutoIdKey, budget: TimeoutBudget) -> impl Future<Output = Result<()>> + '_;

  /// Drops every column watermark of one logical table.
  fn remove_table(
    &self,
    tenant_id: u64,
    db_id: u64,
    table_id: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> + '_;

  /// Drops every sequence watermark of one tenant.
  fn remove_tenant(
    &self,
    tenant_id: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> + '_;

  /// Drops every sequence watermark of one `(tenant, database)` pair.
  fn remove_db(
    &self,
    tenant_id: u64,
    db_id: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> + '_;
}

/// In-memory watermark table shared by the cache and its tests.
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
  async fn fetch_add(&self, req: FetchReq) -> Result<(i64, i64)> {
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
    Ok((current + 1, end))
  }

  async fn rebase(
    &self,
    key: AutoIdKey,
    min_next_val: i64,
    type_max: i64,
    _budget: TimeoutBudget,
  ) -> Result<i64> {
    if min_next_val > type_max {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    let mut state = self.state.borrow_mut();
    let current = state.water.get(&key).copied();
    let current = current.unwrap_or(0);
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
  ) -> Result<i64> {
    if next_val > type_max {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    let next = next_val.max(0);
    self.state.borrow_mut().water.insert(key, next);
    Ok(next)
  }

  async fn remove(&self, key: AutoIdKey, _budget: TimeoutBudget) -> Result<()> {
    self.state.borrow_mut().water.remove(&key);
    Ok(())
  }

  async fn remove_table(
    &self,
    tenant_id: u64,
    db_id: u64,
    table_id: u64,
    _budget: TimeoutBudget,
  ) -> Result<()> {
    self.state.borrow_mut().water.retain(|key, _| {
      !(key.tenant_id == tenant_id
        && key.db_id == db_id
        && key.is_column()
        && key.column_table_id() == table_id)
    });
    Ok(())
  }

  async fn remove_tenant(&self, tenant_id: u64, _budget: TimeoutBudget) -> Result<()> {
    self
      .state
      .borrow_mut()
      .water
      .retain(|key, _| key.tenant_id != tenant_id);
    Ok(())
  }

  async fn remove_db(&self, tenant_id: u64, db_id: u64, _budget: TimeoutBudget) -> Result<()> {
    self
      .state
      .borrow_mut()
      .water
      .retain(|key, _| key.tenant_id != tenant_id || key.db_id != db_id);
    Ok(())
  }
}

/// Ownership conversion accepted by [`TiKvAutoIdStore::new`].
///
/// A caller that already owns a client passes it directly; a legacy caller that
/// keeps the client behind an `Rc` hands over one cheap handle clone. The store
/// itself always owns a plain `B`.
pub trait IntoAutoIdClient<B> {
  /// Converts `self` into the owned client.
  fn into_client(self) -> B;
}

impl<B: KvClient> IntoAutoIdClient<B> for B {
  #[inline]
  fn into_client(self) -> B {
    self
  }
}

impl<B: KvClient> IntoAutoIdClient<B> for Rc<B> {
  #[inline]
  fn into_client(self) -> B {
    (*self).clone()
  }
}

/// TiKV-backed watermark store running directly on `SYS_AUTOID`.
///
/// The store owns one cloneable client handle instead of borrowing a shared
/// `Rc`, matching `TiKvUsageStore`.
pub struct TiKvAutoIdStore<B: KvClient> {
  client: B,
}

impl<B: KvClient> TiKvAutoIdStore<B> {
  /// Binds the store to one owned transaction client.
  #[inline]
  pub fn new(client: impl IntoAutoIdClient<B>) -> Self {
    Self {
      client: client.into_client(),
    }
  }
}

impl<B: KvClient> TiKvAutoIdStore<B> {
  /// Reads one watermark at `start_ts`.
  async fn read(&self, key: &[u8], start_ts: u64, budget: TimeoutBudget) -> Result<Option<i64>> {
    let value_li = self
      .client
      .get(GetReq {
        key_li: vec![key.to_vec()],
        ts: start_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(REQUEST_SOURCE.into()),
      })
      .await?;
    match value_li.first().and_then(|value| value.as_deref()) {
      Some(raw) => Ok(Some(decode_watermark(raw)?)),
      None => Ok(None),
    }
  }

  /// Prewrites and commits one mutation at an existing snapshot through the
  /// shared transaction kernel and returns its commit timestamp.
  async fn mutate(
    &self,
    start_ts: u64,
    mutation_li: Vec<MutationEntry>,
    primary: &[u8],
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let commit_ts = commit_mutation_li_at(
      &self.client,
      start_ts,
      mutation_li,
      primary,
      budget,
      REQUEST_SOURCE,
    )
    .await?;
    Ok(commit_ts)
  }

  /// Deletes every watermark of one half-open key range.
  async fn purge_range(&self, begin: Vec<u8>, end: Vec<u8>, budget: TimeoutBudget) -> Result<()> {
    let mut attempt = 0_u32;
    loop {
      check_budget(&budget)?;
      let ts = self.client.tso().await?;
      let pair_li = self
        .client
        .scan(ScanReq {
          begin: begin.clone(),
          end: end.clone(),
          limit: PURGE_SCAN_LIMIT,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: REQUEST_SOURCE.into(),
          budget,
          now: Instant::now(),
        })
        .await?;
      let Some(primary) = pair_li.first().map(|(key, _)| key.clone()) else {
        return Ok(());
      };
      let mutation_li: Vec<MutationEntry> = pair_li
        .iter()
        .map(|(key, _)| MutationEntry::delete(key))
        .collect();
      match self.mutate(ts, mutation_li, &primary, budget).await {
        Ok(_commit_ts) => attempt = 0,
        Err(err) if is_auto_conflict(&err) => {
          attempt = attempt.saturating_add(1);
          if attempt >= MAX_CAS_ROUND {
            return Err(AutoIdErr::Conflict {
              attempt: MAX_CAS_ROUND,
            });
          }
          backoff(attempt, budget).await?;
        }
        Err(err) => return Err(err),
      }
    }
  }
}

impl<C: KvClient> AutoIdStore for TiKvAutoIdStore<C> {
  async fn fetch_add(&self, req: FetchReq) -> Result<(i64, i64)> {
    self.fetch_add_budget(req, TimeoutBudget::empty()).await
  }

  async fn fetch_add_budget(&self, req: FetchReq, budget: TimeoutBudget) -> Result<(i64, i64)> {
    let (start, end, _) = self.fetch_add_versioned(req, budget).await?;
    Ok((start, end))
  }

  async fn fetch_add_versioned(
    &self,
    req: FetchReq,
    budget: TimeoutBudget,
  ) -> Result<(i64, i64, u64)> {
    if req.step == 0 {
      return Err(AutoIdErr::BadCount { count: 0 });
    }
    if req.min_count == 0 {
      return Err(AutoIdErr::EmptyBatch);
    }
    let step = i64::try_from(req.step).map_err(|_| AutoIdErr::BadCount { count: req.step })?;
    let min_count = i64::try_from(req.min_count).map_err(|_| AutoIdErr::BadCount {
      count: req.min_count,
    })?;
    let raw_key = autoid_key(req.key.tenant_id, req.key.db_id, req.key.seq_id);
    let floor = req.first.saturating_sub(1);
    for attempt in 0..MAX_CAS_ROUND {
      check_budget(&budget)?;
      let start_ts = self.client.tso().await?;
      let seen = self.read(&raw_key, start_ts, budget).await?;
      let current = seen.unwrap_or(floor).max(floor);
      // All-or-nothing: never advance the durable watermark to `type_max` when
      // fewer than `min_count` identifiers remain, or the final values would be
      // burned for every other core and node.
      if req.type_max.saturating_sub(current) < min_count {
        return Err(AutoIdErr::Overflow { max: req.type_max });
      }
      let end = current.saturating_add(step).min(req.type_max);
      if end <= current {
        return Err(AutoIdErr::Overflow { max: req.type_max });
      }
      let assertion = if seen.is_some() {
        Assertion::Exist
      } else {
        Assertion::NotExist
      };
      let mutation = MutationEntry::put(&raw_key, &end.to_be_bytes()).with_assertion(assertion);
      match self
        .mutate(start_ts, vec![mutation], &raw_key, budget)
        .await
      {
        Ok(commit_ts) => return Ok((current + 1, end, commit_ts)),
        Err(err) if is_auto_conflict(&err) && attempt + 1 < MAX_CAS_ROUND => {
          backoff(attempt, budget).await?;
        }
        Err(err) if is_auto_conflict(&err) => {}
        Err(err) => return Err(err),
      }
    }
    Err(AutoIdErr::Conflict {
      attempt: MAX_CAS_ROUND,
    })
  }

  async fn rebase(
    &self,
    key: AutoIdKey,
    min_next_val: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    if min_next_val > type_max {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    let raw_key = autoid_key(key.tenant_id, key.db_id, key.seq_id);
    for attempt in 0..MAX_CAS_ROUND {
      check_budget(&budget)?;
      let start_ts = self.client.tso().await?;
      let seen = self.read(&raw_key, start_ts, budget).await?;
      let current = seen.unwrap_or(0);
      if current >= min_next_val {
        return Ok(current);
      }
      let assertion = if seen.is_some() {
        Assertion::Exist
      } else {
        Assertion::NotExist
      };
      let mutation =
        MutationEntry::put(&raw_key, &min_next_val.to_be_bytes()).with_assertion(assertion);
      match self
        .mutate(start_ts, vec![mutation], &raw_key, budget)
        .await
      {
        Ok(_commit_ts) => return Ok(min_next_val),
        Err(err) if is_auto_conflict(&err) && attempt + 1 < MAX_CAS_ROUND => {
          backoff(attempt, budget).await?;
        }
        Err(err) if is_auto_conflict(&err) => {}
        Err(err) => return Err(err),
      }
    }
    Err(AutoIdErr::Conflict {
      attempt: MAX_CAS_ROUND,
    })
  }

  async fn force_rebase(
    &self,
    key: AutoIdKey,
    next_val: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    if next_val > type_max {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    let next = next_val.max(0);
    let raw_key = autoid_key(key.tenant_id, key.db_id, key.seq_id);
    for attempt in 0..MAX_CAS_ROUND {
      check_budget(&budget)?;
      let start_ts = self.client.tso().await?;
      let seen = self.read(&raw_key, start_ts, budget).await?;
      let assertion = if seen.is_some() {
        Assertion::Exist
      } else {
        Assertion::NotExist
      };
      let mutation = MutationEntry::put(&raw_key, &next.to_be_bytes()).with_assertion(assertion);
      match self
        .mutate(start_ts, vec![mutation], &raw_key, budget)
        .await
      {
        Ok(_commit_ts) => return Ok(next),
        Err(err) if is_auto_conflict(&err) && attempt + 1 < MAX_CAS_ROUND => {
          backoff(attempt, budget).await?;
        }
        Err(err) if is_auto_conflict(&err) => {}
        Err(err) => return Err(err),
      }
    }
    Err(AutoIdErr::Conflict {
      attempt: MAX_CAS_ROUND,
    })
  }

  async fn remove(&self, key: AutoIdKey, budget: TimeoutBudget) -> Result<()> {
    let raw_key = autoid_key(key.tenant_id, key.db_id, key.seq_id);
    for attempt in 0..MAX_CAS_ROUND {
      check_budget(&budget)?;
      let start_ts = self.client.tso().await?;
      match self
        .mutate(
          start_ts,
          vec![MutationEntry::delete(&raw_key)],
          &raw_key,
          budget,
        )
        .await
      {
        Ok(_commit_ts) => return Ok(()),
        Err(err) if is_auto_conflict(&err) && attempt + 1 < MAX_CAS_ROUND => {
          backoff(attempt, budget).await?;
        }
        Err(err) if is_auto_conflict(&err) => {}
        Err(err) => return Err(err),
      }
    }
    Err(AutoIdErr::Conflict {
      attempt: MAX_CAS_ROUND,
    })
  }

  async fn remove_table(
    &self,
    tenant_id: u64,
    db_id: u64,
    table_id: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .purge_range(
        autoid_table_prefix(tenant_id, db_id, table_id),
        autoid_table_end(tenant_id, db_id, table_id),
        budget,
      )
      .await
  }

  async fn remove_tenant(&self, tenant_id: u64, budget: TimeoutBudget) -> Result<()> {
    self
      .purge_range(
        autoid_tenant_prefix(tenant_id),
        autoid_tenant_end(tenant_id),
        budget,
      )
      .await
  }

  async fn remove_db(&self, tenant_id: u64, db_id: u64, budget: TimeoutBudget) -> Result<()> {
    let mut begin = autoid_tenant_prefix(tenant_id);
    begin.extend_from_slice(&db_id.to_be_bytes());
    let end = match db_id.checked_add(1) {
      Some(next) => {
        let mut end = autoid_tenant_prefix(tenant_id);
        end.extend_from_slice(&next.to_be_bytes());
        end
      }
      None => autoid_tenant_end(tenant_id),
    };
    self.purge_range(begin, end, budget).await
  }
}

/// Whether one failure means another writer won the watermark CAS.
fn is_auto_conflict(err: &AutoIdErr) -> bool {
  match err {
    AutoIdErr::Kv(inner) => is_cas_conflict(inner),
    _ => false,
  }
}

/// Sleeps one shared fully-jittered retry delay under the statement budget.
async fn backoff(attempt: u32, budget: TimeoutBudget) -> Result<()> {
  cas_backoff_wait(attempt, budget)
    .await
    .map_err(|err| AutoIdErr::Kv(err.into()))
}

/// Fails fast when the caller statement budget already expired.
fn check_budget(budget: &TimeoutBudget) -> Result<()> {
  if let Some(kind) = budget.expired_kind(Instant::now()) {
    return Err(AutoIdErr::Kv(KvError::Timeout(kind)));
  }
  Ok(())
}

/// Decodes one fixed-width big-endian watermark, rejecting trailing bytes.
fn decode_watermark(raw: &[u8]) -> Result<i64> {
  let buf: [u8; 8] = raw.try_into().map_err(|_| AutoIdErr::CorruptWatermark)?;
  let value = i64::from_be_bytes(buf);
  if value < 0 {
    return Err(AutoIdErr::CorruptWatermark);
  }
  Ok(value)
}
