//! Durable auto-increment watermark stores.
//!
//! [`TiKvAutoIdStore`] runs an optimistic read/prewrite/commit loop directly on
//! `SYS_AUTOID`, so a batch reservation never leaves the storage layer.
//! [`MemAutoIdStore`] models the same contract with a local map for deterministic
//! tests and single-node runs.

use core::future::Future;
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_catalog::{autoid_key, autoid_tenant_end, autoid_tenant_prefix};
use anydb_kv::{
  CommitReq, DEFAULT_LOCK_TTL_MS, GetReq, KvClient, KvError, MutationEntry, PrewriteReq, ReadMode,
  RollbackReq, ScanReq,
};
use anydb_kv_proto::kvrpcpb::Assertion;
use hio::time::sleep;
use ihash::HashMap;

use crate::{
  error::{AutoIdErr, Result},
  model::AutoIdKey,
};

/// Conditional-update attempts before a watermark conflict is reported.
const MAX_CAS_ROUND: u32 = 16;
/// Rows deleted by one tenant purge transaction.
const TENANT_SCAN_LIMIT: u32 = 256;
/// Metrics label of an internal auto-increment request.
const REQUEST_SOURCE: &str = "internal_autoid";
/// Smallest jittered retry delay after a watermark conflict.
const CAS_BACKOFF_BASE_MS: u64 = 1;
/// Largest jittered retry delay after a watermark conflict.
const CAS_BACKOFF_CAP_MS: u64 = 16;
/// Non-zero seed of the per-store jitter generator.
const CAS_JITTER_SEED: u64 = 0x9E37_79B9_7F4A_7C15;

/// Durable source of inclusive auto-increment windows.
///
/// `fetch_add` reserves `[start, end]` and advances the monotonic watermark to
/// `end`. `rebase` only raises the watermark, so an explicit identifier inserted
/// by the caller can never be handed out again.
pub trait AutoIdStore {
  /// Reserves at most `step` values and returns the inclusive `(start, end)`.
  fn fetch_add(
    &self,
    key: AutoIdKey,
    step: u64,
    type_max: i64,
  ) -> impl Future<Output = Result<(i64, i64)>> + '_;

  /// Reserves identifiers under an explicit caller statement budget.
  ///
  /// The default implementation ignores the budget for stores that have no
  /// remote round trip; the TiKV store checks it before every attempt.
  fn fetch_add_budget(
    &self,
    key: AutoIdKey,
    step: u64,
    type_max: i64,
    _budget: TimeoutBudget,
  ) -> impl Future<Output = Result<(i64, i64)>> + '_ {
    self.fetch_add(key, step, type_max)
  }

  /// Raises the monotonic watermark to at least `min_next_val`.
  fn rebase(
    &self,
    key: AutoIdKey,
    min_next_val: i64,
    type_max: i64,
  ) -> impl Future<Output = Result<i64>> + '_;

  /// Drops one sequence watermark.
  fn remove(&self, key: AutoIdKey) -> impl Future<Output = Result<()>> + '_;

  /// Drops every sequence watermark of one tenant.
  fn remove_tenant(&self, tenant_id: u64) -> impl Future<Output = Result<()>> + '_;
}

/// In-memory watermark table shared by the cache and its tests.
pub struct MemAutoIdStore {
  state: Rc<RefCell<MemState>>,
  yield_once: Cell<bool>,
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
      yield_once: Cell::new(false),
    }
  }

  /// Makes the next `fetch_add` yield once, exposing the single-flight window.
  pub fn pause_next_fetch(&self) {
    self.yield_once.set(true);
  }

  /// Number of `fetch_add` calls observed.
  pub fn fetch_cnt(&self) -> u64 {
    self.state.borrow().fetch_cnt
  }

  /// Stored watermark of one sequence.
  pub fn watermark(&self, key: AutoIdKey) -> Option<i64> {
    self.state.borrow().water.get(&key).copied()
  }

  /// Number of live sequence watermarks.
  pub fn watermark_cnt(&self) -> usize {
    self.state.borrow().water.len()
  }
}

impl Default for MemAutoIdStore {
  fn default() -> Self {
    Self::new()
  }
}

impl AutoIdStore for MemAutoIdStore {
  async fn fetch_add(&self, key: AutoIdKey, step: u64, type_max: i64) -> Result<(i64, i64)> {
    if self.yield_once.replace(false) {
      hio::yield_now().await;
    }
    if step == 0 {
      return Err(AutoIdErr::BadCount { count: 0 });
    }
    let mut state = self.state.borrow_mut();
    state.fetch_cnt = state.fetch_cnt.saturating_add(1);
    let current = state.water.get(&key).copied().unwrap_or(0);
    if current >= type_max {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    let step = i64::try_from(step).unwrap_or(i64::MAX);
    let end = current.saturating_add(step).min(type_max);
    if end <= current {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    state.water.insert(key, end);
    Ok((current + 1, end))
  }

  async fn rebase(&self, key: AutoIdKey, min_next_val: i64, type_max: i64) -> Result<i64> {
    if min_next_val > type_max {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    let mut state = self.state.borrow_mut();
    let current = state.water.get(&key).copied().unwrap_or(0);
    let next = current.max(min_next_val);
    state.water.insert(key, next);
    Ok(next)
  }

  async fn remove(&self, key: AutoIdKey) -> Result<()> {
    self.state.borrow_mut().water.remove(&key);
    Ok(())
  }

  async fn remove_tenant(&self, tenant_id: u64) -> Result<()> {
    self
      .state
      .borrow_mut()
      .water
      .retain(|key, _| key.tenant_id != tenant_id);
    Ok(())
  }
}

/// TiKV-backed watermark store running directly on `SYS_AUTOID`.
pub struct TiKvAutoIdStore<C> {
  client: C,
  rng: Cell<u64>,
}

impl<C> TiKvAutoIdStore<C> {
  /// Binds the store to one transaction client.
  #[inline]
  pub const fn new(client: C) -> Self {
    Self {
      client,
      rng: Cell::new(CAS_JITTER_SEED),
    }
  }
}

impl<C: KvClient> TiKvAutoIdStore<C> {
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

  /// Prewrites and commits one mutation under `budget`.
  async fn mutate(
    &self,
    key: &[u8],
    start_ts: u64,
    mutation: MutationEntry,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if let Some(kind) = budget.expired_kind(Instant::now()) {
      return Err(AutoIdErr::Kv(KvError::Timeout(kind)));
    }
    let now = Instant::now();
    let resp = match self
      .client
      .prewrite(PrewriteReq {
        mutation_li: vec![mutation],
        primary: key.to_vec(),
        secondary_li: Vec::new(),
        start_ts,
        lock_ttl: DEFAULT_LOCK_TTL_MS,
        txn_size: 1,
        min_commit_ts: 0,
        try_one_pc: true,
        use_async_commit: false,
        max_commit_ts: 0,
        for_update_ts: 0,
        txn_source: 0,
        budget,
        now,
        request_source: Some(REQUEST_SOURCE.into()),
      })
      .await
    {
      Ok(resp) => resp,
      Err(err) => {
        self.rollback(&[key.to_vec()], start_ts, budget).await;
        return Err(err.into());
      }
    };
    if resp.one_pc_commit_ts != 0 {
      return Ok(());
    }
    let key_li = vec![key.to_vec()];
    let commit_ts = match self.client.tso().await {
      Ok(ts) => ts.max(resp.min_commit_ts),
      Err(err) => {
        self.rollback(&key_li, start_ts, budget).await;
        return Err(err.into());
      }
    };
    let commit = self
      .client
      .commit(CommitReq {
        key_li: key_li.clone(),
        start_ts,
        commit_ts,
        primary: key.to_vec(),
        budget,
        now,
        request_source: Some(REQUEST_SOURCE.into()),
      })
      .await;
    if commit.is_err() {
      self.rollback(&key_li, start_ts, budget).await;
    }
    commit?;
    Ok(())
  }

  /// Releases the locks of a failed prewrite or commit, ignoring errors.
  async fn rollback(&self, key_li: &[Vec<u8>], start_ts: u64, budget: TimeoutBudget) {
    let _ = self
      .client
      .rollback(RollbackReq {
        key_li: key_li.to_vec(),
        start_ts,
        for_update_ts: 0,
        budget,
        now: Instant::now(),
      })
      .await;
  }

  /// Sleeps for one bounded, fully jittered retry delay.
  ///
  /// The ceiling doubles per attempt up to [`CAS_BACKOFF_CAP_MS`]; a
  /// deterministic per-store xorshift spreads competing cores over the window
  /// without pulling in a random-number dependency.
  async fn backoff(&self, attempt: u32, budget: &TimeoutBudget) -> Result<()> {
    if let Some(kind) = budget.expired_kind(Instant::now()) {
      return Err(AutoIdErr::Kv(KvError::Timeout(kind)));
    }
    let shift = attempt.min(4);
    let ceiling = CAS_BACKOFF_BASE_MS
      .checked_shl(shift)
      .unwrap_or(CAS_BACKOFF_CAP_MS)
      .min(CAS_BACKOFF_CAP_MS);
    let mut state = self.rng.get();
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    self.rng.set(state);
    let mut dur = Duration::from_millis(1 + state % ceiling);
    if let Some(rem) = budget.remaining_dur(Instant::now()) {
      dur = dur.min(rem);
    }
    if !dur.is_zero() {
      sleep(dur).await;
    }
    if let Some(kind) = budget.expired_kind(Instant::now()) {
      return Err(AutoIdErr::Kv(KvError::Timeout(kind)));
    }
    Ok(())
  }

  /// Prewrites and commits a whole key batch.
  async fn mutate_batch(
    &self,
    primary: &[u8],
    key_li: &[Vec<u8>],
    mutation_li: Vec<MutationEntry>,
    try_one_pc: bool,
  ) -> Result<()> {
    let budget = TimeoutBudget::empty();
    let now = Instant::now();
    let start_ts = self.client.tso().await?;
    let prewrite = self
      .client
      .prewrite(PrewriteReq {
        mutation_li,
        primary: primary.to_vec(),
        secondary_li: Vec::new(),
        start_ts,
        lock_ttl: DEFAULT_LOCK_TTL_MS,
        txn_size: key_li.len() as u64,
        min_commit_ts: 0,
        try_one_pc,
        use_async_commit: false,
        max_commit_ts: 0,
        for_update_ts: 0,
        txn_source: 0,
        budget,
        now,
        request_source: Some(REQUEST_SOURCE.into()),
      })
      .await;
    let resp = match prewrite {
      Ok(resp) => resp,
      Err(err) => {
        self.rollback(key_li, start_ts, budget).await;
        return Err(err.into());
      }
    };
    if resp.one_pc_commit_ts != 0 {
      return Ok(());
    }
    let commit_ts = match self.client.tso().await {
      Ok(ts) => ts.max(resp.min_commit_ts),
      Err(err) => {
        self.rollback(key_li, start_ts, budget).await;
        return Err(err.into());
      }
    };
    let commit = self
      .client
      .commit(CommitReq {
        key_li: key_li.to_vec(),
        start_ts,
        commit_ts,
        primary: primary.to_vec(),
        budget,
        now,
        request_source: Some(REQUEST_SOURCE.into()),
      })
      .await;
    if commit.is_err() {
      self.rollback(key_li, start_ts, budget).await;
    }
    commit?;
    Ok(())
  }
}

impl<C: KvClient> AutoIdStore for TiKvAutoIdStore<C> {
  async fn fetch_add(&self, key: AutoIdKey, step: u64, type_max: i64) -> Result<(i64, i64)> {
    self
      .fetch_add_budget(key, step, type_max, TimeoutBudget::empty())
      .await
  }

  async fn fetch_add_budget(
    &self,
    key: AutoIdKey,
    step: u64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> Result<(i64, i64)> {
    if step == 0 {
      return Err(AutoIdErr::BadCount { count: 0 });
    }
    let raw_key = autoid_key(key.tenant_id, key.db_id, key.seq_id);
    let step = i64::try_from(step).unwrap_or(i64::MAX);
    for attempt in 0..MAX_CAS_ROUND {
      if let Some(kind) = budget.expired_kind(Instant::now()) {
        return Err(AutoIdErr::Kv(KvError::Timeout(kind)));
      }
      let start_ts = self.client.tso().await?;
      let current = self.read(&raw_key, start_ts, budget).await?;
      let seen = current.is_some();
      let current = current.unwrap_or(0);
      if current >= type_max {
        return Err(AutoIdErr::Overflow { max: type_max });
      }
      let end = current.saturating_add(step).min(type_max);
      if end <= current {
        return Err(AutoIdErr::Overflow { max: type_max });
      }
      let assertion = if seen {
        Assertion::Exist
      } else {
        Assertion::NotExist
      };
      let mutation = MutationEntry::put(&raw_key, &end.to_be_bytes()).with_assertion(assertion);
      match self.mutate(&raw_key, start_ts, mutation, budget).await {
        Ok(()) => return Ok((current + 1, end)),
        Err(err) if is_cas_conflict(&err) && attempt + 1 < MAX_CAS_ROUND => {
          self.backoff(attempt, &budget).await?;
        }
        Err(err) if is_cas_conflict(&err) => {}
        Err(err) => return Err(err),
      }
    }
    Err(AutoIdErr::Conflict {
      attempt: MAX_CAS_ROUND,
    })
  }

  async fn rebase(&self, key: AutoIdKey, min_next_val: i64, type_max: i64) -> Result<i64> {
    if min_next_val > type_max {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    let raw_key = autoid_key(key.tenant_id, key.db_id, key.seq_id);
    let budget = TimeoutBudget::empty();
    for attempt in 0..MAX_CAS_ROUND {
      let start_ts = self.client.tso().await?;
      let current = self.read(&raw_key, start_ts, budget).await?;
      let seen = current.is_some();
      let current = current.unwrap_or(0);
      if current >= min_next_val {
        return Ok(current);
      }
      if min_next_val <= 0 {
        return Ok(0);
      }
      let assertion = if seen {
        Assertion::Exist
      } else {
        Assertion::NotExist
      };
      let mutation =
        MutationEntry::put(&raw_key, &min_next_val.to_be_bytes()).with_assertion(assertion);
      match self.mutate(&raw_key, start_ts, mutation, budget).await {
        Ok(()) => return Ok(min_next_val),
        Err(err) if is_cas_conflict(&err) && attempt + 1 < MAX_CAS_ROUND => {
          self.backoff(attempt, &budget).await?;
        }
        Err(err) if is_cas_conflict(&err) => {}
        Err(err) => return Err(err),
      }
    }
    Err(AutoIdErr::Conflict {
      attempt: MAX_CAS_ROUND,
    })
  }

  async fn remove(&self, key: AutoIdKey) -> Result<()> {
    let raw_key = autoid_key(key.tenant_id, key.db_id, key.seq_id);
    let start_ts = self.client.tso().await?;
    self
      .mutate(
        &raw_key,
        start_ts,
        MutationEntry::delete(&raw_key),
        TimeoutBudget::empty(),
      )
      .await?;
    Ok(())
  }

  async fn remove_tenant(&self, tenant_id: u64) -> Result<()> {
    let begin = autoid_tenant_prefix(tenant_id);
    let end = autoid_tenant_end(tenant_id);
    loop {
      let ts = self.client.tso().await?;
      let pair_li = self
        .client
        .scan(ScanReq {
          begin: begin.clone(),
          end: end.clone(),
          limit: TENANT_SCAN_LIMIT,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: REQUEST_SOURCE.into(),
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
        })
        .await?;
      if pair_li.is_empty() {
        return Ok(());
      }
      let Some(primary) = pair_li.first().map(|(key, _)| key.clone()) else {
        return Ok(());
      };
      let key_li: Vec<Vec<u8>> = pair_li.into_iter().map(|(key, _)| key).collect();
      let mutation_li: Vec<MutationEntry> = key_li
        .iter()
        .map(|key| MutationEntry::delete(key))
        .collect();
      self
        .mutate_batch(&primary, &key_li, mutation_li, false)
        .await?;
    }
  }
}

/// Whether one failure means another writer won the watermark CAS.
fn is_cas_conflict(error: &AutoIdErr) -> bool {
  matches!(
    error,
    AutoIdErr::Kv(KvError::Conflict)
      | AutoIdErr::Kv(KvError::KeyLocked(_))
      | AutoIdErr::Kv(KvError::Deadlock)
  )
}

/// Decodes one fixed-width big-endian watermark.
fn decode_watermark(raw: &[u8]) -> Result<i64> {
  let buf: [u8; 8] = raw
    .get(..8)
    .ok_or(AutoIdErr::CorruptWatermark)?
    .try_into()
    .map_err(|_| AutoIdErr::CorruptWatermark)?;
  let value = i64::from_be_bytes(buf);
  if value < 0 {
    return Err(AutoIdErr::CorruptWatermark);
  }
  Ok(value)
}
