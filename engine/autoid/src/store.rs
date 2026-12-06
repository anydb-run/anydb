//! Durable auto-increment watermark stores.
//!
//! [`TiKvAutoIdStore`] runs an optimistic read/prewrite/commit loop directly on
//! `SYS_AUTOID`, so a batch reservation never leaves the storage layer. The
//! commit itself is delegated to the single catalog transaction kernel, which
//! owns 1PC selection, `already_committed` detection and phase-two safety.
//! [`MemAutoIdStore`] models the same contract with a local map for deterministic
//! tests and single-node runs.

use core::future::Future;
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_catalog::{
  autoid_key, autoid_tenant_end, autoid_tenant_prefix, commit_mutation_li_at, is_cas_conflict,
};
use anydb_kv::{GetReq, KvClient, KvError, MutationEntry, ReadMode, ScanReq};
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
/// Largest jittered retry delay after a watermark conflict, in microseconds.
const CAS_BACKOFF_CAP_US: u64 = 16_000;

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
/// by the caller can never be handed out again.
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

  /// Raises the monotonic watermark to at least `min_next_val`.
  fn rebase(
    &self,
    key: AutoIdKey,
    min_next_val: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<i64>> + '_;

  /// Drops one sequence watermark.
  fn remove(&self, key: AutoIdKey, budget: TimeoutBudget) -> impl Future<Output = Result<()>> + '_;

  /// Drops every sequence watermark of one tenant.
  fn remove_tenant(
    &self,
    tenant_id: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> + '_;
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

  /// Deterministic test hook that makes the next `fetch_add` yield once.
  ///
  /// Only the in-memory store exposes it; the TiKV store never checks it.
  #[doc(hidden)]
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
  async fn fetch_add(&self, req: FetchReq) -> Result<(i64, i64)> {
    if self.yield_once.replace(false) {
      hio::yield_now().await;
    }
    if req.step == 0 {
      return Err(AutoIdErr::BadCount { count: 0 });
    }
    if req.min_count == 0 {
      return Err(AutoIdErr::EmptyBatch);
    }
    let mut state = self.state.borrow_mut();
    state.fetch_cnt = state.fetch_cnt.saturating_add(1);
    let floor = req.first.saturating_sub(1);
    let current = state
      .water
      .get(&req.key)
      .copied()
      .unwrap_or(floor)
      .max(floor);
    let min_count = i64::try_from(req.min_count).unwrap_or(i64::MAX);
    if req.type_max.saturating_sub(current) < min_count {
      return Err(AutoIdErr::Overflow { max: req.type_max });
    }
    let step = i64::try_from(req.step).unwrap_or(i64::MAX);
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

  async fn remove(&self, key: AutoIdKey, _budget: TimeoutBudget) -> Result<()> {
    self.state.borrow_mut().water.remove(&key);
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
}

/// TiKV-backed watermark store running directly on `SYS_AUTOID`.
///
/// The client is shared with the owning executor, so constructing an allocator
/// never requires a cloneable backend.
pub struct TiKvAutoIdStore<C> {
  client: Rc<C>,
}

impl<C> TiKvAutoIdStore<C> {
  /// Binds the store to one shared transaction client.
  #[inline]
  pub fn new(client: Rc<C>) -> Self {
    Self { client }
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

  /// Prewrites and commits one mutation at an existing snapshot through the
  /// shared transaction kernel.
  async fn mutate(
    &self,
    start_ts: u64,
    mutation_li: Vec<MutationEntry>,
    primary: &[u8],
    budget: TimeoutBudget,
  ) -> Result<()> {
    let fut = commit_mutation_li_at(
      self.client.as_ref(),
      start_ts,
      mutation_li,
      primary,
      budget,
      REQUEST_SOURCE,
    );
    Box::pin(fut).await?;
    Ok(())
  }

  /// Sleeps for one bounded, fully jittered retry delay.
  ///
  /// Attempt zero already carries sub-millisecond jitter, so competing cores
  /// and nodes spread their retries instead of waking in lockstep.
  async fn backoff(&self, attempt: u32, budget: &TimeoutBudget) -> Result<()> {
    check_budget(budget)?;
    let shift = attempt.min(4);
    let ceiling = 1_000_u64
      .checked_shl(shift)
      .unwrap_or(CAS_BACKOFF_CAP_US)
      .min(CAS_BACKOFF_CAP_US);
    let mut dur = Duration::from_micros(fastrand::u64(1..=ceiling));
    if let Some(rem) = budget.remaining_dur(Instant::now()) {
      dur = dur.min(rem);
    }
    if !dur.is_zero() {
      sleep(dur).await;
    }
    check_budget(budget)
  }
}

impl<C: KvClient> AutoIdStore for TiKvAutoIdStore<C> {
  async fn fetch_add(&self, req: FetchReq) -> Result<(i64, i64)> {
    self.fetch_add_budget(req, TimeoutBudget::empty()).await
  }

  async fn fetch_add_budget(&self, req: FetchReq, budget: TimeoutBudget) -> Result<(i64, i64)> {
    if req.step == 0 {
      return Err(AutoIdErr::BadCount { count: 0 });
    }
    if req.min_count == 0 {
      return Err(AutoIdErr::EmptyBatch);
    }
    let raw_key = autoid_key(req.key.tenant_id, req.key.db_id, req.key.seq_id);
    let step = i64::try_from(req.step).unwrap_or(i64::MAX);
    let min_count = i64::try_from(req.min_count).unwrap_or(i64::MAX);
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
        Ok(()) => return Ok((current + 1, end)),
        Err(err) if is_auto_conflict(&err) && attempt + 1 < MAX_CAS_ROUND => {
          self.backoff(attempt, &budget).await?;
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
        Ok(()) => return Ok(min_next_val),
        Err(err) if is_auto_conflict(&err) && attempt + 1 < MAX_CAS_ROUND => {
          self.backoff(attempt, &budget).await?;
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
        Ok(()) => return Ok(()),
        Err(err) if is_auto_conflict(&err) && attempt + 1 < MAX_CAS_ROUND => {
          self.backoff(attempt, &budget).await?;
        }
        Err(err) if is_auto_conflict(&err) => {}
        Err(err) => return Err(err),
      }
    }
    Err(AutoIdErr::Conflict {
      attempt: MAX_CAS_ROUND,
    })
  }

  async fn remove_tenant(&self, tenant_id: u64, budget: TimeoutBudget) -> Result<()> {
    let begin = autoid_tenant_prefix(tenant_id);
    let end = autoid_tenant_end(tenant_id);
    loop {
      check_budget(&budget)?;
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
        Ok(()) => {}
        Err(err) if is_auto_conflict(&err) => {
          self.backoff(0, &budget).await?;
        }
        Err(err) => return Err(err),
      }
    }
  }
}

/// Whether one failure means another writer won the watermark CAS.
fn is_auto_conflict(err: &AutoIdErr) -> bool {
  match err {
    AutoIdErr::Kv(inner) => is_cas_conflict(inner),
    _ => false,
  }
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
