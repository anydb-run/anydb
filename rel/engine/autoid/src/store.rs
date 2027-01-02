//! Durable auto-increment watermark stores.
//!
//! [`KvAutoIdStore`] runs an optimistic read/mutate/commit loop directly on
//! `SYS_AUTOID`, so a batch reservation never leaves the storage layer. The
//! commit itself is delegated to the shared catalog transaction kernel.

use core::future::Future;

use anydb_base::{
  Error as BaseError, TimeoutBudget, hlc_to_tso_u64, now_instant, phys_extent_step_for,
};
use anydb_catalog::{
  CatalogMutation, Error as CatalogError, autoid_db_end, autoid_db_prefix, autoid_key,
  autoid_org_end, autoid_org_prefix, autoid_table_end, autoid_table_prefix, commit_txn_mutations,
  is_cas_conflict,
};
use anydb_spi_kv::{KeyRange, KvErr, KvStore, KvTxn, WriteCond};
use hio_ctrl::cas_backoff_wait;

use crate::{
  cache::AutoIdSlot,
  error::{AutoIdErr, Result},
  model::AutoIdKey,
};

/// Conditional-update attempts before a watermark conflict is reported.
const MAX_CAS_ROUND: u32 = 16;
/// Rows deleted by one org or database purge transaction.
const PURGE_SCAN_LIMIT: usize = 256;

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
/// `end`. `rebase` and `force_rebase` only raise the watermark, so an explicit
/// identifier inserted by the caller can never be handed out again. `reset`
/// rewrites it in either direction for `TRUNCATE ... RESTART IDENTITY`,
/// `setval` and `ALTER SEQUENCE ... RESTART`.
pub trait AutoIdStore {
  /// Reserves identifiers under the caller statement budget and returns
  /// `(start, end, commit_ts)`.
  ///
  /// MVCC-backed stores return the committed timestamp so delayed CDC
  /// invalidations from older commits cannot evict a newer reserved window.
  /// Non-MVCC stores return `0`.
  fn fetch_add(
    &self,
    req: FetchReq,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<(i64, i64, u64)>> + '_;

  /// Atomically reserves the next contiguous physical table extent using the
  /// authoritative watermark read inside the same transaction.
  ///
  /// Returns `(start, end_inclusive, commit_ts)`.
  fn fetch_phys_extent(
    &self,
    key: AutoIdKey,
    first: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<(i64, i64, u64)>> + '_;

  /// Raises the monotonic watermark to at least `min_next_val`.
  fn rebase(
    &self,
    key: AutoIdKey,
    min_next_val: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<i64>> + '_;

  /// Raises the watermark to at least `next_val` and never lowers it.
  ///
  /// A caller that must not regress an already reserved range uses this
  /// monotonic advance instead of [`Self::reset`].
  fn force_rebase(
    &self,
    key: AutoIdKey,
    next_val: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<i64>> + '_;

  /// Rewrites the watermark exactly, including a downward reset.
  fn reset(
    &self,
    key: AutoIdKey,
    next_val: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<i64>> + '_;

  /// Drops one sequence watermark.
  fn remove(&self, key: AutoIdKey, budget: TimeoutBudget) -> impl Future<Output = Result<()>> + '_;

  /// Writes a reset marker row that broadcasts a cluster-wide window eviction
  /// without moving the durable watermark.
  fn touch_reset_marker(
    &self,
    key: AutoIdKey,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> + '_ {
    let _ = (key, budget);
    async move { Ok(()) }
  }

  /// Drops every column watermark of one logical table.
  fn remove_table(
    &self,
    org_id: u64,
    db_id: u64,
    table_id: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> + '_;

  /// Drops every sequence watermark of one org.
  fn remove_org(&self, org_id: u64, budget: TimeoutBudget)
  -> impl Future<Output = Result<()>> + '_;

  /// Drops every sequence watermark of one `(org, database)` pair.
  fn remove_db(
    &self,
    org_id: u64,
    db_id: u64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>> + '_;
}

/// Storage-backed watermark store running directly on `SYS_AUTOID`.
///
/// The store owns one cloneable [`KvStore`] handle instead of borrowing a shared
/// reference, matching `KvUsageStore`.
pub struct KvAutoIdStore<B: KvStore> {
  client: B,
}

impl<B: KvStore> KvAutoIdStore<B> {
  /// Binds the store to one owned storage backend.
  #[inline]
  pub fn new(client: B) -> Self {
    Self { client }
  }
}

impl<B: KvStore> KvAutoIdStore<B> {
  /// Validates that `sub_id` does not collide with the reset marker bit.
  fn check_sub_id(key: AutoIdKey) -> Result<()> {
    if key.sub_id & AutoIdSlot::RESET_MARKER_BIT != 0 {
      return Err(AutoIdErr::Config {
        reason: "auto-id sub_id reserves reset marker bit",
      });
    }
    Ok(())
  }

  /// Key of the reset marker row sharing one sequence's object prefix.
  fn reset_marker_key(key: AutoIdKey) -> Result<Vec<u8>> {
    Self::check_sub_id(key)?;
    Ok(autoid_key(
      key.org_id,
      key.db_id,
      key.kind,
      key.object_id,
      key.sub_id | AutoIdSlot::RESET_MARKER_BIT,
    ))
  }

  /// Reads one watermark inside an open transaction.
  async fn read_txn(txn: &B::Txn, key: &[u8], budget: TimeoutBudget) -> Result<Option<i64>> {
    let deadline = budget.effective_deadline_checked()?;
    let raw = txn
      .get(key, deadline)
      .await
      .map_err(|err| map_kv_timeout(err, budget))?;
    match raw.as_deref() {
      Some(bytes) => Ok(Some(decode_watermark(bytes)?)),
      None => Ok(None),
    }
  }

  /// Deletes every watermark of one half-open key range.
  async fn purge_range(&self, begin: Vec<u8>, end: Vec<u8>, budget: TimeoutBudget) -> Result<()> {
    let mut attempt = 0_u32;
    loop {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self
        .client
        .begin(deadline)
        .await
        .map_err(|err| map_kv_timeout(err, budget))?;
      let pair_li = match txn
        .scan(
          &KeyRange::forward(begin.clone(), end.clone(), PURGE_SCAN_LIMIT),
          deadline,
        )
        .await
      {
        Ok(pair_li) => pair_li,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(map_kv_timeout(err, budget));
        }
      };
      if pair_li.is_empty() {
        let _ = txn.rollback().await;
        return Ok(());
      }
      let mutation_li: Vec<CatalogMutation> = pair_li
        .iter()
        .map(|pair| CatalogMutation::delete(&pair.key))
        .collect();
      match commit_txn_mutations(&self.client, txn, mutation_li, budget)
        .await
        .map_err(|err| map_catalog_err(err, budget))
      {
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

impl<B: KvStore> AutoIdStore for KvAutoIdStore<B> {
  async fn fetch_add(&self, req: FetchReq, budget: TimeoutBudget) -> Result<(i64, i64, u64)> {
    if req.step == 0 {
      return Err(AutoIdErr::BadCount { count: 0 });
    }
    if req.min_count == 0 {
      return Err(AutoIdErr::EmptyBatch);
    }
    Self::check_sub_id(req.key)?;
    let step = i64::try_from(req.step).map_err(|_| AutoIdErr::BadCount { count: req.step })?;
    let min_count = i64::try_from(req.min_count).map_err(|_| AutoIdErr::BadCount {
      count: req.min_count,
    })?;
    let raw_key = autoid_key(
      req.key.org_id,
      req.key.db_id,
      req.key.kind,
      req.key.object_id,
      req.key.sub_id,
    );
    let floor = req.first.saturating_sub(1);
    for attempt in 0..MAX_CAS_ROUND {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self
        .client
        .begin(deadline)
        .await
        .map_err(|err| map_kv_timeout(err, budget))?;
      let seen = match Self::read_txn(&txn, &raw_key, budget).await {
        Ok(seen) => seen,
        Err(err) if is_auto_conflict(&err) && attempt + 1 < MAX_CAS_ROUND => {
          let _ = txn.rollback().await;
          backoff(attempt, budget).await?;
          continue;
        }
        Err(err) if is_auto_conflict(&err) => {
          let _ = txn.rollback().await;
          continue;
        }
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      let current = seen.unwrap_or(floor).max(floor);
      // All-or-nothing: never advance the durable watermark to `type_max` when
      // fewer than `min_count` identifiers remain, or the final values would be
      // burned for every other core and node.
      if req.type_max.saturating_sub(current) < min_count {
        let _ = txn.rollback().await;
        return Err(AutoIdErr::Overflow { max: req.type_max });
      }
      let end = current.saturating_add(step).min(req.type_max);
      if end <= current {
        let _ = txn.rollback().await;
        return Err(AutoIdErr::Overflow { max: req.type_max });
      }
      let cond = if seen.is_some() {
        WriteCond::IfPresent
      } else {
        WriteCond::IfAbsent
      };
      let mutation = CatalogMutation::put(&raw_key, &end.to_be_bytes()).with_cond(cond);
      match commit_txn_mutations(&self.client, txn, vec![mutation], budget)
        .await
        .map_err(|err| map_catalog_err(err, budget))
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

  async fn fetch_phys_extent(
    &self,
    key: AutoIdKey,
    first: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> Result<(i64, i64, u64)> {
    Self::check_sub_id(key)?;
    let raw_key = autoid_key(key.org_id, key.db_id, key.kind, key.object_id, key.sub_id);
    let floor = first.saturating_sub(1);
    for attempt in 0..MAX_CAS_ROUND {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self
        .client
        .begin(deadline)
        .await
        .map_err(|err| map_kv_timeout(err, budget))?;
      let seen = match Self::read_txn(&txn, &raw_key, budget).await {
        Ok(seen) => seen,
        Err(err) if is_auto_conflict(&err) && attempt + 1 < MAX_CAS_ROUND => {
          let _ = txn.rollback().await;
          backoff(attempt, budget).await?;
          continue;
        }
        Err(err) if is_auto_conflict(&err) => {
          let _ = txn.rollback().await;
          continue;
        }
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      let current = seen.unwrap_or(floor).max(floor);
      let used = u64::try_from(current.saturating_sub(floor).max(0)).unwrap_or(u64::MAX);
      let step = phys_extent_step_for(used);
      if type_max.saturating_sub(current) < step {
        // Never emit a partial extent: every persisted extent must keep a valid length.
        let _ = txn.rollback().await;
        return Err(AutoIdErr::Overflow { max: type_max });
      }
      let end = current.saturating_add(step);
      let cond = if seen.is_some() {
        WriteCond::IfPresent
      } else {
        WriteCond::IfAbsent
      };
      let mutation = CatalogMutation::put(&raw_key, &end.to_be_bytes()).with_cond(cond);
      match commit_txn_mutations(&self.client, txn, vec![mutation], budget)
        .await
        .map_err(|err| map_catalog_err(err, budget))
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
    Self::check_sub_id(key)?;
    if min_next_val < 0 {
      return Err(AutoIdErr::Config {
        reason: "auto-id rebase value must be non-negative",
      });
    }
    if min_next_val > type_max {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    let raw_key = autoid_key(key.org_id, key.db_id, key.kind, key.object_id, key.sub_id);
    for attempt in 0..MAX_CAS_ROUND {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self
        .client
        .begin(deadline)
        .await
        .map_err(|err| map_kv_timeout(err, budget))?;
      let seen = match Self::read_txn(&txn, &raw_key, budget).await {
        Ok(seen) => seen,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      let current = seen.unwrap_or(0);
      if current >= min_next_val {
        let _ = txn.rollback().await;
        return Ok(current);
      }
      let cond = if seen.is_some() {
        WriteCond::IfPresent
      } else {
        WriteCond::IfAbsent
      };
      let mutation = CatalogMutation::put(&raw_key, &min_next_val.to_be_bytes()).with_cond(cond);
      match commit_txn_mutations(&self.client, txn, vec![mutation], budget)
        .await
        .map_err(|err| map_catalog_err(err, budget))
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
    // Both operations only raise the watermark; `rebase` already returns the
    // resident value when it is ahead, so the alias keeps one CAS loop.
    self.rebase(key, next_val, type_max, budget).await
  }

  async fn reset(
    &self,
    key: AutoIdKey,
    next_val: i64,
    type_max: i64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    Self::check_sub_id(key)?;
    if next_val < 0 {
      return Err(AutoIdErr::Config {
        reason: "auto-id reset value must be non-negative",
      });
    }
    if next_val > type_max {
      return Err(AutoIdErr::Overflow { max: type_max });
    }
    let raw_key = autoid_key(key.org_id, key.db_id, key.kind, key.object_id, key.sub_id);
    let marker_key = Self::reset_marker_key(key)?;
    for attempt in 0..MAX_CAS_ROUND {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self
        .client
        .begin(deadline)
        .await
        .map_err(|err| map_kv_timeout(err, budget))?;
      let seen = match Self::read_txn(&txn, &raw_key, budget).await {
        Ok(seen) => seen,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      let cond = if seen.is_some() {
        WriteCond::IfPresent
      } else {
        WriteCond::IfAbsent
      };
      let mutation_li = vec![
        CatalogMutation::put(&raw_key, &next_val.to_be_bytes()).with_cond(cond),
        CatalogMutation::put(&marker_key, &next_val.to_be_bytes()),
      ];
      match commit_txn_mutations(&self.client, txn, mutation_li, budget)
        .await
        .map_err(|err| map_catalog_err(err, budget))
      {
        Ok(_commit_ts) => return Ok(next_val),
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
    let raw_key = autoid_key(key.org_id, key.db_id, key.kind, key.object_id, key.sub_id);
    let marker_key = Self::reset_marker_key(key)?;
    for attempt in 0..MAX_CAS_ROUND {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self
        .client
        .begin(deadline)
        .await
        .map_err(|err| map_kv_timeout(err, budget))?;
      let mutation_li = vec![
        CatalogMutation::delete(&raw_key),
        CatalogMutation::delete(&marker_key),
      ];
      match commit_txn_mutations(&self.client, txn, mutation_li, budget)
        .await
        .map_err(|err| map_catalog_err(err, budget))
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

  async fn touch_reset_marker(&self, key: AutoIdKey, budget: TimeoutBudget) -> Result<()> {
    let deadline = budget.effective_deadline_checked()?;
    let marker_key = Self::reset_marker_key(key)?;
    let txn = self
      .client
      .begin(deadline)
      .await
      .map_err(|err| map_kv_timeout(err, budget))?;
    let ts = match hlc_to_tso_u64(txn.start_ts()) {
      Ok(ts) => ts,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(map_catalog_err(CatalogError::Wire(err), budget));
      }
    };
    let value = ts.to_be_bytes();
    commit_txn_mutations(
      &self.client,
      txn,
      vec![CatalogMutation::put(&marker_key, &value)],
      budget,
    )
    .await
    .map_err(|err| map_catalog_err(err, budget))?;
    Ok(())
  }

  async fn remove_table(
    &self,
    org_id: u64,
    db_id: u64,
    table_id: u64,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self
      .purge_range(
        autoid_table_prefix(org_id, db_id, table_id),
        autoid_table_end(org_id, db_id, table_id),
        budget,
      )
      .await
  }

  async fn remove_org(&self, org_id: u64, budget: TimeoutBudget) -> Result<()> {
    self
      .purge_range(autoid_org_prefix(org_id), autoid_org_end(org_id), budget)
      .await
  }

  async fn remove_db(&self, org_id: u64, db_id: u64, budget: TimeoutBudget) -> Result<()> {
    self
      .purge_range(
        autoid_db_prefix(org_id, db_id),
        autoid_db_end(org_id, db_id),
        budget,
      )
      .await
  }
}

/// Maps `KvErr::LockTimeout` onto the exact expired `TimeoutKind` when available.
fn map_kv_timeout(err: KvErr, budget: TimeoutBudget) -> AutoIdErr {
  if matches!(err, KvErr::LockTimeout)
    && let Some(kind) = budget.expired_kind(now_instant())
  {
    return AutoIdErr::Timeout(kind);
  }
  AutoIdErr::Kv(err)
}

/// Translates catalog transaction errors back onto [`AutoIdErr`].
fn map_catalog_err(err: CatalogError, budget: TimeoutBudget) -> AutoIdErr {
  match err {
    CatalogError::Kv(kv) => map_kv_timeout(kv, budget),
    CatalogError::Wire(BaseError::Timeout(kind)) => AutoIdErr::Timeout(kind),
    CatalogError::CorruptValue => AutoIdErr::CorruptWatermark,
    other => AutoIdErr::Kv(KvErr::Internal(other.to_string().into_boxed_str())),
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
  cas_backoff_wait(attempt, budget.effective_deadline())
    .await
    .map_err(|err| match budget.backoff_error(err) {
      BaseError::Timeout(kind) => AutoIdErr::Timeout(kind),
      other => AutoIdErr::Kv(KvErr::Internal(other.to_string().into_boxed_str())),
    })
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
