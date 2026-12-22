//! KV implementation of the protocol-agnostic admin control plane.

use core::array::from_fn;
use std::time::Instant;

use anydb_base::{EngineKind, KeyRange, MetaUsageCtx, OrgId, TimeoutBudget};
use anydb_kv_spi::{KeyRange as KvKeyRange, KvErr, KvStore, KvTxn};
use anydb_org::{Error as AnydbOrgError, OrgStore};
use anydb_usage::ENGINE_CNT;
use hlc_clock::HlcTs;

use crate::error::{Error, Result};

mod frozen;
mod org;
mod usage;

const MAX_PAGE_LIMIT: usize = 1024;

/// KV-backed control plane over directory and `<prefix>_sys` admin tables.
#[derive(Clone)]
pub struct KvAdminPlane<B: KvStore + Clone + 'static> {
  control: B,
  org: OrgStore<B, MetaUsageCtx>,
  platform_org: (OrgId, String),
  engine_slot: [Option<B>; ENGINE_CNT],
}

impl<B: KvStore + Clone + 'static> KvAdminPlane<B> {
  /// Creates an admin control plane over `control` bound to the trusted
  /// platform organization `(platform_org_id, platform_name)`.
  ///
  /// Gap recovery compares the authenticated operator against this mandatory
  /// platform binding, so construction cannot fall back to self-asserted
  /// organization values.
  #[must_use]
  pub fn new(control: B, platform_org_id: OrgId, platform_name: impl Into<String>) -> Self {
    let org = OrgStore::with_meta_usage(control.clone(), MetaUsageCtx::new());
    Self {
      control,
      org,
      platform_org: (platform_org_id, platform_name.into()),
      engine_slot: from_fn(|_| None),
    }
  }

  /// Routes committed admin org-store metadata deltas into an explicit context.
  #[must_use]
  pub fn with_meta_usage(mut self, meta_usage: MetaUsageCtx) -> Self {
    self.org = OrgStore::with_meta_usage(self.control.clone(), meta_usage);
    self
  }

  /// Attaches an engine data-plane KV backend.
  #[must_use]
  pub fn with_engine(mut self, engine: EngineKind, client: B) -> Self {
    self.engine_slot[engine as usize] = Some(client);
    self
  }

  /// Returns the bound trusted platform organization `(id, name)`.
  #[must_use]
  pub fn platform_org(&self) -> (OrgId, &str) {
    (self.platform_org.0, self.platform_org.1.as_str())
  }

  /// Returns a reference to the underlying control-plane KV backend.
  #[must_use]
  pub const fn control(&self) -> &B {
    &self.control
  }

  /// Returns a reference to the underlying directory store.
  #[must_use]
  pub const fn org_store(&self) -> &OrgStore<B, MetaUsageCtx> {
    &self.org
  }

  pub(crate) fn check_budget(budget: TimeoutBudget) -> Result<()> {
    if let Some(kind) = budget.expired_kind(Instant::now()) {
      return Err(Error::Org(AnydbOrgError::Timeout(kind)));
    }
    Ok(())
  }

  pub(crate) fn budget_deadline(budget: TimeoutBudget) -> Result<Option<Instant>> {
    Self::check_budget(budget)?;
    Ok(budget.effective_deadline())
  }

  pub(crate) fn map_kv_err(err: KvErr, budget: TimeoutBudget) -> Error {
    if matches!(err, KvErr::LockTimeout)
      && let Some(kind) = budget.expired_kind(Instant::now())
    {
      return Error::Org(AnydbOrgError::Timeout(kind));
    }
    Error::Kv(err)
  }

  pub(crate) const fn page_limit(limit: usize) -> usize {
    if limit == 0 {
      return 256;
    }
    if limit > MAX_PAGE_LIMIT {
      return MAX_PAGE_LIMIT;
    }
    limit
  }

  pub(crate) async fn snapshot_ts(&self, budget: TimeoutBudget) -> Result<HlcTs> {
    let txn = self.begin_txn(budget).await?;
    let ts = txn.start_ts();
    let _ = txn.rollback().await;
    Ok(ts)
  }

  /// Opens one MVCC storage transaction under `budget`.
  pub async fn begin_txn(&self, budget: TimeoutBudget) -> Result<B::Txn> {
    let deadline = Self::budget_deadline(budget)?;
    self
      .control
      .begin(deadline)
      .await
      .map_err(|err| Self::map_kv_err(err, budget))
  }

  pub async fn get_at(
    &self,
    key: Vec<u8>,
    ts: HlcTs,
    budget: TimeoutBudget,
  ) -> Result<Option<Vec<u8>>> {
    let deadline = Self::budget_deadline(budget)?;
    self
      .control
      .get(&key, Some(ts), deadline)
      .await
      .map_err(|err| Self::map_kv_err(err, budget))
  }

  pub async fn get_one(&self, key: Vec<u8>, budget: TimeoutBudget) -> Result<Option<Vec<u8>>> {
    let deadline = Self::budget_deadline(budget)?;
    self
      .control
      .get(&key, None, deadline)
      .await
      .map_err(|err| Self::map_kv_err(err, budget))
  }

  pub async fn batch_get_at(
    &self,
    key_li: Vec<Vec<u8>>,
    ts: HlcTs,
    budget: TimeoutBudget,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    let deadline = Self::budget_deadline(budget)?;
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    self
      .control
      .batch_get(&key_ref_li, Some(ts), deadline)
      .await
      .map_err(|err| Self::map_kv_err(err, budget))
  }

  pub async fn scan_range_at(
    &self,
    range: KeyRange,
    limit: u32,
    ts: HlcTs,
    budget: TimeoutBudget,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let deadline = Self::budget_deadline(budget)?;
    let Some((begin, end)) = range.try_to_kv_bounds() else {
      return Ok(Vec::new());
    };
    let kv_range = KvKeyRange::forward(begin, end, limit as usize);
    let pair_li = self
      .control
      .scan(&kv_range, Some(ts), deadline)
      .await
      .map_err(|err| Self::map_kv_err(err, budget))?;
    Ok(
      pair_li
        .into_iter()
        .map(|pair| (pair.key, pair.val))
        .collect(),
    )
  }

  pub async fn scan_range(
    &self,
    range: KeyRange,
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let deadline = Self::budget_deadline(budget)?;
    let Some((begin, end)) = range.try_to_kv_bounds() else {
      return Ok(Vec::new());
    };
    let kv_range = KvKeyRange::forward(begin, end, limit as usize);
    let pair_li = self
      .control
      .scan(&kv_range, None, deadline)
      .await
      .map_err(|err| Self::map_kv_err(err, budget))?;
    Ok(
      pair_li
        .into_iter()
        .map(|pair| (pair.key, pair.val))
        .collect(),
    )
  }
}
