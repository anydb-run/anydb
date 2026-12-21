//! TiKV implementation of the protocol-agnostic admin control plane.

use core::array::from_fn;
use std::time::Instant;

use anydb_base::{EngineKind, KeyRange, MetaUsageCtx, OrgId, TimeoutBudget};
use anydb_kv::{GetReq, KvClient, ReadMode, ScanReq, TiKvTxn, TxnCfg, TxnMode};
use anydb_org::{Error as AnydbOrgError, TiKvOrgStore};
use anydb_usage::ENGINE_CNT;

use crate::error::{Error, Result};

mod frozen;
mod org;
mod usage;

const MAX_PAGE_LIMIT: usize = 1024;
const REQUEST_SOURCE: &str = "admin_plane";

/// TiKV-backed control plane over directory and `<prefix>_sys` admin tables.
#[derive(Clone)]
pub struct TiKvAdminPlane<B: KvClient + Clone + 'static> {
  control: B,
  org: TiKvOrgStore<B, MetaUsageCtx>,
  platform_org: (OrgId, String),
  engine_slot: [Option<B>; ENGINE_CNT],
}

impl<B: KvClient + Clone + 'static> TiKvAdminPlane<B> {
  /// Creates an admin control plane over `control` bound to the trusted
  /// platform organization `(platform_org_id, platform_name)`.
  ///
  /// Gap recovery compares the authenticated operator against this mandatory
  /// platform binding, so construction cannot fall back to self-asserted
  /// organization values.
  #[must_use]
  pub fn new(control: B, platform_org_id: OrgId, platform_name: impl Into<String>) -> Self {
    let org = TiKvOrgStore::with_meta_usage(control.clone(), MetaUsageCtx::new());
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
    self.org = TiKvOrgStore::with_meta_usage(self.control.clone(), meta_usage);
    self
  }

  /// Attaches an engine data-plane KV client.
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

  /// Returns a reference to the underlying control-plane KV client.
  #[must_use]
  pub const fn control(&self) -> &B {
    &self.control
  }

  /// Returns a reference to the underlying directory store.
  #[must_use]
  pub const fn org_store(&self) -> &TiKvOrgStore<B, MetaUsageCtx> {
    &self.org
  }

  pub(crate) fn check_budget(budget: TimeoutBudget) -> Result<()> {
    if let Some(kind) = budget.expired_kind(Instant::now()) {
      return Err(Error::Org(AnydbOrgError::Timeout(kind)));
    }
    Ok(())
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

  pub async fn get_at(
    &self,
    key: Vec<u8>,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<Vec<u8>>> {
    Self::check_budget(budget)?;
    let mut val_li = self
      .control
      .get(GetReq {
        key_li: vec![key],
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(REQUEST_SOURCE.into()),
      })
      .await?;
    Ok(val_li.pop().flatten())
  }

  pub async fn get_one(&self, key: Vec<u8>, budget: TimeoutBudget) -> Result<Option<Vec<u8>>> {
    Self::check_budget(budget)?;
    let ts = self.control.tso().await?;
    self.get_at(key, ts, budget).await
  }

  pub async fn batch_get_at(
    &self,
    key_li: Vec<Vec<u8>>,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    Self::check_budget(budget)?;
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    Ok(
      self
        .control
        .get(GetReq {
          key_li,
          ts,
          mode: ReadMode::Leader,
          budget,
          now: Instant::now(),
          request_source: Some(REQUEST_SOURCE.into()),
        })
        .await?,
    )
  }

  pub async fn scan_range_at(
    &self,
    range: KeyRange,
    limit: u32,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    Self::check_budget(budget)?;
    let Some((begin, end)) = range.try_to_kv_bounds() else {
      return Ok(Vec::new());
    };
    Ok(
      self
        .control
        .scan(ScanReq {
          begin,
          end,
          limit,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: false,
          request_source: REQUEST_SOURCE.into(),
          budget,
          now: Instant::now(),
        })
        .await?,
    )
  }

  pub async fn scan_range(
    &self,
    range: KeyRange,
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    Self::check_budget(budget)?;
    let ts = self.control.tso().await?;
    self.scan_range_at(range, limit, ts, budget).await
  }

  pub async fn begin_optimistic(&self, budget: TimeoutBudget) -> Result<TiKvTxn<B>> {
    Self::check_budget(budget)?;
    Ok(
      TiKvTxn::begin(self.control.clone(), TxnCfg::optimistic(), budget)
        .await?
        .with_request_source(REQUEST_SOURCE),
    )
  }

  pub async fn begin_pessimistic(&self, budget: TimeoutBudget) -> Result<TiKvTxn<B>> {
    Self::check_budget(budget)?;
    let cfg = TxnCfg {
      mode: TxnMode::Pessimistic,
      ..TxnCfg::new()
    };
    Ok(
      TiKvTxn::begin(self.control.clone(), cfg, budget)
        .await?
        .with_request_source(REQUEST_SOURCE),
    )
  }
}
