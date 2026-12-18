#![allow(clippy::too_many_arguments)]

//! TiKV implementation of the protocol-agnostic admin control plane.

use core::array::from_fn;
use std::time::Instant;

use anydb_base::{EngineKind, KeyBound, KeyRange, OrgId, TimeoutBudget};
use anydb_kv::{GetReq, KvClient, ReadMode, ScanReq, TiKvTxn, TxnCfg, TxnMode};
use anydb_org::{Error as AnydbOrgError, TiKvOrgStore};
use anydb_usage::ENGINE_CNT;

use crate::error::{Error, Result};

mod bill;
mod frozen;
mod group;
mod org;
mod usage;

const MAX_PAGE_LIMIT: usize = 1024;
const REQUEST_SOURCE: &str = "admin_plane";

/// TiKV-backed control plane over directory and `<prefix>_sys` admin tables.
#[derive(Clone)]
pub struct TiKvAdminPlane<B: KvClient + Clone + 'static> {
  control: B,
  org: TiKvOrgStore<B>,
  platform_org: Option<(OrgId, String)>,
  engine_slot: [Option<B>; ENGINE_CNT],
}

impl<B: KvClient + Clone + 'static> TiKvAdminPlane<B> {
  /// Creates an admin control plane over the system/control KV client `control`.
  #[must_use]
  pub fn new(control: B) -> Self {
    let org = TiKvOrgStore::new(control.clone());
    Self {
      control,
      org,
      platform_org: None,
      engine_slot: from_fn(|_| None),
    }
  }

  /// Configures the trusted platform system organization identity for gap recovery.
  #[must_use]
  pub fn with_platform_org(mut self, org_id: OrgId, name: impl Into<String>) -> Self {
    self.platform_org = Some((org_id, name.into()));
    self
  }

  /// Attaches an engine data-plane KV client for usage gap recovery.
  #[must_use]
  pub fn with_engine(mut self, engine: EngineKind, client: B) -> Self {
    self.engine_slot[engine as usize] = Some(client);
    self
  }

  /// Returns a reference to the underlying control-plane KV client.
  #[must_use]
  pub const fn control(&self) -> &B {
    &self.control
  }

  /// Returns a reference to the underlying directory store.
  #[must_use]
  pub const fn org_store(&self) -> &TiKvOrgStore<B> {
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
    let begin = match range.begin {
      KeyBound::Unbounded => Vec::new(),
      KeyBound::Included(key) | KeyBound::Excluded(key) => key,
    };
    let end = match range.end {
      KeyBound::Unbounded => Vec::new(),
      KeyBound::Included(key) | KeyBound::Excluded(key) => key,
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
