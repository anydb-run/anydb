//! KV implementation of the protocol-agnostic admin control plane over R03 static tables.

use core::array::from_fn;
use std::time::Instant;

use anydb_base::{
  DatabaseId as BaseDatabaseId, KeyRange, MetaUsageCtx, MetaUsageDelta, OrgId, TimeoutBudget, Tso,
};
use anydb_rel_sys::{GlobalAllocRow, GlobalAllocRowKey};
use anydb_spi_kv::{KeyRange as KvKeyRange, KvErr, KvStore, KvTxn};
use anydb_spi_rel::{RelErr, RelStaticTable, ShardKey, TableSchema};
use anydb_spi_type::{DatabaseId, DeadlineMs, EngineId, SchemaId, TableId, TenantId};
use anydb_store::{KvRelEngine, KvRelTxn};
use anydb_usage::ENGINE_CNT;
use hlc_clock::HlcTs;

use crate::{
  error::{Error, Result},
  key::{
    ALLOC_CREDENTIAL, ALLOC_PRINCIPAL, ALLOC_RESOURCE, ALLOC_TENANT, mount_admin_rel,
    table_shard_range,
  },
};

mod db;
mod frozen;
mod org;
mod usage;
mod user;

const MAX_PAGE_LIMIT: usize = 1024;

#[inline]
const fn engine_slot_idx(engine: EngineId) -> usize {
  (engine.get() as usize) % ENGINE_CNT
}

/// KV-backed admin control plane over R03 static tables (`anydb_rel_sys`).
#[derive(Clone)]
pub struct KvAdminPlane<B: KvStore + Clone + 'static> {
  control: B,
  rel: KvRelEngine<B>,
  platform_org: (OrgId, String),
  engine_slot: [Option<B>; ENGINE_CNT],
  meta_usage: Option<MetaUsageCtx>,
}

impl<B: KvStore + Clone + 'static> KvAdminPlane<B> {
  /// Creates an admin control plane over `control` bound to the trusted
  /// platform organization `(platform_org_id, platform_name)`.
  #[must_use]
  pub fn new(control: B, platform_org_id: OrgId, platform_name: impl Into<String>) -> Self {
    let rel = mount_admin_rel(control.clone());
    Self {
      control,
      rel,
      platform_org: (platform_org_id, platform_name.into()),
      engine_slot: from_fn(|_| None),
      meta_usage: None,
    }
  }

  /// Routes committed admin control-plane metadata deltas into an explicit context.
  #[must_use]
  pub fn with_meta_usage(mut self, meta_usage: MetaUsageCtx) -> Self {
    self.meta_usage = Some(meta_usage);
    self
  }

  /// Attaches an engine data-plane KV backend.
  #[must_use]
  pub fn with_engine(mut self, engine: EngineId, client: B) -> Self {
    self.engine_slot[engine_slot_idx(engine)] = Some(client);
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

  /// Returns a reference to the mounted R03 relational engine.
  #[must_use]
  pub const fn rel_engine(&self) -> &KvRelEngine<B> {
    &self.rel
  }

  pub(crate) fn meter_meta(&self, org_id: OrgId, db_id: BaseDatabaseId, delta: MetaUsageDelta) {
    if let Some(ctx) = &self.meta_usage
      && !delta.is_zero()
    {
      ctx.record(org_id, db_id, delta);
    }
  }

  pub(crate) fn check_budget(budget: TimeoutBudget) -> Result<()> {
    if let Some(kind) = budget.expired_kind(Instant::now()) {
      return Err(Error::Timeout(kind));
    }
    Ok(())
  }

  pub(crate) fn budget_deadline(budget: TimeoutBudget) -> Result<Option<DeadlineMs>> {
    budget
      .effective_deadline_ms(Instant::now())
      .map_err(|err| match err {
        anydb_base::Error::Timeout(kind) => Error::Timeout(kind),
        _ => Error::Timeout(anydb_base::TimeoutKind::Statement),
      })
  }

  pub(crate) fn map_kv_err(err: KvErr, budget: TimeoutBudget) -> Error {
    if matches!(err, KvErr::LockTimeout)
      && let Some(kind) = budget.expired_kind(Instant::now())
    {
      return Error::Timeout(kind);
    }
    Error::Kv(err)
  }

  pub(crate) fn map_rel_err(err: RelErr, budget: TimeoutBudget) -> Error {
    match err {
      RelErr::Kv(kv) => Self::map_kv_err(*kv, budget),
      RelErr::UniqueViolation { .. } | RelErr::AlreadyExists(_) => Error::DuplicateName,
      _ => Error::Corrupt,
    }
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

  /// Opens one R03 relational transaction anchored on `(tenant_id, table_id)`.
  pub(crate) async fn begin_rel(
    &self,
    tenant_id: u64,
    table_id: TableId,
    budget: TimeoutBudget,
  ) -> Result<KvRelTxn<B>> {
    Self::check_budget(budget)?;
    self
      .rel
      .begin(
        TenantId::new(tenant_id.max(1)).unwrap_or(TenantId::ROOT),
        DatabaseId::new(0),
        SchemaId::new(0),
        table_id,
      )
      .await
      .map_err(|err| Self::map_rel_err(err, budget))
  }

  /// Allocates a strictly monotonic `u64` identifier from R03 `global_alloc` (`250`) inside `txn`.
  pub(crate) async fn alloc_id(
    txn: &mut KvRelTxn<B>,
    category: u8,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let existing = GlobalAllocRow::get(txn, &GlobalAllocRowKey { category })
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    let default_seed = match category {
      ALLOC_TENANT | ALLOC_PRINCIPAL | ALLOC_CREDENTIAL => 2,
      ALLOC_RESOURCE => 1,
      _ => 1,
    };
    let allocated = existing.map_or(default_seed, |row| row.next_id.max(1));
    let next_row = GlobalAllocRow {
      category,
      next_id: allocated.saturating_add(1),
    };
    GlobalAllocRow::put(txn, &next_row)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    Ok(allocated)
  }

  pub(crate) fn commit_tso(commit_res: &anydb_spi_kv::CommitRes) -> Option<Tso> {
    Tso::compose(
      commit_res.commit_ts.physical_ms,
      u64::from(commit_res.commit_ts.logical),
    )
    .ok()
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

  pub(crate) async fn purge_table_shard(
    &self,
    schema: &'static TableSchema,
    shard: ShardKey,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let range = table_shard_range(schema, shard)?;
    let Some((begin, end)) = range.try_to_kv_bounds() else {
      return Ok(());
    };
    let deadline = Self::budget_deadline(budget)?;
    let fence = self
      .control
      .shard_fence(&begin)
      .map_err(|err| Self::map_kv_err(err, budget))?;
    self
      .control
      .delete_range(&[fence], &begin, &end, deadline)
      .await
      .map_err(|err| Self::map_kv_err(err, budget))?;
    Ok(())
  }
}
