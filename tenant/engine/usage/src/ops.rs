//! O(1) summary reads, lazy monthly queries and atomic lifecycle primitives over
//! R03 `usage_rollup` (table 12) and `usage_pub` (table 13).

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, UserId};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_type::EngineId;
use hio_sync::AbortToken;
use ihash::HashMap;

use crate::{
  KvUsageStore, Result, UsageTarget,
  cancel::ensure_live,
  key::{
    GRANULARITY_LIFETIME, GRANULARITY_MONTH, SUBJECT_DB, SUBJECT_TENANT, SUBJECT_USER,
    decode_usage_rollup_row, month_end_hour, usage_rollup_key,
  },
  kv::map_kv_err,
  summary::{DbSummary, MonthSummary, OrgSpaceSummary, UserSpaceSummary, month_chain},
};

mod lifecycle;
mod quota;
mod rollup;

pub use quota::normalize_quota_policies;
pub(crate) use rollup::{
  db_summary_from_rollups, db_summary_with_incarnation, decode_opt_rollup, decode_rollup_pair,
  push_db_summary_with_incarnation, push_month_summary_mutations, push_org_space_mutations,
  push_user_space_mutations, settle_space_months, subtract_db_from_org, subtract_db_from_user,
};
pub use rollup::{
  month_summary_from_rollups, try_org_space_from_rollups, try_user_space_from_rollups,
};

/// Secondary granularity slot storing metadata bytes & table count alongside lifetime rollups.
pub(crate) const GRANULARITY_META_EXTRA: u8 = 4;

#[inline]
pub(crate) fn target_engine_id(target: UsageTarget) -> EngineId {
  match target {
    UsageTarget::Sys => EngineId::SYS,
    UsageTarget::Engine(id) => id,
  }
}

pub(crate) type TxnBatchMap = HashMap<Vec<u8>, Option<Vec<u8>>>;

#[derive(Debug, Clone, Copy)]
pub(crate) struct SubjectScope {
  pub(crate) tenant_id: u64,
  pub(crate) subject_kind: u8,
  pub(crate) subject_id: u64,
  pub(crate) engine: EngineId,
}

/// Usage-plane target, organization, deadline and cancellation for one call.
#[derive(Debug, Clone, Copy)]
pub struct UsageCtx<'a> {
  /// Storage target that owns the usage keyspace.
  pub target: UsageTarget,
  /// Organization whose summaries are read or mutated.
  pub org_id: OrgId,
  /// Per-statement deadline budget.
  pub budget: TimeoutBudget,
  /// Cancellation token checked before backend work.
  pub abort: &'a AbortToken,
}

pub(crate) async fn read_many_txn<T: KvTxn>(
  txn: &T,
  key_li: &[Vec<u8>],
  budget: TimeoutBudget,
) -> Result<TxnBatchMap> {
  if key_li.is_empty() {
    return Ok(HashMap::default());
  }
  let deadline = budget.effective_deadline_checked()?;
  let ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
  let val_li = txn
    .batch_get(&ref_li, deadline)
    .await
    .map_err(|err| map_kv_err(err, budget))?;
  let mut out = HashMap::default();
  for (key, val) in key_li.iter().cloned().zip(val_li) {
    out.insert(key, val);
  }
  Ok(out)
}

impl<B: KvStore + 'static> KvUsageStore<B> {
  pub(crate) async fn read_db_summary_raw(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<DbSummary>> {
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let engine = target_engine_id(target);
    let base_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_DB,
      db_id.get(),
      engine.get(),
      GRANULARITY_LIFETIME,
      0,
    );
    let extra_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_DB,
      db_id.get(),
      engine.get(),
      GRANULARITY_META_EXTRA,
      0,
    );
    let deadline = budget.effective_deadline_checked()?;
    let val_li = backend
      .batch_get(&[base_key.as_slice(), extra_key.as_slice()], None, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))?;
    let Some(base_raw) = val_li.first().and_then(Option::as_deref) else {
      return Ok(None);
    };
    let base = decode_usage_rollup_row(base_key.as_slice(), base_raw)?;
    let extra = val_li
      .get(1)
      .and_then(Option::as_deref)
      .map(|raw| decode_usage_rollup_row(extra_key.as_slice(), raw))
      .transpose()?;
    Ok(Some(db_summary_from_rollups(&base, extra.as_ref())?))
  }

  /// Reads one visible database summary in O(1).
  pub async fn read_db_summary(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    db_id: DatabaseId,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<DbSummary>> {
    let summary = self
      .read_db_summary_raw(target, org_id, db_id, budget, abort)
      .await?;
    Ok(summary.filter(|value| !value.is_retired()))
  }

  /// Reads one user real-time space summary in O(1).
  pub async fn read_user_space(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    user_id: UserId,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<UserSpaceSummary>> {
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let engine = target_engine_id(target);
    let base_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_USER,
      user_id.get(),
      engine.get(),
      GRANULARITY_LIFETIME,
      0,
    );
    let extra_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_USER,
      user_id.get(),
      engine.get(),
      GRANULARITY_META_EXTRA,
      0,
    );
    let deadline = budget.effective_deadline_checked()?;
    let val_li = backend
      .batch_get(&[base_key.as_slice(), extra_key.as_slice()], None, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))?;
    let Some(base_raw) = val_li.first().and_then(Option::as_deref) else {
      return Ok(None);
    };
    let base = decode_usage_rollup_row(base_key.as_slice(), base_raw)?;
    let extra = val_li
      .get(1)
      .and_then(Option::as_deref)
      .map(|raw| decode_usage_rollup_row(extra_key.as_slice(), raw))
      .transpose()?;
    Ok(Some(try_user_space_from_rollups(&base, extra.as_ref())?))
  }

  /// Reads one organization real-time space summary in O(1).
  pub async fn read_org_space(
    &self,
    target: UsageTarget,
    org_id: OrgId,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<OrgSpaceSummary>> {
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let engine = target_engine_id(target);
    let base_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_TENANT,
      org_id.get(),
      engine.get(),
      GRANULARITY_LIFETIME,
      0,
    );
    let extra_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_TENANT,
      org_id.get(),
      engine.get(),
      GRANULARITY_META_EXTRA,
      0,
    );
    let deadline = budget.effective_deadline_checked()?;
    let val_li = backend
      .batch_get(&[base_key.as_slice(), extra_key.as_slice()], None, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))?;
    let Some(base_raw) = val_li.first().and_then(Option::as_deref) else {
      return Ok(None);
    };
    let base = decode_usage_rollup_row(base_key.as_slice(), base_raw)?;
    let extra = val_li
      .get(1)
      .and_then(Option::as_deref)
      .map(|raw| decode_usage_rollup_row(extra_key.as_slice(), raw))
      .transpose()?;
    Ok(Some(try_org_space_from_rollups(&base, extra.as_ref())?))
  }

  /// Reads one user monthly summary with lazy idle-hour accrual up to `as_of_hour`.
  pub async fn read_user_month(
    &self,
    ctx: UsageCtx<'_>,
    user_id: UserId,
    month: u32,
    as_of_hour: u64,
  ) -> Result<Option<MonthSummary>> {
    let UsageCtx {
      target,
      org_id,
      budget,
      abort,
    } = ctx;
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let engine = target_engine_id(target);
    let base_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_USER,
      user_id.get(),
      engine.get(),
      GRANULARITY_MONTH,
      u64::from(month),
    );
    let extra_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_USER,
      user_id.get(),
      engine.get(),
      GRANULARITY_MONTH + 1,
      u64::from(month),
    );
    let deadline = budget.effective_deadline_checked()?;
    let val_li = backend
      .batch_get(&[base_key.as_slice(), extra_key.as_slice()], None, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))?;
    let Some(base_raw) = val_li.first().and_then(Option::as_deref) else {
      return Ok(None);
    };
    let base = decode_usage_rollup_row(base_key.as_slice(), base_raw)?;
    let extra = val_li
      .get(1)
      .and_then(Option::as_deref)
      .map(|raw| decode_usage_rollup_row(extra_key.as_slice(), raw))
      .transpose()?;
    let mut summary = month_summary_from_rollups(&base, extra.as_ref());
    let space = self
      .read_user_space(target, org_id, user_id, budget, abort)
      .await?
      .unwrap_or_default();
    let until = as_of_hour.min(month_end_hour(month));
    summary.accrue_until(space.total_byte(), until)?;
    Ok(Some(summary))
  }

  /// Reads one organization monthly summary with lazy idle-hour accrual.
  pub async fn read_org_month(
    &self,
    ctx: UsageCtx<'_>,
    month: u32,
    as_of_hour: u64,
  ) -> Result<Option<MonthSummary>> {
    let UsageCtx {
      target,
      org_id,
      budget,
      abort,
    } = ctx;
    ensure_live(budget, abort)?;
    let backend = self.client(target)?;
    let engine = target_engine_id(target);
    let base_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_TENANT,
      org_id.get(),
      engine.get(),
      GRANULARITY_MONTH,
      u64::from(month),
    );
    let extra_key = usage_rollup_key(
      org_id.get(),
      SUBJECT_TENANT,
      org_id.get(),
      engine.get(),
      GRANULARITY_MONTH + 1,
      u64::from(month),
    );
    let deadline = budget.effective_deadline_checked()?;
    let val_li = backend
      .batch_get(&[base_key.as_slice(), extra_key.as_slice()], None, deadline)
      .await
      .map_err(|err| map_kv_err(err, budget))?;
    let Some(base_raw) = val_li.first().and_then(Option::as_deref) else {
      return Ok(None);
    };
    let base = decode_usage_rollup_row(base_key.as_slice(), base_raw)?;
    let extra = val_li
      .get(1)
      .and_then(Option::as_deref)
      .map(|raw| decode_usage_rollup_row(extra_key.as_slice(), raw))
      .transpose()?;
    let mut summary = month_summary_from_rollups(&base, extra.as_ref());
    let space = self
      .read_org_space(target, org_id, budget, abort)
      .await?
      .unwrap_or_default();
    let until = as_of_hour.min(month_end_hour(month));
    summary.accrue_until(space.total_byte(), until)?;
    Ok(Some(summary))
  }
}

pub(crate) fn month_keys_for_range(
  scope: SubjectScope,
  from_hour: u64,
  to_hour: u64,
  keys: &mut Vec<Vec<u8>>,
) {
  let SubjectScope {
    tenant_id,
    subject_kind,
    subject_id,
    engine,
  } = scope;
  if from_hour >= to_hour {
    return;
  }
  for month in month_chain(from_hour, to_hour) {
    keys.push(
      usage_rollup_key(
        tenant_id,
        subject_kind,
        subject_id,
        engine.get(),
        GRANULARITY_MONTH,
        u64::from(month),
      )
      .into_vec(),
    );
    keys.push(
      usage_rollup_key(
        tenant_id,
        subject_kind,
        subject_id,
        engine.get(),
        GRANULARITY_MONTH + 1,
        u64::from(month),
      )
      .into_vec(),
    );
  }
}
