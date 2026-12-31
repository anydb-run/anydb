//! Cross-engine tenant space aggregation and single-row quota gate write-back.

use std::collections::BTreeMap;

use anydb_base::{OrgId, TimeoutBudget, now_ms};
use anydb_spi_kv::{KvStore, KvTxn};
use hio_sync::AbortToken;

use crate::{
  Error, KvUsageStore, Result, UsageTarget,
  cancel::ensure_live,
  key::{decode_tenant_row, encode_tenant_row, tenant_row_key},
  kv::{CasAttempt, TxnMutation, cas_commit_result, commit_txn_mutations, map_kv_err, retry_cas},
  summary::{MultiEngineSpaceSummary, QuotaGateStatus, TenantQuotaPolicy},
};

/// Normalizes raw `(tenant_id, hard_byte_limit)` pairs into deterministic policies.
///
/// Zero tenant identifiers are skipped and later entries replace earlier limits
/// for the same tenant; output is ordered by ascending tenant identifier.
#[must_use]
pub fn normalize_quota_policies(raw_li: &[(u64, u64)]) -> Vec<TenantQuotaPolicy> {
  let mut by_tenant = BTreeMap::new();
  for &(tenant_id, hard_byte_limit) in raw_li {
    if tenant_id == 0 {
      continue;
    }
    by_tenant.insert(tenant_id, hard_byte_limit);
  }
  by_tenant
    .into_iter()
    .map(|(tenant_id, hard_byte_limit)| TenantQuotaPolicy {
      tenant_id: OrgId::new(tenant_id),
      hard_byte_limit,
    })
    .collect()
}

impl<B: KvStore + 'static> KvUsageStore<B> {
  /// Sums one organization's materialized space across every non-sys target.
  pub async fn read_tenant_space_across_targets(
    &self,
    target_li: &[UsageTarget],
    org_id: OrgId,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<MultiEngineSpaceSummary> {
    ensure_live(budget, abort)?;
    let mut total = MultiEngineSpaceSummary::default();
    for &target in target_li {
      if matches!(target, UsageTarget::Sys) {
        continue;
      }
      if let Some(space) = self.read_org_space(target, org_id, budget, abort).await? {
        total.add_org_space(space);
      }
    }
    Ok(total)
  }

  /// Sums one organization's materialized space across every registered engine.
  pub async fn read_tenant_space_all_engines(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<MultiEngineSpaceSummary> {
    let target_li = self.registered_targets();
    self
      .read_tenant_space_across_targets(&target_li, org_id, budget, abort)
      .await
  }

  /// Writes one control-plane `tenant.quota_exceeded` gate when its value changes.
  ///
  /// Returns whether a single `TenantRow` CAS mutation was committed.
  pub async fn sync_tenant_quota_gate(
    &self,
    tenant_id: OrgId,
    exceeded: bool,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<bool> {
    retry_cas(budget, |_round| async move {
      ensure_live(budget, abort)?;
      let deadline = budget.effective_deadline_checked()?;
      let txn = self
        .sys()
        .begin(deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))?;
      let key = tenant_row_key(tenant_id.get());
      let raw = txn
        .get(key.as_slice(), deadline)
        .await
        .map_err(|err| map_kv_err(err, budget))?;
      let Some(raw) = raw else {
        let _ = txn.rollback().await;
        return Err(Error::InvalidUsage);
      };
      let mut row = decode_tenant_row(key.as_slice(), &raw)?;
      if row.quota_exceeded == exceeded {
        let _ = txn.rollback().await;
        return Ok(CasAttempt::Done(false));
      }
      row.quota_exceeded = exceeded;
      row.epoch = row.epoch.checked_add(1).ok_or(Error::CorruptValue)?;
      row.updated_ms = now_ms();
      let val = encode_tenant_row(&row)?;
      let mutation_li = vec![TxnMutation::put_if_present(key.as_slice(), val.as_slice())];
      let result = commit_txn_mutations(self.sys(), txn, mutation_li, budget).await;
      cas_commit_result(result, true)
    })
    .await
  }

  /// Evaluates one tenant quota policy across `target_li` and syncs its gate row.
  pub async fn evaluate_tenant_quota(
    &self,
    policy: TenantQuotaPolicy,
    target_li: &[UsageTarget],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<QuotaGateStatus> {
    let space = self
      .read_tenant_space_across_targets(target_li, policy.tenant_id, budget, abort)
      .await?;
    let total_bytes = space.total_byte();
    let exceeded = policy.hard_byte_limit > 0 && total_bytes >= policy.hard_byte_limit;
    let gate_updated = self
      .sync_tenant_quota_gate(policy.tenant_id, exceeded, budget, abort)
      .await?;
    Ok(QuotaGateStatus {
      tenant_id: policy.tenant_id,
      total_bytes,
      hard_byte_limit: policy.hard_byte_limit,
      exceeded,
      gate_updated,
    })
  }

  /// Evaluates a batch of tenant quota policies in order.
  pub async fn evaluate_tenant_quota_batch(
    &self,
    policy_li: &[TenantQuotaPolicy],
    target_li: &[UsageTarget],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Vec<QuotaGateStatus>> {
    ensure_live(budget, abort)?;
    let mut out = Vec::with_capacity(policy_li.len());
    for &policy in policy_li {
      out.push(
        self
          .evaluate_tenant_quota(policy, target_li, budget, abort)
          .await?,
      );
    }
    Ok(out)
  }

  /// Folds sealed hours and then evaluates every quota policy across the same targets.
  pub async fn fold_sealed_hours_with_quotas<I: IntoIterator<Item = UsageTarget>>(
    &self,
    target_li: I,
    sealed_hour: u64,
    policy_li: &[TenantQuotaPolicy],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<(usize, Vec<QuotaGateStatus>)> {
    ensure_live(budget, abort)?;
    let targets: Vec<UsageTarget> = target_li.into_iter().collect();
    let removed = self
      .fold_sealed_hours(targets.iter().copied(), sealed_hour, budget, abort)
      .await?;
    let status_li = self
      .evaluate_tenant_quota_batch(policy_li, &targets, budget, abort)
      .await?;
    Ok((removed, status_li))
  }
}
