//! Atomic UTC daily send quota enforcement for mail domains, accounts, and forwards.

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::TenantId;
use anydb_store::KvRelTxn;

use crate::{
  error::{Error, Result},
  model::{
    MailDailyQuotaRecord, MailDailyQuotaRecordKey, MailDomainRecord, MailDomainRecordKey,
    QUOTA_SCOPE_DOMAIN,
  },
  platform::MailPlane,
};

/// Duration of one UTC day bucket in milliseconds (`86,400,000 ms`).
pub const MS_PER_UTC_DAY: u64 = 86_400_000;

/// Computes the monotonic UTC day bucket index for `now_ms`.
#[inline]
#[must_use]
pub const fn utc_day_bucket(now_ms: u64) -> u32 {
  (now_ms / MS_PER_UTC_DAY) as u32
}

/// Parameters for an atomic UTC daily quota check-and-increment.
pub(crate) struct QuotaBumpReq {
  pub tenant_id: TenantId,
  pub scope_kind: u8,
  pub scope_id: u64,
  pub limit: u32,
  pub delta: u32,
  pub now_ms: u64,
}

/// Checks `limit` (with `0` treated as unlimited) and atomically increments the UTC day counter
/// inside `txn`, resetting automatically when `day_bucket` advances.
pub(crate) async fn check_and_bump_quota_in_txn<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  req: QuotaBumpReq,
) -> Result<()> {
  if req.limit == 0 {
    return Ok(());
  }
  let today = utc_day_bucket(req.now_ms);
  let key = MailDailyQuotaRecordKey {
    tenant_id: req.tenant_id.get(),
    scope_kind: req.scope_kind,
    scope_id: req.scope_id,
  };
  let used = match MailDailyQuotaRecord::get(txn, &key).await? {
    Some(row) if row.day_bucket == today => row.sent_cnt,
    _ => 0,
  };
  let next = used.checked_add(req.delta).ok_or(Error::QuotaExceeded)?;
  if next > req.limit {
    return Err(Error::QuotaExceeded);
  }
  let updated = MailDailyQuotaRecord {
    tenant_id: req.tenant_id.get(),
    scope_kind: req.scope_kind,
    scope_id: req.scope_id,
    day_bucket: today,
    sent_cnt: next,
    updated_ms: req.now_ms,
  };
  MailDailyQuotaRecord::put(txn, &updated).await?;
  Ok(())
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Returns the current send count recorded for `(scope_kind, scope_id)` in `now_ms`'s UTC day.
  pub async fn daily_quota_usage(
    &self,
    tenant_id: TenantId,
    scope_kind: u8,
    scope_id: u64,
    now_ms: u64,
  ) -> Result<u32> {
    let txn = self
      .begin_for(tenant_id, MailDailyQuotaRecord::TABLE)
      .await?;
    let key = MailDailyQuotaRecordKey {
      tenant_id: tenant_id.get(),
      scope_kind,
      scope_id,
    };
    let row_res = MailDailyQuotaRecord::get(&txn, &key).await;
    let _ = txn.rollback().await;
    let today = utc_day_bucket(now_ms);
    Ok(match row_res? {
      Some(row) if row.day_bucket == today => row.sent_cnt,
      _ => 0,
    })
  }

  /// Atomically verifies and consumes `delta` units against `domain_id`'s `daily_send_quota` inside `txn`.
  pub async fn consume_domain_daily_quota_in_txn(
    &self,
    txn: &mut KvRelTxn<S>,
    tenant_id: TenantId,
    domain_id: u64,
    delta: u32,
    now_ms: u64,
  ) -> Result<()> {
    let dom_key = MailDomainRecordKey {
      tenant_id: tenant_id.get(),
      domain_id,
    };
    let Some(domain) = MailDomainRecord::get(txn, &dom_key).await? else {
      return Err(Error::NotFound);
    };
    check_and_bump_quota_in_txn(
      txn,
      QuotaBumpReq {
        tenant_id,
        scope_kind: QUOTA_SCOPE_DOMAIN,
        scope_id: domain_id,
        limit: domain.daily_send_quota,
        delta,
        now_ms,
      },
    )
    .await
  }
}
