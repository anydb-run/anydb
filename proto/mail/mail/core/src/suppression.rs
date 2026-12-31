//! Recipient suppression list primitives for permanent bounces and ARF/FBL complaints.

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::TenantId;
use anydb_store::KvRelTxn;

use crate::{
  domain::normalize_domain,
  error::{Error, Result},
  model::{
    MailSuppressionRecord, MailSuppressionRecordKey, SUPPRESS_COMPLAINT, SUPPRESS_HARD_BOUNCE,
    SUPPRESS_MANUAL,
  },
  platform::MailPlane,
};

/// Normalizes a recipient address for suppression lookup: trims angle brackets, lowercases
/// local-part and domain, and strips any `+tag` sub-address suffix from the local-part.
pub fn normalize_suppression_rcpt(raw: &str) -> Result<String> {
  let trimmed = raw
    .trim()
    .trim_start_matches('<')
    .trim_end_matches('>')
    .trim();
  let Some((local_raw, domain_raw)) = trimmed.rsplit_once('@') else {
    return Err(Error::InvalidArgument("suppression recipient syntax"));
  };
  let base_local = local_raw
    .split('+')
    .next()
    .unwrap_or("")
    .trim()
    .to_ascii_lowercase();
  if base_local.is_empty() || base_local.len() > 64 {
    return Err(Error::InvalidArgument("suppression local part syntax"));
  }
  let domain = normalize_domain(domain_raw)?;
  Ok(format!("{base_local}@{domain}"))
}

fn validate_reason(reason: u8) -> Result<()> {
  if matches!(
    reason,
    SUPPRESS_HARD_BOUNCE | SUPPRESS_COMPLAINT | SUPPRESS_MANUAL
  ) {
    Ok(())
  } else {
    Err(Error::InvalidArgument("invalid suppression reason"))
  }
}

/// Request arguments for registering or updating a recipient suppression rule.
pub struct SuppressRecipientReq<'a> {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Target account identifier, or `0` for tenant-wide suppression across all accounts.
  pub account_id: u64,
  /// Raw recipient email address (canonicalized by lowercasing and stripping `+tag`).
  pub rcpt: &'a str,
  /// Suppression reason (`SUPPRESS_HARD_BOUNCE`, `SUPPRESS_COMPLAINT`, or `SUPPRESS_MANUAL`).
  pub reason: u8,
  /// Diagnostic detail string (e.g., SMTP reply or ARF feedback summary).
  pub detail: &'a str,
  /// Event timestamp in milliseconds.
  pub now_ms: u64,
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Inserts or updates a recipient suppression entry keyed by `(tenant_id, account_id, rcpt_norm)`.
  ///
  /// Passing `account_id == 0` registers a tenant-wide suppression across all accounts.
  pub async fn suppress_recipient(
    &self,
    req: &SuppressRecipientReq<'_>,
  ) -> Result<MailSuppressionRecord> {
    let mut txn = self
      .begin_for(req.tenant_id, MailSuppressionRecord::TABLE)
      .await?;
    let record = match suppress_recipient_in_txn(&mut txn, req).await {
      Ok(rec) => rec,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    txn.commit().await?;
    Ok(record)
  }

  /// Removes a suppression entry; returns `true` if an entry existed.
  pub async fn unsuppress_recipient(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    rcpt: &str,
  ) -> Result<bool> {
    let rcpt_norm = normalize_suppression_rcpt(rcpt)?;
    let mut txn = self
      .begin_for(tenant_id, MailSuppressionRecord::TABLE)
      .await?;
    let key = MailSuppressionRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
      rcpt_norm,
    };
    let existed = MailSuppressionRecord::get(&txn, &key).await?.is_some();
    if existed {
      MailSuppressionRecord::remove(&mut txn, &key).await?;
      txn.commit().await?;
    } else {
      txn.rollback().await?;
    }
    Ok(existed)
  }

  /// Loads the suppression record matching `(tenant_id, account_id, normalize_suppression_rcpt(rcpt))`.
  pub async fn get_suppression(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    rcpt: &str,
  ) -> Result<Option<MailSuppressionRecord>> {
    let rcpt_norm = normalize_suppression_rcpt(rcpt)?;
    let txn = self
      .begin_for(tenant_id, MailSuppressionRecord::TABLE)
      .await?;
    let key = MailSuppressionRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
      rcpt_norm,
    };
    Ok(MailSuppressionRecord::get(&txn, &key).await?)
  }

  /// Returns `true` when `rcpt` is suppressed either specifically for `account_id` or tenant-wide (`account_id = 0`).
  pub async fn is_recipient_suppressed(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    rcpt: &str,
  ) -> Result<bool> {
    let txn = self
      .begin_for(tenant_id, MailSuppressionRecord::TABLE)
      .await?;
    is_suppressed_in_txn(&txn, tenant_id, account_id, rcpt).await
  }

  pub(crate) async fn ensure_rcpts_not_suppressed_in_txn(
    &self,
    txn: &KvRelTxn<S>,
    tenant_id: TenantId,
    account_id: u64,
    rcpt_li: &[String],
  ) -> Result<()> {
    for rcpt in rcpt_li {
      if is_suppressed_in_txn(txn, tenant_id, account_id, rcpt).await? {
        return Err(Error::Suppressed);
      }
    }
    Ok(())
  }
}

pub(crate) async fn suppress_recipient_in_txn<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  req: &SuppressRecipientReq<'_>,
) -> Result<MailSuppressionRecord> {
  validate_reason(req.reason)?;
  let rcpt_norm = normalize_suppression_rcpt(req.rcpt)?;
  let key = MailSuppressionRecordKey {
    tenant_id: req.tenant_id.get(),
    account_id: req.account_id,
    rcpt_norm: rcpt_norm.clone(),
  };
  let created_ms = MailSuppressionRecord::get(txn, &key)
    .await?
    .map_or(req.now_ms, |prev| prev.created_ms);
  let record = MailSuppressionRecord {
    tenant_id: req.tenant_id.get(),
    account_id: req.account_id,
    rcpt_norm,
    reason: req.reason,
    detail: req.detail.to_owned(),
    created_ms,
    updated_ms: req.now_ms,
  };
  MailSuppressionRecord::put(txn, &record).await?;
  Ok(record)
}

pub(crate) async fn is_suppressed_in_txn<S: KvStore>(
  txn: &KvRelTxn<S>,
  tenant_id: TenantId,
  account_id: u64,
  rcpt: &str,
) -> Result<bool> {
  let rcpt_norm = normalize_suppression_rcpt(rcpt)?;
  if account_id != 0 {
    let acct_key = MailSuppressionRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
      rcpt_norm: rcpt_norm.clone(),
    };
    if MailSuppressionRecord::get(txn, &acct_key).await?.is_some() {
      return Ok(true);
    }
  }
  let tenant_key = MailSuppressionRecordKey {
    tenant_id: tenant_id.get(),
    account_id: 0,
    rcpt_norm,
  };
  Ok(
    MailSuppressionRecord::get(txn, &tenant_key)
      .await?
      .is_some(),
  )
}
