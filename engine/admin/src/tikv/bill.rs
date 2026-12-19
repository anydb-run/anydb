//! Published monthly bill and payment ledger operations on TiKV.

use core::str::from_utf8;

use anydb_base::{DatabaseId, EngineKind, OrgId, TimeoutBudget};
use anydb_kv::KvClient;

use super::TiKvAdminPlane;
use crate::{
  error::{Error, Result},
  key::{
    bill_all_prefix, bill_key, bill_org_prefix, bill_prefix, parse_bill_key, parse_payment_key,
    payment_all_prefix, payment_key, payment_org_prefix, payment_prefix, scan_range_from,
    usage_manifest_key,
  },
  model::{
    AdminIdentity, Bill, BillEntryRow, Page, Payment, PaymentEntryRow, UsageField, UsageManifest,
    UsageVersion,
  },
  rule::bill::{valid_month, valid_transaction},
  spi::{AdminScanReq, BillAdminSpi, BillPublishReq, UsageKeyReq, UsageVersionReq},
};

fn build_field(engine: EngineKind, db_id: DatabaseId) -> Result<String> {
  if db_id.get() == 0 {
    return Err(Error::Snapshot);
  }
  Ok(UsageField { engine, db_id }.encode())
}

fn manifest_confirmed_version(
  manifest: &UsageManifest,
  org_id: u64,
  month: u32,
) -> Result<UsageVersion> {
  manifest.check(month)?;
  let Some(usage) = manifest.usage else {
    return Err(Error::Conflict("usage manifest is still pending"));
  };
  let version = UsageVersion {
    source: manifest.source,
    org: org_id,
    month,
    as_of_ms: usage.as_of_ms,
    revision: manifest.revision,
  };
  version.check(org_id, month)?;
  Ok(version)
}

impl<B: KvClient + Clone + 'static> BillAdminSpi for TiKvAdminPlane<B> {
  async fn publish_bill(
    &self,
    req: BillPublishReq<'_>,
  ) -> Result<bool> {
    let BillPublishReq {
      identity,
      org_id,
      month,
      engine,
      db_id,
      bill,
      budget,
    } = req;
    identity.require_platform()?;
    bill.check(org_id.get(), month)?;
    let field = build_field(engine, db_id)?;
    let m_key = usage_manifest_key(org_id.get(), month, field.as_bytes());
    let b_key = bill_key(org_id.get(), month, field.as_bytes());

    let mut txn = self.begin_optimistic(budget).await?;
    let mut val_li = txn.batch_get(&[m_key, b_key.clone()]).await?;
    let old_bill_raw = val_li.pop().flatten();
    let Some(manifest_raw) = val_li.pop().flatten() else {
      txn.rollback().await?;
      return Err(Error::Conflict("confirmed usage manifest missing"));
    };
    let manifest: UsageManifest = sonic_rs::from_slice(&manifest_raw)?;
    let version = manifest_confirmed_version(&manifest, org_id.get(), month)?;
    if version != bill.usage_version {
      txn.rollback().await?;
      return Err(Error::Conflict("bill usage_version mismatch"));
    }
    if let Some(raw) = old_bill_raw {
      let prior: Bill = sonic_rs::from_slice(&raw)?;
      prior.check(org_id.get(), month)?;
      if bill.settlement_version == prior.settlement_version {
        txn.rollback().await?;
        return if prior == *bill {
          Ok(false)
        } else {
          Err(Error::Conflict("bill mismatch at same settlement version"))
        };
      }
      if bill.settlement_version < prior.settlement_version
        || bill.usage_as_of_ms < prior.usage_as_of_ms
      {
        txn.rollback().await?;
        return Err(Error::Conflict("bill version or usage watermark regressed"));
      }
    }
    let encoded = sonic_rs::to_vec(bill)?;
    txn.put(&b_key, &encoded)?;
    txn.commit().await?;
    Ok(true)
  }

  async fn get_bill(
    &self,
    req: UsageKeyReq<'_>,
  ) -> Result<Option<Bill>> {
    let UsageKeyReq {
      identity,
      org_id,
      month,
      engine,
      db_id,
      budget,
    } = req;
    identity.require_viewer()?;
    if !valid_month(month) {
      return Err(Error::Snapshot);
    }
    let target = identity.resolve_org(org_id)?;
    let field = build_field(engine, db_id)?;
    let m_key = usage_manifest_key(target.get(), month, field.as_bytes());
    let b_key = bill_key(target.get(), month, field.as_bytes());
    let ts = self.control.tso().await?;
    let mut val_li = self.batch_get_at(vec![m_key, b_key], ts, budget).await?;
    let bill_raw = val_li.pop().flatten();
    let manifest_raw = val_li.pop().flatten();
    let Some(raw) = bill_raw else {
      return Ok(None);
    };
    let bill: Bill = sonic_rs::from_slice(&raw)?;
    bill.check(target.get(), month)?;
    let Some(manifest_raw) = manifest_raw else {
      return Err(Error::Conflict("bill references missing usage manifest"));
    };
    let manifest: UsageManifest = sonic_rs::from_slice(&manifest_raw)?;
    let version = manifest_confirmed_version(&manifest, target.get(), month)?;
    if version != bill.usage_version {
      return Err(Error::Conflict("bill usage_version mismatch"));
    }
    Ok(Some(bill))
  }

  async fn scan_bill_page(
    &self,
    req: AdminScanReq<'_>,
  ) -> Result<Page<BillEntryRow>> {
    let AdminScanReq {
      identity,
      org_id,
      month,
      after,
      limit,
      budget,
    } = req;
    identity.require_viewer()?;
    if let Some(m) = month
      && !valid_month(m)
    {
      return Err(Error::Snapshot);
    }
    let limit = Self::page_limit(limit);
    let prefix = if identity.is_platform_admin() && org_id.is_none() {
      bill_all_prefix()
    } else {
      let target = identity.resolve_org(org_id)?;
      match month {
        Some(m) => bill_prefix(target.get(), m),
        None => bill_org_prefix(target.get()),
      }
    };
    let mut cursor = after.map(<[u8]>::to_vec);
    let mut item_li = Vec::with_capacity(limit + 1);
    let mut cursor_li: Vec<Vec<u8>> = Vec::with_capacity(limit + 1);
    let chunk_limit = u32::try_from(limit + 1).unwrap_or(u32::MAX);
    let ts = self.control.tso().await?;

    loop {
      let range = scan_range_from(&prefix, cursor.as_deref());
      let pair_li = self.scan_range_at(range, chunk_limit, ts, budget).await?;
      if pair_li.is_empty() {
        break;
      }
      let exhausted = pair_li.len() < chunk_limit as usize;
      let mut last_suffix = None;
      let mut cand_li = Vec::with_capacity(pair_li.len());
      for (key, raw) in pair_li {
        let suffix = key[prefix.len()..].to_vec();
        last_suffix = Some(suffix.clone());
        let part = parse_bill_key(&key).ok_or(Error::Corrupt)?;
        let (row_org, row_month, field_raw) = (part.org_id, part.month, part.field);
        if let Some(filter_month) = month
          && row_month != filter_month
        {
          continue;
        }
        let field = from_utf8(field_raw).map_err(|_| Error::Corrupt)?.to_owned();
        if UsageField::parse(&field).is_none() {
          return Err(Error::Corrupt);
        }
        let bill: Bill = sonic_rs::from_slice(&raw)?;
        bill.check(row_org, row_month)?;
        let manifest_key = usage_manifest_key(row_org, row_month, field_raw);
        cand_li.push((suffix, row_org, row_month, field, bill, manifest_key));
      }
      let manifest_key_li: Vec<Vec<u8>> = cand_li
        .iter()
        .map(|cand| cand.5.clone())
        .collect();
      let manifest_raw_li = self.batch_get_at(manifest_key_li, ts, budget).await?;
      for (cand, manifest_raw) in cand_li.into_iter().zip(manifest_raw_li) {
        let (suffix, row_org, row_month, field, bill, _) = cand;
        let Some(manifest_raw) = manifest_raw else {
          return Err(Error::Conflict("bill references missing usage manifest"));
        };
        let manifest: UsageManifest = sonic_rs::from_slice(&manifest_raw)?;
        let version = manifest_confirmed_version(&manifest, row_org, row_month)?;
        if version != bill.usage_version {
          return Err(Error::Conflict("bill usage_version mismatch"));
        }
        cursor_li.push(suffix);
        item_li.push(BillEntryRow {
          org_id: row_org,
          month: row_month,
          field,
          bill,
        });
        if item_li.len() > limit {
          break;
        }
      }
      if item_li.len() > limit || exhausted {
        break;
      }
      cursor = last_suffix;
    }

    let has_more = item_li.len() > limit;
    item_li.truncate(limit);
    cursor_li.truncate(limit);
    let next = if has_more { cursor_li.pop() } else { None };
    Ok(Page { item_li, next })
  }

  async fn publish_payment(
    &self,
    identity: &AdminIdentity,
    org_id: OrgId,
    month: u32,
    payment: &Payment,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    identity.require_platform()?;
    if org_id.get() == 0 || !valid_month(month) {
      return Err(Error::Snapshot);
    }
    payment.check()?;
    let p_key = payment_key(org_id.get(), month, &payment.transaction);
    let mut txn = self.begin_optimistic(budget).await?;
    if let Some(raw) = txn.get(&p_key).await? {
      let prior: Payment = sonic_rs::from_slice(&raw)?;
      prior.check()?;
      txn.rollback().await?;
      return if prior == *payment {
        Ok(false)
      } else {
        Err(Error::Conflict("payment payload mismatch"))
      };
    }
    let encoded = sonic_rs::to_vec(payment)?;
    txn.put(&p_key, &encoded)?;
    txn.commit().await?;
    Ok(true)
  }

  async fn get_payment(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    month: u32,
    transaction: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<Payment>> {
    identity.require_viewer()?;
    if !valid_month(month) || !valid_transaction(transaction) {
      return Err(Error::Snapshot);
    }
    let target = identity.resolve_org(org_id)?;
    let p_key = payment_key(target.get(), month, transaction);
    let Some(raw) = self.get_one(p_key, budget).await? else {
      return Ok(None);
    };
    let payment: Payment = sonic_rs::from_slice(&raw)?;
    payment.check()?;
    Ok(Some(payment))
  }

  async fn scan_payment_page(
    &self,
    req: AdminScanReq<'_>,
  ) -> Result<Page<PaymentEntryRow>> {
    let AdminScanReq {
      identity,
      org_id,
      month,
      after,
      limit,
      budget,
    } = req;
    identity.require_viewer()?;
    if let Some(m) = month
      && !valid_month(m)
    {
      return Err(Error::Snapshot);
    }
    let limit = Self::page_limit(limit);
    let prefix = if identity.is_platform_admin() && org_id.is_none() {
      payment_all_prefix()
    } else {
      let target = identity.resolve_org(org_id)?;
      match month {
        Some(m) => payment_prefix(target.get(), m),
        None => payment_org_prefix(target.get()),
      }
    };
    let mut cursor = after.map(<[u8]>::to_vec);
    let mut item_li = Vec::with_capacity(limit + 1);
    let mut cursor_li: Vec<Vec<u8>> = Vec::with_capacity(limit + 1);
    let chunk_limit = u32::try_from(limit + 1).unwrap_or(u32::MAX);
    let ts = self.control.tso().await?;

    loop {
      let range = scan_range_from(&prefix, cursor.as_deref());
      let pair_li = self.scan_range_at(range, chunk_limit, ts, budget).await?;
      if pair_li.is_empty() {
        break;
      }
      let exhausted = pair_li.len() < chunk_limit as usize;
      let mut last_suffix = None;
      for (key, raw) in pair_li {
        last_suffix = Some(key[prefix.len()..].to_vec());
        let (row_org, row_month, tx) = parse_payment_key(&key).ok_or(Error::Corrupt)?;
        if let Some(filter_month) = month
          && row_month != filter_month
        {
          continue;
        }
        let payment: Payment = sonic_rs::from_slice(&raw)?;
        payment.check()?;
        if payment.transaction != tx {
          return Err(Error::Corrupt);
        }
        cursor_li.push(key[prefix.len()..].to_vec());
        item_li.push(PaymentEntryRow {
          org_id: row_org,
          month: row_month,
          transaction: tx.to_owned(),
          payment,
        });
        if item_li.len() > limit {
          break;
        }
      }
      if item_li.len() > limit || exhausted {
        break;
      }
      cursor = last_suffix;
    }

    let has_more = item_li.len() > limit;
    item_li.truncate(limit);
    cursor_li.truncate(limit);
    let next = if has_more { cursor_li.pop() } else { None };
    Ok(Page { item_li, next })
  }

  async fn confirmed_usage_version(
    &self,
    req: UsageVersionReq<'_>,
  ) -> Result<UsageVersion> {
    let UsageVersionReq {
      identity,
      org_id,
      month,
      engine,
      db_id,
      budget,
    } = req;
    identity.require_viewer()?;
    if !valid_month(month) {
      return Err(Error::Snapshot);
    }
    let target = identity.resolve_org(Some(org_id))?;
    let field = build_field(engine, db_id)?;
    let key = usage_manifest_key(target.get(), month, field.as_bytes());
    let Some(raw) = self.get_one(key, budget).await? else {
      return Err(Error::Conflict("confirmed usage manifest missing"));
    };
    let manifest: UsageManifest = sonic_rs::from_slice(&raw)?;
    manifest_confirmed_version(&manifest, target.get(), month)
  }
}
