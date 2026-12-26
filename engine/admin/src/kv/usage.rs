//! Published monthly usage manifests and per-user details over R03 `usage_pub` (`13`).

use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_rel_sys::{USAGE_PUB_SCHEMA, UsagePubRow, UsagePubRowKey};
use anydb_spi_kv::{KeyRange as KvKeyRange, KvStore};
use anydb_spi_rel::{RelKey, RelRow, RelStaticTable, RelTable, RelTxn, ShardKey};
use anydb_spi_type::EngineId;
use anydb_store::KvRelTable;
use anydb_usage::SUBJECT_DB;
use ordkey::next_key;

use super::KvAdminPlane;
use crate::{
  codec::{
    decode_usage_detail_map, decode_usage_manifest, encode_usage_detail_map, encode_usage_manifest,
  },
  error::{Error, Result},
  key::{decode_rel_row, parse_usage_pub_manifest_key, usage_pub_manifest_key},
  model::{
    AdminIdentity, DbReceipt, Page, UsageDetail, UsageDetailRow, UsageField, UsageManifest,
    UsageManifestRow, UsageReading,
  },
  rule::{
    bill::valid_month,
    usage::{View, resolve_total, resolve_user},
  },
  spi::{
    AdminScanReq, UsageAdminSpi, UsageDetailReq, UsageDetailScanReq, UsageKeyReq,
    UsageManifestDetail, UsagePendingReq,
  },
};

fn check_db_id(db_id: DatabaseId) -> Result<u64> {
  if db_id.get() == 0 {
    return Err(Error::Snapshot);
  }
  Ok(db_id.get())
}

fn decode_manifest(raw: &[u8], month: u32) -> Result<UsageManifest> {
  let manifest = decode_usage_manifest(raw)?;
  manifest.check(month)?;
  Ok(manifest)
}

fn detail_needs_update(prev: UsageReading, next: UsageReading) -> Result<bool> {
  if prev.as_of_ms > next.as_of_ms {
    return Err(Error::Conflict("usage detail timestamp regressed"));
  }
  if prev.as_of_ms == next.as_of_ms {
    if prev != next {
      return Err(Error::Conflict("usage detail mismatch at same timestamp"));
    }
    return Ok(false);
  }
  let same_counters = UsageReading {
    as_of_ms: next.as_of_ms,
    ..prev
  } == next;
  if same_counters {
    return Ok(false);
  }
  if next.read_row_cnt < prev.read_row_cnt || next.write_row_cnt < prev.write_row_cnt {
    return Err(Error::Regression);
  }
  Ok(true)
}

type PubMonthBounds = (Vec<u8>, Vec<u8>);

impl<B: KvStore + Clone + 'static> KvAdminPlane<B> {
  fn check_verified_receipt(receipt: &DbReceipt) -> Result<()> {
    if receipt.org_id.get() == 0
      || receipt.db_id.get() == 0
      || receipt.user_id.get() == 0
      || receipt.name.is_empty()
    {
      return Err(Error::InvalidInput("incomplete database receipt"));
    }
    Ok(())
  }

  fn build_pub_month_range(org_id: OrgId, month: u32) -> Result<PubMonthBounds> {
    let tbl = KvRelTable::new(USAGE_PUB_SCHEMA.to_table_meta());
    let shard = ShardKey::from_u64(org_id.get());
    let start_pk = UsagePubRowKey {
      tenant_id: org_id.get(),
      period_ts: u64::from(month),
      engine_id: 0,
      subject_kind: 0,
      subject_id: 0,
    };
    let end_pk = UsagePubRowKey {
      tenant_id: org_id.get(),
      period_ts: u64::from(month).saturating_add(1),
      engine_id: 0,
      subject_kind: 0,
      subject_id: 0,
    };
    Ok((
      tbl
        .row_key(&shard, &start_pk.to_handle())
        .map_err(|_| Error::Corrupt)?
        .into_vec(),
      tbl
        .row_key(&shard, &end_pk.to_handle())
        .map_err(|_| Error::Corrupt)?
        .into_vec(),
    ))
  }

  fn build_pub_key(org_id: OrgId, month: u32, engine: EngineId, db_id: u64) -> UsagePubRowKey {
    UsagePubRowKey {
      tenant_id: org_id.get(),
      period_ts: u64::from(month),
      engine_id: engine.get(),
      subject_kind: SUBJECT_DB,
      subject_id: db_id,
    }
  }
}

impl<B: KvStore + Clone + 'static> UsageAdminSpi for KvAdminPlane<B> {
  async fn publish_pending_usage(&self, req: UsagePendingReq<'_>) -> Result<bool> {
    let UsagePendingReq {
      identity,
      org_id,
      month,
      engine,
      db_id,
      name,
      source,
      budget,
    } = req;
    identity.require_platform()?;
    let db_raw = check_db_id(db_id)?;
    if org_id.get() == 0 || name.is_empty() || source == 0 || !valid_month(month) {
      return Err(Error::Snapshot);
    }
    let pk = Self::build_pub_key(org_id, month, engine, db_raw);
    let mut txn = self
      .begin_rel(org_id.get(), UsagePubRow::TABLE, budget)
      .await?;
    if UsagePubRow::get(&txn, &pk)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?
      .is_some()
    {
      txn
        .rollback()
        .await
        .map_err(|err| Self::map_rel_err(err, budget))?;
      return Ok(false);
    }
    let manifest = UsageManifest {
      name: name.to_owned(),
      usage: None,
      user_li: Vec::new(),
      source,
      revision: 0,
    };
    manifest.check(month)?;
    let row = UsagePubRow {
      tenant_id: org_id.get(),
      period_ts: u64::from(month),
      engine_id: engine.get(),
      subject_kind: SUBJECT_DB,
      subject_id: db_raw,
      manifest: encode_usage_manifest(&manifest)?,
      detail: Vec::new(),
      published_ms: 0,
    };
    UsagePubRow::put(&mut txn, &row)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    txn
      .commit()
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    Ok(true)
  }

  async fn publish_database_usage(
    &self,
    identity: &AdminIdentity,
    receipt: &DbReceipt,
    month: u32,
    share_li: &[(u64, UsageReading)],
    budget: TimeoutBudget,
  ) -> Result<bool> {
    identity.require_platform()?;
    Self::check_verified_receipt(receipt)?;
    if !valid_month(month) || share_li.is_empty() {
      return Err(Error::Snapshot);
    }
    let total = UsageReading::from_shares(share_li.iter().map(|(_, usage)| usage))?;
    total.check_month(month)?;

    let mut sorted_shares: Vec<(u64, UsageReading)> = share_li.to_vec();
    sorted_shares.sort_unstable_by_key(|(uid, _)| *uid);
    for pair in sorted_shares.windows(2) {
      if pair[0].0 == pair[1].0 {
        return Err(Error::Snapshot);
      }
    }
    let user_li: Vec<u64> = sorted_shares.iter().map(|(uid, _)| *uid).collect();
    if user_li.first().copied() == Some(0) {
      return Err(Error::Snapshot);
    }

    let org_id = receipt.org_id;
    let db_raw = receipt.db_id.get();
    let pk = Self::build_pub_key(org_id, month, receipt.engine, db_raw);
    let mut txn = self
      .begin_rel(org_id.get(), UsagePubRow::TABLE, budget)
      .await?;
    let existing = UsagePubRow::get(&txn, &pk)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;

    let mut next_revision = 1_u64;
    let mut prev_details: Vec<(u64, UsageDetail)> = Vec::new();
    if let Some(prev_row) = &existing {
      let prev_manifest = decode_manifest(&prev_row.manifest, month)?;
      if prev_manifest.source != 1 {
        // Keep source consistency across revisions when previously published.
        let _ = prev_manifest.source;
      }
      if let Some(prev_usage) = prev_manifest.usage {
        if prev_usage.as_of_ms > total.as_of_ms {
          return Err(Error::Conflict("usage manifest timestamp regressed"));
        }
        if prev_usage.as_of_ms == total.as_of_ms {
          let prev_detail_map = decode_usage_detail_map(&prev_row.detail)?;
          let next_detail_map: Vec<(u64, UsageDetail)> = sorted_shares
            .iter()
            .map(|&(uid, usage)| (uid, UsageDetail { usage }))
            .collect();
          if prev_usage == total
            && prev_manifest.user_li == user_li
            && prev_detail_map == next_detail_map
          {
            if prev_manifest.name == receipt.name {
              txn
                .rollback()
                .await
                .map_err(|err| Self::map_rel_err(err, budget))?;
              return Ok(false);
            }
            if total.closes_month(month)? {
              return Err(Error::Conflict(
                "usage manifest mismatch at closed month end",
              ));
            }
          } else {
            return Err(Error::Conflict("usage manifest mismatch at same timestamp"));
          }
        }
        if total.read_row_cnt < prev_usage.read_row_cnt
          || total.write_row_cnt < prev_usage.write_row_cnt
        {
          return Err(Error::Regression);
        }
        next_revision = prev_manifest.revision.saturating_add(1).max(1);
      }
      if prev_manifest.usage.is_some() || !prev_row.detail.is_empty() {
        prev_details = decode_usage_detail_map(&prev_row.detail)?;
      }
    }

    for &(uid, usage) in &sorted_shares {
      if let Some((_, prev)) = prev_details.iter().find(|(prev_uid, _)| *prev_uid == uid) {
        let _ = detail_needs_update(prev.usage, usage)?;
      }
    }

    let manifest = UsageManifest {
      name: receipt.name.clone(),
      usage: Some(total),
      user_li,
      source: 1,
      revision: next_revision,
    };
    let detail_entries: Vec<(u64, UsageDetail)> = sorted_shares
      .into_iter()
      .map(|(uid, usage)| (uid, UsageDetail { usage }))
      .collect();
    let next_row = UsagePubRow {
      tenant_id: org_id.get(),
      period_ts: u64::from(month),
      engine_id: receipt.engine.get(),
      subject_kind: SUBJECT_DB,
      subject_id: db_raw,
      manifest: encode_usage_manifest(&manifest)?,
      detail: encode_usage_detail_map(&detail_entries)?,
      published_ms: total.as_of_ms,
    };
    UsagePubRow::put(&mut txn, &next_row)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    txn
      .commit()
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    Ok(true)
  }

  async fn get_usage_manifest(&self, req: UsageKeyReq<'_>) -> Result<Option<UsageManifest>> {
    let UsageKeyReq {
      identity,
      org_id,
      month,
      engine,
      db_id,
      budget,
    } = req;
    identity.require_viewer()?;
    let target = identity.resolve_org(org_id)?;
    let db_raw = check_db_id(db_id)?;
    if !valid_month(month) {
      return Err(Error::Snapshot);
    }
    let key = usage_pub_manifest_key(target.get(), month, engine, db_raw);
    let Some(raw) = self.get_one(key, budget).await? else {
      return Ok(None);
    };
    let pub_row: UsagePubRow = decode_rel_row(&raw)?;
    let manifest = decode_manifest(&pub_row.manifest, month)?;
    match resolve_total(Some(manifest.view())) {
      View::Confirmed(_) | View::Pending => Ok(Some(manifest)),
      View::Missing => Ok(None),
      View::Conflict | View::Invalid => Err(Error::Conflict("invalid published usage manifest")),
    }
  }

  async fn get_usage_detail(&self, req: UsageDetailReq<'_>) -> Result<Option<UsageManifestDetail>> {
    let UsageDetailReq {
      identity,
      org_id,
      month,
      user_id,
      engine,
      db_id,
      budget,
    } = req;
    identity.require_viewer()?;
    let target = identity.resolve_org(org_id)?;
    let db_raw = check_db_id(db_id)?;
    if user_id.get() == 0 || !valid_month(month) {
      return Err(Error::Snapshot);
    }
    let key = usage_pub_manifest_key(target.get(), month, engine, db_raw);
    let Some(raw) = self.get_one(key, budget).await? else {
      return Ok(None);
    };
    let pub_row: UsagePubRow = decode_rel_row(&raw)?;
    let manifest = decode_manifest(&pub_row.manifest, month)?;
    if manifest.usage.is_none() {
      if !pub_row.detail.is_empty() {
        let _ = decode_usage_detail_map(&pub_row.detail)?;
      }
      return Ok(Some(UsageManifestDetail::Pending));
    }
    let detail_li = decode_usage_detail_map(&pub_row.detail)?;
    let detail = detail_li
      .into_iter()
      .find(|(uid, _)| *uid == user_id.get())
      .map(|(_, d)| d);
    match resolve_user(
      Some(manifest.view()),
      user_id.get(),
      detail.map(|d| d.view()),
    ) {
      View::Missing => Ok(None),
      View::Pending => Ok(Some(UsageManifestDetail::Pending)),
      View::Confirmed(_) => detail
        .map(UsageManifestDetail::Confirmed)
        .ok_or(Error::Conflict("missing confirmed usage detail"))
        .map(Some),
      View::Conflict | View::Invalid => Err(Error::Conflict("usage detail violates manifest")),
    }
  }

  async fn scan_usage_manifest(&self, req: AdminScanReq<'_>) -> Result<Page<UsageManifestRow>> {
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
    let resolved_org = if identity.is_platform_admin() {
      org_id
    } else {
      Some(identity.resolve_org(org_id)?)
    };

    let (base_start, end) = match (resolved_org, month) {
      (Some(org), Some(m)) => Self::build_pub_month_range(org, m)?,
      (Some(org), None) => {
        let tbl = KvRelTable::new(USAGE_PUB_SCHEMA.to_table_meta());
        let r = tbl
          .row_range(&ShardKey::from_u64(org.get()))
          .map_err(|_| Error::Corrupt)?;
        (r.start, r.end)
      }
      (None, _) => (b"s".to_vec(), b"t".to_vec()),
    };
    let mut cursor = match after {
      Some(last) => next_key(last).max(base_start),
      None => base_start,
    };

    let ts = self.snapshot_ts(budget).await?;
    let mut item_li = Vec::with_capacity(limit + 1);
    let mut key_li = Vec::with_capacity(limit + 1);
    let chunk = (limit + 1).clamp(64, 512);
    loop {
      if !end.is_empty() && cursor >= end {
        break;
      }
      let deadline = budget.effective_deadline_checked()?;
      let pair_li = self
        .control
        .scan(
          &KvKeyRange::forward(cursor.clone(), end.clone(), chunk),
          Some(ts),
          deadline,
        )
        .await
        .map_err(|err| Self::map_kv_err(err, budget))?;
      if pair_li.is_empty() {
        break;
      }
      let exhausted = pair_li.len() < chunk;
      let mut last_key = None;
      for pair in pair_li {
        last_key = Some(pair.key.clone());
        let Some((org_raw, m, engine, db_id)) = parse_usage_pub_manifest_key(&pair.key) else {
          continue;
        };
        if let Some(filter_m) = month
          && m != filter_m
        {
          continue;
        }
        let pub_row: UsagePubRow = decode_rel_row(&pair.val)?;
        let manifest = decode_manifest(&pub_row.manifest, m)?;
        key_li.push(pair.key);
        item_li.push(UsageManifestRow {
          org_id: org_raw,
          month: m,
          field: UsageField {
            engine,
            db_id: DatabaseId::new(db_id),
          }
          .encode(),
          manifest,
        });
        if item_li.len() > limit {
          break;
        }
      }
      if item_li.len() > limit || exhausted {
        break;
      }
      let Some(last) = last_key else {
        break;
      };
      cursor = next_key(&last);
    }

    let has_more = item_li.len() > limit;
    item_li.truncate(limit);
    key_li.truncate(limit);
    let next = if has_more { key_li.pop() } else { None };
    Ok(Page { item_li, next })
  }

  async fn scan_usage_detail(&self, req: UsageDetailScanReq<'_>) -> Result<Page<UsageDetailRow>> {
    let UsageDetailScanReq {
      identity,
      org_id,
      month,
      user_id,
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
    let resolved_org = if identity.is_platform_admin() {
      org_id
    } else {
      Some(identity.resolve_org(org_id)?)
    };

    let (base_start, end) = match (resolved_org, month) {
      (Some(org), Some(m)) => Self::build_pub_month_range(org, m)?,
      (Some(org), None) => {
        let tbl = KvRelTable::new(USAGE_PUB_SCHEMA.to_table_meta());
        let r = tbl
          .row_range(&ShardKey::from_u64(org.get()))
          .map_err(|_| Error::Corrupt)?;
        (r.start, r.end)
      }
      (None, _) => (b"s".to_vec(), b"t".to_vec()),
    };
    let mut cursor = match after {
      Some(last) => next_key(last).max(base_start),
      None => base_start,
    };

    let ts = self.snapshot_ts(budget).await?;
    let mut item_li = Vec::with_capacity(limit + 1);
    let mut key_li = Vec::with_capacity(limit + 1);
    let chunk = 256;
    loop {
      if !end.is_empty() && cursor >= end {
        break;
      }
      let deadline = budget.effective_deadline_checked()?;
      let pair_li = self
        .control
        .scan(
          &KvKeyRange::forward(cursor.clone(), end.clone(), chunk),
          Some(ts),
          deadline,
        )
        .await
        .map_err(|err| Self::map_kv_err(err, budget))?;
      if pair_li.is_empty() {
        break;
      }
      let exhausted = pair_li.len() < chunk;
      let mut last_key = None;
      for pair in pair_li {
        last_key = Some(pair.key.clone());
        let Some((org_raw, m, engine, db_id)) = parse_usage_pub_manifest_key(&pair.key) else {
          continue;
        };
        if let Some(filter_m) = month
          && m != filter_m
        {
          continue;
        }
        let pub_row: UsagePubRow = decode_rel_row(&pair.val)?;
        let manifest = decode_manifest(&pub_row.manifest, m)?;
        if manifest.usage.is_none() {
          if !pub_row.detail.is_empty() {
            let _ = decode_usage_detail_map(&pub_row.detail)?;
          }
          continue;
        }
        let detail_li = decode_usage_detail_map(&pub_row.detail)?;
        let field = UsageField {
          engine,
          db_id: DatabaseId::new(db_id),
        }
        .encode();
        for (uid, detail) in detail_li {
          if let Some(filter_u) = user_id
            && filter_u.get() != uid
          {
            continue;
          }
          match resolve_user(Some(manifest.view()), uid, Some(detail.view())) {
            View::Missing | View::Pending => continue,
            View::Confirmed(_) => {}
            View::Conflict | View::Invalid => {
              return Err(Error::Conflict("usage detail violates manifest"));
            }
          }
          key_li.push(pair.key.clone());
          item_li.push(UsageDetailRow {
            org_id: org_raw,
            month: m,
            user_id: uid,
            field: field.clone(),
            detail,
          });
          if item_li.len() > limit {
            break;
          }
        }
        if item_li.len() > limit {
          break;
        }
      }
      if item_li.len() > limit || exhausted {
        break;
      }
      let Some(last) = last_key else {
        break;
      };
      cursor = next_key(&last);
    }

    let has_more = item_li.len() > limit;
    item_li.truncate(limit);
    key_li.truncate(limit);
    let next = if has_more { key_li.pop() } else { None };
    Ok(Page { item_li, next })
  }
}
