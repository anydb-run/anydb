//! Published monthly usage manifests, per-user details, and gap recovery in KV storage.

use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_org::DbReceipt;
use hlc_clock::HlcTs;
use ihash::HashMap;

use super::KvAdminPlane;
use crate::{
  codec::{decode_usage_detail, decode_usage_manifest, encode_usage_detail, encode_usage_manifest},
  error::{Error, Result},
  key::{
    frozen_org_prefix, parse_usage_detail_key, parse_usage_manifest_key, scan_range_from,
    usage_detail_all_prefix, usage_detail_key, usage_detail_org_prefix, usage_detail_prefix,
    usage_manifest_all_prefix, usage_manifest_key, usage_manifest_org_prefix,
    usage_manifest_prefix,
  },
  model::{
    AdminIdentity, Page, UsageDetail, UsageDetailRow, UsageField, UsageManifest, UsageManifestRow,
    UsageReading,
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

impl<B: KvStore + Clone + 'static> KvAdminPlane<B> {
  fn check_verified_receipt(receipt: &DbReceipt) -> Result<()> {
    let res = &receipt.resource.reservation;
    if res.org_id.get() == 0
      || res.source == 0
      || res.binding == 0
      || receipt.resource.db_id.get() == 0
      || receipt.resource.user_id.get() == 0
      || receipt.resource.role_id.get() == 0
      || res.name.is_empty()
    {
      return Err(Error::InvalidInput("incomplete database receipt"));
    }
    Ok(())
  }

  /// Deletes every organization-scoped frozen-account row of table 211.
  ///
  /// Usage archives are intentionally retained. Repeated calls are idempotent
  /// so a resumed org destroy can retry safely.
  pub async fn purge_org_admin_rows(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<()> {
    let org_raw = org_id.get();
    if org_raw == 0 {
      return Err(Error::InvalidInput("organization id must be positive"));
    }
    let scan_ts = self.snapshot_ts(budget).await?;
    let prefix = frozen_org_prefix(org_raw);
    self.purge_prefix(&prefix, scan_ts, budget).await
  }

  async fn purge_prefix(
    &self,
    prefix: &[u8],
    scan_ts: HlcTs,
    budget: TimeoutBudget,
  ) -> Result<()> {
    const BATCH_ROWS: u32 = 256;
    let mut cursor: Option<Vec<u8>> = None;
    loop {
      let deadline = Self::budget_deadline(budget)?;
      let pair_li = self
        .scan_range_at(
          scan_range_from(prefix, cursor.as_deref()),
          BATCH_ROWS,
          scan_ts,
          budget,
        )
        .await?;
      if pair_li.is_empty() {
        return Ok(());
      }
      let full = pair_li.len() == BATCH_ROWS as usize;
      cursor = pair_li
        .last()
        .and_then(|(k, _)| k.get(prefix.len()..).map(<[u8]>::to_vec));
      let mut txn = self.begin_txn(budget).await?;
      for (key, _) in pair_li {
        txn
          .delete(key)
          .map_err(|err| Self::map_kv_err(err, budget))?;
      }
      txn
        .commit(deadline)
        .await
        .map_err(|err| Self::map_kv_err(err, budget))?;
      if !full {
        return Ok(());
      }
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
    if org_id.get() == 0 || source == 0 || name.is_empty() || !valid_month(month) {
      return Err(Error::Snapshot);
    }
    let db_raw = check_db_id(db_id)?;
    let key = usage_manifest_key(org_id.get(), month, engine, db_raw);
    let deadline = Self::budget_deadline(budget)?;
    let mut txn = self.begin_txn(budget).await?;
    if let Some(raw) = txn
      .get(&key, deadline)
      .await
      .map_err(|err| Self::map_kv_err(err, budget))?
    {
      let prior = decode_manifest(&raw, month)?;
      if prior.source != source {
        txn
          .rollback()
          .await
          .map_err(|err| Self::map_kv_err(err, budget))?;
        return Err(Error::Conflict("usage manifest source mismatch"));
      }
      if prior.usage.is_none() && prior.name != name {
        let renamed = UsageManifest {
          name: name.to_owned(),
          usage: None,
          user_li: Vec::new(),
          source,
          revision: prior.revision + 1,
        };
        let encoded = encode_usage_manifest(&renamed)?;
        txn
          .put(key, encoded)
          .map_err(|err| Self::map_kv_err(err, budget))?;
        txn
          .commit(deadline)
          .await
          .map_err(|err| Self::map_kv_err(err, budget))?;
        return Ok(true);
      }
      txn
        .rollback()
        .await
        .map_err(|err| Self::map_kv_err(err, budget))?;
      return Ok(false);
    }
    let pending = UsageManifest {
      name: name.to_owned(),
      usage: None,
      user_li: Vec::new(),
      source,
      revision: 0,
    };
    let encoded = encode_usage_manifest(&pending)?;
    txn
      .put(key, encoded)
      .map_err(|err| Self::map_kv_err(err, budget))?;
    txn
      .commit(deadline)
      .await
      .map_err(|err| Self::map_kv_err(err, budget))?;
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
    let res = &receipt.resource.reservation;
    let org_id = res.org_id.get();
    let db_id = receipt.resource.db_id;
    let default_user = receipt.resource.user_id.get();
    let engine = res.engine;
    let db_name = res.name.as_str();
    let source = res.source;

    if share_li.windows(2).any(|pair| pair[0].0 >= pair[1].0)
      || share_li
        .binary_search_by_key(&default_user, |pair| pair.0)
        .is_err()
    {
      return Err(Error::Snapshot);
    }
    let total = UsageReading::from_shares(share_li.iter().map(|(_, usage)| usage))?;
    if total.gap.rejects_zero()
      && total.read_row_cnt == 0
      && total.write_row_cnt == 0
      && total.storage_byte == 0
    {
      return Err(Error::Snapshot);
    }
    if share_li.iter().any(|(_, usage)| {
      usage.gap.rejects_zero()
        && usage.read_row_cnt == 0
        && usage.write_row_cnt == 0
        && usage.storage_byte == 0
    }) {
      return Err(Error::Snapshot);
    }
    total.check_month(month)?;

    let db_raw = check_db_id(db_id)?;
    let manifest_key = usage_manifest_key(org_id, month, engine, db_raw);
    let deadline = Self::budget_deadline(budget)?;
    let mut txn = self.begin_txn(budget).await?;

    let old_raw = txn
      .get(&manifest_key, deadline)
      .await
      .map_err(|err| Self::map_kv_err(err, budget))?;
    let mut manifest = UsageManifest {
      name: db_name.to_owned(),
      usage: Some(total),
      user_li: share_li.iter().map(|(uid, _)| *uid).collect(),
      source,
      revision: 0,
    };
    let mut sealed = false;
    let mut rename_only = false;
    let mut rename_closed = false;
    if let Some(raw) = &old_raw {
      let prior = decode_manifest(raw, month)?;
      if prior.source != source {
        txn
          .rollback()
          .await
          .map_err(|err| Self::map_kv_err(err, budget))?;
        return Err(Error::Conflict("usage manifest source mismatch"));
      }
      manifest.revision = prior.revision + 1;
      if let Some(prev) = prior.usage {
        if prev.as_of_ms > total.as_of_ms {
          txn
            .rollback()
            .await
            .map_err(|err| Self::map_kv_err(err, budget))?;
          return Ok(false);
        }
        let mut incoming = manifest.user_li.iter();
        if prior.user_li.is_empty()
          || !prior
            .user_li
            .iter()
            .all(|id| incoming.any(|next_id| next_id == id))
          || (prev.as_of_ms == total.as_of_ms && prior.user_li.len() != manifest.user_li.len())
        {
          txn
            .rollback()
            .await
            .map_err(|err| Self::map_kv_err(err, budget))?;
          return Err(Error::Conflict(
            "usage manifest membership changed invalidly",
          ));
        }
        if prev.as_of_ms == total.as_of_ms {
          if total != prev {
            txn
              .rollback()
              .await
              .map_err(|err| Self::map_kv_err(err, budget))?;
            return Err(Error::Conflict("usage reading mismatch at same timestamp"));
          }
          if prior.name != db_name {
            rename_only = true;
            rename_closed = prev.closes_month(month)?;
          }
          manifest = UsageManifest {
            name: db_name.to_owned(),
            usage: Some(total),
            user_li: prior.user_li,
            source: prior.source,
            revision: prior.revision + 1,
          };
          sealed = true;
        } else if total.read_row_cnt < prev.read_row_cnt || total.write_row_cnt < prev.write_row_cnt
        {
          txn
            .rollback()
            .await
            .map_err(|err| Self::map_kv_err(err, budget))?;
          return Err(Error::Regression);
        }
      }
    }

    let detail_key_li: Vec<Vec<u8>> = share_li
      .iter()
      .map(|&(uid, _)| usage_detail_key(org_id, month, uid, engine, db_raw))
      .collect();
    let detail_key_ref_li: Vec<&[u8]> = detail_key_li.iter().map(Vec::as_slice).collect();
    let prior_detail_li = txn
      .batch_get(&detail_key_ref_li, deadline)
      .await
      .map_err(|err| Self::map_kv_err(err, budget))?;
    for ((key, &(_, usage)), raw_opt) in detail_key_li.iter().zip(share_li).zip(prior_detail_li) {
      if let Some(bytes) = raw_opt {
        let prior_detail = decode_usage_detail(&bytes)?;
        if prior_detail.usage.as_of_ms > total.as_of_ms {
          txn
            .rollback()
            .await
            .map_err(|err| Self::map_kv_err(err, budget))?;
          return Err(Error::Conflict("user detail exceeds manifest watermark"));
        }
        if !detail_needs_update(prior_detail.usage, usage)? {
          continue;
        }
      }
      if sealed {
        txn
          .rollback()
          .await
          .map_err(|err| Self::map_kv_err(err, budget))?;
        return Err(Error::Conflict("cannot rewrite sealed usage detail"));
      }
      let encoded = encode_usage_detail(&UsageDetail { usage })?;
      txn
        .put(key.clone(), encoded)
        .map_err(|err| Self::map_kv_err(err, budget))?;
    }
    if sealed {
      if !rename_only || rename_closed {
        txn
          .rollback()
          .await
          .map_err(|err| Self::map_kv_err(err, budget))?;
        return Ok(false);
      }
      let encoded = encode_usage_manifest(&manifest)?;
      txn
        .put(manifest_key, encoded)
        .map_err(|err| Self::map_kv_err(err, budget))?;
      txn
        .commit(deadline)
        .await
        .map_err(|err| Self::map_kv_err(err, budget))?;
      return Ok(true);
    }
    let encoded_manifest = encode_usage_manifest(&manifest)?;
    txn
      .put(manifest_key, encoded_manifest)
      .map_err(|err| Self::map_kv_err(err, budget))?;
    txn
      .commit(deadline)
      .await
      .map_err(|err| Self::map_kv_err(err, budget))?;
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
    if !valid_month(month) {
      return Err(Error::Snapshot);
    }
    let target = identity.resolve_org(org_id)?;
    let db_raw = check_db_id(db_id)?;
    let key = usage_manifest_key(target.get(), month, engine, db_raw);
    let Some(raw) = self.get_one(key, budget).await? else {
      return Ok(None);
    };
    let manifest = decode_manifest(&raw, month)?;
    match resolve_total(Some(manifest.view())) {
      View::Pending | View::Confirmed(_) => Ok(Some(manifest)),
      View::Missing | View::Conflict | View::Invalid => Err(Error::Snapshot),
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
    if !valid_month(month) || user_id.get() == 0 {
      return Err(Error::Snapshot);
    }
    let target = identity.resolve_org(org_id)?;
    let db_raw = check_db_id(db_id)?;
    let manifest_key = usage_manifest_key(target.get(), month, engine, db_raw);
    let detail_key = usage_detail_key(target.get(), month, user_id.get(), engine, db_raw);
    let ts = self.snapshot_ts(budget).await?;
    let mut val_li = self
      .batch_get_at(vec![manifest_key, detail_key], ts, budget)
      .await?;
    let detail_raw = val_li.pop().flatten();
    let Some(manifest_raw) = val_li.pop().flatten() else {
      return Ok(None);
    };
    let manifest = decode_manifest(&manifest_raw, month)?;
    let detail = match detail_raw {
      Some(bytes) => {
        let parsed = decode_usage_detail(&bytes)?;
        if parsed.usage.as_of_ms == 0 || parsed.usage.check_month(month).is_err() {
          return Err(Error::Snapshot);
        }
        Some(parsed)
      }
      None => None,
    };
    match resolve_user(
      Some(manifest.view()),
      user_id.get(),
      detail.map(|item| item.view()),
    ) {
      View::Missing => Ok(None),
      View::Pending => Ok(Some(UsageManifestDetail::Pending)),
      View::Confirmed(watermark) => {
        let mut out = detail.ok_or(Error::Conflict("missing confirmed user detail"))?;
        out.usage.as_of_ms = watermark;
        Ok(Some(UsageManifestDetail::Confirmed(out)))
      }
      View::Conflict => Err(Error::Conflict("user usage detail conflicts with manifest")),
      View::Invalid => Err(Error::Snapshot),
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
    let prefix = if identity.is_platform_admin() && org_id.is_none() {
      usage_manifest_all_prefix()
    } else {
      let target = identity.resolve_org(org_id)?;
      match month {
        Some(m) => usage_manifest_prefix(target.get(), m),
        None => usage_manifest_org_prefix(target.get()),
      }
    };
    let mut cursor = after.map(<[u8]>::to_vec);
    let mut item_li = Vec::with_capacity(limit + 1);
    let mut cursor_li: Vec<Vec<u8>> = Vec::with_capacity(limit + 1);
    let chunk_limit = u32::try_from(limit + 1).unwrap_or(u32::MAX);
    let ts = self.snapshot_ts(budget).await?;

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
        let part = parse_usage_manifest_key(&key).ok_or(Error::Corrupt)?;
        if let Some(filter_month) = month
          && part.month != filter_month
        {
          continue;
        }
        let field = UsageField {
          engine: part.engine,
          db_id: DatabaseId::new(part.db_id),
        }
        .encode();
        let manifest = decode_manifest(&raw, part.month)?;
        cursor_li.push(key[prefix.len()..].to_vec());
        item_li.push(UsageManifestRow {
          org_id: part.org_id,
          month: part.month,
          field,
          manifest,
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
    let own_user = if identity.scope == anydb_base::RoleScope::DatabaseScoped {
      let user_id = identity
        .user_id
        .ok_or(Error::Forbidden("usage detail requires a bound user"))?;
      if user_id.get() == 0 {
        return Err(Error::Forbidden("usage detail requires a bound user"));
      }
      Some(user_id)
    } else {
      identity.require_viewer()?;
      None
    };
    if let Some(m) = month
      && !valid_month(m)
    {
      return Err(Error::Snapshot);
    }
    if let Some(uid) = user_id
      && uid.get() == 0
    {
      return Err(Error::Snapshot);
    }
    let user_id = match own_user {
      Some(own) => {
        if user_id.is_some_and(|requested| requested != own) {
          return Err(Error::Forbidden("cross-user usage access denied"));
        }
        Some(own)
      }
      None => user_id,
    };
    let limit = Self::page_limit(limit);
    let prefix = if identity.is_platform_admin() && org_id.is_none() {
      usage_detail_all_prefix()
    } else {
      let target = identity.resolve_org(org_id)?;
      match (month, user_id) {
        (Some(m), Some(uid)) => usage_detail_prefix(target.get(), m, uid.get()),
        (Some(m), None) => {
          // Extend the org prefix with the month so the scan stays inside one period.
          let mut out = usage_detail_org_prefix(target.get());
          out.extend_from_slice(&m.to_be_bytes());
          out
        }
        _ => usage_detail_org_prefix(target.get()),
      }
    };
    let mut cursor = after.map(<[u8]>::to_vec);
    let mut item_li = Vec::with_capacity(limit + 1);
    let mut cursor_li: Vec<Vec<u8>> = Vec::with_capacity(limit + 1);
    let chunk_limit = u32::try_from(limit + 1).unwrap_or(u32::MAX);
    let ts = self.snapshot_ts(budget).await?;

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
        let part = parse_usage_detail_key(&key).ok_or(Error::Corrupt)?;
        if let Some(filter_month) = month
          && part.month != filter_month
        {
          continue;
        }
        if let Some(filter_uid) = user_id
          && part.user_id != filter_uid.get()
        {
          continue;
        }
        let field = UsageField {
          engine: part.engine,
          db_id: DatabaseId::new(part.db_id),
        }
        .encode();
        let detail = decode_usage_detail(&raw)?;
        detail.usage.check_month(part.month)?;
        let manifest_key = usage_manifest_key(part.org_id, part.month, part.engine, part.db_id);
        cand_li.push((
          suffix,
          part.org_id,
          part.month,
          part.user_id,
          field,
          detail,
          manifest_key,
        ));
      }
      let mut unique_manifest_key_li: Vec<Vec<u8>> =
        cand_li.iter().map(|cand| cand.6.clone()).collect();
      unique_manifest_key_li.sort();
      unique_manifest_key_li.dedup();
      let manifest_raw_li = self
        .batch_get_at(unique_manifest_key_li.clone(), ts, budget)
        .await?;
      let mut manifest_map: HashMap<Vec<u8>, Option<UsageManifest>> =
        HashMap::with_capacity_and_hasher(unique_manifest_key_li.len(), Default::default());
      for (m_key, m_raw_opt) in unique_manifest_key_li.into_iter().zip(manifest_raw_li) {
        let m_month = parse_usage_manifest_key(&m_key)
          .ok_or(Error::Corrupt)?
          .month;
        let decoded = m_raw_opt
          .map(|raw| decode_manifest(&raw, m_month))
          .transpose()?;
        manifest_map.insert(m_key, decoded);
      }
      for (suffix, row_org, row_month, row_user, field, detail, manifest_key) in cand_li {
        let manifest = manifest_map.get(&manifest_key).and_then(Option::as_ref);
        match resolve_user(
          manifest.map(UsageManifest::view),
          row_user,
          Some(detail.view()),
        ) {
          View::Missing | View::Pending => continue,
          View::Confirmed(watermark) => {
            let mut aligned = detail;
            aligned.usage.as_of_ms = watermark;
            cursor_li.push(suffix);
            item_li.push(UsageDetailRow {
              org_id: row_org,
              month: row_month,
              user_id: row_user,
              field,
              detail: aligned,
            });
            if item_li.len() > limit {
              break;
            }
          }
          View::Conflict => {
            return Err(Error::Conflict("user usage detail conflicts with manifest"));
          }
          View::Invalid => return Err(Error::Snapshot),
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
}
