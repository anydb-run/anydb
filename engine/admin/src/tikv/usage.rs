//! Published monthly usage manifests, per-user details, and gap recovery on TiKV.

use core::str::from_utf8;

use anydb_base::{DatabaseId, EngineKind, OrgId, TimeoutBudget, UserId};
use anydb_kv::KvClient;
use anydb_org::DbReceipt;
use anydb_usage::{GapEvidence, GapRecovery, OperatorIdentity, RecoveryReport, TiKvUsageStore};
use hio_sync::AbortToken;

use super::TiKvAdminPlane;
use crate::{
  error::{Error, Result},
  key::{
    frozen_org_prefix, group_org_prefix, group_user_org_prefix, org_weight_key,
    parse_usage_detail_key, parse_usage_manifest_key, scan_range_from, usage_detail_all_prefix,
    usage_detail_key, usage_detail_org_prefix, usage_detail_prefix, usage_manifest_all_prefix,
    usage_manifest_key, usage_manifest_org_prefix, usage_manifest_prefix,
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

fn build_field(engine: EngineKind, db_id: DatabaseId) -> Result<String> {
  if db_id.get() == 0 {
    return Err(Error::Snapshot);
  }
  Ok(UsageField { engine, db_id }.encode())
}

fn decode_manifest(raw: &[u8], month: u32) -> Result<UsageManifest> {
  let manifest: UsageManifest = sonic_rs::from_slice(raw)?;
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
  if next.cpu_us < prev.cpu_us || next.storage_byte_day < prev.storage_byte_day {
    return Err(Error::Regression);
  }
  Ok(true)
}

impl<B: KvClient + Clone + 'static> TiKvAdminPlane<B> {
  fn build_usage_store(&self) -> TiKvUsageStore<B> {
    let mut store = TiKvUsageStore::new(self.control.clone());
    for engine in EngineKind::ALL {
      if let Some(client) = &self.engine_slot[engine as usize] {
        store = store.with_engine(engine, client.clone());
      }
    }
    store
  }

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

  /// Deletes every organization-scoped admin row of tables 209, 210, 211 and 215.
  ///
  /// Usage, bill and payment archives are intentionally retained. Repeated calls
  /// are idempotent so a resumed org destroy can retry safely.
  pub async fn purge_org_admin_rows(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<()> {
    let org_raw = org_id.get();
    if org_raw == 0 {
      return Err(Error::InvalidInput("organization id must be positive"));
    }
    for prefix in [
      group_org_prefix(org_raw),
      group_user_org_prefix(org_raw),
      frozen_org_prefix(org_raw),
    ] {
      self.purge_prefix(&prefix, budget).await?;
    }
    let weight_key = org_weight_key(org_raw);
    let mut txn = self.begin_optimistic(budget).await?;
    if txn.get(&weight_key).await?.is_some() {
      txn.delete(&weight_key)?;
      txn.commit().await?;
    } else {
      txn.rollback().await?;
    }
    Ok(())
  }

  async fn purge_prefix(&self, prefix: &[u8], budget: TimeoutBudget) -> Result<()> {
    const BATCH_ROWS: u32 = 256;
    loop {
      Self::check_budget(budget)?;
      let ts = self.control.tso().await?;
      let pair_li = self
        .scan_range_at(scan_range_from(prefix, None), BATCH_ROWS, ts, budget)
        .await?;
      if pair_li.is_empty() {
        return Ok(());
      }
      let full = pair_li.len() == BATCH_ROWS as usize;
      let mut txn = self.begin_optimistic(budget).await?;
      for (key, _) in &pair_li {
        txn.delete(key)?;
      }
      txn.commit().await?;
      if !full {
        return Ok(());
      }
    }
  }
}

impl<B: KvClient + Clone + 'static> UsageAdminSpi for TiKvAdminPlane<B> {
  async fn publish_pending_usage(
    &self,
    req: UsagePendingReq<'_>,
  ) -> Result<bool> {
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
    let field = build_field(engine, db_id)?;
    let key = usage_manifest_key(org_id.get(), month, field.as_bytes());
    let mut txn = self.begin_optimistic(budget).await?;
    if let Some(raw) = txn.get(&key).await? {
      let prior = decode_manifest(&raw, month)?;
      if prior.source != source {
        txn.rollback().await?;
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
        let encoded = sonic_rs::to_vec(&renamed)?;
        txn.put(&key, &encoded)?;
        txn.commit().await?;
        return Ok(true);
      }
      txn.rollback().await?;
      return Ok(false);
    }
    let pending = UsageManifest {
      name: name.to_owned(),
      usage: None,
      user_li: Vec::new(),
      source,
      revision: 0,
    };
    let encoded = sonic_rs::to_vec(&pending)?;
    txn.put(&key, &encoded)?;
    txn.commit().await?;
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
    if total.gap.rejects_zero() && total.storage_byte == 0 && total.storage_byte_day == 0 {
      return Err(Error::Snapshot);
    }
    if share_li.iter().any(|(_, usage)| {
      usage.gap.rejects_zero() && usage.storage_byte == 0 && usage.storage_byte_day == 0
    }) {
      return Err(Error::Snapshot);
    }
    total.check_month(month)?;

    let field = build_field(engine, db_id)?;
    let manifest_key = usage_manifest_key(org_id, month, field.as_bytes());
    let mut txn = self.begin_optimistic(budget).await?;

    let old_raw = txn.get(&manifest_key).await?;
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
        txn.rollback().await?;
        return Err(Error::Conflict("usage manifest source mismatch"));
      }
      manifest.revision = prior.revision + 1;
      if let Some(prev) = prior.usage {
        if prev.as_of_ms > total.as_of_ms {
          txn.rollback().await?;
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
          txn.rollback().await?;
          return Err(Error::Conflict(
            "usage manifest membership changed invalidly",
          ));
        }
        if prev.as_of_ms == total.as_of_ms {
          if total != prev {
            txn.rollback().await?;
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
        } else if total.cpu_us < prev.cpu_us || total.storage_byte_day < prev.storage_byte_day {
          txn.rollback().await?;
          return Err(Error::Regression);
        }
      }
    }

    let detail_key_li: Vec<Vec<u8>> = share_li
      .iter()
      .map(|&(uid, _)| usage_detail_key(org_id, month, uid, field.as_bytes()))
      .collect();
    let prior_detail_li = txn.batch_get(&detail_key_li).await?;
    for ((key, &(_, usage)), raw_opt) in detail_key_li.iter().zip(share_li).zip(prior_detail_li) {
      if let Some(bytes) = raw_opt {
        let prior_detail: UsageDetail = sonic_rs::from_slice(&bytes)?;
        if prior_detail.usage.as_of_ms > total.as_of_ms {
          txn.rollback().await?;
          return Err(Error::Conflict("user detail exceeds manifest watermark"));
        }
        if !detail_needs_update(prior_detail.usage, usage)? {
          continue;
        }
      }
      if sealed {
        txn.rollback().await?;
        return Err(Error::Conflict("cannot rewrite sealed usage detail"));
      }
      let encoded = sonic_rs::to_vec(&UsageDetail { usage })?;
      txn.put(key, &encoded)?;
    }
    if sealed {
      if !rename_only || rename_closed {
        txn.rollback().await?;
        return Ok(false);
      }
      let encoded = sonic_rs::to_vec(&manifest)?;
      txn.put(&manifest_key, &encoded)?;
      txn.commit().await?;
      return Ok(true);
    }
    let encoded_manifest = sonic_rs::to_vec(&manifest)?;
    txn.put(&manifest_key, &encoded_manifest)?;
    txn.commit().await?;
    Ok(true)
  }

  async fn get_usage_manifest(
    &self,
    req: UsageKeyReq<'_>,
  ) -> Result<Option<UsageManifest>> {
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
    let key = usage_manifest_key(target.get(), month, field.as_bytes());
    let Some(raw) = self.get_one(key, budget).await? else {
      return Ok(None);
    };
    let manifest = decode_manifest(&raw, month)?;
    match resolve_total(Some(manifest.view())) {
      View::Pending | View::Confirmed(_) => Ok(Some(manifest)),
      View::Missing | View::Conflict | View::Invalid => Err(Error::Snapshot),
    }
  }

  async fn get_usage_detail(
    &self,
    req: UsageDetailReq<'_>,
  ) -> Result<Option<UsageManifestDetail>> {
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
    let field = build_field(engine, db_id)?;
    let manifest_key = usage_manifest_key(target.get(), month, field.as_bytes());
    let detail_key = usage_detail_key(target.get(), month, user_id.get(), field.as_bytes());
    let ts = self.control.tso().await?;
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
        let parsed: UsageDetail = sonic_rs::from_slice(&bytes)?;
        if parsed.usage.as_of_ms == 0 || !parsed.usage.check_month(month).is_ok() {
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

  async fn scan_usage_manifest(
    &self,
    req: AdminScanReq<'_>,
  ) -> Result<Page<UsageManifestRow>> {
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
        let part = parse_usage_manifest_key(&key).ok_or(Error::Corrupt)?;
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
        let manifest = decode_manifest(&raw, row_month)?;
        cursor_li.push(key[prefix.len()..].to_vec());
        item_li.push(UsageManifestRow {
          org_id: row_org,
          month: row_month,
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

  async fn scan_usage_detail(
    &self,
    req: UsageDetailScanReq<'_>,
  ) -> Result<Page<UsageDetailRow>> {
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
    if let Some(uid) = user_id
      && uid.get() == 0
    {
      return Err(Error::Snapshot);
    }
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
        let part = parse_usage_detail_key(&key).ok_or(Error::Corrupt)?;
        let (row_org, row_month, row_user, field_raw) =
          (part.org_id, part.month, part.user_id, part.field);
        if let Some(filter_month) = month
          && row_month != filter_month
        {
          continue;
        }
        if let Some(filter_uid) = user_id
          && row_user != filter_uid.get()
        {
          continue;
        }
        let field = from_utf8(field_raw).map_err(|_| Error::Corrupt)?.to_owned();
        if UsageField::parse(&field).is_none() {
          return Err(Error::Corrupt);
        }
        let detail: UsageDetail = sonic_rs::from_slice(&raw)?;
        detail.usage.check_month(row_month)?;
        let manifest_key = usage_manifest_key(row_org, row_month, field_raw);
        cand_li.push((
          suffix,
          row_org,
          row_month,
          row_user,
          field,
          detail,
          manifest_key,
        ));
      }
      let manifest_key_li: Vec<Vec<u8>> = cand_li
        .iter()
        .map(|cand| cand.6.clone())
        .collect();
      let manifest_raw_li = self.batch_get_at(manifest_key_li, ts, budget).await?;
      for (cand, manifest_raw) in cand_li.into_iter().zip(manifest_raw_li) {
        let (suffix, row_org, row_month, row_user, field, detail, _) = cand;
        let manifest = manifest_raw
          .map(|raw| decode_manifest(&raw, row_month))
          .transpose()?;
        match resolve_user(
          manifest.as_ref().map(UsageManifest::view),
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

  async fn recover_usage_gap(
    &self,
    identity: &AdminIdentity,
    engine: EngineKind,
    evidence: GapEvidence,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<RecoveryReport> {
    identity.require_platform()?;
    let (platform_id, platform_name) = &self.platform_org;
    if identity.org_id != *platform_id || identity.org_name != *platform_name {
      return Err(Error::Forbidden("platform organization required"));
    }
    if evidence.engine != engine {
      return Err(Error::InvalidInput("gap evidence engine mismatch"));
    }
    if self.engine_slot[engine as usize].is_none() {
      return Err(Error::EngineUnavailable(engine));
    }
    let principal = OperatorIdentity::new(
      identity.org_id.get(),
      &identity.org_name,
      identity.role_id.get(),
      &identity.role_name,
      identity.user_id.map(UserId::get),
      identity.scope,
    );
    let operator = principal.authorize_platform(platform_id.get(), platform_name.as_str())?;
    let store = self.build_usage_store();
    let recovery = GapRecovery { operator, evidence };
    Ok(store.recover_gap(&recovery, budget, abort).await?)
  }
}
