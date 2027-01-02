//! Cross-tenant resolution of mail domain ownership and delegated `mail_cname_base` rows.
//!
//! A synthesized DKIM owner name (`s1.<slug>.dkim.<base>`) lives in the zone tenant
//! while the owning `mail_domain` and `mail_dkim_key` rows may live in another tenant
//! shard. This module resolves ownership via the O(1) `global_name` index instead of
//! scanning cluster shards, caches `domain_id -> owner_tenant` hits, and retains a
//! bounded TTL negative cache to prevent missing-selector query amplification.

use core::cell::RefCell;
use std::time::{Duration, Instant};

use anydb_dns_core::{
  DkimKeySlotView, load_tenant_row, lookup_mail_domain_tenant, read_dkim_key_slot, scope_allowed,
  tenant_candidates,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  Handle, RelResult, RelTxn, ShardKey, decode_row_ref_at, get_str, get_u8, get_u64,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, RowScratch, SchemaId, TenantId};
use anydb_store::KvRelEngine;
use ihash::{HashMap, HashMapExt, HashSet};
use s3fifo::S3Fifo;

use crate::dynamic::MailDynamicCols;

/// Byte budget of the `domain_id -> owner_tenant` positive lookup cache.
pub(crate) const DOMAIN_TENANT_CACHE_BYTE: usize = 64 * 1024;
/// Byte budget of the bounded negative `(zone_tenant, domain_id, base)` lookup cache.
pub(crate) const NEG_DKIM_CACHE_BYTE: usize = 64 * 1024;
/// Positive cache weight per `domain_id -> owner_tenant` entry.
const DOMAIN_TENANT_CACHE_WEIGHT: usize = 16;
/// Default negative-cache TTL using a monotonic clock.
const NEG_DKIM_CACHE_TTL: Duration = Duration::from_millis(30_000);
/// Base byte weight per negative-cache entry.
const NEG_DKIM_BASE_WEIGHT: usize = 48;

/// Cache key for missing cross-tenant DKIM domain lookups.
pub(crate) type NegDkimKey = (u64, u64, String);

/// Bounded monotonic-TTL negative cache with O(1) per-domain invalidation.
pub(crate) struct NegDkimCache {
  entries: S3Fifo<NegDkimKey, Instant>,
  by_domain: HashMap<u64, HashSet<NegDkimKey>>,
}

impl NegDkimCache {
  pub(crate) fn new(max_byte: usize) -> Self {
    Self {
      entries: S3Fifo::new(max_byte),
      by_domain: HashMap::new(),
    }
  }

  fn deindex_key(by_domain: &mut HashMap<u64, HashSet<NegDkimKey>>, key: &NegDkimKey) {
    if let Some(set) = by_domain.get_mut(&key.1) {
      set.remove(key);
      if set.is_empty() {
        by_domain.remove(&key.1);
      }
    }
  }

  pub(crate) fn is_negative_hit(&mut self, key: &NegDkimKey, now: Instant) -> bool {
    match self.entries.get(key).copied() {
      Some(expire_at) if expire_at > now => true,
      Some(_) => {
        if self.entries.remove(key).is_some() {
          Self::deindex_key(&mut self.by_domain, key);
        }
        false
      }
      None => false,
    }
  }

  pub(crate) fn insert(&mut self, zone_tenant: TenantId, domain_id: u64, base: &str, now: Instant) {
    let key = (zone_tenant.get(), domain_id, base.to_owned());
    let weight = NEG_DKIM_BASE_WEIGHT.saturating_add(base.len());
    let expire_at = now.checked_add(NEG_DKIM_CACHE_TTL).unwrap_or(now);
    let by_domain = &mut self.by_domain;
    if self
      .entries
      .insert_with(key.clone(), expire_at, weight, |evicted| {
        Self::deindex_key(by_domain, evicted);
      })
    {
      by_domain.entry(domain_id).or_default().insert(key);
    } else {
      Self::deindex_key(by_domain, &key);
    }
  }

  pub(crate) fn invalidate_domain(&mut self, domain_id: u64) {
    if let Some(keys) = self.by_domain.remove(&domain_id) {
      for key in keys {
        let _ = self.entries.remove(&key);
      }
    }
  }

  pub(crate) fn clear(&mut self) {
    self.entries.clear();
    self.by_domain.clear();
  }
}

/// Outcome of probing one tenant shard for a `mail_domain` row.
enum DomainProbe {
  /// The shard owns `domain_id` and yielded a DKIM key view (or an inactive sentinel).
  Found(DkimKeySlotView, Option<TenantId>),
  /// The shard owns `domain_id` but the domain neither matches `base` nor delegates to it.
  WrongBase,
  /// The shard has no `mail_domain` row for `domain_id`.
  NotInShard,
}

/// Loads `base_domain_norm` of `mail_cname_base` row `base_id` plus its supplying tenant.
async fn cname_base_domain<S: KvStore + Clone, T: RelTxn>(
  rel: &KvRelEngine<S>,
  txn: &T,
  cols: &MailDynamicCols,
  owner_tenant: TenantId,
  zone_tenant: TenantId,
  base_id: u64,
) -> RelResult<Option<(String, TenantId)>> {
  let Some(cbase) = cols.cname_base else {
    return Ok(None);
  };
  let row = load_tenant_row(rel, txn, owner_tenant).await?;
  let had_row = row.is_some();
  let candidate_li = tenant_candidates(owner_tenant, Some(zone_tenant), row.as_ref())?;
  let handle = Handle::from_i64(base_id as i64);
  let mut proj = [cbase.base_domain_norm; 2];
  let proj_len = match cbase.scope {
    Some(col) => {
      proj[1] = col;
      2
    }
    None => 1,
  };
  let mut scratch = RowScratch::new();
  for candidate in candidate_li {
    let shard = ShardKey::from_u64(candidate.get());
    let Some(buf) = txn
      .get(
        sys_table_id::MAIL_CNAME_BASE,
        &shard,
        &handle,
        &proj[..proj_len],
      )
      .await?
    else {
      continue;
    };
    let (base_domain, scope) = decode_row_ref_at(
      sys_table_id::MAIL_CNAME_BASE,
      shard.as_slice(),
      handle.as_slice(),
      buf.val(),
      &mut scratch,
      |row| {
        let base_domain = get_str(row, cbase.base_domain_norm)?.to_owned();
        let scope = match cbase.scope {
          Some(col) => Some(get_u8(row, col)?),
          None => None,
        };
        Ok((base_domain, scope))
      },
    )?;
    if !scope_allowed(scope, candidate, owner_tenant, Some(zone_tenant), had_row) {
      continue;
    }
    return Ok(Some((base_domain, candidate)));
  }
  Ok(None)
}

/// Cross-tenant lookup request for one mail domain DKIM key slot.
pub(crate) struct DkimKeyQuery<'a> {
  pub(crate) zone_tenant: TenantId,
  pub(crate) domain_id: u64,
  pub(crate) slot: u8,
  pub(crate) base: &'a str,
}

struct DkimProbeTarget<'a> {
  tenant_id: TenantId,
  zone_tenant: TenantId,
  domain_id: u64,
  slot: u8,
  base: &'a str,
}

/// Probes one tenant shard inside `txn` for `domain_id`, `base`, and DKIM `slot`.
async fn probe_dkim_in_txn<S: KvStore + Clone, T: RelTxn>(
  rel: &KvRelEngine<S>,
  txn: &T,
  cols: &MailDynamicCols,
  target: DkimProbeTarget<'_>,
) -> RelResult<DomainProbe> {
  let DkimProbeTarget {
    tenant_id,
    zone_tenant,
    domain_id,
    slot,
    base,
  } = target;
  let shard = ShardKey::from_u64(tenant_id.get());
  let domain_handle = Handle::from_i64(domain_id as i64);
  let mut proj_dom = [cols.domain.domain_norm; 2];
  let proj_len = match cols.domain.cname_base_id {
    Some(col) => {
      proj_dom[1] = col;
      2
    }
    None => 1,
  };
  let Some(dom_buf) = txn
    .get(
      sys_table_id::MAIL_DOMAIN,
      &shard,
      &domain_handle,
      &proj_dom[..proj_len],
    )
    .await?
  else {
    return Ok(DomainProbe::NotInShard);
  };
  let mut scratch = RowScratch::new();
  let (domain_norm, cname_base_id) = decode_row_ref_at(
    sys_table_id::MAIL_DOMAIN,
    shard.as_slice(),
    domain_handle.as_slice(),
    dom_buf.val(),
    &mut scratch,
    |row| {
      let domain_norm = get_str(row, cols.domain.domain_norm)?.to_owned();
      let cname_base_id = match cols.domain.cname_base_id {
        Some(col) => get_u64(row, col)?,
        None => 0,
      };
      Ok((domain_norm, cname_base_id))
    },
  )?;
  let mut base_tenant = None;
  let matched = if domain_norm == base {
    true
  } else if cname_base_id != 0 {
    match cname_base_domain(rel, txn, cols, tenant_id, zone_tenant, cname_base_id).await? {
      Some((delegated, supplier)) if delegated == base => {
        base_tenant = Some(supplier);
        true
      }
      _ => false,
    }
  } else {
    false
  };
  if !matched {
    return Ok(DomainProbe::WrongBase);
  }

  let Some(key) = read_dkim_key_slot(
    txn,
    &cols.dkim_key,
    tenant_id,
    domain_id,
    slot.saturating_sub(1),
  )
  .await?
  else {
    return Ok(DomainProbe::Found(DkimKeySlotView::missing(), base_tenant));
  };
  Ok(DomainProbe::Found(key, base_tenant))
}

/// Probes one tenant shard in its own read transaction that always rolls back.
async fn read_dkim_key_in_tenant<S: KvStore + Clone>(
  rel: &KvRelEngine<S>,
  cols: &MailDynamicCols,
  target: DkimProbeTarget<'_>,
) -> RelResult<DomainProbe> {
  let txn = rel
    .begin(
      target.tenant_id,
      DatabaseId::new(1),
      SchemaId::new(1),
      sys_table_id::MAIL_DOMAIN,
    )
    .await?;
  let res = probe_dkim_in_txn(rel, &txn, cols, target).await;
  let _ = txn.rollback().await;
  res
}

pub(crate) async fn read_dkim_key<S: KvStore + Clone>(
  rel: &KvRelEngine<S>,
  cols: &MailDynamicCols,
  cache: &RefCell<S3Fifo<u64, u64>>,
  neg_cache: &RefCell<NegDkimCache>,
  query: DkimKeyQuery<'_>,
) -> RelResult<(Option<DkimKeySlotView>, Option<TenantId>, Option<TenantId>)> {
  let DkimKeyQuery {
    zone_tenant,
    domain_id,
    slot,
    base,
  } = query;
  let now = Instant::now();
  let neg_key = (zone_tenant.get(), domain_id, base.to_owned());
  if neg_cache.borrow_mut().is_negative_hit(&neg_key, now) {
    return Ok((None, None, None));
  }

  match read_dkim_key_in_tenant(
    rel,
    cols,
    DkimProbeTarget {
      tenant_id: zone_tenant,
      zone_tenant,
      domain_id,
      slot,
      base,
    },
  )
  .await?
  {
    DomainProbe::Found(key, base_tenant) => {
      return Ok((Some(key), Some(zone_tenant), base_tenant));
    }
    DomainProbe::WrongBase => return Ok((None, Some(zone_tenant), None)),
    DomainProbe::NotInShard => {}
  }

  let cached_raw = cache.borrow_mut().get(&domain_id).copied();
  if let Some(cached_raw) = cached_raw
    && cached_raw != zone_tenant.get()
    && let Some(cached_tenant) = TenantId::new(cached_raw)
  {
    match read_dkim_key_in_tenant(
      rel,
      cols,
      DkimProbeTarget {
        tenant_id: cached_tenant,
        zone_tenant,
        domain_id,
        slot,
        base,
      },
    )
    .await?
    {
      DomainProbe::Found(key, base_tenant) => {
        return Ok((Some(key), Some(cached_tenant), base_tenant));
      }
      DomainProbe::WrongBase => return Ok((None, Some(cached_tenant), None)),
      DomainProbe::NotInShard => {
        let _ = cache.borrow_mut().remove(&domain_id);
      }
    }
  }

  if let Some(owner_tenant) = lookup_mail_domain_tenant(rel, domain_id, base).await?
    && owner_tenant != zone_tenant
  {
    match read_dkim_key_in_tenant(
      rel,
      cols,
      DkimProbeTarget {
        tenant_id: owner_tenant,
        zone_tenant,
        domain_id,
        slot,
        base,
      },
    )
    .await?
    {
      DomainProbe::Found(key, base_tenant) => {
        let _ =
          cache
            .borrow_mut()
            .insert(domain_id, owner_tenant.get(), DOMAIN_TENANT_CACHE_WEIGHT);
        return Ok((Some(key), Some(owner_tenant), base_tenant));
      }
      DomainProbe::WrongBase => {
        let _ =
          cache
            .borrow_mut()
            .insert(domain_id, owner_tenant.get(), DOMAIN_TENANT_CACHE_WEIGHT);
        return Ok((None, Some(owner_tenant), None));
      }
      DomainProbe::NotInShard => {}
    }
  }

  neg_cache
    .borrow_mut()
    .insert(zone_tenant, domain_id, base, now);
  Ok((None, None, None))
}
