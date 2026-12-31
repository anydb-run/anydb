//! Authoritative zone lookup pipeline with explicit-first records, wildcard
//! fallback, CNAME chasing, dynamic synthesis, negative SOA and a bounded cache.

use core::{cell::Cell, future::Future, result::Result as CoreResult};
use std::{borrow::Cow, cell::RefCell};

use anydb_dns_core::{DnsPlane, RecordRecord, ZoneRecord};
use anydb_spi_kv::{CdcEvent, KvStore};
use anydb_spi_rel::decode_static_row_at;
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{RowScratch, TenantId};
use anydb_store::{DecodedKey, KvRelTxn, decode_kv_key};
use dns_wire::{RCode, RData, ResourceRecord};
use hio_dns::{DnsQuery, DnsZoneReply, DnsZoneSpi};
use s3fifo::S3Fifo;

use crate::{
  cache::{BoundedGen, CacheDep, CacheEntry, CacheKey, CacheStats, SuffixDep},
  config::DnsServerConfig,
  dynamic::{DynamicZoneSpi, NoDynamic},
  error::{Error, Result},
  rdata::{default_soa_rr, record_to_rr, synth_to_rr},
};

const MAX_CNAME_DEPTH: u8 = 8;

type OwnerKey = (u64, String);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CollectStatus {
  Hit,
  NoData,
  NxDomain,
}

enum ExplicitHopOutcome {
  Done(CollectStatus),
  FollowCname(String),
}

struct LookupSeed<'a> {
  tenant_id: TenantId,
  zone: &'a ZoneRecord,
  qname: &'a str,
  qtype_code: u16,
}

#[derive(Clone)]
struct CachedZone {
  tenant_id: TenantId,
  zone: ZoneRecord,
  tenant_gen: u64,
  zone_gen: u64,
}

/// Cached zone selection for one owner name plus the suffix generations it probed.
#[derive(Clone)]
struct CachedSelection {
  zone_id: u64,
  suffix_deps: Vec<SuffixDep>,
}

/// Per-core authoritative DNS service implementing `hio_dns::DnsZoneSpi`.
pub struct AuthorityService<S: KvStore + Clone, D: DynamicZoneSpi = NoDynamic> {
  dns: DnsPlane<S>,
  dynamic: D,
  cfg: RefCell<DnsServerConfig>,
  cache: RefCell<S3Fifo<CacheKey, CacheEntry>>,
  owner_zone: RefCell<S3Fifo<String, CachedSelection>>,
  zone_cache: RefCell<S3Fifo<u64, CachedZone>>,
  cache_epoch: Cell<u64>,
  next_gen: Cell<u64>,
  zone_gen: RefCell<BoundedGen<u64>>,
  owner_gen: RefCell<BoundedGen<OwnerKey>>,
  tenant_gen: RefCell<BoundedGen<u64>>,
  suffix_gen: RefCell<BoundedGen<String>>,
  stats: RefCell<CacheStats>,
}

impl<S: KvStore + Clone, D: DynamicZoneSpi> AuthorityService<S, D> {
  /// Creates one per-core authoritative service with an empty bounded cache.
  pub fn new(dns: DnsPlane<S>, dynamic: D, cfg: DnsServerConfig) -> Self {
    let cache_byte = cfg.cache_max_byte.max(1024);
    let aux_cache_byte = (cache_byte / 4).max(1024);
    Self {
      dns,
      dynamic,
      cfg: RefCell::new(cfg),
      cache: RefCell::new(S3Fifo::new(cache_byte)),
      owner_zone: RefCell::new(S3Fifo::new(aux_cache_byte)),
      zone_cache: RefCell::new(S3Fifo::new(aux_cache_byte)),
      cache_epoch: Cell::new(0),
      next_gen: Cell::new(1),
      zone_gen: RefCell::new(BoundedGen::new()),
      owner_gen: RefCell::new(BoundedGen::new()),
      tenant_gen: RefCell::new(BoundedGen::new()),
      suffix_gen: RefCell::new(BoundedGen::new()),
      stats: RefCell::new(CacheStats::default()),
    }
  }

  /// Returns the underlying DNS control plane.
  #[must_use]
  pub fn dns_plane(&self) -> &DnsPlane<S> {
    &self.dns
  }

  /// Returns a snapshot of the active server configuration.
  #[must_use]
  pub fn cfg(&self) -> DnsServerConfig {
    self.cfg.borrow().clone()
  }

  /// Hot-reloads runtime parameters after a validated SIGHUP reload.
  pub fn reload_config(&self, cfg: DnsServerConfig) -> Result<()> {
    if cfg.max_udp_payload < 512 {
      return Err(Error::Config("max_udp_payload below 512"));
    }
    *self.cfg.borrow_mut() = cfg;
    self.clear_cache();
    Ok(())
  }

  /// Returns cache hit/miss counters and current generation-table entry count.
  #[must_use]
  pub fn cache_stats(&self) -> CacheStats {
    let mut stats = *self.stats.borrow();
    stats.gen_entries = self.tenant_gen.borrow().len()
      + self.zone_gen.borrow().len()
      + self.owner_gen.borrow().len()
      + self.suffix_gen.borrow().len();
    stats
  }

  /// Drops every cached response and resets generation tracking under a bumped epoch.
  pub fn clear_cache(&self) {
    self.cache.borrow_mut().clear();
    self.owner_zone.borrow_mut().clear();
    self.zone_cache.borrow_mut().clear();
    self.cache_epoch.set(self.cache_epoch.get().wrapping_add(1));
    self.tenant_gen.borrow_mut().clear();
    self.zone_gen.borrow_mut().clear();
    self.owner_gen.borrow_mut().clear();
    self.suffix_gen.borrow_mut().clear();
    self.dynamic.invalidate_cache();
  }

  fn alloc_gen(&self) -> u64 {
    let g = self.next_gen.get();
    self.next_gen.set(g.saturating_add(1));
    g
  }

  /// Invalidates all cached responses for one tenant shard.
  pub fn invalidate_tenant(&self, tenant_id: TenantId) {
    let next = self.alloc_gen();
    self.tenant_gen.borrow_mut().bump(tenant_id.get(), next);
  }

  /// Invalidates cached zone resolution and responses for one zone.
  pub fn invalidate_zone(&self, zone_id: u64) {
    let next = self.alloc_gen();
    self.zone_gen.borrow_mut().bump(zone_id, next);
  }

  /// Invalidates all cached responses for one owner inside a zone.
  pub fn invalidate_owner(&self, zone_id: u64, owner_norm: &str) {
    let owner = owner_norm.trim_end_matches('.').to_ascii_lowercase();
    let next = self.alloc_gen();
    self.owner_gen.borrow_mut().bump((zone_id, owner), next);
  }

  /// Advances the generation of one zone-name suffix so selections that probed it
  /// re-run longest-suffix zone matching.
  pub fn invalidate_zone_name(&self, zone_norm: &str) {
    let name = zone_norm.trim_end_matches('.').to_ascii_lowercase();
    if name.is_empty() {
      return;
    }
    let next = self.alloc_gen();
    self.suffix_gen.borrow_mut().bump(name, next);
  }

  /// Applies one committed KV CDC event, returning whether the cache was invalidated.
  pub fn apply_cdc_event(&self, event: &CdcEvent) -> bool {
    let Ok(Some(decoded)) = decode_kv_key(&event.key) else {
      return false;
    };
    let table_raw = decoded.table().get();
    if table_raw == sys_table_id::MAIL_HOST_IP.get() {
      self.dynamic.invalidate_host_ip();
      self.cache_epoch.set(self.cache_epoch.get().wrapping_add(1));
      return true;
    }
    if table_raw == sys_table_id::MAIL_CNAME_BASE.get() {
      self.dynamic.invalidate_cache();
    } else if table_raw == sys_table_id::MAIL_DOMAIN.get()
      || table_raw == sys_table_id::MAIL_DKIM_KEY.get()
    {
      match decoded_handle_u64(&decoded, table_raw) {
        Some(domain_id) => self.dynamic.invalidate_domain(domain_id),
        None => self.dynamic.invalidate_cache(),
      }
    } else if table_raw != sys_table_id::DNS_ZONE.get()
      && table_raw != sys_table_id::DNS_RECORD.get()
    {
      return false;
    }
    let Ok(shard_bytes) = <[u8; 8]>::try_from(decoded.shard()) else {
      return false;
    };
    let Some(tenant_id) = TenantId::new(u64::from_be_bytes(shard_bytes)) else {
      return false;
    };
    if table_raw == sys_table_id::DNS_ZONE.get() {
      // Secondary index writes always accompany the primary Row event in the same commit;
      // falling through to `invalidate_tenant` would spuriously flush the whole tenant cache.
      if !matches!(decoded, DecodedKey::Row { .. }) {
        return false;
      }
      let zone_id = decoded_handle_u64(&decoded, table_raw);
      let zone_row = match decoded {
        DecodedKey::Row { shard, handle, .. } => event.val.as_deref().and_then(|val| {
          decode_static_row_at::<ZoneRecord>(
            sys_table_id::DNS_ZONE,
            shard,
            handle,
            val,
            &mut RowScratch::new(),
          )
          .ok()
        }),
        _ => None,
      };
      if let Some(zone_id) = zone_id {
        self.invalidate_zone(zone_id);
        let _ = self.zone_cache.borrow_mut().remove(&zone_id);
      } else {
        self.invalidate_tenant(tenant_id);
      }
      if let Some(zone) = zone_row {
        self.invalidate_zone_name(&zone.zone_norm);
      }
      return true;
    }
    if table_raw == sys_table_id::DNS_RECORD.get() {
      if !matches!(decoded, DecodedKey::Row { .. }) {
        return false;
      }
      let decoded_row = match decoded {
        DecodedKey::Row { shard, handle, .. } => event.val.as_deref().and_then(|val| {
          decode_static_row_at::<RecordRecord>(
            sys_table_id::DNS_RECORD,
            shard,
            handle,
            val,
            &mut RowScratch::new(),
          )
          .ok()
        }),
        _ => None,
      };
      if let Some(row) = decoded_row {
        self.invalidate_owner(row.zone_id, &row.owner_norm);
      } else {
        self.invalidate_tenant(tenant_id);
      }
      return true;
    }
    self.invalidate_tenant(tenant_id);
    true
  }

  fn tenant_gen_of_raw(&self, tenant_id: u64) -> u64 {
    self.tenant_gen.borrow().current(&tenant_id)
  }

  fn zone_gen_of(&self, zone_id: u64) -> u64 {
    self.zone_gen.borrow().current(&zone_id)
  }

  fn owner_gen_of(&self, zone_id: u64, owner_norm: &str) -> u64 {
    self
      .owner_gen
      .borrow()
      .current(&(zone_id, owner_norm.to_owned()))
  }

  fn record_dep(&self, deps: &mut Vec<CacheDep>, tenant_id: u64, zone_id: u64, owner_norm: &str) {
    if deps
      .iter()
      .any(|d| d.tenant_id == tenant_id && d.zone_id == zone_id && d.owner_norm == owner_norm)
    {
      return;
    }
    deps.push(CacheDep {
      tenant_id,
      zone_id,
      owner_norm: owner_norm.to_owned(),
      tenant_gen: self.tenant_gen_of_raw(tenant_id),
      zone_gen: self.zone_gen_of(zone_id),
      owner_gen: self.owner_gen_of(zone_id, owner_norm),
    });
  }

  fn deps_valid(&self, deps: &[CacheDep]) -> bool {
    let tenant_gen = self.tenant_gen.borrow();
    let zone_gen = self.zone_gen.borrow();
    let owner_gen = self.owner_gen.borrow();
    deps.iter().all(|dep| {
      tenant_gen.is_valid(&dep.tenant_id, dep.tenant_gen)
        && zone_gen.is_valid(&dep.zone_id, dep.zone_gen)
        && owner_gen.is_valid(&(dep.zone_id, dep.owner_norm.clone()), dep.owner_gen)
    })
  }

  fn suffix_deps_of(&self, probes: &[String]) -> Vec<SuffixDep> {
    let suffix_gen = self.suffix_gen.borrow();
    probes
      .iter()
      .map(|name| SuffixDep {
        name: name.clone(),
        generation: suffix_gen.current(name),
      })
      .collect()
  }

  fn suffix_deps_valid(&self, deps: &[SuffixDep]) -> bool {
    let suffix_gen = self.suffix_gen.borrow();
    deps
      .iter()
      .all(|dep| suffix_gen.is_valid(&dep.name, dep.generation))
  }

  fn cached_reply(
    &self,
    zone_id: u64,
    qname: &str,
    qtype: u16,
    now_ms: u64,
    cur_epoch: u64,
  ) -> Option<DnsZoneReply> {
    let key = CacheKey {
      zone_id,
      owner_norm: qname.to_owned(),
      qtype,
    };
    let mut cache = self.cache.borrow_mut();
    let entry = cache.get(&key)?;
    if entry.expire_ms > now_ms
      && entry.cache_epoch == cur_epoch
      && self.deps_valid(&entry.deps)
      && self.suffix_deps_valid(&entry.suffix_deps)
    {
      Some(entry.reply.clone())
    } else {
      None
    }
  }

  async fn resolve_zone(
    &self,
    qname: &str,
    cached: Option<CachedSelection>,
  ) -> Result<(Option<(TenantId, ZoneRecord)>, Vec<SuffixDep>)> {
    if let Some(selection) = cached
      && self.suffix_deps_valid(&selection.suffix_deps)
      && let Some(cached) = self
        .zone_cache
        .borrow_mut()
        .get(&selection.zone_id)
        .cloned()
      && self.tenant_gen_of_raw(cached.tenant_id.get()) == cached.tenant_gen
      && self.zone_gen_of(cached.zone.zone_id) == cached.zone_gen
    {
      return Ok((Some((cached.tenant_id, cached.zone)), selection.suffix_deps));
    }
    let (found, probes) = self.dns.find_zone_with_probes(qname).await?;
    let suffix_deps = self.suffix_deps_of(&probes);
    if let Some((tenant_id, zone)) = &found {
      let weight = qname.len()
        + 32
        + suffix_deps
          .iter()
          .map(|dep| dep.name.len() + 16)
          .sum::<usize>();
      self.owner_zone.borrow_mut().insert(
        qname.to_owned(),
        CachedSelection {
          zone_id: zone.zone_id,
          suffix_deps: suffix_deps.clone(),
        },
        weight,
      );
      let entry = CachedZone {
        tenant_id: *tenant_id,
        zone: zone.clone(),
        tenant_gen: self.tenant_gen_of_raw(tenant_id.get()),
        zone_gen: self.zone_gen_of(zone.zone_id),
      };
      self
        .zone_cache
        .borrow_mut()
        .insert(zone.zone_id, entry, zone.zone_norm.len() + 64);
    } else {
      self.owner_zone.borrow_mut().remove(&qname.to_owned());
    }
    Ok((found, suffix_deps))
  }

  async fn ensure_record_txn<'a>(
    &self,
    slot: &'a mut Option<(TenantId, KvRelTxn<S>)>,
    tenant_id: TenantId,
  ) -> Result<&'a KvRelTxn<S>> {
    let reuse = slot
      .as_ref()
      .is_some_and(|(cached_tenant, _)| *cached_tenant == tenant_id);
    if !reuse {
      let txn = self.dns.begin_record_read(tenant_id).await?;
      *slot = Some((tenant_id, txn));
    }
    match slot.as_ref() {
      Some((_, txn)) => Ok(txn),
      None => Err(Error::Config("missing record transaction")),
    }
  }

  async fn apex_soa_with(
    &self,
    rec_txn: &mut Option<(TenantId, KvRelTxn<S>)>,
    tenant_id: TenantId,
    zone: &ZoneRecord,
  ) -> Result<ResourceRecord> {
    let txn = self.ensure_record_txn(rec_txn, tenant_id).await?;
    let record_li = self
      .dns
      .lookup_explicit_in(txn, tenant_id, zone.zone_id, &zone.zone_norm, Some(6))
      .await?;
    match record_li.first() {
      Some(record) => record_to_rr(record),
      None => Ok(default_soa_rr(&zone.zone_norm, &self.cfg.borrow().soa)),
    }
  }

  fn match_explicit_set(
    qname: &str,
    qtype_code: u16,
    records: &[RecordRecord],
    out: &mut Vec<ResourceRecord>,
  ) -> Result<ExplicitHopOutcome> {
    if records.is_empty() {
      return Ok(ExplicitHopOutcome::Done(CollectStatus::NxDomain));
    }
    let mut matched = Vec::new();
    for record in records {
      if qtype_code == 255 || record.rtype == qtype_code {
        let mut rr = record_to_rr(record)?;
        rr.name = qname.to_owned();
        matched.push(rr);
      }
    }
    if !matched.is_empty() {
      let cname_target = matched.iter().find_map(|rr| match &rr.rdata {
        RData::Cname(target) => Some(target.clone()),
        _ => None,
      });
      out.extend(matched);
      if let Some(target) = cname_target
        && qtype_code != 5
      {
        return Ok(ExplicitHopOutcome::FollowCname(target));
      }
      return Ok(ExplicitHopOutcome::Done(CollectStatus::Hit));
    }
    if qtype_code != 5 {
      let mut cname_li = Vec::new();
      for record in records {
        if record.rtype == 5 {
          let mut rr = record_to_rr(record)?;
          rr.name = qname.to_owned();
          cname_li.push(rr);
        }
      }
      if !cname_li.is_empty() {
        let cname_target = cname_li.iter().find_map(|rr| match &rr.rdata {
          RData::Cname(target) => Some(target.clone()),
          _ => None,
        });
        out.extend(cname_li);
        if let Some(target) = cname_target {
          return Ok(ExplicitHopOutcome::FollowCname(target));
        }
        return Ok(ExplicitHopOutcome::Done(CollectStatus::Hit));
      }
    }
    Ok(ExplicitHopOutcome::Done(CollectStatus::NoData))
  }

  async fn collect_answers(
    &self,
    seed: LookupSeed<'_>,
    rec_txn: &mut Option<(TenantId, KvRelTxn<S>)>,
    out: &mut Vec<ResourceRecord>,
    deps: &mut Vec<CacheDep>,
    suffix_deps: &mut Vec<SuffixDep>,
  ) -> Result<CollectStatus> {
    let mut cur_tenant = seed.tenant_id;
    let mut cur_zone = Cow::Borrowed(seed.zone);
    let mut cur_qname = seed.qname.to_owned();
    let qtype_code = seed.qtype_code;
    let mut depth = 0_u8;

    loop {
      self.record_dep(deps, cur_tenant.get(), cur_zone.zone_id, &cur_qname);
      if depth > MAX_CNAME_DEPTH {
        return Ok(if out.is_empty() {
          CollectStatus::NxDomain
        } else {
          CollectStatus::Hit
        });
      }

      let txn = self.ensure_record_txn(rec_txn, cur_tenant).await?;
      let all_li = self
        .dns
        .lookup_explicit_in(txn, cur_tenant, cur_zone.zone_id, &cur_qname, None)
        .await?;
      let explicit_outcome = if !all_li.is_empty() {
        Some(Self::match_explicit_set(
          &cur_qname, qtype_code, &all_li, out,
        )?)
      } else {
        let mut wild_outcome = None;
        let mut parent_opt = cur_qname
          .split_once('.')
          .map(|(_, parent)| parent.to_owned());
        while let Some(parent) = parent_opt {
          if is_within_zone(&parent, &cur_zone.zone_norm) {
            let wildcard = format!("*.{parent}");
            let wild_li = self
              .dns
              .lookup_explicit_in(txn, cur_tenant, cur_zone.zone_id, &wildcard, None)
              .await?;
            if !wild_li.is_empty() {
              self.record_dep(deps, cur_tenant.get(), cur_zone.zone_id, &wildcard);
              wild_outcome = Some(Self::match_explicit_set(
                &cur_qname, qtype_code, &wild_li, out,
              )?);
              break;
            }
          }
          parent_opt = parent.split_once('.').map(|(_, rest)| rest.to_owned());
        }
        wild_outcome
      };

      if let Some(outcome) = explicit_outcome {
        match outcome {
          ExplicitHopOutcome::Done(status) => return Ok(status),
          ExplicitHopOutcome::FollowCname(target) => {
            let next_target = dns_wire::normalize_name(&target)?;
            let next_selection = self.owner_zone.borrow_mut().get(&next_target).cloned();
            let (next_found, next_suffix_deps) =
              self.resolve_zone(&next_target, next_selection).await?;
            suffix_deps.extend(next_suffix_deps);
            let Some((next_tenant, next_zone)) = next_found else {
              return Ok(CollectStatus::Hit);
            };
            cur_tenant = next_tenant;
            cur_zone = Cow::Owned(next_zone);
            cur_qname = next_target;
            depth += 1;
            continue;
          }
        }
      }

      let (synth, dep_tenant_li) = self
        .dynamic
        .synthesize_with_deps(cur_tenant, &cur_qname, qtype_code)
        .await;
      // Cross-tenant dynamic answers also depend on every tenant whose rows were read,
      // so CDC invalidation on the owning or base tenant evicts the cached response.
      for dep_tenant in dep_tenant_li {
        self.record_dep(deps, dep_tenant.get(), cur_zone.zone_id, &cur_qname);
      }
      // A failed backing read must surface instead of poisoning the cache with NxDomain.
      if let Some(err) = synth.err {
        return Err(Error::Rel(err));
      }
      let mut added = false;
      for record in synth.records {
        if qtype_code != 255 && record.rtype != qtype_code {
          continue;
        }
        out.push(synth_to_rr(&record)?);
        added = true;
      }
      if added {
        return Ok(CollectStatus::Hit);
      }
      if synth.has_other_types {
        return Ok(CollectStatus::NoData);
      }
      return Ok(CollectStatus::NxDomain);
    }
  }

  async fn build_reply(
    &self,
    tenant_id: TenantId,
    zone: &ZoneRecord,
    qname: &str,
    qtype_code: u16,
    mut suffix_deps: Vec<SuffixDep>,
  ) -> Result<(DnsZoneReply, Vec<CacheDep>, Vec<SuffixDep>)> {
    let mut answer_li = Vec::new();
    let mut deps = Vec::new();
    let mut rec_txn = None;
    let status = self
      .collect_answers(
        LookupSeed {
          tenant_id,
          zone,
          qname,
          qtype_code,
        },
        &mut rec_txn,
        &mut answer_li,
        &mut deps,
        &mut suffix_deps,
      )
      .await?;
    if !answer_li.is_empty() {
      return Ok((DnsZoneReply::noerror(true, answer_li), deps, suffix_deps));
    }
    let soa = self.apex_soa_with(&mut rec_txn, tenant_id, zone).await?;
    let rcode = match status {
      CollectStatus::NoData | CollectStatus::Hit => RCode::NoError,
      CollectStatus::NxDomain => RCode::NxDomain,
    };
    Ok((
      DnsZoneReply {
        rcode,
        authoritative: true,
        answer_li: Vec::new(),
        authority_li: vec![soa],
        additional_li: Vec::new(),
      },
      deps,
      suffix_deps,
    ))
  }

  async fn lookup_impl(&self, req: &DnsQuery<'_>) -> Result<DnsZoneReply> {
    let qname = dns_wire::normalize_name(req.name_norm)?;
    let qtype_code = req.qtype.code();
    let now_ms = current_ms();
    let cur_epoch = self.cache_epoch.get();
    let cached_selection = self.owner_zone.borrow_mut().get(&qname).cloned();
    let cached_zone_id = cached_selection
      .as_ref()
      .filter(|selection| self.suffix_deps_valid(&selection.suffix_deps))
      .map(|selection| selection.zone_id);
    if cached_zone_id.is_none() && cached_selection.is_some() {
      self.owner_zone.borrow_mut().remove(&qname);
    }
    if let Some(zone_id) = cached_zone_id
      && let Some(reply) = self.cached_reply(zone_id, &qname, qtype_code, now_ms, cur_epoch)
    {
      let mut stats = self.stats.borrow_mut();
      stats.hit_cnt = stats.hit_cnt.saturating_add(1);
      return Ok(reply);
    }
    let (found, suffix_deps) = self.resolve_zone(&qname, cached_selection).await?;
    let Some((tenant_id, zone)) = found else {
      return Ok(DnsZoneReply {
        rcode: RCode::Refused,
        authoritative: false,
        answer_li: Vec::new(),
        authority_li: Vec::new(),
        additional_li: Vec::new(),
      });
    };
    let key = CacheKey {
      zone_id: zone.zone_id,
      owner_norm: qname.clone(),
      qtype: qtype_code,
    };
    let (reply, deps, suffix_deps) = self
      .build_reply(tenant_id, &zone, &qname, qtype_code, suffix_deps)
      .await?;
    let ttl_sec = reply
      .answer_li
      .iter()
      .map(|rr| rr.ttl)
      .min()
      .unwrap_or_else(|| self.cfg.borrow().soa.minimum);
    let expire_ms = now_ms.saturating_add(u64::from(ttl_sec.max(1)) * 1000);
    let weight_byte = 128
      + reply
        .answer_li
        .iter()
        .chain(reply.authority_li.iter())
        .chain(reply.additional_li.iter())
        .map(rr_weight_byte)
        .sum::<usize>()
      + deps.len() * 48
      + suffix_deps
        .iter()
        .map(|dep| dep.name.len() + 24)
        .sum::<usize>();
    let entry = CacheEntry {
      reply: reply.clone(),
      expire_ms,
      cache_epoch: self.cache_epoch.get(),
      deps,
      suffix_deps,
    };
    self.cache.borrow_mut().insert(key, entry, weight_byte);
    let mut stats = self.stats.borrow_mut();
    stats.miss_cnt = stats.miss_cnt.saturating_add(1);
    Ok(reply)
  }
}

#[inline]
fn rdata_weight_byte(rdata: &RData) -> usize {
  match rdata {
    RData::A(_) => 4,
    RData::Aaaa(_) => 16,
    RData::Ns(name) | RData::Cname(name) | RData::Ptr(name) => name.len(),
    RData::Mx { exchange, .. } => 2 + exchange.len(),
    RData::Txt(data) => data.len(),
    RData::Soa { mname, rname, .. } => mname.len() + rname.len() + 20,
    RData::Srv { target, .. } => 6 + target.len(),
    RData::Tlsa { data, .. } => 3 + data.len(),
    RData::Caa { tag, value, .. } => 2 + tag.len() + value.len(),
    RData::Hinfo { cpu, os } => cpu.len() + os.len(),
    RData::Opt { opt_li, .. } => opt_li.iter().map(|opt| 4 + opt.data.len()).sum(),
    RData::Raw { data, .. } => data.len(),
  }
}

#[inline]
fn rr_weight_byte(rr: &ResourceRecord) -> usize {
  rr.name.len() + 32 + rdata_weight_byte(&rr.rdata)
}

#[inline]
fn is_within_zone(name: &str, zone_norm: &str) -> bool {
  name == zone_norm
    || (name.len() > zone_norm.len()
      && name.ends_with(zone_norm)
      && name.as_bytes()[name.len() - zone_norm.len() - 1] == b'.')
}

fn current_ms() -> u64 {
  anydb_base::now_ms()
}

fn decoded_handle_u64(decoded: &DecodedKey<'_>, table_raw: u64) -> Option<u64> {
  let DecodedKey::Row { handle, .. } = decoded else {
    return None;
  };
  let raw: [u8; 8] = handle.get(..8)?.try_into().ok()?;
  let value = u64::from_be_bytes(raw);
  if table_raw == sys_table_id::MAIL_DKIM_KEY.get() {
    return Some(value);
  }
  Some(value ^ (1u64 << 63))
}

impl<S: KvStore + Clone, D: DynamicZoneSpi> DnsZoneSpi for AuthorityService<S, D> {
  type Err = Error;

  fn lookup(
    &self,
    req: &DnsQuery<'_>,
  ) -> impl Future<Output = CoreResult<DnsZoneReply, Self::Err>> {
    self.lookup_impl(req)
  }
}
