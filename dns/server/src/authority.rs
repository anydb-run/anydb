//! Authoritative zone lookup pipeline with explicit-first records, wildcard
//! fallback, CNAME chasing, dynamic synthesis, negative SOA and a bounded cache.

use core::{cell::Cell, future::Future, result::Result as CoreResult};
use std::{
  cell::RefCell,
  path::Path,
  pin::Pin,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_dns_core::{DnsPlane, RecordRecord, ZoneRecord};
use anydb_spi_kv::{CdcEvent, KvStore};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::TenantId;
use dns_wire::{RCode, RData, ResourceRecord};
use hio_dns::{DnsQuery, DnsZoneReply, DnsZoneSpi};
use ihash::{HashMap, HashMapExt};
use s3fifo::S3Fifo;

use crate::{
  cache::{CacheDep, CacheEntry, CacheKey, CacheStats},
  config::{DnsServerConfig, load_dns_config},
  dynamic::{DynamicZoneSpi, NoDynamic},
  error::{Error, Result},
  rdata::{default_soa_rr, record_to_rr, synth_to_rr},
};

const MAX_GEN_ENTRIES: usize = 4096;
const MAX_CNAME_DEPTH: u8 = 8;

type OwnerGenMap = HashMap<u64, HashMap<String, u64>>;
type CollectFuture<'a> = Pin<Box<dyn Future<Output = Result<CollectStatus>> + 'a>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CollectStatus {
  Hit,
  NoData,
  NxDomain,
}

#[derive(Clone, Copy)]
struct QueryCtx<'a> {
  tenant_id: TenantId,
  zone: &'a ZoneRecord,
  qname: &'a str,
  qtype_code: u16,
  depth: u8,
}

/// Per-core authoritative DNS service implementing `hio_dns::DnsZoneSpi`.
pub struct AuthorityService<S: KvStore + Clone, D: DynamicZoneSpi = NoDynamic> {
  dns: DnsPlane<S>,
  dynamic: D,
  cfg: RefCell<DnsServerConfig>,
  cache: RefCell<S3Fifo<CacheKey, CacheEntry>>,
  cache_epoch: Cell<u64>,
  zone_gen: RefCell<HashMap<u64, u64>>,
  owner_gen: RefCell<OwnerGenMap>,
  owner_gen_cnt: Cell<usize>,
  tenant_gen: RefCell<HashMap<u64, u64>>,
  stats: RefCell<CacheStats>,
}

impl<S: KvStore + Clone, D: DynamicZoneSpi> AuthorityService<S, D> {
  /// Creates one per-core authoritative service with an empty bounded cache.
  pub fn new(dns: DnsPlane<S>, dynamic: D, cfg: DnsServerConfig) -> Self {
    let cache_byte = cfg.cache_max_byte.max(1024);
    Self {
      dns,
      dynamic,
      cfg: RefCell::new(cfg),
      cache: RefCell::new(S3Fifo::new(cache_byte)),
      cache_epoch: Cell::new(0),
      zone_gen: RefCell::new(HashMap::new()),
      owner_gen: RefCell::new(HashMap::new()),
      owner_gen_cnt: Cell::new(0),
      tenant_gen: RefCell::new(HashMap::new()),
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

  /// Reloads a validated `dns.nt` file after a SIGHUP reload.
  pub fn reload_config_file(&self, path: &Path) -> Result<DnsServerConfig> {
    let cfg = load_dns_config(path)?;
    self.reload_config(cfg.clone())?;
    Ok(cfg)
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
    stats.gen_entries =
      self.tenant_gen.borrow().len() + self.zone_gen.borrow().len() + self.owner_gen_cnt.get();
    stats
  }

  /// Drops every cached response and resets generation tracking under a bumped epoch.
  pub fn clear_cache(&self) {
    self.cache.borrow_mut().clear();
    self.cache_epoch.set(self.cache_epoch.get().wrapping_add(1));
    self.tenant_gen.borrow_mut().clear();
    self.zone_gen.borrow_mut().clear();
    self.owner_gen.borrow_mut().clear();
    self.owner_gen_cnt.set(0);
  }

  fn bump_u64_gen(map_cell: &RefCell<HashMap<u64, u64>>, id: u64) -> Option<bool> {
    let mut map = map_cell.borrow_mut();
    if let Some(generation) = map.get_mut(&id) {
      *generation = generation.saturating_add(1);
      return Some(true);
    }
    if map.len() >= MAX_GEN_ENTRIES {
      return Some(false);
    }
    map.insert(id, 1);
    Some(true)
  }

  /// Invalidates all cached responses for one tenant shard.
  pub fn invalidate_tenant(&self, tenant_id: TenantId) {
    if Self::bump_u64_gen(&self.tenant_gen, tenant_id.get()) == Some(false) {
      self.clear_cache();
      self.tenant_gen.borrow_mut().insert(tenant_id.get(), 1);
    }
  }

  /// Invalidates all cached responses for one zone.
  pub fn invalidate_zone(&self, zone_id: u64) {
    if Self::bump_u64_gen(&self.zone_gen, zone_id) == Some(false) {
      self.clear_cache();
      self.zone_gen.borrow_mut().insert(zone_id, 1);
    }
  }

  /// Invalidates all cached responses for one owner inside a zone.
  pub fn invalidate_owner(&self, zone_id: u64, owner_norm: &str) {
    let owner = owner_norm.trim_end_matches('.').to_ascii_lowercase();
    let need_reset = {
      let mut zones = self.owner_gen.borrow_mut();
      if let Some(owners) = zones.get_mut(&zone_id) {
        if let Some(generation) = owners.get_mut(owner.as_str()) {
          *generation = generation.saturating_add(1);
          false
        } else if self.owner_gen_cnt.get() >= MAX_GEN_ENTRIES {
          true
        } else {
          owners.insert(owner.clone(), 1);
          self.owner_gen_cnt.set(self.owner_gen_cnt.get() + 1);
          false
        }
      } else if self.owner_gen_cnt.get() >= MAX_GEN_ENTRIES {
        true
      } else {
        let mut owners = HashMap::new();
        owners.insert(owner.clone(), 1);
        zones.insert(zone_id, owners);
        self.owner_gen_cnt.set(self.owner_gen_cnt.get() + 1);
        false
      }
    };
    if need_reset {
      self.clear_cache();
      let mut owners = HashMap::new();
      owners.insert(owner, 1);
      self.owner_gen.borrow_mut().insert(zone_id, owners);
      self.owner_gen_cnt.set(1);
    }
  }

  /// Applies one committed KV CDC event, returning whether the cache was invalidated.
  pub fn apply_cdc_event(&self, event: &CdcEvent) -> bool {
    let Some((tenant_id, table_raw)) = parse_colocated_table_key(&event.key) else {
      return false;
    };
    if table_raw == sys_table_id::DNS_ZONE.get()
      || table_raw == sys_table_id::DNS_RECORD.get()
      || table_raw == sys_table_id::MAIL_CNAME_BASE.get()
    {
      self.invalidate_tenant(tenant_id);
      return true;
    }
    false
  }

  fn tenant_gen_of_raw(&self, tenant_id: u64) -> u64 {
    self
      .tenant_gen
      .borrow()
      .get(&tenant_id)
      .copied()
      .unwrap_or(0)
  }

  fn zone_gen_of(&self, zone_id: u64) -> u64 {
    self.zone_gen.borrow().get(&zone_id).copied().unwrap_or(0)
  }

  fn owner_gen_of(&self, zone_id: u64, owner_norm: &str) -> u64 {
    self
      .owner_gen
      .borrow()
      .get(&zone_id)
      .and_then(|owners| owners.get(owner_norm))
      .copied()
      .unwrap_or(0)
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
    deps.iter().all(|dep| {
      self.tenant_gen_of_raw(dep.tenant_id) == dep.tenant_gen
        && self.zone_gen_of(dep.zone_id) == dep.zone_gen
        && self.owner_gen_of(dep.zone_id, &dep.owner_norm) == dep.owner_gen
    })
  }

  async fn find_zone(&self, qname: &str) -> Result<Option<(TenantId, ZoneRecord)>> {
    let mut candidate = qname.to_owned();
    loop {
      if !candidate.is_empty()
        && let Some((tenant_id, zone_id)) = self.dns.find_zone_global(&candidate).await?
        && let Some(zone) = self.dns.get_zone(tenant_id, zone_id).await?
      {
        return Ok(Some((tenant_id, zone)));
      }
      let Some((_, rest)) = candidate.split_once('.') else {
        break;
      };
      candidate = rest.to_owned();
    }
    Ok(None)
  }

  async fn apex_soa(&self, tenant_id: TenantId, zone: &ZoneRecord) -> ResourceRecord {
    if let Ok(record_li) = self
      .dns
      .lookup_explicit(tenant_id, zone.zone_id, &zone.zone_norm, Some(6))
      .await
      && let Some(record) = record_li.first()
      && let Ok(rr) = record_to_rr(record)
    {
      return rr;
    }
    default_soa_rr(&zone.zone_norm, &self.cfg.borrow().soa)
  }

  async fn follow_cname(
    &self,
    target: &str,
    qtype_code: u16,
    depth: u8,
    out: &mut Vec<ResourceRecord>,
    deps: &mut Vec<CacheDep>,
  ) -> Result<()> {
    let target = dns_wire::normalize_name(target)?;
    if let Some((target_tenant, target_zone)) = self.find_zone(&target).await? {
      let mut target_out = Vec::new();
      let target_ctx = QueryCtx {
        tenant_id: target_tenant,
        zone: &target_zone,
        qname: &target,
        qtype_code,
        depth: depth + 1,
      };
      let fut: CollectFuture<'_> =
        Box::pin(self.collect_answers(target_ctx, &mut target_out, deps));
      let _ = fut.await?;
      out.extend(target_out);
    }
    Ok(())
  }

  async fn match_explicit_set(
    &self,
    ctx: QueryCtx<'_>,
    records: &[RecordRecord],
    out: &mut Vec<ResourceRecord>,
    deps: &mut Vec<CacheDep>,
  ) -> Result<CollectStatus> {
    if records.is_empty() {
      return Ok(CollectStatus::NxDomain);
    }
    let mut matched = Vec::new();
    for record in records {
      if ctx.qtype_code == 255 || record.rtype == ctx.qtype_code {
        let mut rr = record_to_rr(record)?;
        rr.name = ctx.qname.to_owned();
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
        && ctx.qtype_code != 5
      {
        self
          .follow_cname(&target, ctx.qtype_code, ctx.depth, out, deps)
          .await?;
      }
      return Ok(CollectStatus::Hit);
    }
    if ctx.qtype_code != 5 {
      let mut cname_li = Vec::new();
      for record in records {
        if record.rtype == 5 {
          let mut rr = record_to_rr(record)?;
          rr.name = ctx.qname.to_owned();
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
          self
            .follow_cname(&target, ctx.qtype_code, ctx.depth, out, deps)
            .await?;
        }
        return Ok(CollectStatus::Hit);
      }
    }
    Ok(CollectStatus::NoData)
  }

  async fn collect_answers(
    &self,
    ctx: QueryCtx<'_>,
    out: &mut Vec<ResourceRecord>,
    deps: &mut Vec<CacheDep>,
  ) -> Result<CollectStatus> {
    self.record_dep(deps, ctx.tenant_id.get(), ctx.zone.zone_id, ctx.qname);
    if ctx.depth > MAX_CNAME_DEPTH {
      return Ok(CollectStatus::NxDomain);
    }
    let all_li = self
      .dns
      .lookup_explicit(ctx.tenant_id, ctx.zone.zone_id, ctx.qname, None)
      .await?;
    if !all_li.is_empty() {
      return self.match_explicit_set(ctx, &all_li, out, deps).await;
    }

    let mut parent_opt = ctx
      .qname
      .split_once('.')
      .map(|(_, parent)| parent.to_owned());
    while let Some(parent) = parent_opt {
      if is_within_zone(&parent, &ctx.zone.zone_norm) {
        let wildcard = format!("*.{parent}");
        let wild_li = self
          .dns
          .lookup_explicit(ctx.tenant_id, ctx.zone.zone_id, &wildcard, None)
          .await?;
        if !wild_li.is_empty() {
          self.record_dep(deps, ctx.tenant_id.get(), ctx.zone.zone_id, &wildcard);
          return self.match_explicit_set(ctx, &wild_li, out, deps).await;
        }
      }
      parent_opt = parent.split_once('.').map(|(_, rest)| rest.to_owned());
    }

    let synth_li = self
      .dynamic
      .synthesize(ctx.tenant_id, ctx.qname, ctx.qtype_code)
      .await;
    let mut added = false;
    for synth in synth_li {
      if ctx.qtype_code != 255 && synth.rtype != ctx.qtype_code {
        continue;
      }
      out.push(synth_to_rr(&synth)?);
      added = true;
    }
    if added {
      return Ok(CollectStatus::Hit);
    }
    if ctx.qtype_code != 255 {
      let any_synth = self.dynamic.synthesize(ctx.tenant_id, ctx.qname, 255).await;
      if !any_synth.is_empty() {
        return Ok(CollectStatus::NoData);
      }
    }
    Ok(CollectStatus::NxDomain)
  }

  async fn build_reply(
    &self,
    tenant_id: TenantId,
    zone: &ZoneRecord,
    qname: &str,
    qtype_code: u16,
  ) -> Result<(DnsZoneReply, Vec<CacheDep>)> {
    let mut answer_li = Vec::new();
    let mut deps = Vec::new();
    let ctx = QueryCtx {
      tenant_id,
      zone,
      qname,
      qtype_code,
      depth: 0,
    };
    let status = self.collect_answers(ctx, &mut answer_li, &mut deps).await?;
    if !answer_li.is_empty() {
      return Ok((DnsZoneReply::noerror(true, answer_li), deps));
    }
    let soa = self.apex_soa(tenant_id, zone).await;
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
    ))
  }

  async fn lookup_impl(&self, req: &DnsQuery<'_>) -> Result<DnsZoneReply> {
    let qname = dns_wire::normalize_name(req.name_norm)?;
    let qtype_code = req.qtype.code();
    let Some((tenant_id, zone)) = self.find_zone(&qname).await? else {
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
    let now_ms = current_ms();
    let cur_epoch = self.cache_epoch.get();
    if let Some(entry) = self.cache.borrow_mut().get(&key)
      && entry.expire_ms > now_ms
      && entry.cache_epoch == cur_epoch
      && self.deps_valid(&entry.deps)
    {
      let reply = entry.reply.clone();
      let mut stats = self.stats.borrow_mut();
      stats.hit_cnt = stats.hit_cnt.saturating_add(1);
      return Ok(reply);
    }
    let (reply, deps) = self
      .build_reply(tenant_id, &zone, &qname, qtype_code)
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
        .map(|rr| rr.name.len() + 32)
        .sum::<usize>()
      + deps.len() * 48;
    let entry = CacheEntry {
      reply: reply.clone(),
      expire_ms,
      cache_epoch: self.cache_epoch.get(),
      deps,
    };
    self.cache.borrow_mut().insert(key, entry, weight_byte);
    let mut stats = self.stats.borrow_mut();
    stats.miss_cnt = stats.miss_cnt.saturating_add(1);
    Ok(reply)
  }
}

#[inline]
fn is_within_zone(name: &str, zone_norm: &str) -> bool {
  name == zone_norm
    || (name.len() > zone_norm.len()
      && name.ends_with(zone_norm)
      && name.as_bytes()[name.len() - zone_norm.len() - 1] == b'.')
}

fn current_ms() -> u64 {
  u64::try_from(
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap_or_default()
      .as_millis(),
  )
  .unwrap_or(u64::MAX)
}

fn parse_colocated_table_key(key: &[u8]) -> Option<(TenantId, u64)> {
  if key.first().copied() != Some(b's') {
    return None;
  }
  let shard_len = usize::from(*key.get(1)?);
  let shard = key.get(2..2 + shard_len)?;
  let table_bytes: [u8; 8] = key.get(2 + shard_len..2 + shard_len + 8)?.try_into().ok()?;
  let table_raw = u64::from_be_bytes(table_bytes);
  if shard.len() != 8 {
    return None;
  }
  let tenant_raw = u64::from_be_bytes(shard.try_into().ok()?);
  let tenant_id = TenantId::new(tenant_raw)?;
  Some((tenant_id, table_raw))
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
