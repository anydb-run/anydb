//! Authoritative zone lookup pipeline with explicit-first records, wildcard
//! fallback, CNAME chasing, dynamic synthesis, negative SOA and a bounded cache.

use core::{future::Future, result::Result as CoreResult};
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
use s3fifo::S3Fifo;

use crate::{
  cache::{CacheEntry, CacheKey, CacheStats},
  config::{DnsServerConfig, load_dns_config},
  dynamic::{DynamicZoneSpi, NoDynamic},
  error::{Error, Result},
  rdata::{default_soa_rr, record_to_rr, synth_to_rr},
};

type OwnerGenEntry = (u64, String, u64);
type CollectFuture<'a> = Pin<Box<dyn Future<Output = Result<()>> + 'a>>;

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
  zone_gen: RefCell<Vec<(u64, u64)>>,
  owner_gen: RefCell<Vec<OwnerGenEntry>>,
  tenant_gen: RefCell<Vec<(u64, u64)>>,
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
      zone_gen: RefCell::new(Vec::new()),
      owner_gen: RefCell::new(Vec::new()),
      tenant_gen: RefCell::new(Vec::new()),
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

  /// Returns cache hit/miss counters.
  #[must_use]
  pub fn cache_stats(&self) -> CacheStats {
    *self.stats.borrow()
  }

  /// Drops every cached response.
  pub fn clear_cache(&self) {
    self.cache.borrow_mut().clear();
  }

  /// Invalidates all cached responses for one tenant shard.
  pub fn invalidate_tenant(&self, tenant_id: TenantId) {
    let mut gen_li = self.tenant_gen.borrow_mut();
    if let Some((_, generation)) = gen_li.iter_mut().find(|(id, _)| *id == tenant_id.get()) {
      *generation = generation.saturating_add(1);
    } else {
      gen_li.push((tenant_id.get(), 1));
    }
  }

  /// Invalidates all cached responses for one zone.
  pub fn invalidate_zone(&self, zone_id: u64) {
    let mut gen_li = self.zone_gen.borrow_mut();
    if let Some((_, generation)) = gen_li.iter_mut().find(|(id, _)| *id == zone_id) {
      *generation = generation.saturating_add(1);
    } else {
      gen_li.push((zone_id, 1));
    }
  }

  /// Invalidates all cached responses for one owner inside a zone.
  pub fn invalidate_owner(&self, zone_id: u64, owner_norm: &str) {
    let owner = owner_norm.trim_end_matches('.').to_ascii_lowercase();
    let mut gen_li = self.owner_gen.borrow_mut();
    if let Some((_, _, generation)) = gen_li
      .iter_mut()
      .find(|(zone, name, _)| *zone == zone_id && name == &owner)
    {
      *generation = generation.saturating_add(1);
    } else {
      gen_li.push((zone_id, owner, 1));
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

  fn tenant_gen_of(&self, tenant_id: TenantId) -> u64 {
    self
      .tenant_gen
      .borrow()
      .iter()
      .find(|(id, _)| *id == tenant_id.get())
      .map_or(0, |(_, generation)| *generation)
  }

  fn zone_gen_of(&self, zone_id: u64) -> u64 {
    self
      .zone_gen
      .borrow()
      .iter()
      .find(|(id, _)| *id == zone_id)
      .map_or(0, |(_, generation)| *generation)
  }

  fn owner_gen_of(&self, zone_id: u64, owner_norm: &str) -> u64 {
    self
      .owner_gen
      .borrow()
      .iter()
      .find(|(zone, name, _)| *zone == zone_id && name == owner_norm)
      .map_or(0, |(_, _, generation)| *generation)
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

  async fn collect_answers(&self, ctx: QueryCtx<'_>, out: &mut Vec<ResourceRecord>) -> Result<()> {
    if ctx.depth > 8 {
      return Ok(());
    }
    let type_filter = (ctx.qtype_code != 255).then_some(ctx.qtype_code);
    let record_li: Vec<RecordRecord> = self
      .dns
      .lookup_explicit(ctx.tenant_id, ctx.zone.zone_id, ctx.qname, type_filter)
      .await?;
    if !record_li.is_empty() {
      let rr_li: Vec<ResourceRecord> = record_li
        .iter()
        .map(record_to_rr)
        .collect::<Result<Vec<_>>>()?;
      let cname_target = rr_li.iter().find_map(|rr| match &rr.rdata {
        RData::Cname(target) => Some(target.clone()),
        _ => None,
      });
      out.extend(rr_li);
      if let Some(target) = cname_target
        && ctx.qtype_code != 5
      {
        let target = dns_wire::normalize_name(&target)?;
        if let Some((target_tenant, target_zone)) = self.find_zone(&target).await? {
          let mut target_out = Vec::new();
          let target_ctx = QueryCtx {
            tenant_id: target_tenant,
            zone: &target_zone,
            qname: &target,
            qtype_code: ctx.qtype_code,
            depth: ctx.depth + 1,
          };
          let fut: CollectFuture<'_> = Box::pin(self.collect_answers(target_ctx, &mut target_out));
          fut.await?;
          out.extend(target_out);
        }
      }
      return Ok(());
    }

    if ctx.qtype_code != 5
      && let Ok(cname_li) = self
        .dns
        .lookup_explicit(ctx.tenant_id, ctx.zone.zone_id, ctx.qname, Some(5))
        .await
      && !cname_li.is_empty()
    {
      let rr_li: Vec<ResourceRecord> = cname_li
        .iter()
        .map(record_to_rr)
        .collect::<Result<Vec<_>>>()?;
      let cname_target = rr_li.iter().find_map(|rr| match &rr.rdata {
        RData::Cname(target) => Some(target.clone()),
        _ => None,
      });
      out.extend(rr_li);
      if let Some(target) = cname_target {
        let target = dns_wire::normalize_name(&target)?;
        if let Some((target_tenant, target_zone)) = self.find_zone(&target).await? {
          let mut target_out = Vec::new();
          let target_ctx = QueryCtx {
            tenant_id: target_tenant,
            zone: &target_zone,
            qname: &target,
            qtype_code: ctx.qtype_code,
            depth: ctx.depth + 1,
          };
          let fut: CollectFuture<'_> = Box::pin(self.collect_answers(target_ctx, &mut target_out));
          fut.await?;
          out.extend(target_out);
        }
      }
      return Ok(());
    }

    let mut parent_opt = ctx
      .qname
      .split_once('.')
      .map(|(_, parent)| parent.to_owned());
    while let Some(parent) = parent_opt {
      if parent == ctx.zone.zone_norm || parent.ends_with(&format!(".{}", ctx.zone.zone_norm)) {
        let wildcard = format!("*.{parent}");
        let wild_li = self
          .dns
          .lookup_explicit(ctx.tenant_id, ctx.zone.zone_id, &wildcard, type_filter)
          .await?;
        if !wild_li.is_empty() {
          for record in wild_li {
            let mut rr = record_to_rr(&record)?;
            rr.name = ctx.qname.to_owned();
            out.push(rr);
          }
          return Ok(());
        }
      }
      parent_opt = parent.split_once('.').map(|(_, rest)| rest.to_owned());
    }

    let synth_li = self
      .dynamic
      .synthesize(ctx.tenant_id, ctx.qname, ctx.qtype_code)
      .await;
    for synth in synth_li {
      if ctx.qtype_code != 255 && synth.rtype != ctx.qtype_code {
        continue;
      }
      out.push(synth_to_rr(&synth)?);
    }
    Ok(())
  }

  async fn build_reply(&self, qname: &str, qtype_code: u16) -> Result<DnsZoneReply> {
    let Some((tenant_id, zone)) = self.find_zone(qname).await? else {
      return Ok(DnsZoneReply {
        rcode: RCode::Refused,
        authoritative: false,
        answer_li: Vec::new(),
        authority_li: Vec::new(),
        additional_li: Vec::new(),
      });
    };
    let mut answer_li = Vec::new();
    let ctx = QueryCtx {
      tenant_id,
      zone: &zone,
      qname,
      qtype_code,
      depth: 0,
    };
    self.collect_answers(ctx, &mut answer_li).await?;
    if answer_li.is_empty() {
      let soa = self.apex_soa(tenant_id, &zone).await;
      Ok(DnsZoneReply {
        rcode: RCode::NxDomain,
        authoritative: true,
        answer_li: Vec::new(),
        authority_li: vec![soa],
        additional_li: Vec::new(),
      })
    } else {
      Ok(DnsZoneReply::noerror(true, answer_li))
    }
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
    let tenant_gen = self.tenant_gen_of(tenant_id);
    let zone_gen = self.zone_gen_of(zone.zone_id);
    let owner_gen = self.owner_gen_of(zone.zone_id, &qname);
    if let Some(entry) = self.cache.borrow_mut().get(&key)
      && entry.expire_ms > now_ms
      && entry.tenant_gen == tenant_gen
      && entry.zone_gen == zone_gen
      && entry.owner_gen == owner_gen
    {
      let reply = entry.reply.clone();
      let mut stats = self.stats.borrow_mut();
      stats.hit_cnt = stats.hit_cnt.saturating_add(1);
      return Ok(reply);
    }
    let reply = self.build_reply(&qname, qtype_code).await?;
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
        .sum::<usize>();
    let entry = CacheEntry {
      reply: reply.clone(),
      expire_ms,
      tenant_gen,
      zone_gen,
      owner_gen,
    };
    self.cache.borrow_mut().insert(key, entry, weight_byte);
    let mut stats = self.stats.borrow_mut();
    stats.miss_cnt = stats.miss_cnt.saturating_add(1);
    Ok(reply)
  }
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
