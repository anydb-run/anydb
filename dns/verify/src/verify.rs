//! Domain ownership/DNS verification pipeline and IPv6 FCrDNS node patrol.

use core::{convert::Infallible, result::Result as CoreResult};
use std::net::Ipv6Addr;

use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_mail_core::{
  DKIM_ACTIVE, DomainCheckRecord, MailDomainRecord, MailPlane, VERIFY_DEGRADED, VERIFY_PENDING,
  VERIFY_SUSPENDED, VERIFY_VERIFIED, cname_slug, dkim_aad, dkim_key_seed, domain_global_key,
  domain_global_value, encrypt_secret,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{EngineId, TenantId};
use anydb_spi_tenant::{EventEmitSpi, EventInput, EventStageReq, EventTxnSink, SysRowCursor, SysScanReq, SysTableSpi, TriggerCtx, sys_table_id};
use hio_dns::dns_wire::QType;
use mail_auth_core::{DmarcPolicy, SPF_MAX_DNS_LOOKUP};
use v6pool::Prefix64;

use crate::{
  config::VerifyConfig,
  error::{Error, Result},
  lookup::LookupSpi,
};

/// Ownership record missing or mismatched.
pub const DIAG_OWNERSHIP: u16 = 1;
/// DKIM CNAME or public key mismatch.
pub const DIAG_DKIM: u16 = 2;
/// SPF record missing, invalid or lookup-depth exceeded.
pub const DIAG_SPF: u16 = 4;
/// DMARC policy missing or invalid.
pub const DIAG_DMARC: u16 = 8;
/// MX record missing or not pointing to `mx.<base>`.
pub const DIAG_MX: u16 = 16;
/// Return-Path CNAME missing.
pub const DIAG_RP: u16 = 32;

/// Compact event payload for domain verification transitions.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
pub struct DomainEventPayload {
  /// Domain identifier.
  pub domain_id: u64,
  /// Diagnostic code bit mask.
  pub code: u16,
  /// Consecutive failure count.
  pub fail_cnt: u32,
  /// Verify state constant.
  pub state: u8,
}

/// Verification transition result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyReport {
  /// Updated high-frequency check row.
  pub check: DomainCheckRecord,
  /// Emitted event kind, if any.
  pub event_kind: Option<&'static str>,
}

/// Default no-op event emitter.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoopVerifyEmitter;

impl EventEmitSpi for NoopVerifyEmitter {
  type Err = Infallible;

  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    false
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    _sink: &mut S,
    _ctx: &TriggerCtx,
    _req: &EventStageReq<'_>,
  ) -> CoreResult<usize, Self::Err> {
    Ok(0)
  }
}

type StagedRow = (Vec<u8>, Vec<u8>);

struct VerifySink {
  puts: Vec<StagedRow>,
}

impl EventTxnSink for VerifySink {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) {
    self.puts.push((key, value));
  }

  fn delete(&mut self, _key: Vec<u8>) {}
}

fn hex_lower(bytes: &[u8]) -> String {
  let mut out = String::with_capacity(bytes.len() * 2);
  for byte in bytes {
    out.push(char::from_digit(u32::from(byte >> 4), 16).unwrap_or('0'));
    out.push(char::from_digit(u32::from(byte & 0x0f), 16).unwrap_or('0'));
  }
  out
}

fn normalize_txt(raw: &str) -> String {
  raw
    .chars()
    .filter(|ch| !ch.is_ascii_whitespace())
    .collect::<String>()
    .to_ascii_lowercase()
}

fn normalize_name(raw: &str) -> String {
  raw.trim().trim_end_matches('.').to_ascii_lowercase()
}

fn expected_dkim_txt(plain_pq: &[u8]) -> Option<String> {
  let pq: [u8; anydb_mail_core::RSA_PQ_SECRET_LEN] = plain_pq.try_into().ok()?;
  let key = mail_auth_core::rsa_pq_from_bytes(&pq).ok()?;
  key.dkim_txt_value().ok().map(|text| normalize_txt(&text))
}

async fn check_dkim<L: LookupSpi>(
  lookup: &L,
  plane: &MailPlane<impl KvStore + Clone, impl ObjStore>,
  tenant_id: TenantId,
  domain: &MailDomainRecord,
) -> Result<bool> {
  let mut active = None;
  for slot in 0_u8..2 {
    if let Some(record) = plane
      .get_dkim_key(tenant_id, domain.domain_id, slot)
      .await?
      && record.state == DKIM_ACTIVE
    {
      active = Some(record);
      break;
    }
  }
  let Some(record) = active else {
    return Ok(true);
  };
  let expected_secret = plane
    .dkim_export_rsa_secret(tenant_id, domain.domain_id, record.slot)
    .await?;
  let Some(expected_txt) = expected_dkim_txt(&expected_secret) else {
    return Ok(false);
  };
  let selector = format!(
    "s{}.{}.dkim.{}",
    record.slot + 1,
    cname_slug(domain.domain_id),
    domain.domain_norm
  );
  let mut target = selector.clone();
  let mut matched = false;
  for _ in 0..5 {
    let txt_li = lookup.txt(&target).await;
    if txt_li
      .iter()
      .any(|txt| normalize_txt(txt).contains(&expected_txt))
    {
      matched = true;
      break;
    }
    let Some(next) = lookup.cname(&target).await else {
      break;
    };
    let next = normalize_name(&next);
    if next.is_empty() || next == target {
      break;
    }
    target = next;
  }
  Ok(matched)
}

fn spf_domains(txt: &str) -> Vec<String> {
  let mut out = Vec::new();
  for token in txt.split_ascii_whitespace() {
    if let Some(domain) = token.strip_prefix("include:") {
      out.push(normalize_name(domain));
    } else if let Some(domain) = token.strip_prefix("redirect=") {
      out.push(normalize_name(domain));
    }
  }
  out
}

async fn check_spf<L: LookupSpi>(lookup: &L, root: &str, lookup_cnt: &mut u32) -> bool {
  let mut stack = vec![normalize_name(root)];
  let mut seen: Vec<String> = Vec::new();
  while let Some(name) = stack.pop() {
    if *lookup_cnt >= u32::from(SPF_MAX_DNS_LOOKUP) {
      *lookup_cnt = lookup_cnt.saturating_add(1);
      return false;
    }
    if seen.contains(&name) {
      return false;
    }
    seen.push(name.clone());
    *lookup_cnt = lookup_cnt.saturating_add(1);
    let txt_li = lookup.txt(&name).await;
    let Some(spf_txt) = txt_li
      .iter()
      .find(|txt| txt.trim_start().to_ascii_lowercase().starts_with("v=spf1"))
    else {
      return false;
    };
    for include in spf_domains(spf_txt) {
      if seen.contains(&include) {
        return false;
      }
      stack.push(include);
    }
  }
  true
}

async fn check_dmarc<L: LookupSpi>(lookup: &L, base: &str) -> bool {
  let txt_li = lookup.txt(&format!("_dmarc.{base}")).await;
  txt_li.iter().any(|txt| DmarcPolicy::parse(txt).is_ok())
}

async fn check_mx<L: LookupSpi>(lookup: &L, base: &str) -> bool {
  let expected = format!("mx.{base}");
  lookup
    .mx(base)
    .await
    .iter()
    .any(|exchange| normalize_name(exchange) == expected)
}

async fn check_rp<L: LookupSpi>(lookup: &L, domain_id: u64, base: &str) -> bool {
  let name = format!("rp.{}.{base}", cname_slug(domain_id));
  lookup
    .cname(&name)
    .await
    .is_some_and(|target| !target.trim().is_empty())
}

struct EmitReq<'a> {
  tenant_id: TenantId,
  domain: &'a MailDomainRecord,
  kind: &'static str,
  payload: &'a DomainEventPayload,
  now_ms: u64,
}

async fn emit_domain_event<S: KvStore + Clone, E: EventEmitSpi>(
  plane: &MailPlane<S, impl ObjStore>,
  emitter: &E,
  req: EmitReq<'_>,
) -> Result<()> {
  let EmitReq {
    tenant_id,
    domain,
    kind,
    payload,
    now_ms,
  } = req;
  if !emitter.has_rules(tenant_id, EngineId::MAIL, true) {
    return Ok(());
  }
  let trace_id = ihash::hash64(domain.domain_norm.as_bytes());
  let input = EventInput {
    engine_id: EngineId::MAIL,
    source_path: format!("sys/mail/{}#{kind}", domain.domain_norm),
    event_kind: kind.to_owned(),
    payload: icode::encode(payload),
  };
  let req = EventStageReq {
    origin_tenant_id: tenant_id,
    commit_ts: now_ms,
    input: &input,
  };
  let ctx = TriggerCtx {
    trace_id,
    hop_depth: 0,
  };
  let mut sink = VerifySink { puts: Vec::new() };
  emitter
    .stage_in_txn(&mut sink, &ctx, &req)
    .map_err(|_| Error::Event("verify stage_in_txn failed".to_owned()))?;
  if sink.puts.is_empty() {
    return Ok(());
  }
  let item_li: Vec<WriteItem> = sink
    .puts
    .into_iter()
    .map(|(key, value)| WriteItem {
      key,
      op: WriteOp::Put(value),
      cond: WriteCond::None,
    })
    .collect();
  plane.store().write_batch(&item_li, None).await?;
  Ok(())
}

async fn claim_global<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  tenant_id: TenantId,
  domain: &MailDomainRecord,
) -> Result<bool> {
  let key = domain_global_key(&domain.domain_norm);
  let expected = domain_global_value(tenant_id.get(), domain.domain_id);
  if let Some(raw) = plane.store().get(&key, None, None).await? {
    return Ok(raw == expected);
  }
  let item = WriteItem {
    key: key.clone(),
    op: WriteOp::Put(expected.clone()),
    cond: WriteCond::IfAbsent,
  };
  match plane.store().write_batch(&[item], None).await {
    Ok(_) => Ok(true),
    Err(err) => {
      let Some(raw) = plane.store().get(&key, None, None).await? else {
        return Err(err.into());
      };
      Ok(raw == expected)
    }
  }
}

/// Verification request arguments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VerifyReq {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Target mail domain identifier.
  pub domain_id: u64,
  /// Current timestamp.
  pub now_ms: u64,
}

/// Runs the full verification pipeline for one pending, verified or degraded domain.
pub async fn verify_domain<S, O, L, E>(
  plane: &MailPlane<S, O>,
  lookup: &L,
  emitter: &E,
  cfg: &VerifyConfig,
  req: VerifyReq,
) -> Result<VerifyReport>
where
  S: KvStore + Clone,
  O: ObjStore,
  L: LookupSpi,
  E: EventEmitSpi,
{
  let VerifyReq {
    tenant_id,
    domain_id,
    now_ms,
  } = req;
  let Some(domain) = plane.get_domain(tenant_id, domain_id).await? else {
    return Err(Error::Mail(anydb_mail_core::Error::NotFound));
  };
  let Some(mut check) = plane.get_domain_check(tenant_id, domain_id).await? else {
    return Err(Error::Mail(anydb_mail_core::Error::NotFound));
  };
  let previous_state = check.verify_state;
  let base = domain.domain_norm.clone();
  let mut fail_mask = 0_u16;

  if check.verify_state == VERIFY_PENDING || !check.ownership_ok {
    let token_hex = hex_lower(&domain.verify_token);
    let txt_li = lookup.txt(&format!("_anydb-verify.{base}")).await;
    let owned = txt_li
      .iter()
      .any(|txt| txt.to_ascii_lowercase().contains(&token_hex));
    if owned {
      check.ownership_ok = true;
    } else {
      fail_mask |= DIAG_OWNERSHIP;
      check.ownership_ok = false;
    }
  }
  if check.ownership_ok && !claim_global(plane, tenant_id, &domain).await? {
    fail_mask |= DIAG_OWNERSHIP;
    check.ownership_ok = false;
  }

  let mut spf_cnt = 0_u32;
  let spf_ok = check_spf(lookup, &format!("_spf.{base}"), &mut spf_cnt).await;
  check.spf_lookup_cnt = u8::try_from(spf_cnt).unwrap_or(u8::MAX);
  if !spf_ok {
    fail_mask |= DIAG_SPF;
  } else {
    check.spf_ok = true;
  }
  if fail_mask & DIAG_OWNERSHIP == 0 {
    let dkim_ok = check_dkim(lookup, plane, tenant_id, &domain).await?;
    if !dkim_ok {
      fail_mask |= DIAG_DKIM;
    } else {
      check.dkim_s1_ok = true;
      check.dkim_s2_ok = true;
    }
    let dmarc_ok = check_dmarc(lookup, &base).await;
    if !dmarc_ok {
      fail_mask |= DIAG_DMARC;
    } else {
      check.dmarc_ok = true;
    }
    let mx_ok = check_mx(lookup, &base).await;
    if !mx_ok {
      fail_mask |= DIAG_MX;
    } else {
      check.mx_ok = true;
    }
    let rp_ok = check_rp(lookup, domain_id, &base).await;
    if !rp_ok {
      fail_mask |= DIAG_RP;
    } else {
      check.rp_ok = true;
    }
  } else {
    check.spf_ok = false;
    check.dkim_s1_ok = false;
    check.dkim_s2_ok = false;
    check.dmarc_ok = false;
    check.mx_ok = false;
    check.rp_ok = false;
  }

  let mut event_kind = None;
  check.last_check_ms = now_ms;
  if fail_mask == 0 {
    check.verify_state = VERIFY_VERIFIED;
    check.send_gate_ok = true;
    check.consecutive_fail_cnt = 0;
    check.grace_until_ms = 0;
    check.last_check_code = 0;
    check.next_check_ms = now_ms.saturating_add(cfg.verified_recheck_ms);
    if matches!(previous_state, VERIFY_DEGRADED | VERIFY_SUSPENDED) {
      event_kind = Some("dns_recovered");
    }
  } else {
    check.consecutive_fail_cnt = check.consecutive_fail_cnt.saturating_add(1);
    check.last_check_code = fail_mask;
    match check.verify_state {
      VERIFY_PENDING => {
        let index = usize::from(check.consecutive_fail_cnt.saturating_sub(1))
          .min(cfg.retry_backoff_ms.len() - 1);
        check.next_check_ms = now_ms.saturating_add(cfg.retry_backoff_ms[index]);
      }
      VERIFY_VERIFIED => {
        check.verify_state = VERIFY_DEGRADED;
        check.send_gate_ok = true;
        check.grace_until_ms = now_ms.saturating_add(cfg.grace_ms);
        check.next_check_ms = now_ms.saturating_add(cfg.degraded_recheck_ms);
        event_kind = Some("dns_degraded");
      }
      VERIFY_DEGRADED => {
        if now_ms >= check.grace_until_ms
          && u32::from(check.consecutive_fail_cnt) >= cfg.max_fail_cnt
        {
          check.verify_state = VERIFY_SUSPENDED;
          check.send_gate_ok = false;
          event_kind = Some("send_suspended");
        }
        check.next_check_ms = now_ms.saturating_add(cfg.degraded_recheck_ms);
      }
      _ => {
        check.send_gate_ok = false;
        check.next_check_ms = now_ms.saturating_add(cfg.degraded_recheck_ms);
      }
    }
  }
  plane.put_check(tenant_id, &check).await?;
  if let Some(kind) = event_kind {
    let payload = DomainEventPayload {
      domain_id,
      code: check.last_check_code,
      fail_cnt: u32::from(check.consecutive_fail_cnt),
      state: check.verify_state,
    };
    emit_domain_event(
      plane,
      emitter,
      EmitReq {
        tenant_id,
        domain: &domain,
        kind,
        payload: &payload,
        now_ms,
      },
    )
    .await?;
  }
  Ok(VerifyReport { check, event_kind })
}

/// Runs one IPv6 FCrDNS patrol pass and updates only `mail_host_health.v6_ptr_ready`.
pub async fn patrol_nodes<S, O, L>(
  plane: &MailPlane<S, O>,
  lookup: &L,
  cfg: &VerifyConfig,
  now_ms: u64,
) -> Result<Vec<(u64, bool)>>
where
  S: KvStore + Clone,
  O: ObjStore,
  L: LookupSpi,
{
  let mut cursor = plane
    .scan_stream(SysScanReq::new(sys_table_id::MAIL_HOST_IP, TenantId::ROOT))
    .await?;
  let mut host_li = Vec::new();
  while let Some(row) = cursor.next().await? {
    let host: anydb_mail_core::HostIpRecord =
      icode::decode(&row.value).map_err(|_| Error::Config("host ip decode"))?;
    if host.v6_prefix.is_some()
      && (cfg.node_host_li.is_empty() || cfg.node_host_li.contains(&host.host_id))
    {
      host_li.push(host);
    }
  }
  let mut out = Vec::new();
  let sample_cnt = cfg.node_sample_cnt.max(1);
  for host in host_li {
    let Some(prefix_raw) = host.v6_prefix else {
      continue;
    };
    let prefix = Prefix64::from_octets(prefix_raw);
    let mut ok = true;
    for sample in 0..sample_cnt {
      let iid = v6pool::derive_iid(host.host_id, u64::from(sample) + 1);
      let addr = prefix.compose(iid);
      let mut arpa_buf = [0u8; v6pool::IP6_ARPA_MAX_LEN];
      let arpa = v6pool::encode_ip6_arpa(addr, &mut arpa_buf).to_owned();
      let ptr_li = lookup.ptr(&arpa).await;
      let mut matched = false;
      for ptr in ptr_li {
        let ptr = normalize_name(&ptr);
        if ptr.is_empty() {
          continue;
        }
        let aaaa_li = lookup.aaaa(&ptr).await;
        if aaaa_li.contains(&addr) {
          matched = true;
          break;
        }
      }
      if !matched {
        ok = false;
        break;
      }
    }
    let mut health = plane
      .get_host_health(TenantId::ROOT, host.host_id)
      .await?
      .unwrap_or_default();
    health.host_id = host.host_id;
    health.v6_ptr_ready = ok;
    health.last_ptr_check_ms = now_ms;
    plane.put_host_health(TenantId::ROOT, &health).await?;
    out.push((host.host_id, ok));
  }
  Ok(out)
}

/// Encodes one IPv6 address for reverse `ip6.arpa` queries.
pub fn reverse_name(addr: Ipv6Addr) -> Option<String> {
  let mut buf = [0u8; v6pool::IP6_ARPA_MAX_LEN];
  Some(v6pool::encode_ip6_arpa(addr, &mut buf).to_owned())
}

/// Encodes one active DKIM slot public key text from an encrypted secret.
pub fn dkim_public_txt_from_secret(
  tenant_id: u64,
  domain_id: u64,
  slot: u8,
  generation: u32,
  enc_key_ver: u8,
  enc_secret: &[u8],
) -> Result<String> {
  let aad = dkim_aad(tenant_id, domain_id, slot, generation, enc_key_ver);
  let seed = dkim_key_seed(&aad);
  let plain = anydb_mail_core::decrypt_rsa_secret(&seed, &aad, enc_secret)?;
  expected_dkim_txt(&plain).ok_or(Error::Config("invalid dkim secret"))
}

/// Re-encrypts an arbitrary secret for tests without exposing raw key material.
pub fn _encrypt_debug(seed: &[u8], aad: &[u8], plain: &[u8]) -> Result<Vec<u8>> {
  encrypt_secret(seed, aad, plain).map_err(Into::into)
}

/// Returns the wire query type used for TXT lookups.
#[must_use]
pub const fn txt_qtype() -> QType {
  QType::Txt
}
