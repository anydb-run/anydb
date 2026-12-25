//! Domain ownership/DNS verification pipeline and IPv6 FCrDNS node patrol.

use std::net::Ipv6Addr;

use anydb_spi_kv::{KvStore, WriteCond};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_rel::RelTxn;
use anydb_spi_tenant::{EventInput, TriggerCtx, sys_table_id};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
use anydb_store::{KvRelEngine, KvRelTxn};
use hio_dns::dns_wire::{QType, normalize_name};
use mail_auth_core::{
  DkimKeyring, DmarcPolicy, SPF_MAX_DNS_LOOKUP, dkim_aad, open_dkim_secret, select_dmarc_txt,
};
use v6pool::Prefix64;

use crate::{
  config::VerifyConfig,
  error::{Error, Result},
  lookup::LookupSpi,
  mail_rel::{
    DKIM_ACTIVE, MailVerifyCols, RSA_PQ_SECRET_LEN, VERIFY_DEGRADED, VERIFY_PENDING,
    VERIFY_SUSPENDED, VERIFY_VERIFIED, VerifyDomainCheck, claim_global_domain, read_dkim_key,
    read_domain, read_domain_check, scan_host_ips, update_host_ptr_ready, write_domain_check,
  },
};

/// Ownership TXT check failure flag.
pub const DIAG_OWNERSHIP: u16 = 1 << 0;
/// Active DKIM selector CNAME/TXT check failure flag.
pub const DIAG_DKIM: u16 = 1 << 1;
/// Return-Path CNAME check failure flag.
pub const DIAG_RP: u16 = 1 << 2;
/// SPF check or DNS lookup depth failure flag.
pub const DIAG_SPF: u16 = 1 << 3;
/// DMARC check failure flag.
pub const DIAG_DMARC: u16 = 1 << 4;
/// MX check failure flag.
pub const DIAG_MX: u16 = 1 << 5;

/// Structured payload attached to domain verification transition events.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainEventPayload {
  /// Tenant identifier.
  pub tenant_id: u64,
  /// Domain identifier.
  pub domain_id: u64,
  /// Normalized domain name.
  pub domain_norm: String,
  /// Event transition label (`dns_degraded`, `send_suspended`, `dns_recovered`).
  pub event_kind: String,
  /// Diagnostic failure bitmask.
  pub last_check_code: u16,
  /// Grace deadline timestamp in milliseconds.
  pub grace_until_ms: u64,
  /// Event timestamp in milliseconds.
  pub now_ms: u64,
}

fn push_json_str(out: &mut String, s: &str) {
  use core::fmt::Write as _;
  out.push('"');
  for ch in s.chars() {
    match ch {
      '"' => out.push_str("\\\""),
      '\\' => out.push_str("\\\\"),
      '\u{08}' => out.push_str("\\b"),
      '\u{0C}' => out.push_str("\\f"),
      '\n' => out.push_str("\\n"),
      '\r' => out.push_str("\\r"),
      '\t' => out.push_str("\\t"),
      c if c < ' ' => {
        let _ = write!(out, "\\u{:04x}", c as u32);
      }
      c => out.push(c),
    }
  }
  out.push('"');
}

impl DomainEventPayload {
  /// Encodes the payload as compact JSON bytes for trigger delivery.
  pub fn encode_json(&self) -> Vec<u8> {
    use core::fmt::Write as _;
    let mut out = String::with_capacity(128 + self.domain_norm.len() + self.event_kind.len());
    let _ = write!(
      out,
      "{{\"tenant_id\":{},\"domain_id\":{},\"domain_norm\":",
      self.tenant_id, self.domain_id
    );
    push_json_str(&mut out, &self.domain_norm);
    out.push_str(",\"event_kind\":");
    push_json_str(&mut out, &self.event_kind);
    let _ = write!(
      out,
      ",\"last_check_code\":{},\"grace_until_ms\":{},\"now_ms\":{}}}",
      self.last_check_code, self.grace_until_ms, self.now_ms
    );
    out.into_bytes()
  }
}

/// Output of one domain verification run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyReport {
  /// Updated verification state row.
  pub check: VerifyDomainCheck,
  /// Transition event emitted, when any.
  pub event_kind: Option<&'static str>,
}

/// Request arguments for verifying one tenant mail domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VerifyReq {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Target domain identifier.
  pub domain_id: u64,
  /// Current epoch timestamp in milliseconds.
  pub now_ms: u64,
}

/// No-op [`EventEmitSpi`] implementation for callers without trigger emission.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopVerifyEmitter;

impl EventEmitSpi for NoopVerifyEmitter {
  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    false
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    _sink: &mut S,
    _ctx: &TriggerCtx,
    _req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    Ok(0)
  }
}

struct RelTxnEventSink<'a, S: KvStore> {
  txn: &'a mut KvRelTxn<S>,
}

impl<S: KvStore> EventTxnSink for RelTxnEventSink<'_, S> {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    self
      .txn
      .put_raw_cond(key, value, WriteCond::None)
      .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))
  }

  fn delete(&mut self, _key: Vec<u8>) -> ProtoResult<()> {
    Err(ProtoErr::EmitFailed(Box::from(
      "EventTxnSink::delete is unsupported in KvRelTxn",
    )))
  }
}

/// Returns the TXT DNS query type numeric code.
#[inline]
#[must_use]
pub const fn txt_qtype() -> QType {
  QType::Txt
}

/// Derives the `v=DKIM1; ...` TXT value from a raw RSA-2048 `(p, q)` secret.
pub fn dkim_public_txt_from_secret(secret: &[u8]) -> Result<String> {
  let pq: [u8; RSA_PQ_SECRET_LEN] = secret.try_into().map_err(|_| Error::Crypto)?;
  let key = mail_auth_core::rsa_pq_from_bytes(&pq).map_err(|_| Error::Crypto)?;
  key.dkim_txt_value().map_err(|_| Error::Crypto)
}

/// Formats an IPv6 address into its dotted `ip6.arpa` reverse DNS name.
pub fn reverse_name(addr: Ipv6Addr) -> String {
  let mut buf = [0u8; v6pool::IP6_ARPA_MAX_LEN];
  v6pool::encode_ip6_arpa(addr, &mut buf).to_owned()
}

fn cname_slug(domain_id: u64) -> String {
  format!("c{domain_id:x}")
}

fn hex_lower(bytes: &[u8]) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(bytes.len() * 2);
  for &b in bytes {
    out.push(char::from(HEX[usize::from(b >> 4)]));
    out.push(char::from(HEX[usize::from(b & 0x0f)]));
  }
  out
}

fn count_spf_record_lookups(
  record: &str,
  include_li: &mut Vec<String>,
  redirect: &mut Option<String>,
) -> u8 {
  let mut lookups = 0u8;
  for token in record.split_ascii_whitespace().skip(1) {
    let mech = token
      .trim_start_matches('+')
      .trim_start_matches('-')
      .trim_start_matches('~')
      .trim_start_matches('?');
    let lower = mech.to_ascii_lowercase();
    if let Some(target) = lower.strip_prefix("include:") {
      lookups = lookups.saturating_add(1);
      if !target.is_empty() {
        include_li.push(target.to_owned());
      }
    } else if let Some(target) = lower.strip_prefix("redirect=") {
      lookups = lookups.saturating_add(1);
      if !target.is_empty() {
        *redirect = Some(target.to_owned());
      }
    } else if lower == "a"
      || lower.starts_with("a:")
      || lower.starts_with("a/")
      || lower == "mx"
      || lower.starts_with("mx:")
      || lower.starts_with("mx/")
      || lower == "ptr"
      || lower.starts_with("ptr:")
      || lower.starts_with("exists:")
    {
      lookups = lookups.saturating_add(1);
    }
  }
  lookups
}

async fn check_spf<L: LookupSpi>(lookup: &L, domain_norm: &str) -> (bool, u8) {
  let spf_host = format!("_spf.{domain_norm}");
  let mut txt_li = lookup.txt(&spf_host).await;
  if !txt_li.iter().any(|txt| {
    let lower = txt.trim_start().to_ascii_lowercase();
    lower == "v=spf1" || lower.starts_with("v=spf1 ")
  }) {
    txt_li = lookup.txt(domain_norm).await;
  }
  let root_li: Vec<String> = txt_li
    .into_iter()
    .filter(|txt| {
      let lower = txt.trim_start().to_ascii_lowercase();
      lower == "v=spf1" || lower.starts_with("v=spf1 ")
    })
    .collect();
  if root_li.len() != 1 {
    return (false, 0);
  }

  let mut total_lookups = 0u8;
  let mut queue = vec![root_li[0].clone()];
  while let Some(record) = queue.pop() {
    let mut include_li = Vec::new();
    let mut redirect = None;
    let delta = count_spf_record_lookups(&record, &mut include_li, &mut redirect);
    total_lookups = total_lookups.saturating_add(delta);
    if total_lookups > SPF_MAX_DNS_LOOKUP {
      return (false, total_lookups);
    }
    for inc in include_li {
      let sub_li = lookup.txt(&inc).await;
      if let Some(sub) = sub_li.into_iter().find(|txt| {
        let lower = txt.trim_start().to_ascii_lowercase();
        lower == "v=spf1" || lower.starts_with("v=spf1 ")
      }) {
        queue.push(sub);
      }
    }
    if let Some(red) = redirect {
      let sub_li = lookup.txt(&red).await;
      if let Some(sub) = sub_li.into_iter().find(|txt| {
        let lower = txt.trim_start().to_ascii_lowercase();
        lower == "v=spf1" || lower.starts_with("v=spf1 ")
      }) {
        queue.push(sub);
      }
    }
  }
  (true, total_lookups)
}

struct PreparedDkimTarget {
  qname: String,
  expected_txt: String,
}

async fn prepare_dkim_target<T: RelTxn>(
  txn: &T,
  cols: &MailVerifyCols,
  keyring: &DkimKeyring,
  req: VerifyReq,
  domain_norm: &str,
  slot: u8,
) -> Result<Option<PreparedDkimTarget>> {
  let Some(key) = read_dkim_key(txn, &cols.dkim_key, req.tenant_id, req.domain_id, slot).await?
  else {
    return Ok(None);
  };
  if key.state != DKIM_ACTIVE {
    return Ok(None);
  }
  let enc_key_ver = u32::from(key.enc_key_ver);
  let aad = dkim_aad(
    req.tenant_id.get(),
    req.domain_id,
    slot,
    u64::from(key.generation),
    enc_key_ver,
  );
  let plain =
    open_dkim_secret(keyring, enc_key_ver, &aad, &key.enc_secret).map_err(|_| Error::Crypto)?;
  let expected_txt = dkim_public_txt_from_secret(&plain)?;
  let slug = cname_slug(req.domain_id);
  let qname = format!("s{}.{slug}.dkim.{domain_norm}", u16::from(slot) + 1);
  Ok(Some(PreparedDkimTarget {
    qname,
    expected_txt,
  }))
}

async fn verify_dkim_target<L: LookupSpi>(
  lookup: &L,
  target: Option<&PreparedDkimTarget>,
) -> (bool, bool) {
  let Some(target) = target else {
    return (false, false);
  };
  let cname_target = lookup
    .cname(&target.qname)
    .await
    .unwrap_or_else(|| target.qname.clone());
  let txt_li = lookup.txt(&cname_target).await;
  let passed = txt_li.iter().any(|txt| txt.trim() == target.expected_txt);
  (true, passed)
}

/// Runs DNS ownership, DKIM, return-path, SPF, DMARC, and MX verification for a domain.
pub async fn verify_domain<S, L, E>(
  rel: &KvRelEngine<S>,
  cols: &MailVerifyCols,
  lookup: &L,
  emitter: &E,
  cfg: &VerifyConfig,
  req: VerifyReq,
) -> Result<VerifyReport>
where
  S: KvStore + Clone,
  L: LookupSpi,
  E: EventEmitSpi,
{
  // Stage 1: short read transaction loads domain metadata and decrypts DKIM targets.
  let read_txn = rel
    .begin(
      req.tenant_id,
      DatabaseId::new(1),
      SchemaId::new(1),
      sys_table_id::MAIL_DOMAIN,
    )
    .await?;
  let domain = read_domain(&read_txn, &cols.domain, req.tenant_id, req.domain_id)
    .await?
    .ok_or(Error::NotFound)?;
  let s1_target = prepare_dkim_target(
    &read_txn,
    cols,
    &cfg.dkim_keyring,
    req,
    &domain.domain_norm,
    0,
  )
  .await?;
  let s2_target = prepare_dkim_target(
    &read_txn,
    cols,
    &cfg.dkim_keyring,
    req,
    &domain.domain_norm,
    1,
  )
  .await?;
  read_txn.rollback().await?;

  // Stage 2: run all external DNS lookups with zero active KV transactions.
  let expected_token = hex_lower(&domain.verify_token);
  let verify_host = format!("_anydb-verify.{}", domain.domain_norm);
  let mut ownership_ok = lookup
    .txt(&verify_host)
    .await
    .iter()
    .any(|txt| txt.trim().eq_ignore_ascii_case(&expected_token));

  let (s1_active, dkim_s1_ok) = verify_dkim_target(lookup, s1_target.as_ref()).await;
  let (s2_active, dkim_s2_ok) = verify_dkim_target(lookup, s2_target.as_ref()).await;
  let dkim_ok = (!s1_active || dkim_s1_ok) && (!s2_active || dkim_s2_ok);

  let slug = cname_slug(req.domain_id);
  let rp_host = format!("rp.{slug}.{}", domain.domain_norm);
  let rp_ok = lookup
    .cname(&rp_host)
    .await
    .is_some_and(|target| normalize_name(&target).is_ok_and(|norm| !norm.is_empty()));

  let (spf_ok, spf_lookup_cnt) = check_spf(lookup, &domain.domain_norm).await;

  let dmarc_host = format!("_dmarc.{}", domain.domain_norm);
  let dmarc_txt_li = lookup.txt(&dmarc_host).await;
  let dmarc_refs: Vec<&str> = dmarc_txt_li.iter().map(String::as_str).collect();
  let dmarc_ok = matches!(
    select_dmarc_txt(&dmarc_refs),
    Ok(Some(txt)) if DmarcPolicy::parse(txt).is_ok()
  );

  let mx_ok = !lookup.mx(&domain.domain_norm).await.is_empty();

  let mut code = 0u16;
  if !ownership_ok {
    code |= DIAG_OWNERSHIP;
  }
  if !dkim_ok {
    code |= DIAG_DKIM;
  }
  if !rp_ok {
    code |= DIAG_RP;
  }
  if !spf_ok {
    code |= DIAG_SPF;
  }
  if !dmarc_ok {
    code |= DIAG_DMARC;
  }
  if !mx_ok {
    code |= DIAG_MX;
  }

  // Stage 3: short write transaction claims global domain, persists check state and stages events.
  let mut txn = rel
    .begin(
      req.tenant_id,
      DatabaseId::new(1),
      SchemaId::new(1),
      sys_table_id::MAIL_DOMAIN,
    )
    .await?;
  let prev = read_domain_check(&txn, &cols.domain_check, req.tenant_id, req.domain_id)
    .await?
    .unwrap_or(VerifyDomainCheck {
      domain_id: req.domain_id,
      tenant_id: req.tenant_id.get(),
      verify_state: VERIFY_PENDING,
      ..VerifyDomainCheck::default()
    });

  if code == 0 {
    let claimed =
      claim_global_domain(&mut txn, req.tenant_id, req.domain_id, &domain.domain_norm).await?;
    if !claimed {
      ownership_ok = false;
      code |= DIAG_OWNERSHIP;
    }
  }

  let (verify_state, send_gate_ok, consecutive_fail_cnt, grace_until_ms, next_check_ms, event_kind) =
    if code == 0 {
      let event_kind =
        if prev.verify_state == VERIFY_DEGRADED || prev.verify_state == VERIFY_SUSPENDED {
          Some("dns_recovered")
        } else {
          None
        };
      (
        VERIFY_VERIFIED,
        true,
        0,
        0,
        req.now_ms.saturating_add(cfg.verified_recheck_ms),
        event_kind,
      )
    } else {
      let fail_cnt = prev.consecutive_fail_cnt.saturating_add(1);
      match prev.verify_state {
        VERIFY_PENDING => {
          let idx = usize::from(fail_cnt.saturating_sub(1)).min(2);
          let backoff = cfg.retry_backoff_ms[idx];
          (
            VERIFY_PENDING,
            false,
            fail_cnt,
            0,
            req.now_ms.saturating_add(backoff),
            None,
          )
        }
        VERIFY_VERIFIED => (
          VERIFY_DEGRADED,
          true,
          1,
          req.now_ms.saturating_add(cfg.grace_ms),
          req.now_ms.saturating_add(cfg.degraded_recheck_ms),
          Some("dns_degraded"),
        ),
        VERIFY_DEGRADED => {
          let expired =
            req.now_ms >= prev.grace_until_ms || u32::from(fail_cnt) >= cfg.max_fail_cnt;
          if expired {
            (
              VERIFY_SUSPENDED,
              false,
              fail_cnt,
              prev.grace_until_ms,
              req.now_ms.saturating_add(cfg.degraded_recheck_ms),
              Some("send_suspended"),
            )
          } else {
            (
              VERIFY_DEGRADED,
              true,
              fail_cnt,
              prev.grace_until_ms,
              req.now_ms.saturating_add(cfg.degraded_recheck_ms),
              None,
            )
          }
        }
        _ => (
          VERIFY_SUSPENDED,
          false,
          fail_cnt,
          prev.grace_until_ms,
          req.now_ms.saturating_add(cfg.degraded_recheck_ms),
          None,
        ),
      }
    };

  let next_check = VerifyDomainCheck {
    domain_id: req.domain_id,
    tenant_id: req.tenant_id.get(),
    verify_state,
    send_gate_ok,
    ownership_ok,
    dkim_s1_ok,
    dkim_s2_ok,
    rp_ok,
    spf_ok,
    dmarc_ok,
    mx_ok,
    spf_lookup_cnt,
    consecutive_fail_cnt,
    grace_until_ms,
    next_check_ms,
    last_check_code: code,
    last_check_ms: req.now_ms,
  };
  write_domain_check(&mut txn, &cols.domain_check, req.tenant_id, &next_check).await?;

  if let Some(kind) = event_kind
    && emitter.has_rules(req.tenant_id, EngineId::MAIL, false)
  {
    let payload = DomainEventPayload {
      tenant_id: req.tenant_id.get(),
      domain_id: req.domain_id,
      domain_norm: domain.domain_norm.clone(),
      event_kind: kind.to_owned(),
      last_check_code: code,
      grace_until_ms,
      now_ms: req.now_ms,
    }
    .encode_json();
    let input = EventInput {
      engine_id: EngineId::MAIL,
      source_path: format!("sys/mail/{}", domain.domain_norm),
      event_kind: kind.to_owned(),
      payload,
    };
    let stage_req = EventStageReq {
      origin_tenant_id: req.tenant_id,
      occurred_ms: req.now_ms,
      occurrence_id: req.domain_id,
      input: &input,
    };
    let mut sink = RelTxnEventSink { txn: &mut txn };
    let trigger_ctx = TriggerCtx::new(0);
    emitter.stage_in_txn(&mut sink, &trigger_ctx, &stage_req)?;
  }

  txn.commit().await?;

  Ok(VerifyReport {
    check: next_check,
    event_kind,
  })
}

/// Checks IPv6 FCrDNS PTR/AAAA consistency for configured mail egress hosts.
pub async fn patrol_nodes<S, L>(
  rel: &KvRelEngine<S>,
  cols: &MailVerifyCols,
  lookup: &L,
  cfg: &VerifyConfig,
  now_ms: u64,
) -> Result<Vec<(u64, bool)>>
where
  S: KvStore + Clone,
  L: LookupSpi,
{
  // Stage 1: short read transaction snapshots configured hosts and closes cleanly.
  let txn = rel
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      sys_table_id::MAIL_HOST_IP,
    )
    .await?;
  let host_li = scan_host_ips(&txn, &cols.host_ip).await?;
  txn.rollback().await?;

  // Stage 2: run all external PTR and AAAA checks with zero active KV transactions.
  let sample_cnt = u64::from(cfg.node_sample_cnt.max(1));
  let mut out = Vec::new();
  for host in host_li {
    if !cfg.node_host_li.is_empty() && !cfg.node_host_li.contains(&host.host_id) {
      continue;
    }
    let mut ptr_ok = false;
    if let Some(prefix_octets) = host.v6_prefix {
      let prefix = Prefix64::from_octets(prefix_octets);
      ptr_ok = true;
      for sample in 0..sample_cnt {
        let iid = v6pool::derive_iid(host.host_id, sample + 1);
        let addr = prefix.compose(iid);
        let arpa = reverse_name(addr);
        let ptr_li = lookup.ptr(&arpa).await;
        if ptr_li.is_empty() {
          ptr_ok = false;
          break;
        }
        let mut forward_matched = false;
        for ptr_name in ptr_li {
          let Ok(ptr_norm) = normalize_name(&ptr_name) else {
            continue;
          };
          if ptr_norm.is_empty() {
            continue;
          }
          let aaaa_li = lookup.aaaa(&ptr_norm).await;
          if aaaa_li.contains(&addr) {
            forward_matched = true;
            break;
          }
        }
        if !forward_matched {
          ptr_ok = false;
          break;
        }
      }
    }
    out.push((host.host_id, ptr_ok));
  }

  // Stage 3: short write transaction persists batched host PTR health updates.
  let mut write_txn = rel
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      sys_table_id::MAIL_HOST_HEALTH,
    )
    .await?;
  for &(host_id, ptr_ok) in &out {
    update_host_ptr_ready(&mut write_txn, &cols.host_health, host_id, ptr_ok, now_ms).await?;
  }
  write_txn.commit().await?;
  Ok(out)
}
