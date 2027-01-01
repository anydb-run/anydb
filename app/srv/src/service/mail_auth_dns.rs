//! `hio_dns`-backed [`AuthDnsSpi`] for inbound SPF/DKIM/DMARC/ARC verification
//! and outbound SMTP delivery helpers (`hio_smtp::SmtpClient` + `anydb_mail_route`).

use core::{
  cell::{Cell, RefCell},
  future::Future,
  net::{IpAddr, Ipv4Addr, Ipv6Addr},
  num::NonZeroU8,
  pin::{Pin, pin},
  result::Result as CoreResult,
  str::from_utf8,
  time::Duration,
};
use std::{
  collections::{BTreeMap, VecDeque},
  net::SocketAddr,
  rc::Rc,
};

use anydb_base::now_ms;
use anydb_mail_core::{MailPlane, OutboxRecord};
use anydb_mail_route::{LeasedOutbox, MailIpConfig, apply_ip_config};
use anydb_mail_server::{
  AttemptOutcome, AuthDnsErr, AuthDnsSpi, Error as MailServerError, MailOutboxScheduler,
  MailSourcePicker, OutboxAttemptCompleteReq, OutboxSendResultsReq, Result as MailServerResult,
  SchedulerCfg, dkim_material_for, helo_for_source,
};
use anydb_net::Shutdown;
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::discover_colocated_tenants;
use anydb_spi_type::TenantId;
use hio_cert::{
  SharedCfg,
  client::{ClientVerifyMode, client_config as build_tls_client_config},
};
use hio_ctrl::ExpBackoff;
use hio_dns::{
  AddrQType, DEFAULT_TIMEOUT, DnsCfg, DnsClient, DnsError, FALLBACK_NAMESERVER, MAX_CNAME_DEPTH,
  QueryMode, Resolver,
  dns_wire::{CLASS_IN, Message, QType, RCode, RData},
  load_system_cfg,
};
use hio_exec::{Either, select, sleep, spawn_local, timeout, try_now_ns};
use hio_smtp::{
  DkimSignMaterial, RcptSendResult, SmtpClient, SmtpClientCfg, SmtpError, SmtpOutboundSpi,
};
use hio_sync::{AbortSource, AbortToken, Notify};
use ihash::hash64;
use log::warn;
use sd_reload::DrainGate;

use super::TenantMailBridge;
use crate::error::{Error, Result};

const MAX_AUTH_DNS_TIMEOUT: Duration = Duration::from_secs(5);
const MIN_AUTH_DNS_SERVER_TIMEOUT: Duration = Duration::from_millis(200);
const MAIL_OUTBOUND_IDLE_MIN: Duration = Duration::from_millis(200);
const MAIL_OUTBOUND_IDLE_MAX: Duration = Duration::from_secs(5);
const OUTBOX_IDLE_POLL_MS: u64 = 1_000;
const MAIL_OUTBOUND_ERR_MIN: Duration = Duration::from_millis(500);
const MAIL_OUTBOUND_ERR_MAX: Duration = Duration::from_secs(30);
const MAIL_OUTBOUND_LEASE_MS: u64 = 60_000;
const MAIL_OUTBOUND_MAX_RETRY: u16 = 8;
const MAIL_OUTBOUND_BASE_BACKOFF_MS: u64 = 5_000;
const MAIL_OUTBOUND_MAX_BACKOFF_MS: u64 = 30 * 60 * 1_000;

/// Per-core DNS authentication adapter backed by `hio_dns::Resolver` and `hio_dns::DnsClient`.
pub struct HioAuthDnsSpi {
  resolver: Resolver<hio::PlatDriver>,
  client: DnsClient<hio::PlatDriver>,
  nameserver_li: Vec<SocketAddr>,
}

impl HioAuthDnsSpi {
  /// Builds an adapter using system resolver config bounded by `MAX_AUTH_DNS_TIMEOUT`.
  pub(super) fn from_system() -> Self {
    let mut cfg = DnsCfg::new();
    load_system_cfg(&mut cfg);
    if cfg.timeout.is_zero() || cfg.timeout > MAX_AUTH_DNS_TIMEOUT {
      cfg.timeout = DEFAULT_TIMEOUT.min(MAX_AUTH_DNS_TIMEOUT);
    }
    Self::new(cfg)
  }

  /// Builds an adapter bound to the current `hio` network core with explicit `cfg`.
  pub(super) fn new(mut cfg: DnsCfg) -> Self {
    if cfg.timeout.is_zero() || cfg.timeout > MAX_AUTH_DNS_TIMEOUT {
      cfg.timeout = DEFAULT_TIMEOUT.min(MAX_AUTH_DNS_TIMEOUT);
    }
    let core = hio::current_net_core();
    let nameserver_li = cfg.nameserver_li.clone();
    let server_cnt = u32::try_from(nameserver_li.len())
      .unwrap_or(u32::MAX)
      .max(1);
    let per_server_cap = (MAX_AUTH_DNS_TIMEOUT / server_cnt)
      .max(MIN_AUTH_DNS_SERVER_TIMEOUT.min(MAX_AUTH_DNS_TIMEOUT));
    let client_timeout = cfg.timeout.min(per_server_cap);
    // Bound each resolver leg (UDP and potential TCP fallback) so a blackholed
    // primary nameserver cannot exhaust MAX_AUTH_DNS_TIMEOUT before backups run.
    let resolver_cap = (MAX_AUTH_DNS_TIMEOUT / server_cnt.saturating_mul(2).max(1))
      .max(MIN_AUTH_DNS_SERVER_TIMEOUT.min(MAX_AUTH_DNS_TIMEOUT));
    cfg.timeout = client_timeout.min(resolver_cap);
    cfg.attempt_cnt = NonZeroU8::MIN;
    let resolver = Resolver::new(core.clone(), cfg);
    let client = DnsClient::new(core, client_timeout);
    Self {
      resolver,
      client,
      nameserver_li,
    }
  }

  async fn query_qtype(&self, name: &str, qtype: QType) -> CoreResult<Message, AuthDnsErr> {
    if self.nameserver_li.is_empty() {
      return Err(AuthDnsErr::TempError);
    }
    let server_cnt = self.nameserver_li.len();
    let overall_ns = u64::try_from(MAX_AUTH_DNS_TIMEOUT.as_nanos()).unwrap_or(u64::MAX);
    let start_ns = try_now_ns().ok();
    let mut last_err = AuthDnsErr::TempError;
    for (idx, &server) in self.nameserver_li.iter().enumerate() {
      let rem_servers = u32::try_from(server_cnt.saturating_sub(idx))
        .unwrap_or(u32::MAX)
        .max(1);
      let rem_budget = match start_ns.and_then(|start| {
        try_now_ns()
          .ok()
          .map(|now| overall_ns.saturating_sub(now.saturating_sub(start)))
      }) {
        Some(0) => break,
        Some(left_ns) => Duration::from_nanos(left_ns),
        None => {
          let total_servers = u32::try_from(server_cnt).unwrap_or(u32::MAX).max(1);
          MAX_AUTH_DNS_TIMEOUT / total_servers
        }
      };
      // Split remaining budget across remaining nameservers so a blackholed
      // primary never starves backup nameservers of a bounded attempt window.
      let attempt_budget =
        (rem_budget / rem_servers).max(MIN_AUTH_DNS_SERVER_TIMEOUT.min(rem_budget));
      let outcome = timeout(
        attempt_budget,
        self.client.query_at(server, name, qtype, QueryMode::Cached),
      )
      .await;
      match outcome {
        Ok(Ok(msg)) => match message_rcode(&msg) {
          Some(RCode::NxDomain) => return Err(AuthDnsErr::NotFound),
          Some(RCode::NoError) => return Ok(msg),
          Some(RCode::ServFail | RCode::Refused | RCode::NotImp | RCode::FormErr) | None => {
            last_err = AuthDnsErr::TempError;
          }
        },
        Ok(Err(err)) => {
          last_err = map_dns_err(err);
          if last_err == AuthDnsErr::NotFound {
            return Err(AuthDnsErr::NotFound);
          }
        }
        Err(_) => {
          last_err = AuthDnsErr::TempError;
        }
      }
    }
    Err(last_err)
  }

  async fn query_cname_resolved(
    &self,
    name: &str,
    qtype: QType,
  ) -> CoreResult<(String, Message), AuthDnsErr> {
    let mut cur_name = name.to_owned();
    let mut visited: Vec<String> = Vec::with_capacity(MAX_CNAME_DEPTH + 1);
    let mut hop: usize = 0;

    loop {
      let msg = self.query_qtype(&cur_name, qtype).await?;
      let q_owner = msg
        .question_li
        .first()
        .map_or_else(|| strip_dot_ci(&cur_name), |q| strip_dot_ci(&q.name))
        .to_ascii_lowercase();
      if visited.is_empty() {
        visited.push(q_owner.clone());
      } else if visited.last().is_some_and(|last| last != &q_owner) {
        if visited.iter().any(|v| v == &q_owner) {
          return Err(AuthDnsErr::NotFound);
        }
        visited.push(q_owner.clone());
      }

      let mut cur_owner = q_owner;
      let mut follow_next = false;
      loop {
        let has_target = msg.answer_li.iter().any(|rr| {
          rr.rclass == CLASS_IN && rr.rtype() == qtype.code() && owner_matches(&rr.name, &cur_owner)
        });
        if has_target {
          return Ok((cur_owner, msg));
        }
        let next_target = msg.answer_li.iter().find_map(|rr| {
          if rr.rclass == CLASS_IN
            && owner_matches(&rr.name, &cur_owner)
            && let RData::Cname(target) = &rr.rdata
          {
            return Some(target.as_str());
          }
          None
        });
        let Some(target) = next_target else {
          break;
        };
        let next = strip_dot_ci(target).to_ascii_lowercase();
        if next.is_empty() || visited.iter().any(|v| v == &next) || hop >= MAX_CNAME_DEPTH {
          return Err(AuthDnsErr::NotFound);
        }
        hop += 1;
        visited.push(next.clone());
        cur_owner = next;
        follow_next = true;
      }

      if !follow_next {
        return Err(AuthDnsErr::NotFound);
      }
      cur_name = cur_owner;
    }
  }
}

fn message_rcode(msg: &Message) -> Option<RCode> {
  if msg.header.opcode() != 0 {
    return None;
  }
  let mut opt_seen = false;
  for rr in &msg.additional_li {
    if let RData::Opt {
      ext_rcode_flags, ..
    } = rr.rdata
    {
      if opt_seen || (ext_rcode_flags >> 24) != 0 {
        return None;
      }
      opt_seen = true;
    }
  }
  msg.header.rcode()
}

#[inline]
fn strip_dot_ci(name: &str) -> &str {
  name.strip_suffix('.').unwrap_or(name)
}

#[inline]
fn owner_matches(rr_name: &str, expected: &str) -> bool {
  strip_dot_ci(rr_name).eq_ignore_ascii_case(strip_dot_ci(expected))
}

fn map_dns_err(err: DnsError) -> AuthDnsErr {
  match err {
    DnsError::NxDomain | DnsError::NoRecord | DnsError::InvalidName => AuthDnsErr::NotFound,
    DnsError::Io(_)
    | DnsError::MalformedPkt
    | DnsError::Truncated
    | DnsError::ServerFail
    | DnsError::NoNameServer
    | DnsError::Timeout
    | DnsError::AllConnectFailed => AuthDnsErr::TempError,
  }
}

impl AuthDnsSpi for HioAuthDnsSpi {
  async fn lookup_txt(&self, name: &str) -> CoreResult<Vec<String>, AuthDnsErr> {
    let (owner, msg) = self.query_cname_resolved(name, QType::Txt).await?;
    let mut out = Vec::new();
    for rr in msg.answer_li {
      if rr.rclass == CLASS_IN
        && owner_matches(&rr.name, &owner)
        && let RData::Txt(bytes) = rr.rdata
        && !bytes.is_empty()
        && let Ok(text) = from_utf8(&bytes)
      {
        out.push(text.to_owned());
      }
    }
    if out.is_empty() {
      Err(AuthDnsErr::NotFound)
    } else {
      Ok(out)
    }
  }

  async fn lookup_a(&self, name: &str) -> CoreResult<Vec<Ipv4Addr>, AuthDnsErr> {
    let addr_li = match timeout(
      MAX_AUTH_DNS_TIMEOUT,
      self.resolver.resolve_auto(name, AddrQType::A),
    )
    .await
    {
      Ok(res) => res.map_err(map_dns_err)?,
      Err(_) => return Err(AuthDnsErr::TempError),
    };
    let out: Vec<Ipv4Addr> = addr_li
      .into_iter()
      .filter_map(|ip| match ip {
        IpAddr::V4(v4) => Some(v4),
        IpAddr::V6(_) => None,
      })
      .collect();
    if out.is_empty() {
      Err(AuthDnsErr::NotFound)
    } else {
      Ok(out)
    }
  }

  async fn lookup_aaaa(&self, name: &str) -> CoreResult<Vec<Ipv6Addr>, AuthDnsErr> {
    let addr_li = match timeout(
      MAX_AUTH_DNS_TIMEOUT,
      self.resolver.resolve_auto(name, AddrQType::Aaaa),
    )
    .await
    {
      Ok(res) => res.map_err(map_dns_err)?,
      Err(_) => return Err(AuthDnsErr::TempError),
    };
    let out: Vec<Ipv6Addr> = addr_li
      .into_iter()
      .filter_map(|ip| match ip {
        IpAddr::V6(v6) => Some(v6),
        IpAddr::V4(_) => None,
      })
      .collect();
    if out.is_empty() {
      Err(AuthDnsErr::NotFound)
    } else {
      Ok(out)
    }
  }

  async fn lookup_mx(&self, name: &str) -> CoreResult<Vec<String>, AuthDnsErr> {
    let (owner, msg) = self.query_cname_resolved(name, QType::Mx).await?;
    let mut mx_li: Vec<(u16, String)> = Vec::new();
    for rr in msg.answer_li {
      if rr.rclass == CLASS_IN
        && owner_matches(&rr.name, &owner)
        && let RData::Mx { pref, exchange } = rr.rdata
      {
        let trimmed = exchange.trim_end_matches('.');
        if !trimmed.is_empty() {
          mx_li.push((pref, trimmed.to_owned()));
        }
      }
    }
    if mx_li.is_empty() {
      return Err(AuthDnsErr::NotFound);
    }
    mx_li.sort_by_key(|(pref, _)| *pref);
    Ok(mx_li.into_iter().map(|(_, host)| host).collect())
  }
}

struct BridgeOutboundSpi<B: KvStore + Clone, O: ObjStore> {
  plane: Rc<MailPlane<B, O>>,
  picker: MailSourcePicker<B, O>,
  hostname: String,
}

impl<B: KvStore + Clone, O: ObjStore> SmtpOutboundSpi for BridgeOutboundSpi<B, O> {
  type Picker = MailSourcePicker<B, O>;
  type Err = MailServerError;

  fn picker(&self) -> &Self::Picker {
    &self.picker
  }

  async fn helo_host(&self, src_ip: IpAddr, sender_domain: &str) -> MailServerResult<String> {
    Ok(helo_for_source(src_ip, sender_domain, &self.hostname))
  }

  async fn dkim_key(&self, sender_domain: &str) -> MailServerResult<Vec<DkimSignMaterial>> {
    dkim_material_for(&self.plane, sender_domain).await
  }
}

struct OutboundTaskDone {
  tenant_id: TenantId,
  leased: LeasedOutbox,
  raw_eml: Vec<u8>,
  outcome: CoreResult<Vec<RcptSendResult>, SmtpError>,
}

struct TenantSchedEntry {
  sched: MailOutboxScheduler,
  last_probe_ms: u64,
}

fn new_tenant_sched(host_id: u64) -> TenantSchedEntry {
  TenantSchedEntry {
    sched: MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: 0,
      host_id,
      lease_ms: MAIL_OUTBOUND_LEASE_MS,
      max_retry: MAIL_OUTBOUND_MAX_RETRY,
      base_backoff_ms: MAIL_OUTBOUND_BASE_BACKOFF_MS,
      max_backoff_ms: MAIL_OUTBOUND_MAX_BACKOFF_MS,
    }),
    last_probe_ms: 0,
  }
}

fn sender_domain_for_outbox(outbox: &OutboxRecord) -> String {
  let trimmed = outbox
    .envelope_from
    .trim()
    .trim_start_matches('<')
    .trim_end_matches('>');
  if let Some((_, dom)) = trimmed.rsplit_once('@')
    && !dom.is_empty()
  {
    return dom.to_ascii_lowercase();
  }
  outbox.rcpt_domain.to_ascii_lowercase()
}

fn build_outbound_smtp_client<B: KvStore + Clone + 'static, O: ObjStore + 'static>(
  plane: Rc<MailPlane<B, O>>,
  hostname: String,
) -> Result<SmtpClient<hio::PlatDriver, BridgeOutboundSpi<B, O>>> {
  let mut dns_cfg = DnsCfg::new();
  load_system_cfg(&mut dns_cfg);
  // `hio_dns::load_system_cfg` intentionally populates `FALLBACK_NAMESERVER`
  // (`127.0.0.1:53`) when `/etc/resolv.conf` is absent or empty (e.g. Windows
  // or sandboxed runs); keep the same fallback without `.unwrap()` when picking
  // the single `SocketAddr` required by `SmtpClientCfg::new`.
  let dns_server = dns_cfg
    .nameserver_li
    .first()
    .copied()
    .unwrap_or(FALLBACK_NAMESERVER);
  let tls_cfg = build_tls_client_config(ClientVerifyMode::VerifyFull)
    .map_err(|err| Error::Invalid(format!("smtp outbound tls config failed: {err}")))?;
  let picker = MailSourcePicker::new(Rc::clone(&plane));
  let spi = BridgeOutboundSpi {
    plane,
    picker,
    hostname,
  };
  Ok(SmtpClient::new(
    hio::current_net_core(),
    SmtpClientCfg::new(dns_server),
    spi,
    SharedCfg::new(tls_cfg),
  ))
}

async fn apply_ip_cfg_until_ready<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + 'static,
>(
  plane: &MailPlane<B, O>,
  host_id: u64,
  ip_cfg: &MailIpConfig,
  halt: &mut Pin<&mut impl Future<Output = ()>>,
) -> bool {
  let mut err_backoff =
    ExpBackoff::from_duration(MAIL_OUTBOUND_ERR_MIN, MAIL_OUTBOUND_ERR_MAX).state();
  loop {
    let ts = now_ms();
    let mut step = pin!(apply_ip_config(plane, TenantId::ROOT, host_id, ip_cfg, ts));
    match select(&mut *halt, &mut step).await {
      Either::Left(()) => return false,
      Either::Right(Ok(_)) => return true,
      Either::Right(Err(err)) => {
        warn!("mail outbound apply_ip_config failed: {err}");
        let mut tick = pin!(sleep(err_backoff.next_equal_jitter()));
        if matches!(select(&mut *halt, &mut tick).await, Either::Left(())) {
          return false;
        }
      }
    }
  }
}

async fn complete_outbound_err<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + 'static>(
  bridge: &TenantMailBridge<B, O>,
  sched: &mut MailOutboxScheduler,
  done: &OutboundTaskDone,
  outcome: AttemptOutcome,
  smtp_code: u16,
  diag: &str,
) {
  let orig_headers = (!done.raw_eml.is_empty()).then_some(done.raw_eml.as_slice());
  let req = OutboxAttemptCompleteReq {
    tenant_id: done.tenant_id,
    leased: &done.leased,
    outcome,
    smtp_code: Some(smtp_code),
    enhanced_code: None,
    diagnostic: diag,
    err_code: smtp_code,
    mx_host: None,
    src_ip: None,
    orig_headers,
    now_ms: now_ms(),
  };
  if let Err(err) = bridge.complete_outbox_attempt(sched, &req).await {
    warn!(
      "mail outbound completion failed for tenant={} outbox={}: {err}",
      done.tenant_id.get(),
      done.leased.record.outbox_id
    );
  }
}

async fn finalize_outbound_done<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + 'static>(
  bridge: &TenantMailBridge<B, O>,
  sched: &mut MailOutboxScheduler,
  done: OutboundTaskDone,
) {
  let orig_headers = (!done.raw_eml.is_empty()).then_some(done.raw_eml.as_slice());
  match &done.outcome {
    Ok(results) if !results.is_empty() => {
      let req = OutboxSendResultsReq {
        tenant_id: done.tenant_id,
        leased: &done.leased,
        results,
        orig_headers,
        now_ms: now_ms(),
      };
      if let Err(err) = bridge.complete_outbox_send_results(sched, &req).await {
        warn!(
          "mail outbound send_results failed for tenant={} outbox={}: {err}",
          done.tenant_id.get(),
          done.leased.record.outbox_id
        );
      }
    }
    Ok(_) => {
      complete_outbound_err(
        bridge,
        sched,
        &done,
        AttemptOutcome::Retryable,
        451,
        "empty smtp send results",
      )
      .await;
    }
    Err(err) => {
      let (outcome, code) = match err {
        SmtpError::Rejected { code, .. } => (AttemptOutcome::Permanent, *code),
        SmtpError::TempFail { code, .. } => (AttemptOutcome::Retryable, *code),
        SmtpError::InvalidAddr(_) => (AttemptOutcome::Permanent, 501),
        _ => (AttemptOutcome::Retryable, 451),
      };
      let diag = err.to_string();
      complete_outbound_err(bridge, sched, &done, outcome, code, &diag).await;
    }
  }
}

/// Runs the bounded per-core outbound SMTP delivery loop driven by `mail/ip.nt`.
pub(super) async fn run_mail_outbound_loop<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + 'static,
>(
  bridge: Rc<TenantMailBridge<B, O>>,
  backend: B,
  ip_cfg: MailIpConfig,
  concurrency: usize,
  stop: Shutdown,
  gate: Option<DrainGate>,
) {
  let host_id = hash64(ip_cfg.host_name.as_bytes()).max(1);
  let plane = bridge.plane_rc();
  let mut halt = pin!(super::wait_stop_or_drain(&stop, gate.as_ref()));
  if !apply_ip_cfg_until_ready(&plane, host_id, &ip_cfg, &mut halt).await {
    return;
  }
  let client = match build_outbound_smtp_client(Rc::clone(&plane), bridge.hostname()) {
    Ok(client) => Rc::new(client),
    Err(err) => {
      warn!("mail outbound smtp client init failed: {err}");
      return;
    }
  };
  let mut sched_map: BTreeMap<TenantId, TenantSchedEntry> = BTreeMap::new();
  let max_in_flight = concurrency.max(1);
  let in_flight = Rc::new(Cell::new(0_usize));
  let done_q: Rc<RefCell<VecDeque<OutboundTaskDone>>> = Rc::new(RefCell::new(VecDeque::new()));
  let wake = Rc::new(Notify::new());
  let abort_src = AbortSource::new();
  let abort_tok: AbortToken = abort_src.token();
  let mut idle_bo =
    ExpBackoff::from_duration(MAIL_OUTBOUND_IDLE_MIN, MAIL_OUTBOUND_IDLE_MAX).state();
  let mut err_bo = ExpBackoff::from_duration(MAIL_OUTBOUND_ERR_MIN, MAIL_OUTBOUND_ERR_MAX).state();

  loop {
    loop {
      let Some(done) = done_q.borrow_mut().pop_front() else {
        break;
      };
      let entry = sched_map
        .entry(done.tenant_id)
        .or_insert_with(|| new_tenant_sched(host_id));
      finalize_outbound_done(&bridge, &mut entry.sched, done).await;
    }
    let mut progressed = false;
    if in_flight.get() < max_in_flight {
      let tenants = match select(&mut halt, pin!(discover_colocated_tenants(&backend))).await {
        Either::Left(()) => break,
        Either::Right(Ok(list)) => {
          err_bo.reset();
          list
        }
        Either::Right(Err(err)) => {
          warn!("mail outbound tenant scan failed: {err}");
          let mut tick = pin!(sleep(err_bo.next_equal_jitter()));
          if matches!(select(&mut halt, &mut tick).await, Either::Left(())) {
            break;
          }
          continue;
        }
      };
      for tenant_id in tenants {
        let avail = max_in_flight.saturating_sub(in_flight.get());
        if avail == 0 || stop.hit() || gate.as_ref().is_some_and(DrainGate::is_draining) {
          break;
        }
        let ts = now_ms();
        let entry = sched_map
          .entry(tenant_id)
          .or_insert_with(|| new_tenant_sched(host_id));
        if ts.saturating_sub(entry.last_probe_ms) >= OUTBOX_IDLE_POLL_MS {
          entry.sched.notify_due(ts);
          entry.last_probe_ms = ts;
        }
        entry.sched.set_claim_limit(avail);
        let outcome = match select(
          &mut halt,
          pin!(bridge.tick_outbox_and_bounce(&mut entry.sched, tenant_id, ts)),
        )
        .await
        {
          Either::Left(()) => {
            abort_src.abort();
            return;
          }
          Either::Right(Ok(out)) => out,
          Either::Right(Err(err)) => {
            warn!(
              "mail outbound tick failed for tenant={}: {err}",
              tenant_id.get()
            );
            continue;
          }
        };
        if !outcome.claimed.is_empty() || !outcome.dead_letter_dsn_li.is_empty() {
          progressed = true;
        }
        for leased in outcome.claimed {
          let rcpt_li = match leased.record.rcpt_to_li() {
            Ok(li) if !li.is_empty() => li,
            Ok(_) | Err(_) => {
              let d = OutboundTaskDone {
                tenant_id,
                leased,
                raw_eml: Vec::new(),
                outcome: Err(SmtpError::InvalidAddr(String::from("bad outbox rcpt"))),
              };
              finalize_outbound_done(&bridge, &mut entry.sched, d).await;
              continue;
            }
          };
          let raw_eml = match select(
            &mut halt,
            pin!(plane.read_outbox_raw(tenant_id, leased.record.outbox_id)),
          )
          .await
          {
            Either::Left(()) => {
              abort_src.abort();
              return;
            }
            Either::Right(Ok(bytes)) => bytes,
            Either::Right(Err(err)) => {
              let d = OutboundTaskDone {
                tenant_id,
                leased,
                raw_eml: Vec::new(),
                outcome: Err(SmtpError::Spi(err.to_string())),
              };
              finalize_outbound_done(&bridge, &mut entry.sched, d).await;
              continue;
            }
          };
          let (s_dom, sender) = (
            sender_domain_for_outbox(&leased.record),
            leased.record.envelope_from.clone(),
          );
          let (c, dq, inf, w, tok) = (
            Rc::clone(&client),
            Rc::clone(&done_q),
            Rc::clone(&in_flight),
            Rc::clone(&wake),
            abort_tok.clone(),
          );
          in_flight.set(in_flight.get().saturating_add(1));
          spawn_local(async move {
            let res = select(
              tok.aborted(),
              c.send_mail(&sender, &s_dom, &rcpt_li, &raw_eml),
            )
            .await;
            if let Either::Right(outcome) = res {
              dq.borrow_mut().push_back(OutboundTaskDone {
                tenant_id,
                leased,
                raw_eml,
                outcome,
              });
            }
            inf.set(inf.get().saturating_sub(1));
            w.notify_one();
          });
        }
      }
    }
    if !done_q.borrow().is_empty() {
      continue;
    }
    if progressed {
      idle_bo.reset();
    }
    let mut tick = pin!(sleep(idle_bo.next_equal_jitter()));
    let mut wait_done = pin!(wake.notified());
    if matches!(
      select(&mut halt, select(&mut wait_done, &mut tick)).await,
      Either::Left(())
    ) {
      break;
    }
  }
  abort_src.abort();
}
