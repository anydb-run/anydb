//! Domain ownership/DNS verification pipeline (`EM1_08`).

use anydb_spi_kv::{KvStore, WriteCond};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_rel::RelTxn;
use anydb_spi_tenant::{EventInputRef, TriggerCtx, sys_table_id};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId, cname_slug};
use anydb_store::{KvRelEngine, KvRelTxn};
use byte_hex::encode_hex;
use hio_dns::dns_wire::normalize_name;
use hio_exec::join;
use mail_auth_core::{DmarcPolicy, select_dmarc_txt};
use serde::Serialize;

use crate::{
  config::VerifyConfig,
  error::{Error, Result},
  lookup::LookupSpi,
  mail_rel::{
    BIND_MODE_BOTH, BIND_MODE_RECV_ONLY, BIND_MODE_SEND_ONLY, MailVerifyCols, TRIGGER_KIND_BINDING,
    TRIGGER_KIND_MANUAL, TRIGGER_KIND_SCHEDULED, VERIFY_EXPIRED, VERIFY_PENDING, VerifyDomainCheck,
    claim_global_domain, read_cname_base_domain, read_domain, read_domain_check,
    write_domain_check,
  },
  probe::{
    DkimTargetReq, PreparedDkimTarget, check_spf, norm_host, prepare_dkim_target,
    verify_dkim_target,
  },
  queue::{
    GateEvalReq, GateOutcome, GateTransition, advance_gate_state, claim_manual_refresh_slot,
    followup_next_ms, sync_verify_queue_in_txn,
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
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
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

impl DomainEventPayload {
  /// Encodes the payload as compact JSON bytes for trigger delivery.
  pub fn encode_json(&self) -> Result<Vec<u8>> {
    sonic_rs::to_vec(self).map_err(|err| Error::Event(err.to_string()))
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
}

#[derive(Debug, Clone, Copy)]
struct VerifyRunOpts {
  req: VerifyReq,
  trigger_kind: u8,
  cold: bool,
}

#[derive(Default)]
struct SendDnsOutcome {
  dkim_s1_ok: bool,
  dkim_s2_ok: bool,
  dkim_ok: bool,
  rp_ok: bool,
  spf_ok: bool,
  spf_lookup_cnt: u8,
  dmarc_ok: bool,
  err_parts: Vec<String>,
}

async fn probe_send_dns<L: LookupSpi>(
  lookup: &L,
  domain_id: u64,
  domain_norm: &str,
  cname_base_norm: Option<&str>,
  s1_target: Option<&PreparedDkimTarget>,
  s2_target: Option<&PreparedDkimTarget>,
) -> SendDnsOutcome {
  let rp_host = format!("b.{domain_norm}");
  let dmarc_host = format!("_dmarc.{domain_norm}");
  let (
    ((s1_active, dkim_s1_ok), (s2_active, dkim_s2_ok)),
    (rp_found, ((spf_ok, spf_lookup_cnt), dmarc_txt_li)),
  ) = join(
    join(
      verify_dkim_target(lookup, s1_target),
      verify_dkim_target(lookup, s2_target),
    ),
    join(
      lookup.cname(&rp_host),
      join(
        check_spf(lookup, domain_norm, cname_base_norm),
        lookup.txt(&dmarc_host),
      ),
    ),
  )
  .await;

  let mut err_parts = Vec::new();
  let dkim_ok = (!s1_active || dkim_s1_ok) && (!s2_active || dkim_s2_ok);
  if !dkim_ok {
    err_parts.push(format!(
      "DKIM {domain_norm}: s1_ok={dkim_s1_ok} s2_ok={dkim_s2_ok}"
    ));
  }

  let slug = cname_slug(domain_id);
  // The customer publishes `b.<domain>` delegating to `<slug>.rp.<base>`.
  let rp_ok = match cname_base_norm {
    Some(base) => {
      let required = format!("{slug}.rp.{}", norm_host(base));
      let ok = rp_found
        .as_deref()
        .is_some_and(|target| norm_host(target) == required);
      if !ok {
        err_parts.push(format!(
          "CNAME {rp_host}: expected {required}, got {}",
          rp_found.as_deref().unwrap_or("missing")
        ));
      }
      ok
    }
    None => {
      let ok = rp_found
        .as_deref()
        .is_some_and(|target| normalize_name(target).is_ok_and(|norm| !norm.is_empty()));
      if !ok {
        err_parts.push(format!("CNAME {rp_host}: missing"));
      }
      ok
    }
  };

  if !spf_ok {
    err_parts.push(format!(
      "SPF {domain_norm}: invalid or lookups={spf_lookup_cnt}"
    ));
  }

  let dmarc_refs: Vec<&str> = dmarc_txt_li.iter().map(String::as_str).collect();
  let dmarc_ok = matches!(
    select_dmarc_txt(&dmarc_refs),
    Ok(Some(txt)) if DmarcPolicy::parse(txt).is_ok()
  );
  if !dmarc_ok {
    err_parts.push(format!("TXT {dmarc_host}: missing or invalid DMARC1"));
  }

  SendDnsOutcome {
    dkim_s1_ok,
    dkim_s2_ok,
    dkim_ok,
    rp_ok,
    spf_ok,
    spf_lookup_cnt,
    dmarc_ok,
    err_parts,
  }
}

/// Runs scheduled/patrol DNS verification (`TRIGGER_KIND_SCHEDULED`) for a domain.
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
  verify_domain_inner(
    rel,
    cols,
    lookup,
    emitter,
    cfg,
    VerifyRunOpts {
      req,
      trigger_kind: TRIGGER_KIND_SCHEDULED,
      cold: false,
    },
  )
  .await
}

/// Runs initial-binding fast-window DNS verification (`TRIGGER_KIND_BINDING`).
pub async fn verify_domain_binding<S, L, E>(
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
  verify_domain_inner(
    rel,
    cols,
    lookup,
    emitter,
    cfg,
    VerifyRunOpts {
      req,
      trigger_kind: TRIGGER_KIND_BINDING,
      cold: false,
    },
  )
  .await
}

/// Runs periodic verification for a cold domain (`cold_recheck_ms`, 24h +/-10% jitter).
pub async fn verify_domain_cold<S, L, E>(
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
  verify_domain_inner(
    rel,
    cols,
    lookup,
    emitter,
    cfg,
    VerifyRunOpts {
      req,
      trigger_kind: TRIGGER_KIND_SCHEDULED,
      cold: true,
    },
  )
  .await
}

/// Executes user-triggered manual refresh with 60s cooldown, hourly quotas, outside-txn probe,
/// `VERIFY_EXPIRED` revival, and automatic `+5m -> +15m -> +30m` follow-up scheduling.
pub async fn manual_refresh_domain<S, L, E>(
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
  claim_manual_refresh_slot(rel, cols, req.tenant_id, req.domain_id, cfg, req.now_ms).await?;
  verify_domain_inner(
    rel,
    cols,
    lookup,
    emitter,
    cfg,
    VerifyRunOpts {
      req,
      trigger_kind: TRIGGER_KIND_MANUAL,
      cold: false,
    },
  )
  .await
}

async fn verify_domain_inner<S, L, E>(
  rel: &KvRelEngine<S>,
  cols: &MailVerifyCols,
  lookup: &L,
  emitter: &E,
  cfg: &VerifyConfig,
  opts: VerifyRunOpts,
) -> Result<VerifyReport>
where
  S: KvStore + Clone,
  L: LookupSpi,
  E: EventEmitSpi,
{
  let req = opts.req;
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
  let check_recv = matches!(domain.bind_mode, BIND_MODE_RECV_ONLY | BIND_MODE_BOTH);
  let check_send = matches!(domain.bind_mode, BIND_MODE_SEND_ONLY | BIND_MODE_BOTH);
  if !check_recv && !check_send {
    let _ = read_txn.rollback().await;
    return Err(Error::Config("invalid mail_domain bind_mode"));
  }
  let cname_base_norm = if domain.cname_base_id == 0 {
    None
  } else {
    let base_domain = read_cname_base_domain(
      rel,
      &read_txn,
      &cols.cname_base,
      req.tenant_id,
      domain.cname_base_id,
    )
    .await?;
    let Some(base_domain) = base_domain else {
      let _ = read_txn.rollback().await;
      return Err(Error::Config("missing delegated mail_cname_base"));
    };
    Some(base_domain)
  };
  let (s1_target, s2_target) = if check_send {
    let s1 = prepare_dkim_target(
      &read_txn,
      cols,
      &cfg.dkim_keyring,
      DkimTargetReq {
        req,
        domain_norm: &domain.domain_norm,
        cname_base_norm: cname_base_norm.as_deref(),
        slot: 0,
      },
    )
    .await?;
    let s2 = prepare_dkim_target(
      &read_txn,
      cols,
      &cfg.dkim_keyring,
      DkimTargetReq {
        req,
        domain_norm: &domain.domain_norm,
        cname_base_norm: cname_base_norm.as_deref(),
        slot: 1,
      },
    )
    .await?;
    (s1, s2)
  } else {
    (None, None)
  };
  read_txn.rollback().await?;

  // Stage 2: run all independent external DNS lookups concurrently with zero active KV transactions.
  lookup.clear_transient_err();
  let mut err_parts: Vec<String> = Vec::new();
  let expected_token = encode_hex(&domain.verify_token);
  let verify_host = format!("_anydb-verify.{}", domain.domain_norm);
  let prefixed_token = format!("anydb-v1={expected_token}");
  let send_fut = async {
    if check_send {
      probe_send_dns(
        lookup,
        req.domain_id,
        &domain.domain_norm,
        cname_base_norm.as_deref(),
        s1_target.as_ref(),
        s2_target.as_ref(),
      )
      .await
    } else {
      SendDnsOutcome::default()
    }
  };
  let (verify_txt_li, (send_res, mx_exchange_li)) = join(
    lookup.txt(&verify_host),
    join(send_fut, async {
      if check_recv {
        lookup.mx(&domain.domain_norm).await
      } else {
        Vec::new()
      }
    }),
  )
  .await;

  let mut ownership_ok = verify_txt_li.iter().any(|txt| {
    let value = txt.trim();
    value.eq_ignore_ascii_case(&expected_token) || value.eq_ignore_ascii_case(&prefixed_token)
  });
  if !ownership_ok {
    let actual = verify_txt_li.first().map_or("missing", String::as_str);
    err_parts.push(format!(
      "TXT {verify_host}: expected {expected_token}, got {actual}"
    ));
  }

  err_parts.extend(send_res.err_parts);
  let send_checks_ok = send_res.dkim_ok && send_res.rp_ok && send_res.spf_ok && send_res.dmarc_ok;

  let mx_ok = if check_recv {
    match cname_base_norm.as_deref() {
      Some(base) => {
        let required = format!("mx.{}", norm_host(base));
        let hit = mx_exchange_li
          .iter()
          .any(|exchange| norm_host(exchange) == required);
        if !hit {
          err_parts.push(format!(
            "MX {}: expected {required}, got {:?}",
            domain.domain_norm, mx_exchange_li
          ));
        }
        hit
      }
      None => {
        if mx_exchange_li.is_empty() {
          err_parts.push(format!("MX {}: missing", domain.domain_norm));
        }
        !mx_exchange_li.is_empty()
      }
    }
  } else {
    false
  };

  let transient_err = lookup.take_transient_err();

  let mut code = 0u16;
  if !ownership_ok {
    code |= DIAG_OWNERSHIP;
  }
  if check_send {
    if !send_res.dkim_ok {
      code |= DIAG_DKIM;
    }
    if !send_res.rp_ok {
      code |= DIAG_RP;
    }
    if !send_res.spf_ok {
      code |= DIAG_SPF;
    }
    if !send_res.dmarc_ok {
      code |= DIAG_DMARC;
    }
  }
  if check_recv && !mx_ok {
    code |= DIAG_MX;
  }

  // Stage 3: short write transaction claims global domain, persists dual-gate state,
  // updates the 16-bucket due queue atomically, and stages transition events.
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
      recv_verify_state: VERIFY_PENDING,
      send_verify_state: VERIFY_PENDING,
      pending_since_ms: req.now_ms,
      last_trigger_kind: opts.trigger_kind,
      ..VerifyDomainCheck::default()
    });

  let recv_passed = ownership_ok && mx_ok;
  let send_passed = ownership_ok && send_checks_ok;
  let all_passed = (!check_recv || recv_passed) && (!check_send || send_passed);

  // Manual refresh window/counters are reserved atomically in `claim_manual_refresh_slot`.
  let (manual_window_start_ms, manual_refresh_cnt, last_manual_refresh_ms) = (
    prev.manual_window_start_ms,
    prev.manual_refresh_cnt,
    prev.last_manual_refresh_ms,
  );

  let mut next_check = if transient_err && !all_passed {
    let (soft_followup_rem, soft_trigger_kind, soft_next_ms) =
      if opts.trigger_kind == TRIGGER_KIND_MANUAL {
        followup_next_ms(&prev, opts.trigger_kind, cfg, req.now_ms).unwrap_or((
          prev.followup_remaining,
          opts.trigger_kind,
          req.now_ms.saturating_add(cfg.soft_retry_ms),
        ))
      } else {
        (
          prev.followup_remaining,
          opts.trigger_kind,
          req.now_ms.saturating_add(cfg.soft_retry_ms),
        )
      };
    let mut kept = prev.clone();
    kept.next_check_ms = soft_next_ms;
    kept.last_check_code = code;
    kept.last_check_ms = req.now_ms;
    kept.manual_window_start_ms = manual_window_start_ms;
    kept.manual_refresh_cnt = manual_refresh_cnt;
    kept.last_manual_refresh_ms = last_manual_refresh_ms;
    kept.followup_remaining = soft_followup_rem;
    kept.last_trigger_kind = soft_trigger_kind;
    kept.last_err_detail =
      "transient DNS failure (timeout/SERVFAIL/REFUSED); retrying in 5m".to_owned();
    kept.lease_owner = 0;
    kept.lease_until_ms = 0;
    write_domain_check(&mut txn, &cols.domain_check, req.tenant_id, &kept).await?;
    sync_verify_queue_in_txn(
      &mut txn,
      cols.queue.as_ref(),
      prev.next_check_ms,
      kept.next_check_ms,
      req.tenant_id,
      req.domain_id,
    )
    .await?;
    txn.commit().await?;
    return Ok(VerifyReport {
      check: kept,
      event_kind: None,
    });
  } else {
    VerifyDomainCheck {
      domain_id: req.domain_id,
      tenant_id: req.tenant_id.get(),
      ..prev.clone()
    }
  };

  if ownership_ok {
    let claimed =
      claim_global_domain(&mut txn, req.tenant_id, req.domain_id, &domain.domain_norm).await?;
    if !claimed {
      ownership_ok = false;
      code |= DIAG_OWNERSHIP;
      err_parts.push(format!(
        "TXT {verify_host}: global domain {} owned by another tenant",
        domain.domain_norm
      ));
    }
  }

  let recv_out = if check_recv {
    advance_gate_state(
      &prev,
      cfg,
      GateEvalReq {
        is_recv: true,
        gate_passed: ownership_ok && mx_ok,
        cold: opts.cold,
        trigger_kind: opts.trigger_kind,
        now_ms: req.now_ms,
      },
    )
  } else {
    GateOutcome::disabled()
  };

  let send_out = if check_send {
    advance_gate_state(
      &prev,
      cfg,
      GateEvalReq {
        is_recv: false,
        gate_passed: ownership_ok && send_checks_ok,
        cold: opts.cold,
        trigger_kind: opts.trigger_kind,
        now_ms: req.now_ms,
      },
    )
  } else {
    GateOutcome::disabled()
  };

  let base_next_ms = recv_out.next_check_ms.min(send_out.next_check_ms);
  let any_expired = (check_recv && recv_out.state == VERIFY_EXPIRED)
    || (check_send && send_out.state == VERIFY_EXPIRED);
  let final_all_ok =
    (!check_recv || (ownership_ok && mx_ok)) && (!check_send || (ownership_ok && send_checks_ok));

  let (followup_remaining, last_trigger_kind, next_check_ms) = if final_all_ok {
    (0, opts.trigger_kind, base_next_ms)
  } else if any_expired {
    (0, opts.trigger_kind, 0)
  } else if let Some((rem, trig, fup_due)) =
    followup_next_ms(&prev, opts.trigger_kind, cfg, req.now_ms)
  {
    (rem, trig, if rem > 0 { fup_due } else { base_next_ms })
  } else {
    (0, opts.trigger_kind, base_next_ms)
  };

  let (event_kind, grace_until_ms) = if send_out.transition == GateTransition::Suspended {
    (Some("send_suspended"), send_out.grace_until_ms)
  } else if recv_out.transition == GateTransition::Suspended {
    (Some("recv_suspended"), recv_out.grace_until_ms)
  } else if send_out.transition == GateTransition::Degraded {
    (Some("dns_degraded"), send_out.grace_until_ms)
  } else if recv_out.transition == GateTransition::Degraded {
    (Some("dns_degraded"), recv_out.grace_until_ms)
  } else if send_out.transition == GateTransition::Recovered
    || recv_out.transition == GateTransition::Recovered
  {
    (Some("dns_recovered"), 0)
  } else {
    (None, 0)
  };

  let revived_pending = (prev.recv_verify_state == VERIFY_EXPIRED
    || prev.send_verify_state == VERIFY_EXPIRED)
    && opts.trigger_kind == TRIGGER_KIND_MANUAL;
  let pending_since_ms = if prev.pending_since_ms == 0 || revived_pending {
    req.now_ms
  } else {
    prev.pending_since_ms
  };
  let last_err_detail = if final_all_ok {
    String::new()
  } else {
    err_parts.join("; ")
  };

  next_check.recv_verify_state = recv_out.state;
  next_check.recv_gate_ok = recv_out.gate_ok;
  next_check.recv_fail_cnt = recv_out.fail_cnt;
  next_check.recv_grace_until_ms = recv_out.grace_until_ms;
  next_check.send_verify_state = send_out.state;
  next_check.send_gate_ok = send_out.gate_ok;
  next_check.send_fail_cnt = send_out.fail_cnt;
  next_check.send_grace_until_ms = send_out.grace_until_ms;
  next_check.ownership_ok = ownership_ok;
  next_check.dkim_s1_ok = send_res.dkim_s1_ok;
  next_check.dkim_s2_ok = send_res.dkim_s2_ok;
  next_check.rp_ok = send_res.rp_ok;
  next_check.spf_ok = send_res.spf_ok;
  next_check.dmarc_ok = send_res.dmarc_ok;
  next_check.mx_ok = mx_ok;
  next_check.spf_lookup_cnt = send_res.spf_lookup_cnt;
  next_check.next_check_ms = next_check_ms;
  next_check.last_check_code = code;
  next_check.last_check_ms = req.now_ms;
  next_check.manual_window_start_ms = manual_window_start_ms;
  next_check.manual_refresh_cnt = manual_refresh_cnt;
  next_check.last_manual_refresh_ms = last_manual_refresh_ms;
  next_check.followup_remaining = followup_remaining;
  next_check.pending_since_ms = pending_since_ms;
  next_check.last_trigger_kind = last_trigger_kind;
  next_check.last_err_detail = last_err_detail;
  next_check.lease_owner = 0;
  next_check.lease_until_ms = 0;

  write_domain_check(&mut txn, &cols.domain_check, req.tenant_id, &next_check).await?;
  sync_verify_queue_in_txn(
    &mut txn,
    cols.queue.as_ref(),
    prev.next_check_ms,
    next_check_ms,
    req.tenant_id,
    req.domain_id,
  )
  .await?;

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
    .encode_json()?;
    let source_path = format!("sys/mail/{}", domain.domain_norm);
    let input = EventInputRef {
      engine_id: EngineId::MAIL,
      source_path: &source_path,
      event_kind: kind,
      payload: &payload,
    };
    let stage_req = EventStageReq {
      origin_tenant_id: req.tenant_id,
      occurred_ms: req.now_ms,
      occurrence_id: req.domain_id,
      input,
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
