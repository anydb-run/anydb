//! Production outbound outbox scheduling, bounce feedback, and automatic DSN closure (`ML25`).

use core::{net::IpAddr, slice::from_ref};

use anydb_mail_core::{Error as MailCoreErr, OUTBOX_DELIVERED, OUTBOX_FAILED, OutboxRecord};
use anydb_mail_route::{
  AttemptOutcome, AttemptReport, BounceAction, BounceClass, BounceVerdict, LeasedOutbox,
  MailOutboxScheduler, SourceOutcomeAction, classify_bounce,
};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::{ObjErr, ObjStore};
use anydb_spi_proto::EventEmitSpi;
use anydb_spi_type::TenantId;
#[cfg(feature = "send")]
use hio_smtp::{RcptSendResult, SendOutcome};
use smtp_codec::split_mailbox_norm;

use crate::{
  MailServer, OutboxFailNotice,
  authcheck::InboundAuthSpi,
  dsn::DsnOutcome,
  error::{Error, Result},
  forward::MailUsageEmitReq,
  outbound::SrcIpBounceReq,
  usage::{MailUsagePoint, MailUsageSink},
};

#[cfg(feature = "send")]
struct PermFailItem {
  rcpt: String,
  mx_host: String,
  src_ip: Option<IpAddr>,
  code: u16,
  msg: String,
}

#[cfg(feature = "send")]
struct TempFailItem {
  mx_host: String,
  src_ip: Option<IpAddr>,
  code: u16,
  msg: String,
}

#[cfg(feature = "send")]
struct OkItem {
  mx_host: String,
  src_ip: Option<IpAddr>,
  code: u16,
}

#[cfg(feature = "send")]
struct PermFailBatch<'a> {
  base_outbox: &'a OutboxRecord,
  orig_headers: Option<&'a [u8]>,
  perm_li: &'a [PermFailItem],
  mark_message_bounced: bool,
  only_permanent_bounce: bool,
}

/// Request arguments for folding per-recipient SMTP send results onto a leased outbox (`ML25`).
#[cfg(feature = "send")]
#[derive(Debug, Clone)]
pub struct OutboxSendResultsReq<'a> {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Leased outbox task and CAS fence token.
  pub leased: &'a LeasedOutbox,
  /// Per-recipient delivery results returned by `hio_smtp::SmtpClient`.
  pub results: &'a [RcptSendResult],
  /// Optional original message headers attached to emitted DSNs.
  pub orig_headers: Option<&'a [u8]>,
  /// Event timestamp in milliseconds.
  pub now_ms: u64,
}

const MAX_ORIG_HEADER_SNIPPET_BYTE: usize = 8 * 1024;

/// Result of one outbound scheduler tick including any DSNs emitted for dead-lettered tasks.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct OutboxTickOutcome {
  /// Outbox tasks leased with fresh CAS fence tokens ready for delivery.
  pub claimed: Vec<LeasedOutbox>,
  /// Bounce/DSN outcomes automatically generated for exhausted tasks moved to `OUTBOX_FAILED`.
  pub dead_letter_dsn_li: Vec<DsnOutcome>,
}

/// Request arguments for completing one leased outbound delivery attempt (`ML25`).
#[derive(Debug, Clone)]
pub struct OutboxAttemptCompleteReq<'a> {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Leased outbox snapshot and fence token acquired from [`MailServer::tick_outbox_and_bounce`].
  pub leased: &'a LeasedOutbox,
  /// Attempt delivery outcome (`Delivered`, `Retryable`, or `Permanent`).
  pub outcome: AttemptOutcome,
  /// SMTP numeric status code when received (`250`, `421`, `550`, etc.).
  pub smtp_code: Option<u16>,
  /// Optional RFC 3463 enhanced status code (`"5.1.1"`, `"5.7.25"`, etc.).
  pub enhanced_code: Option<&'a str>,
  /// Diagnostic reply string from remote MTA or local transport.
  pub diagnostic: &'a str,
  /// Internal numeric error code (`0` on success).
  pub err_code: u16,
  /// Dialed remote MX hostname when resolved.
  pub mx_host: Option<&'a str>,
  /// Local source IP used for this delivery attempt.
  pub src_ip: Option<IpAddr>,
  /// Optional original message headers attached to any emitted RFC 3464 DSN.
  pub orig_headers: Option<&'a [u8]>,
  /// Current event timestamp in milliseconds.
  pub now_ms: u64,
}

/// Combined outcome of outbox completion, IPv6 source feedback, and optional terminal DSN emission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxDispatchOutcome {
  /// Updated outbox record after fenced CAS completion.
  pub outbox: OutboxRecord,
  /// Structured bounce classification when the attempt did not succeed.
  pub bounce: Option<BounceVerdict>,
  /// IPv6 lease health action applied via [`crate::MailSourcePicker`], when `src_ip` matched a cached pick.
  pub source_action: Option<SourceOutcomeAction>,
  /// RFC 3464 DSN & suppression outcome triggered when `outbox.state == OUTBOX_FAILED`.
  pub dsn: Option<DsnOutcome>,
}

fn header_snippet(raw: &[u8]) -> Option<&[u8]> {
  if raw.is_empty() {
    return None;
  }
  let end = raw
    .windows(4)
    .position(|w| w == b"\r\n\r\n")
    .map(|pos| pos + 2)
    .or_else(|| raw.windows(2).position(|w| w == b"\n\n").map(|pos| pos + 1))
    .unwrap_or_else(|| raw.len().min(MAX_ORIG_HEADER_SNIPPET_BYTE));
  Some(&raw[..end.min(MAX_ORIG_HEADER_SNIPPET_BYTE)])
}

#[cfg(feature = "send")]
fn merge_source_action(
  current: Option<SourceOutcomeAction>,
  next: Option<SourceOutcomeAction>,
) -> Option<SourceOutcomeAction> {
  match (current, next) {
    (Some(SourceOutcomeAction::Retired), _) | (_, Some(SourceOutcomeAction::Retired)) => {
      Some(SourceOutcomeAction::Retired)
    }
    (Some(SourceOutcomeAction::EnteredCooldown), _)
    | (_, Some(SourceOutcomeAction::EnteredCooldown)) => Some(SourceOutcomeAction::EnteredCooldown),
    (Some(act), _) | (None, Some(act)) => Some(act),
    (None, None) => None,
  }
}

#[cfg(feature = "send")]
fn merge_dsn_outcome(acc: &mut Option<DsnOutcome>, next: DsnOutcome) {
  match acc {
    None => *acc = Some(next),
    Some(cur) => {
      cur.suppressed_cnt += next.suppressed_cnt;
      if next.bounce_class == BounceClass::InvalidRecipient {
        cur.bounce_class = BounceClass::InvalidRecipient;
      }
      if cur.dsn_raw.is_none() {
        cur.dsn_raw = next.dsn_raw;
      }
      if cur.local_message_id.is_none() {
        cur.local_message_id = next.local_message_id;
      }
      if cur.dsn_outbox_id.is_none() {
        cur.dsn_outbox_id = next.dsn_outbox_id;
      }
    }
  }
}

impl<S, O, E, V, U, W> MailServer<S, O, E, V, U, W>
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
  V: InboundAuthSpi,
  U: MailUsageSink,
  W: crate::InboundWorkerSpi,
{
  async fn load_raw_outbox_opt(
    &self,
    tenant_id: TenantId,
    outbox_id: u64,
  ) -> Result<Option<Vec<u8>>> {
    match self.plane.read_outbox_raw(tenant_id, outbox_id).await {
      Ok(bytes) => Ok(Some(bytes)),
      Err(MailCoreErr::NotFound | MailCoreErr::Obj(ObjErr::NotFound)) => Ok(None),
      Err(err) => Err(err.into()),
    }
  }
  async fn resolve_outbox_sender_domain(
    &self,
    tenant_id: TenantId,
    outbox: &OutboxRecord,
  ) -> Result<Option<String>> {
    let trimmed = outbox
      .envelope_from
      .trim()
      .trim_start_matches('<')
      .trim_end_matches('>');
    if !trimmed.is_empty()
      && let Some((_, dom)) = split_mailbox_norm(trimmed)
    {
      return Ok(Some(dom));
    }
    Ok(
      self
        .plane
        .get_domain(tenant_id, outbox.domain_id)
        .await?
        .map(|dom| dom.domain_norm),
    )
  }

  /// Polls due outbox leases for `tenant_id` and automatically processes any exhausted tasks moved to
  /// `OUTBOX_FAILED` through [`MailServer::handle_outbox_failure`].
  pub async fn tick_outbox_and_bounce(
    &self,
    scheduler: &mut MailOutboxScheduler,
    tenant_id: TenantId,
    now_ms: u64,
  ) -> Result<OutboxTickOutcome> {
    let batch = scheduler
      .tick_fenced_batch(&self.plane, tenant_id, now_ms)
      .await?;
    let mut dead_letter_dsn_li = Vec::with_capacity(batch.dead_lettered.len());
    for dead in &batch.dead_lettered {
      let raw_opt = self.load_raw_outbox_opt(tenant_id, dead.outbox_id).await?;
      let orig_headers = raw_opt.as_deref().and_then(header_snippet);
      let diag = format!(
        "delivery attempts exhausted (smtp {:?}, err {})",
        dead.last_smtp_code, dead.last_err_code
      );
      let dsn = self
        .handle_outbox_failure(&OutboxFailNotice {
          tenant_id,
          outbox: dead,
          smtp_code: dead.last_smtp_code,
          enhanced_code: None,
          diagnostic: &diag,
          orig_headers,
          now_ms,
        })
        .await?;
      let size_byte = dead.raw_blob_ref().map_or(0, |b| b.size_byte);
      self
        .emit_usage(MailUsageEmitReq {
          tenant_id,
          domain_id: dead.domain_id,
          account_id: dead.account_id,
          quota_group_id: 0,
          point: MailUsagePoint::OutboundBounce,
          msg_cnt: 1,
          byte_len: size_byte,
          now_ms,
        })
        .await;
      dead_letter_dsn_li.push(dsn);
    }
    Ok(OutboxTickOutcome {
      claimed: batch.claimed,
      dead_letter_dsn_li,
    })
  }

  /// Completes one fenced delivery attempt, feeding bounce verdicts into [`crate::MailSourcePicker`],
  /// updating [`MailOutboxScheduler`], and triggering [`MailServer::handle_outbox_failure`] on
  /// terminal `OUTBOX_FAILED`.
  pub async fn complete_outbox_attempt(
    &self,
    scheduler: &mut MailOutboxScheduler,
    req: &OutboxAttemptCompleteReq<'_>,
  ) -> Result<OutboxDispatchOutcome> {
    let source_action = if !matches!(req.outcome, AttemptOutcome::Delivered)
      && let Some(src_ip) = req.src_ip
      && let Some(sender_dom) = self
        .resolve_outbox_sender_domain(req.tenant_id, &req.leased.record)
        .await?
    {
      self
        .picker
        .report_bounce_for_src_ip(&SrcIpBounceReq {
          sender_domain: &sender_dom,
          src_ip,
          smtp_code: req.smtp_code,
          enhanced_code: req.enhanced_code,
          diagnostic: req.diagnostic,
          now_ms: req.now_ms,
        })
        .await?
    } else {
      None
    };

    let diag_owned;
    let diag_for_sched = if let Some(enh) = req.enhanced_code
      && !req.diagnostic.contains(enh)
    {
      diag_owned = format!("{enh} {}", req.diagnostic);
      diag_owned.as_str()
    } else {
      req.diagnostic
    };

    let mut report = AttemptReport {
      outbox_id: req.leased.record.outbox_id,
      outcome: req.outcome,
      host_id: req.leased.record.lease_owner_host_id,
      fence_token: req.leased.fence_token,
      smtp_code: req.smtp_code,
      err_code: req.err_code,
      now_ms: req.now_ms,
      mx_host: None,
      src_ip: req.src_ip,
    };
    if let Some(mx_host) = req.mx_host {
      report = report.with_mx_host(mx_host);
    }

    let complete = scheduler
      .complete_attempt_with_diag(&self.plane, req.tenant_id, &report, diag_for_sched)
      .await?;

    let dsn = if complete.record.state == OUTBOX_FAILED {
      let raw_opt = if req.orig_headers.is_none() {
        self
          .load_raw_outbox_opt(req.tenant_id, complete.record.outbox_id)
          .await?
      } else {
        None
      };
      let orig_headers = req
        .orig_headers
        .or_else(|| raw_opt.as_deref().and_then(header_snippet));
      let outcome_dsn = self
        .handle_outbox_failure(&OutboxFailNotice {
          tenant_id: req.tenant_id,
          outbox: &complete.record,
          smtp_code: req.smtp_code,
          enhanced_code: req.enhanced_code,
          diagnostic: req.diagnostic,
          orig_headers,
          now_ms: req.now_ms,
        })
        .await?;
      let size_byte = complete.record.raw_blob_ref().map_or(0, |b| b.size_byte);
      self
        .emit_usage(MailUsageEmitReq {
          tenant_id: req.tenant_id,
          domain_id: complete.record.domain_id,
          account_id: complete.record.account_id,
          quota_group_id: 0,
          point: MailUsagePoint::OutboundBounce,
          msg_cnt: 1,
          byte_len: size_byte,
          now_ms: req.now_ms,
        })
        .await;
      Some(outcome_dsn)
    } else {
      if matches!(req.outcome, AttemptOutcome::Delivered)
        && complete.record.state == OUTBOX_DELIVERED
      {
        let size_byte = complete.record.raw_blob_ref().map_or(0, |b| b.size_byte);
        self
          .emit_usage(MailUsageEmitReq {
            tenant_id: req.tenant_id,
            domain_id: complete.record.domain_id,
            account_id: complete.record.account_id,
            quota_group_id: 0,
            point: MailUsagePoint::OutboundSuccess,
            msg_cnt: 1,
            byte_len: size_byte,
            now_ms: req.now_ms,
          })
          .await;
      }
      None
    };

    Ok(OutboxDispatchOutcome {
      outbox: complete.record,
      bounce: complete.bounce,
      source_action,
      dsn,
    })
  }

  #[cfg(feature = "send")]
  async fn report_perm_fail_src_ips(
    &self,
    req: &OutboxSendResultsReq<'_>,
    perm_li: &[PermFailItem],
  ) -> Result<Option<SourceOutcomeAction>> {
    if !perm_li.iter().any(|item| item.src_ip.is_some()) {
      return Ok(None);
    }
    let Some(sender_dom) = self
      .resolve_outbox_sender_domain(req.tenant_id, &req.leased.record)
      .await?
    else {
      return Ok(None);
    };
    let mut merged = None;
    for item in perm_li {
      if let Some(ip) = item.src_ip {
        let act = self
          .picker
          .report_bounce_for_src_ip(&SrcIpBounceReq {
            sender_domain: &sender_dom,
            src_ip: ip,
            smtp_code: Some(item.code),
            enhanced_code: None,
            diagnostic: &item.msg,
            now_ms: req.now_ms,
          })
          .await?;
        merged = merge_source_action(merged, act);
      }
    }
    Ok(merged)
  }

  #[cfg(feature = "send")]
  async fn process_perm_fail_items(
    &self,
    req: &OutboxSendResultsReq<'_>,
    batch: PermFailBatch<'_>,
  ) -> Result<(Option<DsnOutcome>, usize)> {
    let mut dsn_acc: Option<DsnOutcome> = None;
    let mut bounce_cnt = 0usize;
    let mut marked_msg = false;

    for item in batch.perm_li {
      let verdict = classify_bounce(Some(item.code), None, &item.msg);
      let is_perm_bounce = matches!(verdict.action, BounceAction::PermanentBounce);
      if batch.only_permanent_bounce && !is_perm_bounce {
        continue;
      }

      let mut scoped_outbox = batch.base_outbox.clone();
      scoped_outbox.rcpt_to_raw = icode::encode(from_ref(&item.rcpt));
      scoped_outbox.last_mx_host = item.mx_host.clone();
      let mark_now = batch.mark_message_bounced && !marked_msg;
      let outcome = self
        .handle_outbox_failure_scoped(
          &OutboxFailNotice {
            tenant_id: req.tenant_id,
            outbox: &scoped_outbox,
            smtp_code: Some(item.code),
            enhanced_code: None,
            diagnostic: &item.msg,
            orig_headers: batch.orig_headers,
            now_ms: req.now_ms,
          },
          mark_now,
        )
        .await?;
      if mark_now {
        marked_msg = true;
      }
      merge_dsn_outcome(&mut dsn_acc, outcome);
      if is_perm_bounce || batch.base_outbox.state == OUTBOX_FAILED {
        bounce_cnt += 1;
      }
    }

    Ok((dsn_acc, bounce_cnt))
  }

  #[cfg(feature = "send")]
  async fn emit_outbound_bounce_usage(
    &self,
    tenant_id: TenantId,
    outbox: &OutboxRecord,
    bounce_cnt: usize,
    now_ms: u64,
  ) {
    let size_byte = outbox.raw_blob_ref().map_or(0, |b| b.size_byte);
    for _ in 0..bounce_cnt {
      self
        .emit_usage(MailUsageEmitReq {
          tenant_id,
          domain_id: outbox.domain_id,
          account_id: outbox.account_id,
          quota_group_id: 0,
          point: MailUsagePoint::OutboundBounce,
          msg_cnt: 1,
          byte_len: size_byte,
          now_ms,
        })
        .await;
    }
  }

  /// Aggregates per-recipient [`RcptSendResult`] outcomes returned by `hio_smtp::SmtpClient`
  /// and executes [`Self::complete_outbox_attempt`] (including source cooldown/retire and DSN emission).
  #[cfg(feature = "send")]
  pub async fn complete_outbox_send_results(
    &self,
    scheduler: &mut MailOutboxScheduler,
    req: &OutboxSendResultsReq<'_>,
  ) -> Result<OutboxDispatchOutcome> {
    if req.results.is_empty() {
      return Err(Error::Config("empty outbox send results"));
    }
    let mut delivered_cnt = 0usize;
    let mut perm_li: Vec<PermFailItem> = Vec::new();
    let mut first_temp: Option<TempFailItem> = None;
    let mut first_ok: Option<OkItem> = None;

    for res in req.results {
      match &res.outcome {
        SendOutcome::Delivered {
          mx_host,
          src_ip,
          code,
          ..
        } => {
          delivered_cnt += 1;
          if first_ok.is_none() {
            first_ok = Some(OkItem {
              mx_host: mx_host.clone(),
              src_ip: *src_ip,
              code: *code,
            });
          }
        }
        SendOutcome::PermFail {
          mx_host,
          src_ip,
          code,
          msg,
        } => {
          perm_li.push(PermFailItem {
            rcpt: res.rcpt.clone(),
            mx_host: mx_host.clone(),
            src_ip: *src_ip,
            code: *code,
            msg: msg.clone(),
          });
        }
        SendOutcome::TempFail {
          mx_host,
          src_ip,
          code,
          msg,
          ..
        } => {
          if first_temp.is_none() {
            first_temp = Some(TempFailItem {
              mx_host: mx_host.clone(),
              src_ip: *src_ip,
              code: *code,
              msg: msg.clone(),
            });
          }
        }
      }
    }

    if delivered_cnt == 0 && first_temp.is_none() && !perm_li.is_empty() {
      let source_action = self.report_perm_fail_src_ips(req, &perm_li).await?;
      let sched_item = perm_li
        .iter()
        .find(|item| {
          !matches!(
            classify_bounce(Some(item.code), None, &item.msg).action,
            BounceAction::PermanentBounce
          )
        })
        .unwrap_or(&perm_li[0]);
      let mut report = AttemptReport {
        outbox_id: req.leased.record.outbox_id,
        outcome: AttemptOutcome::Permanent,
        host_id: req.leased.record.lease_owner_host_id,
        fence_token: req.leased.fence_token,
        smtp_code: Some(sched_item.code),
        err_code: sched_item.code,
        now_ms: req.now_ms,
        mx_host: None,
        src_ip: sched_item.src_ip,
      };
      if !sched_item.mx_host.is_empty() {
        report = report.with_mx_host(&sched_item.mx_host);
      }
      let complete = scheduler
        .complete_attempt_with_diag(&self.plane, req.tenant_id, &report, &sched_item.msg)
        .await?;

      let (dsn, bounce_cnt) = if complete.record.state == OUTBOX_FAILED {
        let raw_opt = if req.orig_headers.is_none() {
          self
            .load_raw_outbox_opt(req.tenant_id, complete.record.outbox_id)
            .await?
        } else {
          None
        };
        let orig_headers = req
          .orig_headers
          .or_else(|| raw_opt.as_deref().and_then(header_snippet));
        self
          .process_perm_fail_items(
            req,
            PermFailBatch {
              base_outbox: &complete.record,
              orig_headers,
              perm_li: &perm_li,
              mark_message_bounced: true,
              only_permanent_bounce: false,
            },
          )
          .await?
      } else {
        self
          .process_perm_fail_items(
            req,
            PermFailBatch {
              base_outbox: &complete.record,
              orig_headers: req.orig_headers,
              perm_li: &perm_li,
              mark_message_bounced: false,
              only_permanent_bounce: true,
            },
          )
          .await?
      };
      self
        .emit_outbound_bounce_usage(req.tenant_id, &complete.record, bounce_cnt, req.now_ms)
        .await;
      return Ok(OutboxDispatchOutcome {
        outbox: complete.record,
        bounce: complete.bounce,
        source_action,
        dsn,
      });
    }

    // For partial permanent failures where other recipients succeeded or will retry,
    // classify each permanently failed recipient independently for suppression,
    // forwarding circuit-breaker state, RFC 3464 DSN emission, and usage metering.
    let (partial_dsn, bounce_cnt) = if !perm_li.is_empty() {
      let _ = self.report_perm_fail_src_ips(req, &perm_li).await?;
      self
        .process_perm_fail_items(
          req,
          PermFailBatch {
            base_outbox: &req.leased.record,
            orig_headers: req.orig_headers,
            perm_li: &perm_li,
            mark_message_bounced: false,
            only_permanent_bounce: false,
          },
        )
        .await?
    } else {
      (None, 0)
    };

    if let Some(tmp) = first_temp {
      let mut out = self
        .complete_outbox_attempt(
          scheduler,
          &OutboxAttemptCompleteReq {
            tenant_id: req.tenant_id,
            leased: req.leased,
            outcome: AttemptOutcome::Retryable,
            smtp_code: Some(tmp.code),
            enhanced_code: None,
            diagnostic: &tmp.msg,
            err_code: tmp.code,
            mx_host: (!tmp.mx_host.is_empty()).then_some(tmp.mx_host.as_str()),
            src_ip: tmp.src_ip,
            orig_headers: req.orig_headers,
            now_ms: req.now_ms,
          },
        )
        .await?;
      if bounce_cnt > 0 && out.outbox.state != OUTBOX_FAILED {
        self
          .emit_outbound_bounce_usage(req.tenant_id, &out.outbox, bounce_cnt, req.now_ms)
          .await;
      }
      if out.dsn.is_none() {
        out.dsn = partial_dsn;
      }
      return Ok(out);
    }

    let Some(ok) = first_ok else {
      return Err(Error::Config("missing delivered recipient outcome"));
    };
    let mut out = self
      .complete_outbox_attempt(
        scheduler,
        &OutboxAttemptCompleteReq {
          tenant_id: req.tenant_id,
          leased: req.leased,
          outcome: AttemptOutcome::Delivered,
          smtp_code: Some(ok.code),
          enhanced_code: None,
          diagnostic: "",
          err_code: 0,
          mx_host: (!ok.mx_host.is_empty()).then_some(ok.mx_host.as_str()),
          src_ip: ok.src_ip,
          orig_headers: req.orig_headers,
          now_ms: req.now_ms,
        },
      )
      .await?;
    if bounce_cnt > 0 && out.outbox.state != OUTBOX_FAILED {
      self
        .emit_outbound_bounce_usage(req.tenant_id, &out.outbox, bounce_cnt, req.now_ms)
        .await;
    }
    if out.dsn.is_none() {
      out.dsn = partial_dsn;
    }
    Ok(out)
  }
}
