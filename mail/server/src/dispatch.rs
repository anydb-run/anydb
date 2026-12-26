//! Production outbound outbox scheduling, bounce feedback, and automatic DSN closure (`ML25`).

use core::net::IpAddr;

use anydb_mail_core::{OUTBOX_FAILED, OutboxRecord};
use anydb_mail_route::{
  AttemptOutcome, AttemptReport, BounceVerdict, LeasedOutbox, MailOutboxScheduler,
  SourceOutcomeAction,
};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_proto::EventEmitSpi;
use anydb_spi_type::TenantId;
use smtp_codec::split_mailbox_norm;

use crate::{
  MailServer, OutboxFailNotice,
  authcheck::InboundAuthSpi,
  dsn::DsnOutcome,
  error::{Error, Result},
  outbound::SrcIpBounceReq,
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

/// Request arguments for folding per-recipient SMTP send results onto a leased outbox (`ML25`).
#[cfg(feature = "send")]
#[derive(Debug, Clone)]
pub struct OutboxSendResultsReq<'a> {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Leased outbox task and CAS fence token.
  pub leased: &'a LeasedOutbox,
  /// Per-recipient delivery results returned by `hio_smtp::SmtpClient`.
  pub results: &'a [hio_smtp::RcptSendResult],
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

impl<S, O, E, V> MailServer<S, O, E, V>
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
  V: InboundAuthSpi,
{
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
      let raw_opt = match self.plane.read_outbox_raw(tenant_id, dead.outbox_id).await {
        Ok(bytes) => Some(bytes),
        Err(
          anydb_mail_core::Error::NotFound
          | anydb_mail_core::Error::Obj(anydb_spi_obj::ObjErr::NotFound),
        ) => None,
        Err(err) => return Err(err.into()),
      };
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
        match self
          .plane
          .read_outbox_raw(req.tenant_id, complete.record.outbox_id)
          .await
        {
          Ok(bytes) => Some(bytes),
          Err(
            anydb_mail_core::Error::NotFound
            | anydb_mail_core::Error::Obj(anydb_spi_obj::ObjErr::NotFound),
          ) => None,
          Err(err) => return Err(err.into()),
        }
      } else {
        None
      };
      let orig_headers = req
        .orig_headers
        .or_else(|| raw_opt.as_deref().and_then(header_snippet));
      Some(
        self
          .handle_outbox_failure(&OutboxFailNotice {
            tenant_id: req.tenant_id,
            outbox: &complete.record,
            smtp_code: req.smtp_code,
            enhanced_code: req.enhanced_code,
            diagnostic: req.diagnostic,
            orig_headers,
            now_ms: req.now_ms,
          })
          .await?,
      )
    } else {
      None
    };

    Ok(OutboxDispatchOutcome {
      outbox: complete.record,
      bounce: complete.bounce,
      source_action,
      dsn,
    })
  }

  /// Aggregates per-recipient [`hio_smtp::RcptSendResult`] outcomes returned by `hio_smtp::SmtpClient`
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
        hio_smtp::SendOutcome::Delivered {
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
        hio_smtp::SendOutcome::PermFail {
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
        hio_smtp::SendOutcome::TempFail {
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
      let item = &perm_li[0];
      return self
        .complete_outbox_attempt(
          scheduler,
          &OutboxAttemptCompleteReq {
            tenant_id: req.tenant_id,
            leased: req.leased,
            outcome: AttemptOutcome::Permanent,
            smtp_code: Some(item.code),
            enhanced_code: None,
            diagnostic: &item.msg,
            err_code: item.code,
            mx_host: (!item.mx_host.is_empty()).then_some(item.mx_host.as_str()),
            src_ip: item.src_ip,
            orig_headers: req.orig_headers,
            now_ms: req.now_ms,
          },
        )
        .await;
    }

    // For partial permanent failures where other recipients succeeded or will retry,
    // immediately apply hard-bounce suppression and RFC 3464 DSN for the permanently failed subset.
    let mut partial_dsn: Option<DsnOutcome> = None;
    if !perm_li.is_empty() {
      let item = &perm_li[0];
      if let Some(ip) = item.src_ip
        && let Some(sender_dom) = self
          .resolve_outbox_sender_domain(req.tenant_id, &req.leased.record)
          .await?
      {
        let _ = self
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
      }
      let failed_rcpts: Vec<String> = perm_li.iter().map(|i| i.rcpt.clone()).collect();
      let mut scoped_outbox = req.leased.record.clone();
      scoped_outbox.rcpt_to_raw = icode::encode(&failed_rcpts);
      scoped_outbox.last_mx_host = item.mx_host.clone();
      partial_dsn = Some(
        self
          .handle_outbox_failure_scoped(
            &OutboxFailNotice {
              tenant_id: req.tenant_id,
              outbox: &scoped_outbox,
              smtp_code: Some(item.code),
              enhanced_code: None,
              diagnostic: &item.msg,
              orig_headers: req.orig_headers,
              now_ms: req.now_ms,
            },
            false,
          )
          .await?,
      );
    }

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
    if out.dsn.is_none() {
      out.dsn = partial_dsn;
    }
    Ok(out)
  }
}
