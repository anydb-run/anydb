//! Synchronous SMTP `DATA` route-worker interception (`EM1_05` Part 2).

#[path = "worker_sync_hdr.rs"]
mod worker_sync_hdr;

use core::{
  future::{Future, poll_fn},
  pin::pin,
  result::Result as StdResult,
  str,
  task::Poll,
  time::Duration,
};

use anydb_mail_core::{
  AttachmentInput, FOLDER_INBOX, InboundMessageInput, MAX_MAIL_HOP_DEPTH, MailAllocCategory,
  MailBlobCoord, MailPlane, OutboxReq, ParsedInboundReq, coord_blob_ref, forward_object_key,
  is_domain_send_ready, placement_for_size,
};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::{DeleteCond, ObjKey, ObjStore, PutCond};
use anydb_spi_proto::EventEmitSpi;
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::EngineId;
use anydb_spi_worker::{EmailBlobRef, InboundEmailAction, InboundEmailEvent, WorkerErr};
use ihash::HashSet as IHashSet;
use mime_stream::ParsedMail;
use smtp_codec::split_mailbox_norm;
use worker_sync_hdr::{
  collect_event_headers, normalize_reply_headers, prepend_worker_forward_headers, sign_reply_dkim,
  validate_worker_reply_headers,
};

use crate::{
  FLAG_DMARC_QUARANTINE, FOLDER_JUNK_QUARANTINE, InboundAuthSpi, MailServer, MailUsageSink,
  authcheck::AuthReport,
  error::{Error, Result},
  events::{MailEventStage, stage_event_payload, stage_mail_event_in_txn},
  forward::{
    ForwardDispatchReq, MailUsageEmitReq, WorkerDispatchReq, dispatch_forward, dispatch_worker,
  },
  loop_guard::{
    ForwardLoopCheckReq, ForwardLoopHeaderReq, parse_delivered_to_set, should_suppress_auto_reply,
  },
  route::MailRouteCtx,
  usage::MailUsagePoint,
  util::{new_trace_id, sanitize_header_value},
};

/// Default synchronous SMTP `DATA` route-worker timeout in milliseconds (`5` seconds).
pub const DEFAULT_WORKER_SYNC_TIMEOUT_MS: u64 = 5_000;

/// Synchronous inbound email worker hook evaluated during SMTP `DATA` commit (`EM1_05`).
pub trait InboundWorkerSpi {
  /// Evaluates an inbound email event synchronously within the SMTP `DATA` ceiling.
  fn handle_inbound_email(
    &self,
    target: &str,
    event: &InboundEmailEvent,
    raw_eml: &[u8],
  ) -> impl Future<Output = StdResult<Option<InboundEmailAction>, WorkerErr>>;
}

/// Default no-op worker handler delegating directly to the asynchronous path-event flow.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopInboundWorkerSpi;

impl InboundWorkerSpi for NoopInboundWorkerSpi {
  async fn handle_inbound_email(
    &self,
    _target: &str,
    _event: &InboundEmailEvent,
    _raw_eml: &[u8],
  ) -> StdResult<Option<InboundEmailAction>, WorkerErr> {
    Ok(None)
  }
}

pub(crate) struct MailboxStoreReq<'a> {
  pub sender: &'a str,
  pub delivered_to: &'a str,
  pub recipients: &'a [String],
  pub rfc_message_id: &'a str,
  pub subject: &'a str,
  pub snippet: &'a str,
  pub auth_report: &'a AuthReport,
  pub auth_raw: &'a [u8],
  pub parsed: &'a ParsedMail,
  pub attachments: &'a [AttachmentInput<'a>],
  pub is_quarantined: bool,
  pub raw_len: u64,
  pub hop_depth: u8,
  pub now_ms: u64,
}

pub(crate) struct WorkerRouteExecReq<'a> {
  pub target: &'a str,
  pub recipient: &'a str,
  pub recipients: &'a [String],
  pub route: &'a MailRouteCtx,
  pub sender: &'a str,
  pub peer_helo: &'a str,
  pub raw_eml: &'a [u8],
  pub auth_raw: &'a [u8],
  pub parsed: &'a ParsedMail,
  pub attachments: &'a [AttachmentInput<'a>],
  pub rfc_message_id: &'a str,
  pub subject: &'a str,
  pub snippet: &'a str,
  pub auth_report: &'a AuthReport,
  pub is_quarantined: bool,
  pub trace_id: u64,
  pub hop_depth: u8,
  pub now_ms: u64,
}

async fn run_worker_with_timeout<F, T>(timeout_ms: u64, fut: F) -> StdResult<T, WorkerErr>
where
  F: Future<Output = StdResult<T, WorkerErr>>,
{
  let limit = Duration::from_millis(timeout_ms.max(1));
  if hio_exec::try_now_ms().is_ok() {
    match hio_exec::timeout(limit, fut).await {
      Ok(inner) => inner,
      Err(_) => Err(WorkerErr::Timeout),
    }
  } else {
    // No `hio_exec` clock domain is active on this core: poll once for synchronous
    // in-process handlers and fail closed with Timeout on Pending rather than spinning
    // via `cx.waker().wake_by_ref()`.
    let mut fut = pin!(fut);
    poll_fn(|cx| match fut.as_mut().poll(cx) {
      Poll::Ready(out) => Poll::Ready(out),
      Poll::Pending => Poll::Ready(Err(WorkerErr::Timeout)),
    })
    .await
  }
}

impl<S, O, E, V, U, W> MailServer<S, O, E, V, U, W>
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
  V: InboundAuthSpi,
  U: MailUsageSink,
  W: InboundWorkerSpi,
{
  pub(crate) async fn store_mailbox_inbound(
    &self,
    route: &MailRouteCtx,
    account_id: u64,
    req: &MailboxStoreReq<'_>,
  ) -> Result<u64> {
    let bucket_resource_id = self.require_bucket_resource_id()?;
    let delivered_to = if req.delivered_to.is_empty() {
      sanitize_header_value(&route.recipient)
    } else {
      sanitize_header_value(req.delivered_to)
    };
    let prefix = format!("Delivered-To: {delivered_to}\r\n");
    let mut raw_eml = Vec::with_capacity(prefix.len() + req.auth_raw.len());
    raw_eml.extend_from_slice(prefix.as_bytes());
    raw_eml.extend_from_slice(req.auth_raw);
    let input = InboundMessageInput {
      bucket_resource_id,
      envelope_from: req.sender,
      envelope_to_li: req.recipients,
      rfc_message_id: req.rfc_message_id,
      subject: req.subject,
      snippet: req.snippet,
      auth_result_mask: req.auth_report.mask,
      raw_eml: &raw_eml,
      now_ms: req.now_ms,
    };
    let target_folder = if req.is_quarantined {
      FOLDER_JUNK_QUARANTINE
    } else {
      FOLDER_INBOX
    };
    let flag_mask = if req.is_quarantined {
      FLAG_DMARC_QUARANTINE
    } else {
      0
    };
    let path = self
      .emitter
      .has_rules(route.tenant_id, EngineId::MAIL, false)
      .then(|| format!("mail/{}/{}", route.domain_norm, route.local_norm));
    let record = self
      .plane
      .store_inbound_message_parsed_with(
        route.tenant_id,
        account_id,
        &ParsedInboundReq::inbox(&input, req.parsed, req.attachments)
          .with_folder(target_folder)
          .with_flags(flag_mask),
        |writer, record| {
          if let Some(ref path) = path {
            let mut payload = stage_event_payload(record, 0, Some(req.auth_report))?;
            payload.trace_id = record.message_id;
            payload.hop_depth = req.hop_depth;
            let ev_ctx = TriggerCtx {
              trace_id: record.message_id,
              hop_depth: req.hop_depth,
            };
            let stage = MailEventStage {
              tenant_id: route.tenant_id,
              path,
              kind: "receive",
              occurrence_id: record.message_id,
              payload: &payload,
              ctx: &ev_ctx,
              commit_ts: req.now_ms,
            };
            stage_mail_event_in_txn(&self.emitter, writer, &stage)?;
          }
          Ok::<(), Error>(())
        },
      )
      .await?;
    self
      .emit_inbound_accept(route, Some(account_id), req.raw_len, req.now_ms)
      .await?;
    Ok(record.message_id)
  }

  async fn reject_quarantined_route(
    &self,
    route: &MailRouteCtx,
    raw_len: u64,
    now_ms: u64,
  ) -> Result<u64> {
    self
      .emit_usage(MailUsageEmitReq {
        tenant_id: route.tenant_id,
        domain_id: route.domain_id,
        account_id: None,
        quota_group_id: 0,
        point: MailUsagePoint::InboundReject,
        msg_cnt: 1,
        byte_len: raw_len,
        now_ms,
      })
      .await?;
    Err(Error::DmarcRejected)
  }

  pub(crate) async fn quarantine_local_or_reject(
    &self,
    route: &MailRouteCtx,
    req: &MailboxStoreReq<'_>,
    seen_mailboxes: &mut IHashSet<(u64, u64)>,
  ) -> Result<u64> {
    if let Some(account) = self
      .plane
      .account_by_local(route.tenant_id, route.domain_id, &route.local_norm)
      .await?
      && account.enabled
      && account.recv_enabled
    {
      if !seen_mailboxes.insert((route.tenant_id.get(), account.account_id)) {
        return Ok(0);
      }
      return self
        .store_mailbox_inbound(route, account.account_id, req)
        .await;
    }
    self
      .reject_quarantined_route(route, req.raw_len, req.now_ms)
      .await
  }

  fn can_forward_worker_event(&self, route: &MailRouteCtx, raw_eml: &[u8]) -> bool {
    let rcpt_norm = route.recipient.trim().to_ascii_lowercase();
    if parse_delivered_to_set(raw_eml).contains(&rcpt_norm) {
      return false;
    }
    self
      .loop_guard
      .borrow()
      .can_forward_recipient(route.tenant_id, &rcpt_norm, 0, raw_eml)
  }

  async fn handle_worker_reply(
    &self,
    req: &WorkerRouteExecReq<'_>,
    reply_body: Vec<u8>,
  ) -> Result<u64> {
    if reply_body.is_empty() {
      return Err(Error::Config("empty worker reply body"));
    }
    if reply_body.len() > self.cfg.max_msg_byte {
      return Err(Error::TooLarge);
    }
    validate_worker_reply_headers(&reply_body, req.route.domain_norm.as_str())?;
    let domain = self
      .plane
      .get_domain(req.route.tenant_id, req.route.domain_id)
      .await?
      .ok_or(Error::NotFound)?;
    let check = self
      .plane
      .get_domain_check(req.route.tenant_id, req.route.domain_id)
      .await?;
    if !is_domain_send_ready(&domain, check.as_ref()) {
      return Err(Error::PermissionDenied);
    }
    if should_suppress_auto_reply(req.sender, req.raw_eml) {
      self
        .emit_inbound_accept(req.route, None, req.raw_eml.len() as u64, req.now_ms)
        .await?;
      return Ok(0);
    }
    let next_hop = req.hop_depth.saturating_add(1);
    if next_hop >= MAX_MAIL_HOP_DEPTH {
      return Err(Error::LoopDepthExceeded);
    }
    let clean_rcpt = req
      .sender
      .trim()
      .trim_start_matches('<')
      .trim_end_matches('>');
    let Some((_, reply_domain)) = split_mailbox_norm(clean_rcpt) else {
      self
        .emit_inbound_accept(req.route, None, req.raw_eml.len() as u64, req.now_ms)
        .await?;
      return Ok(0);
    };
    let reply_rcpt = clean_rcpt.to_ascii_lowercase();
    if self
      .plane
      .is_recipient_suppressed(req.route.tenant_id, 0, &reply_rcpt)
      .await?
    {
      self
        .emit_inbound_accept(req.route, None, req.raw_eml.len() as u64, req.now_ms)
        .await?;
      return Ok(0);
    }

    let bucket_resource_id = self.require_bucket_resource_id()?;
    let reply_raw = normalize_reply_headers(req.raw_eml, &reply_body);
    let signed_raw =
      sign_reply_dkim(&self.plane, &req.route.domain_norm, reply_raw, req.now_ms).await?;

    let outbox_id = self.plane.alloc_id(MailAllocCategory::Outbox).await?;
    let key_text = forward_object_key(req.route.tenant_id.get(), outbox_id);
    let obj_key = ObjKey::parse(&key_text)?;
    let _ = self
      .plane
      .obj()
      .put(&obj_key, &signed_raw, PutCond::if_absent())
      .await?;
    let raw_blob_ref = coord_blob_ref(
      bucket_resource_id,
      MailBlobCoord::Forward {
        tenant_id: req.route.tenant_id.get(),
        outbox_id,
      },
      &signed_raw,
      placement_for_size(signed_raw.len()),
    );
    let rcpt_li = vec![reply_rcpt];
    let trace_id = new_trace_id()?;
    let res = self
      .plane
      .create_forward_outbox_with_quota_and_id(
        outbox_id,
        1,
        signed_raw.len() as u64,
        &OutboxReq {
          tenant_id: req.route.tenant_id,
          domain_id: req.route.domain_id,
          account_id: None,
          message_id: 0,
          envelope_from: &req.route.recipient,
          rcpt_domain: &reply_domain,
          rcpt_to_li: &rcpt_li,
          raw_blob_ref,
          trace_id,
          hop_depth: next_hop,
          now_ms: req.now_ms,
        },
        |writer, row| {
          MailPlane::<S, O>::stage_forward_reclaim_in_writer(
            writer,
            req.route.tenant_id,
            row.outbox_id,
            req.now_ms,
          )
          .map_err(Error::from)
        },
      )
      .await;
    let outbox = match res {
      Ok(row) => row,
      Err(err) => {
        let _ = self.plane.obj().delete(&obj_key, DeleteCond::any()).await;
        return Err(err);
      }
    };
    self
      .emit_inbound_accept(req.route, None, req.raw_eml.len() as u64, req.now_ms)
      .await?;
    Ok(outbox.outbox_id)
  }

  pub(crate) async fn execute_sync_worker_route(
    &self,
    req: &WorkerRouteExecReq<'_>,
    seen_mailboxes: &mut IHashSet<(u64, u64)>,
  ) -> Result<u64> {
    let can_forward = !req.is_quarantined && self.can_forward_worker_event(req.route, req.raw_eml);
    let event = InboundEmailEvent {
      tenant_id: req.route.tenant_id,
      message_id: req.trace_id,
      from: Box::from(req.sender),
      to: Box::from(req.recipient),
      header_li: collect_event_headers(req.raw_eml),
      raw_size_byte: req.raw_eml.len() as u64,
      can_be_forwarded: can_forward,
      blob: EmailBlobRef {
        tenant_id: req.route.tenant_id,
        account_id: 0,
        message_id: 0,
        object_key: Box::from(""),
        len: req.raw_eml.len() as u64,
      },
      trace_id: req.trace_id,
      hop_depth: req.hop_depth,
    };

    let verdict = match run_worker_with_timeout(
      self.worker_timeout_ms,
      self
        .worker
        .handle_inbound_email(req.target, &event, req.raw_eml),
    )
    .await
    {
      Ok(action) => action,
      Err(WorkerErr::Timeout) => return Err(Error::TempError("worker execution timed out")),
      Err(WorkerErr::LoopDepthExceeded) => return Err(Error::LoopDepthExceeded),
      Err(WorkerErr::EmailDenied(reason)) => {
        self
          .emit_usage(MailUsageEmitReq {
            tenant_id: req.route.tenant_id,
            domain_id: req.route.domain_id,
            account_id: None,
            quota_group_id: 0,
            point: MailUsagePoint::InboundReject,
            msg_cnt: 1,
            byte_len: req.raw_eml.len() as u64,
            now_ms: req.now_ms,
          })
          .await?;
        return Err(Error::WorkerRejected {
          enhanced_code: hio_smtp::EnhancedCode::POLICY_DENIED,
          reason: reason.into_string(),
        });
      }
      Err(other) => return Err(Error::Event(format!("worker failed: {other}"))),
    };

    match verdict {
      None | Some(InboundEmailAction::Accept) => {
        if req.is_quarantined {
          let mbox_req = MailboxStoreReq {
            sender: req.sender,
            delivered_to: &req.route.recipient,
            recipients: req.recipients,
            rfc_message_id: req.rfc_message_id,
            subject: req.subject,
            snippet: req.snippet,
            auth_report: req.auth_report,
            auth_raw: req.auth_raw,
            parsed: req.parsed,
            attachments: req.attachments,
            is_quarantined: true,
            raw_len: req.raw_eml.len() as u64,
            hop_depth: req.hop_depth,
            now_ms: req.now_ms,
          };
          return self
            .quarantine_local_or_reject(req.route, &mbox_req, seen_mailboxes)
            .await;
        }
        let bucket_resource_id = self.require_bucket_resource_id()?;
        let msg_id = dispatch_worker(
          &self.plane,
          &self.emitter,
          &WorkerDispatchReq {
            tenant_id: req.route.tenant_id,
            domain_norm: &req.route.domain_norm,
            local_norm: &req.route.local_norm,
            target: req.target,
            raw_eml: req.auth_raw,
            auth_report: req.auth_report,
            trace_id: req.trace_id,
            bucket_resource_id,
            hop_depth: req.hop_depth,
            now_ms: req.now_ms,
          },
        )
        .await?;
        self
          .emit_inbound_accept(req.route, None, req.raw_eml.len() as u64, req.now_ms)
          .await?;
        Ok(msg_id)
      }
      Some(InboundEmailAction::Reject { reason }) => {
        self
          .emit_usage(MailUsageEmitReq {
            tenant_id: req.route.tenant_id,
            domain_id: req.route.domain_id,
            account_id: None,
            quota_group_id: 0,
            point: MailUsagePoint::InboundReject,
            msg_cnt: 1,
            byte_len: req.raw_eml.len() as u64,
            now_ms: req.now_ms,
          })
          .await?;
        Err(Error::WorkerRejected {
          enhanced_code: hio_smtp::EnhancedCode::POLICY_DENIED,
          reason: reason.into_string(),
        })
      }
      Some(InboundEmailAction::Forward { to, header_li }) => {
        if req.is_quarantined {
          return self
            .reject_quarantined_route(req.route, req.raw_eml.len() as u64, req.now_ms)
            .await;
        }
        if !can_forward {
          return Err(Error::LoopDepthExceeded);
        }
        let bucket_resource_id = self.require_bucket_resource_id()?;
        let Some((to_local, to_dom)) = split_mailbox_norm(to.trim()) else {
          return Err(Error::Config("invalid worker forward target"));
        };
        let norm_to = format!("{to_local}@{to_dom}");
        let base_raw = prepend_worker_forward_headers(req.auth_raw, &header_li)?;
        if !self
          .plane
          .is_forward_dest_allowed(req.route.tenant_id, &norm_to)
          .await?
        {
          return Err(Error::PermissionDenied);
        }
        if self
          .plane
          .is_recipient_suppressed(req.route.tenant_id, 0, &norm_to)
          .await?
        {
          return Err(Error::Suppressed);
        }
        // Check and record loop dedup only after headers and verified destination pass
        // so unverified or spoofed targets never pollute `S3Fifo` quota.
        let next_hop = self.check_forward_loop(&ForwardLoopCheckReq {
          tenant_id: req.route.tenant_id,
          recipient_norm: &req.route.recipient,
          target_norm: &norm_to,
          rule_id: 0,
          raw_eml: req.raw_eml,
          now_ms: req.now_ms,
        })?;
        let outbox = dispatch_forward(
          &self.plane,
          &self.emitter,
          &self.usage,
          &ForwardDispatchReq {
            tenant_id: req.route.tenant_id,
            domain_id: req.route.domain_id,
            forwarder_domain: &req.route.domain_norm,
            sender: req.sender,
            target: &norm_to,
            verify_dest: true,
            raw_eml: &base_raw,
            loop_hdr: Some(ForwardLoopHeaderReq {
              secret: &self.loop_secret,
              tenant_id: req.route.tenant_id,
              recipient_norm: &req.route.recipient,
              rule_id: 0,
              next_hop,
              hostname: &self.cfg.hostname,
              peer_helo: req.peer_helo,
              now_ms: req.now_ms,
            }),
            auth_report: req.auth_report,
            #[cfg(feature = "send")]
            hostname: &self.cfg.hostname,
            bucket_resource_id,
            hop_depth: req.hop_depth,
            now_ms: req.now_ms,
            srs: self.srs.as_ref(),
          },
        )
        .await?;
        Ok(outbox.outbox_id)
      }
      Some(InboundEmailAction::Store { mailbox }) => {
        let local_target = mailbox
          .as_deref()
          .map(str::trim)
          .filter(|s| !s.is_empty())
          .unwrap_or(&req.route.local_norm);
        let Some(account) = self
          .plane
          .account_by_local(req.route.tenant_id, req.route.domain_id, local_target)
          .await?
        else {
          return Err(Error::NotFound);
        };
        if !account.enabled || !account.recv_enabled {
          return Err(Error::PermissionDenied);
        }
        if !seen_mailboxes.insert((req.route.tenant_id.get(), account.account_id)) {
          return Ok(0);
        }
        let delivered_to = format!(
          "{}@{}",
          local_target.to_ascii_lowercase(),
          req.route.domain_norm
        );
        self
          .store_mailbox_inbound(
            req.route,
            account.account_id,
            &MailboxStoreReq {
              sender: req.sender,
              delivered_to: &delivered_to,
              recipients: req.recipients,
              rfc_message_id: req.rfc_message_id,
              subject: req.subject,
              snippet: req.snippet,
              auth_report: req.auth_report,
              auth_raw: req.auth_raw,
              parsed: req.parsed,
              attachments: req.attachments,
              is_quarantined: req.is_quarantined,
              raw_len: req.raw_eml.len() as u64,
              hop_depth: req.hop_depth,
              now_ms: req.now_ms,
            },
          )
          .await
      }
      Some(InboundEmailAction::Reply { body }) => {
        if req.is_quarantined {
          return self
            .reject_quarantined_route(req.route, req.raw_eml.len() as u64, req.now_ms)
            .await;
        }
        self.handle_worker_reply(req, body).await
      }
    }
  }
}
