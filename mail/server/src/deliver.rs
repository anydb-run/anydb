//! Streaming SMTP DATA transaction storage for inbound and submission flows (`ML12`..`ML26`, `RV38_01`, `RV38_02`).

use core::mem::take;
use std::{net::SocketAddr, rc::Rc};

use anydb_mail_core::{
  FOLDER_INBOX, FOLDER_JUNK, InboundMessageInput, MAX_MAIL_HOP_DEPTH, MSG_FLAG_JUNK,
  MailDomainRecord, MessageRecord, OutboundMessageInput, OutboxRecord, ParsedInboundReq,
  SUPPRESS_COMPLAINT, SuppressRecipientReq, VERIFY_VERIFIED,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::RelRow;
use anydb_spi_tenant::TriggerCtx;
use ihash::{HashSet as IHashSet, HashSetExt as _};
use mail_auth_core::DmarcPolicyAction;
use mime_stream::{MimeParser, ParsedMail, ParserCfg};

use crate::{
  MailPrincipal, MailServer,
  arf::{
    ArfReport, INLINE_SPOOL_CAP_BYTE, MemReservation, count_received_headers,
    extract_from_header_addresses, parse_arf_feedback_parsed, prepare_submit_message,
    verify_submit_envelope_sender,
  },
  authcheck::{
    AUTH_MASK_DKIM_PASS, AUTH_MASK_DMARC_PASS, AUTH_MASK_SPF_PASS, AuthReport, InboundAuthInput,
    InboundAuthSpi,
  },
  error::{Error, Result},
  events::{MailEventPayload, MailEventStage, encode_arc_status, stage_mail_event_in_txn},
  forward::{
    ForwardDispatchReq, SharedSubmitOutboxReq, WorkerDispatchReq, dispatch_forward,
    dispatch_worker, queue_shared_submit_outbox,
  },
  route::{MailRouteCtx, RouteAction, is_authorized_sender_alias, resolve_recipient},
  spool::{DeliverMode, DeliverTx, InboundTxReq, ObjSpool, SubmitTxReq},
  util::{build_attachments, split_mailbox},
};

/// Quarantine message flag bit persisted when DMARC evaluates `p=quarantine` (`ML15`).
pub const FLAG_DMARC_QUARANTINE: u32 = MSG_FLAG_JUNK;
/// Quarantined Junk folder identifier persisted on `p=quarantine` (`ML15`).
pub const FOLDER_JUNK_QUARANTINE: u32 = FOLDER_JUNK;

fn stage_event_payload(
  record: &MessageRecord,
  outbox_id: u64,
  auth_report: Option<&AuthReport>,
) -> Result<MailEventPayload> {
  Ok(MailEventPayload {
    message_id: record.message_id,
    outbox_id,
    account_id: record.account_id,
    raw_blob_ref: record.raw_blob_ref()?,
    total_size_byte: record.storage_size_byte,
    trace_id: 0,
    hop_depth: 0,
    auth_result_mask: auth_report.map_or(record.auth_result_mask, |rep| rep.mask),
    arc_status: auth_report.map_or(0, |rep| encode_arc_status(rep.arc_status, rep.arc_temp_err)),
  })
}

impl<S, O, E, V> MailServer<S, O, E, V>
where
  S: anydb_spi_kv::KvStore + Clone,
  O: ObjStore,
  E: anydb_spi_proto::EventEmitSpi,
  V: InboundAuthSpi,
{
  /// Begins one inbound transaction from SMTP envelope metadata.
  pub fn begin_inbound_tx(&self, req: InboundTxReq<'_>) -> DeliverTx {
    DeliverTx {
      mode: DeliverMode::Inbound {
        peer: req.peer,
        helo: req.helo.to_owned(),
        sender: req.sender.to_owned(),
        rcpt_li: req.rcpt_li,
        tls_used: req.tls_used,
      },
      buf: Vec::new(),
      spool: None,
      total_len: 0,
      parser: Some(MimeParser::new(ParserCfg::default())),
      mem_res: Some(MemReservation::empty(&self.mem_budget)),
      hop_depth: 0,
    }
  }

  /// Begins one authenticated submission transaction.
  pub fn begin_submit_tx(&self, req: SubmitTxReq<'_>) -> DeliverTx {
    DeliverTx {
      mode: DeliverMode::Submit {
        peer: req.peer,
        helo: req.helo.to_owned(),
        sender: req.sender.to_owned(),
        rcpt_li: req.rcpt_li,
        principal: req.principal,
        tls_used: req.tls_used,
      },
      buf: Vec::new(),
      spool: None,
      total_len: 0,
      parser: Some(MimeParser::new(ParserCfg::default())),
      mem_res: Some(MemReservation::empty(&self.mem_budget)),
      hop_depth: 0,
    }
  }

  /// Asynchronously deletes any spool keys queued by synchronously dropped transactions (`RV38_01`).
  pub async fn drain_orphan_spool(&self) {
    let keys = take(&mut *self.orphan_spool_keys.borrow_mut());
    for key in keys {
      let _ = self.plane.obj().delete(&key).await;
    }
  }

  /// Appends one dot-unstuffed chunk synchronously under the shared `MemBudget` (`RV38_01`).
  pub fn append_chunk(&self, tx: &mut DeliverTx, chunk: &[u8]) -> Result<()> {
    let next_total = tx
      .total_len
      .checked_add(chunk.len())
      .ok_or(Error::TooLarge)?;
    if next_total > self.cfg.max_msg_byte {
      return Err(Error::TooLarge);
    }
    if let Some(parser) = tx.parser.as_mut() {
      parser
        .feed(chunk)
        .map_err(|_| Error::Config("malformed mime payload"))?;
    }
    let mem_res = tx
      .mem_res
      .get_or_insert_with(|| MemReservation::empty(&self.mem_budget));
    mem_res.grow(chunk.len(), self.cfg.mem_budget_byte)?;
    tx.buf.extend_from_slice(chunk);
    tx.total_len = next_total;
    Ok(())
  }

  /// Appends one dot-unstuffed chunk and spills asynchronously via `ObjStore` once above 256 KiB (`RV38_01`).
  pub async fn append_chunk_async(&self, tx: &mut DeliverTx, chunk: &[u8]) -> Result<()> {
    self.drain_orphan_spool().await;
    let next_total = tx
      .total_len
      .checked_add(chunk.len())
      .ok_or(Error::TooLarge)?;
    if next_total > self.cfg.max_msg_byte {
      return Err(Error::TooLarge);
    }
    if let Some(parser) = tx.parser.as_mut() {
      parser
        .feed(chunk)
        .map_err(|_| Error::Config("malformed mime payload"))?;
    }
    let mem_res = tx
      .mem_res
      .get_or_insert_with(|| MemReservation::empty(&self.mem_budget));
    mem_res.grow(chunk.len(), self.cfg.mem_budget_byte)?;
    tx.buf.extend_from_slice(chunk);
    tx.total_len = next_total;

    if tx.total_len > INLINE_SPOOL_CAP_BYTE && !tx.buf.is_empty() {
      if tx.spool.is_none() {
        tx.spool = Some(ObjSpool::create(Rc::clone(&self.orphan_spool_keys))?);
      }
      if let Some(spool) = tx.spool.as_mut() {
        while tx.buf.len() >= INLINE_SPOOL_CAP_BYTE || tx.buf.len() > INLINE_SPOOL_CAP_BYTE / 2 {
          let flush_len = tx.buf.len().min(INLINE_SPOOL_CAP_BYTE);
          let chunk_bytes: Vec<u8> = tx.buf.drain(..flush_len).collect();
          spool.put_chunk(self.plane.obj(), &chunk_bytes).await?;
          mem_res.release_bytes(flush_len);
        }
      }
    }
    Ok(())
  }

  /// Finalizes one inbound or submission DATA transaction.
  pub async fn commit_tx(&self, tx: DeliverTx) -> Result<String> {
    self.commit_tx_at(tx, anydb_mail_core::current_ms()).await
  }

  async fn materialize_stream(
    &self,
    mut tx: DeliverTx,
  ) -> Result<(Vec<u8>, ParsedMail, Option<MemReservation>)> {
    let parsed = match tx.parser.take() {
      Some(p) => p
        .finish()
        .map_err(|_| Error::Config("malformed mime payload"))?,
      None => ParsedMail::default(),
    };
    let mut mem_res = tx.mem_res.take();
    if let Some(mut spool) = tx.spool.take() {
      let extra_needed = tx.total_len.saturating_sub(tx.buf.len());
      let budget_res = if let Some(res) = mem_res.as_mut() {
        if let Err(err) = res.grow(extra_needed, self.cfg.mem_budget_byte) {
          spool.cleanup_async(self.plane.obj()).await;
          return Err(err);
        }
        mem_res
      } else {
        None
      };
      let mut raw = Vec::with_capacity(tx.total_len);
      let read_res = spool.read_into(self.plane.obj(), &mut raw).await;
      spool.cleanup_async(self.plane.obj()).await;
      read_res?;
      raw.extend_from_slice(&tx.buf);
      tx.buf = Vec::new();
      return Ok((raw, parsed, budget_res));
    }
    let raw = take(&mut tx.buf);
    Ok((raw, parsed, mem_res))
  }

  /// Finalizes one inbound or submission DATA transaction at an explicit timestamp.
  pub async fn commit_tx_at(&self, tx: DeliverTx, now_ms: u64) -> Result<String> {
    self.drain_orphan_spool().await;
    let hop_depth = tx.hop_depth;
    let mode = tx.mode.clone();
    let (raw, parsed, _budget_guard) = self.materialize_stream(tx).await?;
    if hop_depth >= MAX_MAIL_HOP_DEPTH {
      return Err(Error::LoopDepthExceeded);
    }
    if count_received_headers(&raw) > self.cfg.max_received_hops {
      return Err(Error::LoopDepthExceeded);
    }

    match &mode {
      DeliverMode::Inbound {
        peer,
        helo,
        sender,
        rcpt_li,
        ..
      } => {
        self
          .commit_inbound(
            InboundCommitCtx {
              peer: *peer,
              helo,
              sender,
              rcpt_li,
              hop_depth,
              now_ms,
            },
            &raw,
            &parsed,
          )
          .await
      }
      DeliverMode::Submit {
        helo,
        sender,
        rcpt_li,
        principal,
        ..
      } => {
        self
          .commit_submit(
            SubmitCommitCtx {
              helo,
              sender,
              rcpt_li,
              principal,
              hop_depth,
              now_ms,
            },
            &raw,
          )
          .await
      }
    }
  }

  fn is_authorized_fbl_target(
    &self,
    route: &MailRouteCtx,
    auth_report: &AuthReport,
    arf: &ArfReport,
  ) -> bool {
    let target_allowed = matches!(
      route.action,
      RouteAction::Mailbox { .. } | RouteAction::Worker { .. }
    ) && self
      .cfg
      .fbl_local_parts
      .iter()
      .any(|part| part.eq_ignore_ascii_case(&route.local_norm));
    if !target_allowed || self.cfg.trusted_fbl_domains.is_empty() {
      return false;
    }
    let is_trusted = |dom: &str| {
      self
        .cfg
        .trusted_fbl_domains
        .iter()
        .any(|td| dom.eq_ignore_ascii_case(td))
    };
    let dmarc_trusted = (auth_report.mask & AUTH_MASK_DMARC_PASS) != 0
      && auth_report
        .dmarc_from_domain
        .as_deref()
        .is_some_and(is_trusted);
    let dkim_trusted = (auth_report.mask & AUTH_MASK_DKIM_PASS) != 0
      && auth_report
        .dkim_passed_domains
        .iter()
        .any(|d| is_trusted(d));
    let spf_trusted = (auth_report.mask & AUTH_MASK_SPF_PASS) != 0
      && auth_report.spf_domain.as_deref().is_some_and(is_trusted);
    if !(dmarc_trusted || dkim_trusted || spf_trusted) {
      return false;
    }
    arf.reported_domain.as_deref() == Some(route.domain_norm.as_str())
  }

  async fn commit_inbound(
    &self,
    ctx: InboundCommitCtx<'_>,
    raw: &[u8],
    parsed: &ParsedMail,
  ) -> Result<String> {
    if ctx.rcpt_li.is_empty() {
      return Err(Error::Config("no accepted recipients"));
    }

    // Deduplicate identical envelope recipients case-insensitively (`ML13`).
    let mut seen_rcpts: IHashSet<String> = IHashSet::new();
    let mut unique_routes: Vec<(String, &MailRouteCtx)> = Vec::with_capacity(ctx.rcpt_li.len());
    for (rcpt, route) in ctx.rcpt_li {
      let norm = route.recipient.clone();
      if seen_rcpts.insert(norm) {
        unique_routes.push((rcpt.clone(), route));
      }
    }
    let recipients: Vec<String> = unique_routes.iter().map(|(r, _)| r.clone()).collect();

    // Verify SPF/DKIM/DMARC/ARC ONCE per DATA transaction against preserved CRLF bytes (`ML15`).
    let auth_report = self
      .verifier
      .verify_report(&InboundAuthInput {
        peer: ctx.peer,
        helo: ctx.helo,
        sender: ctx.sender,
        raw_eml: raw,
      })
      .await;
    if (auth_report.dmarc_temp_err || auth_report.arc_temp_err) && self.cfg.strict_dmarc_temp_err {
      return Err(Error::TempError("DMARC or ARC DNS lookup failed"));
    }
    if auth_report.dmarc_action == DmarcPolicyAction::Reject {
      return Err(Error::DmarcRejected);
    }
    let is_quarantined = auth_report.dmarc_action == DmarcPolicyAction::Quarantine;

    // Slice attachments using offsets from original `raw` BEFORE prepending Authentication-Results.
    let attachments = build_attachments(raw, parsed)?;
    let auth_raw = auth_report.prepend_auth_results(&self.cfg.hostname, raw);
    let rfc_message_id = parsed.message_id.clone().unwrap_or_default();
    let subject = parsed.subject.clone().unwrap_or_default();
    let snippet = parsed.snippet.clone();

    // Process RFC 5965 ARF/FBL ONLY per authenticated authorized FBL route (`RV38_02`).
    let trace_id = ihash::hash64(raw);
    let any_fbl_candidate = unique_routes.iter().any(|(_, route)| {
      self
        .cfg
        .fbl_local_parts
        .iter()
        .any(|p| p.eq_ignore_ascii_case(&route.local_norm))
    });
    if any_fbl_candidate && let Some(arf) = parse_arf_feedback_parsed(raw, parsed) {
      let detail = format!("arf:{}", arf.feedback_type);
      let suppress_feedback = matches!(
        arf.feedback_type.as_str(),
        "abuse" | "fraud" | "opt-out" | "spam"
      );
      let mut processed_fbl_domains: IHashSet<(u64, String)> = IHashSet::new();
      for (_, route) in &unique_routes {
        if !self.is_authorized_fbl_target(route, &auth_report, &arf) {
          continue;
        }
        if !processed_fbl_domains.insert((route.tenant_id.get(), route.domain_norm.clone())) {
          continue;
        }
        if suppress_feedback {
          for complainer in &arf.original_rcpt_to_li {
            self
              .plane
              .suppress_recipient(&SuppressRecipientReq {
                tenant_id: route.tenant_id,
                account_id: 0,
                rcpt: complainer,
                reason: SUPPRESS_COMPLAINT,
                detail: &detail,
                now_ms: ctx.now_ms,
              })
              .await?;
          }
        }
        let path = format!("mail/{}/complaint", route.domain_norm);
        let payload = MailEventPayload {
          message_id: 0,
          outbox_id: 0,
          account_id: 0,
          raw_blob_ref: anydb_mail_core::ObjBlobRef::default(),
          total_size_byte: raw.len() as u64,
          trace_id,
          hop_depth: ctx.hop_depth,
          auth_result_mask: auth_report.mask,
          arc_status: encode_arc_status(auth_report.arc_status, auth_report.arc_temp_err),
        };
        let ev_ctx = TriggerCtx {
          trace_id,
          hop_depth: ctx.hop_depth,
        };
        self
          .plane
          .with_raw_txn(route.tenant_id, OutboxRecord::TABLE, |writer| {
            let stage = MailEventStage {
              tenant_id: route.tenant_id,
              path: path.clone(),
              kind: "complaint",
              occurrence_id: trace_id,
              payload: &payload,
              ctx: &ev_ctx,
              commit_ts: ctx.now_ms,
            };
            stage_mail_event_in_txn(&self.emitter, writer, &stage)?;
            Ok::<(), Error>(())
          })
          .await?;
      }
    }

    let mut seen_mailboxes: IHashSet<(u64, u64)> = IHashSet::new();
    let mut last_id = 0_u64;
    for (recipient, route) in unique_routes {
      match &route.action {
        RouteAction::Discard => {}
        RouteAction::Mailbox { account_id } => {
          if !seen_mailboxes.insert((route.tenant_id.get(), *account_id)) {
            continue;
          }
          let input = InboundMessageInput {
            bucket_resource_id: self.bucket_resource_id,
            envelope_from: ctx.sender,
            envelope_to_li: &recipients,
            rfc_message_id: &rfc_message_id,
            subject: &subject,
            snippet: &snippet,
            auth_result_mask: auth_report.mask,
            raw_eml: &auth_raw,
            now_ms: ctx.now_ms,
          };
          let target_folder = if is_quarantined {
            FOLDER_JUNK_QUARANTINE
          } else {
            FOLDER_INBOX
          };
          let flag_mask = if is_quarantined {
            FLAG_DMARC_QUARANTINE
          } else {
            0
          };
          let path = format!("mail/{}/{}", route.domain_norm, route.local_norm);
          let record = self
            .plane
            .store_inbound_message_parsed_with(
              route.tenant_id,
              *account_id,
              &ParsedInboundReq::inbox(&input, parsed, &attachments)
                .with_folder(target_folder)
                .with_flags(flag_mask),
              |writer, record| {
                let mut payload = stage_event_payload(record, 0, Some(&auth_report))?;
                payload.trace_id = record.message_id;
                payload.hop_depth = ctx.hop_depth;
                let ev_ctx = TriggerCtx {
                  trace_id: record.message_id,
                  hop_depth: ctx.hop_depth,
                };
                let stage = MailEventStage {
                  tenant_id: route.tenant_id,
                  path: path.clone(),
                  kind: "receive",
                  occurrence_id: record.message_id,
                  payload: &payload,
                  ctx: &ev_ctx,
                  commit_ts: ctx.now_ms,
                };
                stage_mail_event_in_txn(&self.emitter, writer, &stage)?;
                Ok::<(), Error>(())
              },
            )
            .await?;
          last_id = record.message_id;
        }
        RouteAction::Forward { target } => {
          let Some((tenant_id, domain_id, _, fwd_domain)) =
            resolve_recipient(&self.plane, &recipient).await?
          else {
            return Err(Error::NotFound);
          };
          let outbox = dispatch_forward(
            &self.plane,
            &self.emitter,
            &ForwardDispatchReq {
              tenant_id,
              domain_id,
              forwarder_domain: &fwd_domain,
              sender: ctx.sender,
              target,
              raw_eml: &auth_raw,
              auth_report: &auth_report,
              hostname: &self.cfg.hostname,
              bucket_resource_id: self.bucket_resource_id,
              hop_depth: ctx.hop_depth,
              now_ms: ctx.now_ms,
              srs: self.srs.as_ref(),
            },
          )
          .await?;
          last_id = outbox.outbox_id;
        }
        RouteAction::Worker { target } => {
          last_id = dispatch_worker(
            &self.plane,
            &self.emitter,
            &WorkerDispatchReq {
              tenant_id: route.tenant_id,
              domain_norm: &route.domain_norm,
              local_norm: &route.local_norm,
              target,
              raw_eml: &auth_raw,
              auth_report: &auth_report,
              trace_id,
              bucket_resource_id: self.bucket_resource_id,
              hop_depth: ctx.hop_depth,
              now_ms: ctx.now_ms,
            },
          )
          .await?;
        }
      }
    }
    Ok(last_id.to_string())
  }

  /// Authorizes a submission envelope sender against the principal's primary mailbox or an
  /// explicit tenant-scoped mailbox alias (`ML12`).
  pub(crate) async fn verify_submit_sender_addr(
    &self,
    principal: &MailPrincipal,
    sender: &str,
  ) -> Result<()> {
    if verify_submit_envelope_sender(principal, sender).is_ok() {
      return Ok(());
    }
    if is_authorized_sender_alias(
      &self.plane,
      principal.tenant_id,
      principal.account_id,
      sender,
    )
    .await?
    {
      return Ok(());
    }
    Err(Error::PermissionDenied)
  }

  async fn commit_submit(&self, ctx: SubmitCommitCtx<'_>, raw: &[u8]) -> Result<String> {
    if ctx.rcpt_li.is_empty() {
      return Err(Error::Config("no submission recipients"));
    }
    self
      .verify_submit_sender_addr(ctx.principal, ctx.sender)
      .await?;
    let from_addrs = extract_from_header_addresses(raw);
    if from_addrs.is_empty() {
      return Err(Error::PermissionDenied);
    }
    for addr in &from_addrs {
      self.verify_submit_sender_addr(ctx.principal, addr).await?;
    }

    let domain: MailDomainRecord = self
      .plane
      .get_domain(ctx.principal.tenant_id, ctx.principal.domain_id)
      .await?
      .ok_or(Error::NotFound)?;
    let check = self
      .plane
      .get_domain_check(ctx.principal.tenant_id, ctx.principal.domain_id)
      .await?;
    if !domain.user_send_enabled
      || !check.is_some_and(|check| check.send_gate_ok && check.verify_state == VERIFY_VERIFIED)
    {
      return Err(Error::PermissionDenied);
    }
    let Some((sender_local, _)) = split_mailbox(ctx.sender)? else {
      return Err(Error::Config("invalid submission sender"));
    };

    // Deduplicate recipients and group by normalized target domain (`ML13`).
    let mut seen_rcpts: IHashSet<String> = IHashSet::new();
    let mut domain_groups: Vec<(String, Vec<String>)> = Vec::new();
    for raw_rcpt in ctx.rcpt_li {
      let Some((rcpt_local, rcpt_domain)) = split_mailbox(raw_rcpt)? else {
        return Err(Error::Config("invalid submission recipient"));
      };
      let norm = format!("{rcpt_local}@{rcpt_domain}");
      if !seen_rcpts.insert(norm.clone()) {
        continue;
      }
      if self
        .plane
        .is_recipient_suppressed(ctx.principal.tenant_id, ctx.principal.account_id, &norm)
        .await?
      {
        return Err(Error::Suppressed);
      }
      if let Some((_, list)) = domain_groups
        .iter_mut()
        .find(|(dom, _)| dom == &rcpt_domain)
      {
        list.push(norm);
      } else {
        domain_groups.push((rcpt_domain, vec![norm]));
      }
    }

    let trace_id = ihash::hash64(raw);
    let submit_raw = prepare_submit_message(
      raw,
      ctx.helo,
      &self.cfg.hostname,
      ctx.sender,
      ctx.now_ms,
      trace_id,
    );
    let path = format!("mail/{}/{sender_local}", domain.domain_norm);
    let next_hop = ctx.hop_depth.saturating_add(1);
    if next_hop >= MAX_MAIL_HOP_DEPTH {
      return Err(Error::LoopDepthExceeded);
    }

    let (first_domain, first_rcpts) = domain_groups
      .first()
      .ok_or(Error::Config("no submission recipients"))?;
    let (record, primary_outbox): (MessageRecord, OutboxRecord) = self
      .plane
      .store_outbound_message_with(
        ctx.principal.tenant_id,
        ctx.principal.account_id,
        &OutboundMessageInput {
          envelope_from: ctx.sender,
          envelope_to_li: first_rcpts,
          rcpt_domain: first_domain,
          raw_eml: &submit_raw,
          rfc_message_id: None,
          subject: None,
          bucket_resource_id: self.bucket_resource_id,
          trace_id,
          hop_depth: next_hop,
          now_ms: ctx.now_ms,
        },
        |writer, record, outbox| {
          let mut payload = stage_event_payload(record, outbox.outbox_id, None)?;
          payload.trace_id = outbox.trace_id;
          payload.hop_depth = outbox.hop_depth;
          let ev_ctx = TriggerCtx {
            trace_id: outbox.trace_id,
            hop_depth: outbox.hop_depth,
          };
          let stage = MailEventStage {
            tenant_id: ctx.principal.tenant_id,
            path: path.clone(),
            kind: "send",
            occurrence_id: outbox.outbox_id,
            payload: &payload,
            ctx: &ev_ctx,
            commit_ts: ctx.now_ms,
          };
          stage_mail_event_in_txn(&self.emitter, writer, &stage)?;
          Ok::<(), Error>(())
        },
      )
      .await?;

    let mut last_id = primary_outbox.outbox_id;
    let shared_blob = record.raw_blob_ref()?;
    for (dom, dom_rcpts) in domain_groups.iter().skip(1) {
      let extra_outbox = queue_shared_submit_outbox(
        &self.plane,
        &self.emitter,
        &SharedSubmitOutboxReq {
          tenant_id: ctx.principal.tenant_id,
          domain_id: ctx.principal.domain_id,
          account_id: ctx.principal.account_id,
          message_id: record.message_id,
          envelope_from: ctx.sender,
          rcpt_domain: dom,
          rcpt_li: dom_rcpts,
          raw_blob_ref: shared_blob,
          total_size_byte: record.storage_size_byte,
          trace_id,
          hop_depth: next_hop,
          now_ms: ctx.now_ms,
          event_path: &path,
        },
      )
      .await?;
      last_id = extra_outbox.outbox_id;
    }

    Ok(last_id.to_string())
  }

  /// Discards one in-flight transaction buffer synchronously (queuing spilled object cleanup).
  pub fn abort_tx(&self, _tx: DeliverTx) {}

  /// Discards one in-flight transaction buffer and asynchronously deletes spilled `ObjStore` chunks.
  pub async fn abort_tx_async(&self, mut tx: DeliverTx) {
    if let Some(mut spool) = tx.spool.take() {
      spool.cleanup_async(self.plane.obj()).await;
    }
    self.drain_orphan_spool().await;
  }
}

struct InboundCommitCtx<'a> {
  peer: SocketAddr,
  helo: &'a str,
  sender: &'a str,
  rcpt_li: &'a [(String, MailRouteCtx)],
  hop_depth: u8,
  now_ms: u64,
}

struct SubmitCommitCtx<'a> {
  helo: &'a str,
  sender: &'a str,
  rcpt_li: &'a [String],
  principal: &'a MailPrincipal,
  hop_depth: u8,
  now_ms: u64,
}
