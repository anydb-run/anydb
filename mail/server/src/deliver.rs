//! Streaming SMTP DATA transaction storage for inbound and submission flows.

use std::net::SocketAddr;

use anydb_mail_core::{
  AttachmentInput, InboundMessageInput, MailDomainRecord, MessageRecord, ObjBlobRef,
  OutboundMessageInput, OutboxRecord, blob_ref, placement_for_size,
};
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_type::TenantId;
use anydb_spi_tenant::TriggerCtx;

use crate::{
  MailServer,
  auth::MailPrincipal,
  authcheck::InboundAuthSpi,
  error::{Error, Result},
  events::{MailEventPayload, MailEventStage, commit_event_buffer, stage_mail_event},
  route::{MailRouteCtx, RouteAction, resolve_recipient},
  util::split_mailbox,
};

/// Active SMTP DATA transaction mode.
#[derive(Debug, Clone)]
pub enum DeliverMode {
  /// Port 25 inbound delivery.
  Inbound {
    /// Client peer address.
    peer: SocketAddr,
    /// Client EHLO name.
    helo: String,
    /// Envelope sender.
    sender: String,
    /// Accepted recipients with routing contexts.
    rcpt_li: Vec<(String, MailRouteCtx)>,
    /// Whether TLS was active.
    tls_used: bool,
  },
  /// Port 465/587 authenticated submission.
  Submit {
    /// Client peer address.
    peer: SocketAddr,
    /// Client EHLO name.
    helo: String,
    /// Envelope sender.
    sender: String,
    /// Accepted recipients.
    rcpt_li: Vec<String>,
    /// Authenticated principal.
    principal: MailPrincipal,
    /// Whether TLS was active.
    tls_used: bool,
  },
}

/// Streaming transaction buffer for one DATA command.
#[derive(Debug, Clone)]
pub struct DeliverTx {
  /// Transaction mode and envelope metadata.
  pub mode: DeliverMode,
  /// Accumulated raw message bytes.
  pub buf: Vec<u8>,
}

/// Inbound transaction start request.
pub struct InboundTxReq<'a> {
  /// Client peer address.
  pub peer: SocketAddr,
  /// Client EHLO name.
  pub helo: &'a str,
  /// Envelope sender.
  pub sender: &'a str,
  /// Accepted recipients with routing contexts.
  pub rcpt_li: Vec<(String, MailRouteCtx)>,
  /// Whether TLS was active.
  pub tls_used: bool,
}

/// Submission transaction start request.
pub struct SubmitTxReq<'a> {
  /// Client peer address.
  pub peer: SocketAddr,
  /// Client EHLO name.
  pub helo: &'a str,
  /// Envelope sender.
  pub sender: &'a str,
  /// Accepted recipients.
  pub rcpt_li: Vec<String>,
  /// Authenticated principal.
  pub principal: MailPrincipal,
  /// Whether TLS was active.
  pub tls_used: bool,
}

struct StageReq<'a> {
  tenant_id: TenantId,
  path: String,
  kind: &'a str,
  payload: &'a MailEventPayload,
  now_ms: u64,
  trace_id: u64,
  hop_depth: u8,
}

struct InboundDelivery<'a> {
  peer: SocketAddr,
  helo: &'a str,
  sender: &'a str,
  rcpt: &'a [String],
  route: &'a MailRouteCtx,
  account_id: u64,
  now_ms: u64,
}

struct ForwardReq<'a> {
  tenant_id: TenantId,
  domain_id: u64,
  sender: &'a str,
  target: &'a str,
  now_ms: u64,
}

fn content_type_code(content_type: &str) -> u16 {
  if content_type.eq_ignore_ascii_case("text/plain") {
    1
  } else if content_type.eq_ignore_ascii_case("text/html") {
    2
  } else {
    3
  }
}

fn disposition_code(disposition: Option<&str>) -> u8 {
  if disposition.is_some_and(|value| value.eq_ignore_ascii_case("inline")) {
    1
  } else if disposition.is_some_and(|value| value.eq_ignore_ascii_case("attachment")) {
    2
  } else {
    0
  }
}

fn stage_event_payload(record: &MessageRecord, outbox_id: u64) -> Result<MailEventPayload> {
  Ok(MailEventPayload {
    message_id: record.message_id,
    outbox_id,
    account_id: record.account_id,
    raw_blob_ref: record.raw_blob_ref()?,
    total_size_byte: record.total_size_byte,
    trace_id: 0,
    hop_depth: 0,
  })
}

fn forward_blob_ref(
  bucket_resource_id: u64,
  tenant_id: TenantId,
  raw: &[u8],
) -> Result<(ObjKey, ObjBlobRef)> {
  let key_text = format!(
    "mail/{}/forward/{:016x}",
    tenant_id.get(),
    ihash::hash64(raw)
  );
  let key = ObjKey::parse(&key_text)?;
  let ref_value = blob_ref(
    bucket_resource_id,
    &key_text,
    raw,
    placement_for_size(raw.len()),
  );
  Ok((key, ref_value))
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
    }
  }

  /// Appends one dot-unstuffed chunk while enforcing the configured size limit.
  pub fn append_chunk(&self, tx: &mut DeliverTx, chunk: &[u8]) -> Result<()> {
    if tx.buf.len().saturating_add(chunk.len()) > self.cfg.max_msg_byte {
      return Err(Error::TooLarge);
    }
    tx.buf.extend_from_slice(chunk);
    Ok(())
  }

  async fn stage_and_commit(&self, req: &StageReq<'_>) -> Result<()> {
    let ctx = TriggerCtx {
      trace_id: req.trace_id,
      hop_depth: req.hop_depth,
    };
    let stage = MailEventStage {
      tenant_id: req.tenant_id,
      path: req.path.clone(),
      kind: req.kind,
      payload: req.payload,
      ctx: &ctx,
      commit_ts: req.now_ms,
    };
    let buffer = stage_mail_event(&self.emitter, &stage)?;
    commit_event_buffer(self.plane.store(), buffer).await
  }

  async fn deliver_inbound_mailbox(
    &self,
    tx: &DeliverTx,
    delivery: &InboundDelivery<'_>,
  ) -> Result<MessageRecord> {
    let raw = &tx.buf;
    let parsed = anydb_mail_core::parse_mail_raw(raw)?;
    let mask = self
      .verifier
      .verify(delivery.peer, delivery.helo, delivery.sender, raw)
      .await;
    let rfc_message_id = parsed.message_id.clone().unwrap_or_default();
    let subject = parsed.subject.clone().unwrap_or_default();
    let snippet = parsed.snippet.clone();
    let mut attachments = Vec::with_capacity(parsed.attachment_li.len());
    let mut data_li = Vec::with_capacity(parsed.attachment_li.len());
    for meta in &parsed.attachment_li {
      let start = usize::try_from(meta.offset).unwrap_or(usize::MAX);
      let len = usize::try_from(meta.len).unwrap_or(usize::MAX);
      let end = start.saturating_add(len);
      if start > raw.len() || end > raw.len() {
        return Err(Error::Config("attachment range exceeds raw message"));
      }
      data_li.push(&raw[start..end]);
    }
    for (meta, data) in parsed.attachment_li.iter().zip(data_li.iter()) {
      attachments.push(AttachmentInput {
        file_name: meta.file_name.as_deref().unwrap_or("attachment.bin"),
        content_type_code: content_type_code(&meta.content_type),
        content_type_raw: Some(meta.content_type.as_str()),
        disposition: disposition_code(meta.disposition.as_deref()),
        data,
      });
    }
    let input = InboundMessageInput {
      bucket_resource_id: self.bucket_resource_id,
      envelope_from: delivery.sender,
      envelope_to_li: delivery.rcpt,
      rfc_message_id: &rfc_message_id,
      subject: &subject,
      snippet: &snippet,
      auth_result_mask: mask,
      raw_eml: raw,
      now_ms: delivery.now_ms,
    };
    let record = self
      .plane
      .store_inbound_message(
        delivery.route.tenant_id,
        delivery.account_id,
        &input,
        &attachments,
      )
      .await?;
    let mut payload = stage_event_payload(&record, 0)?;
    payload.trace_id = record.message_id;
    let path = format!(
      "mail/{}/{local}#receive",
      delivery.route.domain_norm,
      local = delivery.route.local_norm
    );
    let stage = StageReq {
      tenant_id: delivery.route.tenant_id,
      path,
      kind: "receive",
      payload: &payload,
      now_ms: delivery.now_ms,
      trace_id: record.message_id,
      hop_depth: 0,
    };
    if let Err(err) = self.stage_and_commit(&stage).await {
      let _ = self
        .plane
        .delete_message(
          delivery.route.tenant_id,
          delivery.account_id,
          record.message_id,
        )
        .await;
      return Err(err);
    }
    Ok(record)
  }

  async fn queue_forward(&self, tx: &DeliverTx, req: &ForwardReq<'_>) -> Result<OutboxRecord> {
    let Some((_, target_domain)) = split_mailbox(req.target)? else {
      return Err(Error::Config("invalid forward target"));
    };
    let raw = &tx.buf;
    let (key, raw_blob_ref) = forward_blob_ref(self.bucket_resource_id, req.tenant_id, raw)?;
    let _ = self.plane.obj().put(&key, raw, PutCond::overwrite()).await?;
    let target_li = vec![req.target.to_owned()];
    let outbox = self
      .plane
      .create_outbox(&anydb_mail_core::OutboxReq {
        tenant_id: req.tenant_id,
        domain_id: req.domain_id,
        account_id: None,
        message_id: 0,
        envelope_from: req.sender,
        rcpt_domain: &target_domain,
        rcpt_to_li: &target_li,
        raw_blob_ref,
        trace_id: ihash::hash64(raw),
        hop_depth: 0,
        now_ms: req.now_ms,
      })
      .await?;
    let payload = MailEventPayload {
      message_id: 0,
      outbox_id: outbox.outbox_id,
      account_id: 0,
      raw_blob_ref,
      total_size_byte: raw.len() as u64,
      trace_id: outbox.trace_id,
      hop_depth: outbox.hop_depth,
    };
    let stage = StageReq {
      tenant_id: req.tenant_id,
      path: format!("mail/{target_domain}/{}#send", req.target),
      kind: "send",
      payload: &payload,
      now_ms: req.now_ms,
      trace_id: outbox.trace_id,
      hop_depth: outbox.hop_depth,
    };
    self.stage_and_commit(&stage).await?;
    Ok(outbox)
  }

  /// Finalizes one inbound or submission DATA transaction.
  pub async fn commit_tx(&self, tx: DeliverTx) -> Result<String> {
    let now_ms = anydb_mail_core::current_ms();
    match &tx.mode {
      DeliverMode::Inbound {
        peer,
        helo,
        sender,
        rcpt_li,
        tls_used,
      } => {
        let _ = tls_used;
        if rcpt_li.is_empty() {
          return Err(Error::Config("no accepted recipients"));
        }
        let recipients: Vec<String> = rcpt_li.iter().map(|(rcpt, _)| rcpt.clone()).collect();
        let mut last_id = 0_u64;
        for (recipient, route) in rcpt_li {
          match &route.action {
            RouteAction::Mailbox { account_id } => {
              let delivery = InboundDelivery {
                peer: *peer,
                helo,
                sender,
                rcpt: &recipients,
                route,
                account_id: *account_id,
                now_ms,
              };
              let record = self.deliver_inbound_mailbox(&tx, &delivery).await?;
              last_id = record.message_id;
            }
            RouteAction::Forward { target } => {
              let Some((tenant_id, domain_id, ..)) =
                resolve_recipient(&self.plane, recipient).await?
              else {
                return Err(Error::NotFound);
              };
              let outbox = self
                .queue_forward(
                  &tx,
                  &ForwardReq {
                    tenant_id,
                    domain_id,
                    sender,
                    target,
                    now_ms,
                  },
                )
                .await?;
              last_id = outbox.outbox_id;
            }
            RouteAction::Worker { target } => {
              let payload = MailEventPayload {
                message_id: 0,
                outbox_id: 0,
                account_id: 0,
                raw_blob_ref: ObjBlobRef::default(),
                total_size_byte: tx.buf.len() as u64,
                trace_id: ihash::hash64(tx.buf.as_slice()),
                hop_depth: 0,
              };
              let stage = StageReq {
                tenant_id: route.tenant_id,
                path: format!(
                  "mail/{}/{}/{}#receive",
                  route.domain_norm, route.local_norm, target
                ),
                kind: "receive",
                payload: &payload,
                now_ms,
                trace_id: payload.trace_id,
                hop_depth: 0,
              };
              self.stage_and_commit(&stage).await?;
              last_id = payload.trace_id & 0x7fff_ffff;
            }
          }
        }
        Ok(last_id.to_string())
      }
      DeliverMode::Submit {
        sender,
        rcpt_li,
        principal,
        tls_used,
        ..
      } => {
        let _ = tls_used;
        if rcpt_li.is_empty() {
          return Err(Error::Config("no submission recipients"));
        }
        let domain: MailDomainRecord = self
          .plane
          .get_domain(principal.tenant_id, principal.domain_id)
          .await?
          .ok_or(Error::NotFound)?;
        let check = self
          .plane
          .get_domain_check(principal.tenant_id, principal.domain_id)
          .await?;
        if !domain.user_send_enabled
          || !check.is_some_and(|check| {
            check.send_gate_ok && check.verify_state == anydb_mail_core::VERIFY_VERIFIED
          })
        {
          return Err(Error::PermissionDenied);
        }
        let Some((sender_local, _)) = split_mailbox(sender)? else {
          return Err(Error::Config("invalid submission sender"));
        };
        let mut last_id = 0_u64;
        for recipient in rcpt_li {
          let Some((_, recipient_domain)) = split_mailbox(recipient)? else {
            return Err(Error::Config("invalid submission recipient"));
          };
          let rcpt_only = [recipient.clone()];
          let (record, outbox): (MessageRecord, OutboxRecord) = self
            .plane
            .store_outbound_message(
              principal.tenant_id,
              principal.account_id,
              &OutboundMessageInput {
                envelope_from: sender,
                envelope_to_li: &rcpt_only,
                rcpt_domain: &recipient_domain,
                raw_eml: &tx.buf,
                rfc_message_id: None,
                subject: None,
                bucket_resource_id: self.bucket_resource_id,
                trace_id: ihash::hash64(tx.buf.as_slice()),
                hop_depth: 1,
                now_ms,
              },
            )
            .await?;
          let mut payload = stage_event_payload(&record, outbox.outbox_id)?;
          payload.trace_id = outbox.trace_id;
          payload.hop_depth = outbox.hop_depth;
          let stage = StageReq {
            tenant_id: principal.tenant_id,
            path: format!("mail/{}/{sender_local}#send", domain.domain_norm),
            kind: "send",
            payload: &payload,
            now_ms,
            trace_id: outbox.trace_id,
            hop_depth: outbox.hop_depth,
          };
          if let Err(err) = self.stage_and_commit(&stage).await {
            let _ = self
              .plane
              .delete_message(principal.tenant_id, principal.account_id, record.message_id)
              .await;
            return Err(err);
          }
          last_id = outbox.outbox_id;
        }
        Ok(last_id.to_string())
      }
    }
  }

  /// Discards one in-flight transaction buffer.
  pub fn abort_tx(&self, _tx: DeliverTx) {}
}
