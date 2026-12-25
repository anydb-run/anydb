//! Streaming SMTP DATA transaction storage for inbound and submission flows (`ML12`..`ML26`).

use core::{fmt, mem::take};
use std::{
  env::temp_dir,
  fs::{File, OpenOptions, remove_file},
  io::{Read as _, Seek as _, SeekFrom, Write as _},
  net::SocketAddr,
  path::PathBuf,
  process::id as process_id,
};

use anydb_mail_core::{
  AttachmentInput, InboundMessageInput, MAX_MAIL_HOP_DEPTH, MailDomainRecord, MessageRecord,
  OutboundMessageInput, OutboxRecord, SUPPRESS_COMPLAINT, SuppressRecipientReq, VERIFY_VERIFIED,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{DatabaseId, SchemaId};
use ihash::{HashSet as IHashSet, HashSetExt as _};
use mail_auth_core::DmarcPolicyAction;
use mime_stream::{MimeParser, ParsedMail, ParserCfg};

use crate::{
  MailServer,
  arf::{
    INLINE_SPOOL_CAP_BYTE, MemReservation, count_received_headers, parse_arf_feedback,
    prepare_submit_message, verify_submit_sender_ownership,
  },
  auth::MailPrincipal,
  authcheck::{InboundAuthInput, InboundAuthSpi},
  error::{Error, Result},
  events::{MailEventPayload, MailEventStage, stage_mail_event_in_txn},
  forward::{
    ForwardDispatchReq, SharedSubmitOutboxReq, WorkerDispatchReq, dispatch_forward,
    dispatch_worker, queue_shared_submit_outbox,
  },
  route::{MailRouteCtx, RouteAction, resolve_recipient},
  util::split_mailbox,
};

/// Quarantine message flag bit persisted when DMARC evaluates `p=quarantine` (`ML15`).
pub const FLAG_DMARC_QUARANTINE: u32 = 1 << 4;
/// Quarantined Junk folder identifier persisted on `p=quarantine` (`ML15`).
pub const FOLDER_JUNK_QUARANTINE: u32 = 4;

pub(crate) struct SpoolFile {
  path: PathBuf,
  file: File,
}

impl SpoolFile {
  fn create(seq: u64) -> Result<Self> {
    let pid = process_id();
    let path = temp_dir().join(format!("anydb_mail_spool_{pid}_{seq}.eml"));
    let file = OpenOptions::new()
      .create_new(true)
      .read(true)
      .write(true)
      .open(&path)
      .map_err(|_| Error::Config("failed to open message spool file"))?;
    Ok(Self { path, file })
  }

  fn write_all(&mut self, data: &[u8]) -> Result<()> {
    self
      .file
      .write_all(data)
      .map_err(|_| Error::Config("failed to write message spool file"))
  }

  fn read_all(&mut self, expected_len: usize) -> Result<Vec<u8>> {
    self
      .file
      .flush()
      .map_err(|_| Error::Config("failed to flush message spool file"))?;
    self
      .file
      .seek(SeekFrom::Start(0))
      .map_err(|_| Error::Config("failed to seek message spool file"))?;
    let mut out = Vec::with_capacity(expected_len);
    self
      .file
      .read_to_end(&mut out)
      .map_err(|_| Error::Config("failed to read message spool file"))?;
    Ok(out)
  }
}

impl Drop for SpoolFile {
  fn drop(&mut self) {
    let _ = remove_file(&self.path);
  }
}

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

/// Streaming transaction buffer for one DATA command (`ML13`).
pub struct DeliverTx {
  /// Transaction mode and envelope metadata.
  pub mode: DeliverMode,
  /// Inline raw message bytes up to `INLINE_SPOOL_CAP_BYTE` (256 KiB).
  pub buf: Vec<u8>,
  pub(crate) spool: Option<SpoolFile>,
  pub(crate) total_len: usize,
  pub(crate) parser: Option<MimeParser>,
  pub(crate) mem_res: Option<MemReservation>,
  pub(crate) hop_depth: u8,
}

impl fmt::Debug for DeliverTx {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("DeliverTx")
      .field("mode", &self.mode)
      .field("total_len", &self.total_len)
      .field("spilled", &self.spool.is_some())
      .field("hop_depth", &self.hop_depth)
      .finish()
  }
}

impl DeliverTx {
  /// Overrides the causal hop depth propagated into forwards/outbox/worker events (`ML19`).
  #[must_use]
  pub const fn with_hop_depth(mut self, hop_depth: u8) -> Self {
    self.hop_depth = hop_depth;
    self
  }

  /// Returns true once buffered payload exceeded inline cap and spilled to temporary disk spool.
  #[must_use]
  pub const fn is_spilled(&self) -> bool {
    self.spool.is_some()
  }

  /// Returns total accumulated raw message byte count.
  #[must_use]
  pub const fn total_len(&self) -> usize {
    self.total_len
  }

  fn finish_stream(mut self) -> Result<(Vec<u8>, ParsedMail)> {
    let parsed = match self.parser.take() {
      Some(p) => p
        .finish()
        .map_err(|_| Error::Config("malformed mime payload"))?,
      None => ParsedMail::default(),
    };
    let raw = match self.spool.as_mut() {
      Some(spool) => spool.read_all(self.total_len)?,
      None => take(&mut self.buf),
    };
    Ok((raw, parsed))
  }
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

fn build_attachments<'a>(
  raw: &'a [u8],
  parsed: &'a ParsedMail,
) -> Result<Vec<AttachmentInput<'a>>> {
  let mut attachments = Vec::with_capacity(parsed.attachment_li.len());
  for meta in &parsed.attachment_li {
    let start = usize::try_from(meta.offset).unwrap_or(usize::MAX);
    let len = usize::try_from(meta.len).unwrap_or(usize::MAX);
    let end = start.saturating_add(len);
    if start > raw.len() || end > raw.len() {
      return Err(Error::Config("attachment range exceeds raw message"));
    }
    attachments.push(AttachmentInput {
      file_name: meta.file_name.as_deref().unwrap_or("attachment.bin"),
      content_type_code: content_type_code(&meta.content_type),
      content_type_raw: Some(meta.content_type.as_str()),
      disposition: disposition_code(meta.disposition.as_deref()),
      data: &raw[start..end],
    });
  }
  Ok(attachments)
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

  /// Appends one dot-unstuffed chunk with bounded memory budget and incremental MIME parse (`ML13`).
  pub fn append_chunk(&self, tx: &mut DeliverTx, chunk: &[u8]) -> Result<()> {
    let next_total = tx.total_len.checked_add(chunk.len()).ok_or(Error::TooLarge)?;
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
    if tx.spool.is_none() && next_total <= INLINE_SPOOL_CAP_BYTE {
      mem_res.grow(chunk.len(), self.cfg.mem_budget_byte)?;
      tx.buf.extend_from_slice(chunk);
    } else {
      if tx.spool.is_none() {
        let seq = self.spool_seq.get().saturating_add(1);
        self.spool_seq.set(seq);
        let mut spool = SpoolFile::create(seq)?;
        if !tx.buf.is_empty() {
          spool.write_all(&tx.buf)?;
          tx.buf = Vec::new();
        }
        mem_res.release_all();
        tx.spool = Some(spool);
      }
      if let Some(spool) = tx.spool.as_mut() {
        spool.write_all(chunk)?;
      }
    }
    tx.total_len = next_total;
    Ok(())
  }

  /// Finalizes one inbound or submission DATA transaction.
  pub async fn commit_tx(&self, tx: DeliverTx) -> Result<String> {
    self.commit_tx_at(tx, anydb_mail_core::current_ms()).await
  }

  /// Finalizes one inbound or submission DATA transaction at an explicit timestamp.
  pub async fn commit_tx_at(&self, tx: DeliverTx, now_ms: u64) -> Result<String> {
    let hop_depth = tx.hop_depth;
    let mode = tx.mode.clone();
    let (raw, parsed) = tx.finish_stream()?;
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
    if auth_report.dmarc_temp_err && self.cfg.strict_dmarc_temp_err {
      return Err(Error::TempError("DMARC DNS lookup failed"));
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

    // Check RFC 5965 ARF/FBL complaint report (`ML26`).
    let trace_id = ihash::hash64(raw);
    if let Some(arf) = parse_arf_feedback(raw)
      && let Some((_, primary_route)) = unique_routes.first()
    {
      let detail = format!("arf:{}", arf.feedback_type);
      for complainer in &arf.original_rcpt_to_li {
        let _ = self
          .plane
          .suppress_recipient(&SuppressRecipientReq {
            tenant_id: primary_route.tenant_id,
            account_id: 0,
            rcpt: complainer,
            reason: SUPPRESS_COMPLAINT,
            detail: &detail,
            now_ms: ctx.now_ms,
          })
          .await;
      }
      let path = format!("mail/{}/complaint", primary_route.domain_norm);
      let payload = MailEventPayload {
        message_id: 0,
        outbox_id: 0,
        account_id: 0,
        raw_blob_ref: anydb_mail_core::ObjBlobRef::default(),
        total_size_byte: raw.len() as u64,
        trace_id,
        hop_depth: ctx.hop_depth,
      };
      let ev_ctx = TriggerCtx {
        trace_id,
        hop_depth: ctx.hop_depth,
      };
      self
        .plane
        .with_raw_txn(primary_route.tenant_id, OutboxRecord::TABLE, |writer| {
          let stage = MailEventStage {
            tenant_id: primary_route.tenant_id,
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
          let path = format!("mail/{}/{}", route.domain_norm, route.local_norm);
          let record = self
            .plane
            .store_inbound_message_with(
              route.tenant_id,
              *account_id,
              &input,
              &attachments,
              |writer, record| {
                let mut payload = stage_event_payload(record, 0)?;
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
          if is_quarantined {
            let mut txn = self
              .plane
              .rel()
              .begin(
                route.tenant_id,
                DatabaseId::new(1),
                SchemaId::new(1),
                MessageRecord::TABLE,
              )
              .await?;
            let probe = MessageRecord {
              tenant_id: route.tenant_id.get(),
              account_id: *account_id,
              message_id: record.message_id,
              ..MessageRecord::default()
            };
            let key = probe.key();
            if let Some(mut row) = MessageRecord::get(&txn, &key).await? {
              row.flag_mask |= FLAG_DMARC_QUARANTINE;
              row.folder_id = FOLDER_JUNK_QUARANTINE;
              MessageRecord::put(&mut txn, &row).await?;
              txn.commit().await?;
            }
          }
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

  async fn commit_submit(&self, ctx: SubmitCommitCtx<'_>, raw: &[u8]) -> Result<String> {
    if ctx.rcpt_li.is_empty() {
      return Err(Error::Config("no submission recipients"));
    }
    verify_submit_sender_ownership(ctx.principal, ctx.sender, raw)?;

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
      if let Some((_, list)) = domain_groups.iter_mut().find(|(dom, _)| dom == &rcpt_domain) {
        list.push(norm);
      } else {
        domain_groups.push((rcpt_domain, vec![norm]));
      }
    }

    let trace_id = ihash::hash64(raw);
    let submit_raw =
      prepare_submit_message(raw, ctx.helo, &self.cfg.hostname, ctx.sender, ctx.now_ms, trace_id);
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
          let mut payload = stage_event_payload(record, outbox.outbox_id)?;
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
          total_size_byte: record.total_size_byte,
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

  /// Discards one in-flight transaction buffer.
  pub fn abort_tx(&self, _tx: DeliverTx) {}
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
