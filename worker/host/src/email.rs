//! In-process Email Workers host policy adapter over [`EmailBinding`] and
//! R03 `trigger_error` diagnostics.

use std::cell::RefCell;

use anydb_rel_sys::{TriggerErrorRecord, TriggerErrorRecordKey};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelStaticTable, RelTxn};
use anydb_spi_tenant::{DEFAULT_MAX_DEPTH, TriggerCtx, sys_table_id};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use anydb_spi_worker::{
  EMAIL_HDR_ENVELOPE_BCC, EMAIL_HDR_RAW_MIME, EmailBinding, EmailBindingSpec, EmailBlobRef,
  HeaderItem, InboundEmailAction, InboundEmailEvent, OutboundEmailReq, OutboundEmailRes, WorkerErr,
  WorkerResult,
};
use anydb_store::KvRelEngine;
use hio_exec::try_wall_clock_ms;
use smtp_codec::{
  collect_outbound_recipients as collect_recipients_codec, collect_raw_sender_domains,
  reject_reserved_raw_mime_headers, should_suppress_auto_reply_iter, split_mailbox_norm,
  validate_raw_mime,
};

use crate::{
  bridge::trigger_error_rel_engine,
  email_mime::{
    EmailAddress, EmailMessageBuilder, EmailReplyMessageBuilder, reject_ctl_or_nul,
    validate_rfc5322_header_name,
  },
};

const LOOP_DEPTH_ERROR_CODE: u16 = 1001;
const MAX_READ_CHUNK_BYTE: usize = 4 * 1024 * 1024;
/// Default maximum raw RFC 5322 / MIME outbound email byte size (`25 MiB`).
const MAX_RAW_MIME_BYTE: usize = 25 * 1024 * 1024;
const EMAIL_ERROR_ID_TAG: u64 = 0x454d_4149_4c00_0000;
const MAX_ERROR_ID_PROBE: u64 = 64;
const WALL_CLOCK_UNAVAILABLE: &str = "hio runtime wall clock unavailable";

/// Options controlling causal trigger metadata and forwarding policy on an
/// [`InboundEmailEvent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InboundEventOpts {
  /// Causal trigger context (`trace_id` and `hop_depth`).
  pub ctx: TriggerCtx,
  /// Whether `message.forward()` is permitted for this inbound event.
  pub can_be_forwarded: bool,
}

impl Default for InboundEventOpts {
  fn default() -> Self {
    Self {
      ctx: TriggerCtx::new(0),
      can_be_forwarded: true,
    }
  }
}

/// Per-core host adapter enforcing Email Workers binding policies and loop
/// depth diagnostics on top of any [`EmailBinding`] backend.
pub struct EmailHostAdapter<E, S> {
  inner: E,
  rel: KvRelEngine<S>,
  tenant_id: TenantId,
  binding_li: Vec<EmailBindingSpec>,
  max_depth: u8,
  max_raw_mime_byte: usize,
  send_cnt: RefCell<Vec<u32>>,
}

impl<E: EmailBinding, S: KvStore + Clone> EmailHostAdapter<E, S> {
  /// Creates an email host adapter over one [`EmailBinding`] implementation
  /// and backing `KvStore` (used for R03 `trigger_error` diagnostics).
  pub fn new(inner: E, store: S, tenant_id: TenantId, binding_li: Vec<EmailBindingSpec>) -> Self {
    let send_cnt = vec![0; binding_li.len()];
    Self {
      inner,
      rel: trigger_error_rel_engine(store),
      tenant_id,
      binding_li,
      max_depth: DEFAULT_MAX_DEPTH,
      max_raw_mime_byte: MAX_RAW_MIME_BYTE,
      send_cnt: RefCell::new(send_cnt),
    }
  }

  /// Overrides the maximum allowed trigger hop depth for outbound sends.
  #[must_use]
  pub fn with_max_depth(mut self, max_depth: u8) -> Self {
    self.max_depth = max_depth;
    self
  }

  /// Overrides the maximum allowed raw RFC 5322 / MIME payload size in bytes.
  #[must_use]
  pub fn with_max_raw_mime_byte(mut self, max_raw_mime_byte: usize) -> Self {
    self.max_raw_mime_byte = max_raw_mime_byte.max(1);
    self
  }

  /// Returns total accepted recipient sends observed on `binding`.
  #[must_use]
  pub fn sent_count(&self, binding: &str) -> u32 {
    self
      .binding_idx(binding)
      .ok()
      .and_then(|idx| self.send_cnt.borrow().get(idx).copied())
      .unwrap_or(0)
  }

  fn binding_idx(&self, binding: &str) -> WorkerResult<usize> {
    self
      .binding_li
      .iter()
      .position(|spec| spec.binding.as_ref() == binding)
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("unknown email binding")))
  }

  fn domain_allowed(&self, spec: &EmailBindingSpec, domain: &str) -> bool {
    spec.allow_domain_li.iter().any(|allowed| {
      let allowed = allowed.trim().trim_end_matches('.').to_ascii_lowercase();
      !allowed.is_empty()
        && (domain.eq_ignore_ascii_case(&allowed)
          || domain
            .strip_suffix(&allowed)
            .is_some_and(|prefix| prefix.ends_with('.')))
    })
  }

  async fn record_loop_depth_error(&self, ctx: TriggerCtx) -> WorkerResult<()> {
    // The diagnostic timestamp comes from the executor clock, so a persisted
    // row never records host time and never falls back to the 1970 epoch.
    let occurred_ms = try_wall_clock_ms()
      .map_err(|_| WorkerErr::InvalidState(Box::from(WALL_CLOCK_UNAVAILABLE)))?;
    let mut txn = self
      .rel
      .begin(
        self.tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::TRIGGER_ERROR,
      )
      .await
      .map_err(|err| WorkerErr::Db(err.to_string().into()))?;
    // Email diagnostics live in a tagged key space so they never overwrite
    // trigger rows keyed by sequential outbox event identifiers.
    let base_id = (ctx.trace_id.max(1) ^ EMAIL_ERROR_ID_TAG).max(1);
    let existing = TriggerErrorRecord::get(
      &txn,
      &TriggerErrorRecordKey {
        tenant_id: self.tenant_id.get(),
        error_id: base_id,
      },
    )
    .await
    .map_err(|err| WorkerErr::Db(err.to_string().into()))?;
    let error_id = if existing.is_none() {
      base_id
    } else {
      let mut resolved = None;
      for offset in 0..MAX_ERROR_ID_PROBE {
        let candidate = base_id.wrapping_add(offset).max(1);
        let occupied = TriggerErrorRecord::get(
          &txn,
          &TriggerErrorRecordKey {
            tenant_id: self.tenant_id.get(),
            error_id: candidate,
          },
        )
        .await
        .map_err(|err| WorkerErr::Db(err.to_string().into()))?;
        if occupied.is_none() {
          resolved = Some(candidate);
          break;
        }
      }
      resolved.unwrap_or_else(|| base_id.wrapping_add(MAX_ERROR_ID_PROBE).max(1))
    };
    let row = TriggerErrorRecord {
      error_id,
      tenant_id: self.tenant_id.get(),
      rule_id: 0,
      event_id: ctx.trace_id,
      hop_depth: ctx.hop_depth,
      code: LOOP_DEPTH_ERROR_CODE,
      message: "LOOP_DEPTH_EXCEEDED".to_owned(),
      occurred_ms,
    };
    TriggerErrorRecord::put(&mut txn, &row)
      .await
      .map_err(|err| WorkerErr::Db(err.to_string().into()))?;
    txn
      .commit()
      .await
      .map(|_| ())
      .map_err(|err| WorkerErr::Db(err.to_string().into()))
  }

  fn validate_raw_mime_sender_domains(
    &self,
    spec: &EmailBindingSpec,
    raw: &[u8],
  ) -> WorkerResult<()> {
    for sender in
      collect_raw_sender_domains(raw).map_err(|msg| WorkerErr::EmailDenied(msg.into_boxed_str()))?
    {
      if !self.domain_allowed(spec, &sender.domain) {
        return Err(WorkerErr::EmailDenied(
          format!("raw MIME {} domain not in binding allowlist", sender.header).into_boxed_str(),
        ));
      }
    }
    Ok(())
  }

  /// Validates binding policy and loop depth, then delegates outbound send.
  pub async fn send_email(
    &self,
    binding: &str,
    req: OutboundEmailReq,
    ctx: TriggerCtx,
  ) -> WorkerResult<OutboundEmailRes> {
    self.send_email_inner(binding, req, ctx, false).await
  }

  async fn send_email_inner(
    &self,
    binding: &str,
    req: OutboundEmailReq,
    ctx: TriggerCtx,
    allow_internal_bcc: bool,
  ) -> WorkerResult<OutboundEmailRes> {
    let binding_idx = self.binding_idx(binding)?;
    let spec = &self.binding_li[binding_idx];
    if spec.max_send_per_call == 0 {
      return Err(WorkerErr::EmailDenied(Box::from(
        "email binding send limit is zero",
      )));
    }
    reject_ctl_or_nul("from", &req.from)?;
    reject_ctl_or_nul("to", &req.to)?;
    reject_ctl_or_nul("subject", &req.subject)?;
    for hdr in &req.header_li {
      validate_rfc5322_header_name(&hdr.name)?;
      reject_ctl_or_nul(&hdr.name, &hdr.val)?;
      if hdr.name.eq_ignore_ascii_case("bcc") {
        return Err(WorkerErr::EmailDenied(Box::from(
          "Bcc header is forbidden; use bcc builder field",
        )));
      }
      if !allow_internal_bcc && hdr.name.eq_ignore_ascii_case(EMAIL_HDR_ENVELOPE_BCC) {
        return Err(WorkerErr::EmailDenied(Box::from(
          "internal envelope bcc header is forbidden",
        )));
      }
      if hdr.name.eq_ignore_ascii_case("from") {
        return Err(WorkerErr::EmailDenied(Box::from(
          "From header override is forbidden",
        )));
      }
    }
    if req.is_raw_mime() {
      if req.body.len() > self.max_raw_mime_byte {
        return Err(WorkerErr::BodyTooLarge {
          limit: self.max_raw_mime_byte,
        });
      }
      validate_raw_mime_bytes(&req.body)?;
      self.validate_raw_mime_sender_domains(spec, &req.body)?;
    }
    let (_from_local, from_domain) = split_mailbox_norm(&req.from)
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("invalid mailbox address")))?;
    if !self.domain_allowed(spec, &from_domain) {
      return Err(WorkerErr::EmailDenied(Box::from(
        "sender domain not in binding allowlist",
      )));
    }
    let rcpt_cnt = collect_outbound_recipients(&req)?.len();
    if rcpt_cnt == 0 {
      return Err(WorkerErr::EmailDenied(Box::from(
        "outbound email has no recipients",
      )));
    }
    let max_per_call = usize::try_from(spec.max_send_per_call)
      .map_err(|_| WorkerErr::EmailDenied(Box::from("invalid send limit")))?;
    if rcpt_cnt > max_per_call {
      return Err(WorkerErr::EmailDenied(Box::from(
        "recipient count exceeds binding limit",
      )));
    }
    if ctx.hop_depth >= self.max_depth {
      self.record_loop_depth_error(ctx).await?;
      return Err(WorkerErr::LoopDepthExceeded);
    }
    let res = self.inner.send_email(binding, req, ctx).await?;
    let delta = res.accepted.max(1);
    let mut cnt = self.send_cnt.borrow_mut();
    if let Some(slot) = cnt.get_mut(binding_idx) {
      *slot = slot.saturating_add(delta);
    }
    Ok(res)
  }

  /// Validates and sends a composed [`EmailMessageBuilder`] through `binding`,
  /// routing `to`, `cc`, and `bcc` envelope recipients without emitting `Bcc:` headers.
  pub async fn send_built_email(
    &self,
    binding: &str,
    builder: EmailMessageBuilder,
    ctx: TriggerCtx,
  ) -> WorkerResult<OutboundEmailRes> {
    let built = builder.build(ctx.trace_id.max(1))?;
    let mut header_li = built.header_li;
    if !built.bcc_rcpt_li.is_empty() {
      header_li.push(HeaderItem::new(
        EMAIL_HDR_ENVELOPE_BCC,
        built.bcc_rcpt_li.join(","),
      ));
    }
    let req = OutboundEmailReq {
      from: built.from,
      to: built.to_rcpt_li.join(",").into_boxed_str(),
      subject: built.subject,
      body: built.body,
      header_li,
    };
    self.send_email_inner(binding, req, ctx, true).await
  }

  /// Sends a pre-built RFC 5322 + MIME message (`EmailMessage(from, to, raw)`).
  pub async fn send_raw_email(
    &self,
    binding: &str,
    from: &str,
    to: &str,
    raw_eml: Vec<u8>,
    ctx: TriggerCtx,
  ) -> WorkerResult<OutboundEmailRes> {
    let from_addr = EmailAddress::parse(from)?;
    let to_addr = EmailAddress::parse(to)?;
    validate_raw_mime_bytes(&raw_eml)?;
    let req = OutboundEmailReq {
      from: from_addr.email,
      to: to_addr.email,
      subject: Box::from(""),
      body: raw_eml,
      header_li: vec![HeaderItem::new(EMAIL_HDR_RAW_MIME, "1")],
    };
    self.send_email(binding, req, ctx).await
  }

  /// Builds a threaded RFC 3834 [`InboundEmailAction::Reply`] for an inbound email event,
  /// rejecting auto-replies when RFC 3834 or Null Reverse-Path guards trigger.
  pub fn build_reply_action(
    &self,
    event: &InboundEmailEvent,
    builder: EmailReplyMessageBuilder,
  ) -> WorkerResult<InboundEmailAction> {
    if should_suppress_auto_reply(&event.from, &event.header_li) {
      return Err(WorkerErr::EmailDenied(Box::from(
        "auto-reply suppressed by RFC 3834 guard",
      )));
    }
    let orig_msg_id = event
      .header_li
      .iter()
      .find(|h| h.name.eq_ignore_ascii_case("message-id"))
      .map(|h| h.val.as_ref());
    let orig_refs = event
      .header_li
      .iter()
      .find(|h| h.name.eq_ignore_ascii_case("references"))
      .map(|h| h.val.as_ref());
    let seed = event.trace_id.max(event.message_id).max(1);
    let built = builder.build_reply(&event.from, orig_msg_id, orig_refs, seed)?;
    Ok(InboundEmailAction::Reply {
      body: built.raw_eml,
    })
  }

  /// Validates bounded range and tenant ownership, then reads raw `.eml` bytes.
  pub async fn read_email_raw(
    &self,
    blob: &EmailBlobRef,
    offset: u64,
    len: usize,
  ) -> WorkerResult<Vec<u8>> {
    if len > MAX_READ_CHUNK_BYTE {
      return Err(WorkerErr::BodyTooLarge {
        limit: MAX_READ_CHUNK_BYTE,
      });
    }
    if self.binding_li.is_empty() {
      return Err(WorkerErr::EmailDenied(Box::from(
        "no email bindings configured",
      )));
    }
    if blob.tenant_id != self.tenant_id {
      return Err(WorkerErr::EmailDenied(Box::from(
        "email blob tenant mismatch",
      )));
    }
    let len_u64 = u64::try_from(len).map_err(|_| WorkerErr::BodyTooLarge {
      limit: MAX_READ_CHUNK_BYTE,
    })?;
    let end = offset
      .checked_add(len_u64)
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("range overflow")))?;
    if end > blob.len {
      return Err(WorkerErr::EmailDenied(Box::from(
        "range outside raw message",
      )));
    }
    if len == 0 {
      return Ok(Vec::new());
    }
    self.inner.read_email_raw(blob, offset, len).await
  }

  /// Builds a structured inbound event from one decoded email binding invocation.
  pub fn inbound_event(
    &self,
    blob: EmailBlobRef,
    from: &str,
    to: &str,
  ) -> WorkerResult<InboundEmailEvent> {
    self.inbound_event_with_forward_flag(blob, from, to, InboundEventOpts::default())
  }

  /// Builds an inbound event carrying an explicit causal trigger context.
  pub fn inbound_event_ctx(
    &self,
    blob: EmailBlobRef,
    from: &str,
    to: &str,
    trace_id: u64,
    hop_depth: u8,
  ) -> WorkerResult<InboundEmailEvent> {
    self.inbound_event_with_forward_flag(
      blob,
      from,
      to,
      InboundEventOpts {
        ctx: TriggerCtx {
          trace_id,
          hop_depth,
        },
        can_be_forwarded: true,
      },
    )
  }

  /// Builds an inbound event carrying causal trigger context and `can_be_forwarded`.
  pub fn inbound_event_with_forward_flag(
    &self,
    blob: EmailBlobRef,
    from: &str,
    to: &str,
    opts: InboundEventOpts,
  ) -> WorkerResult<InboundEmailEvent> {
    Ok(InboundEmailEvent {
      tenant_id: blob.tenant_id,
      message_id: blob.message_id,
      from: from.into(),
      to: to.into(),
      header_li: Vec::new(),
      raw_size_byte: blob.len,
      can_be_forwarded: opts.can_be_forwarded,
      blob,
      trace_id: opts.ctx.trace_id,
      hop_depth: opts.ctx.hop_depth,
    })
  }

  /// Validates tenant ownership, mailbox syntax, and binding domain allowlist,
  /// then delegates mailbox account creation.
  pub async fn create_account(&self, tenant_id: TenantId, address: &str) -> WorkerResult<u64> {
    if tenant_id != self.tenant_id {
      return Err(WorkerErr::EmailDenied(Box::from(
        "email account tenant mismatch",
      )));
    }
    let (_local, domain) = split_mailbox_norm(address)
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("invalid mailbox address")))?;
    if !self
      .binding_li
      .iter()
      .any(|spec| self.domain_allowed(spec, &domain))
    {
      return Err(WorkerErr::EmailDenied(Box::from(
        "account domain not in binding allowlist",
      )));
    }
    self.inner.create_account(tenant_id, address).await
  }
}

impl<E: EmailBinding, S: KvStore + Clone> EmailBinding for EmailHostAdapter<E, S> {
  async fn send_email(
    &self,
    binding: &str,
    req: OutboundEmailReq,
    ctx: TriggerCtx,
  ) -> WorkerResult<OutboundEmailRes> {
    EmailHostAdapter::<E, S>::send_email(self, binding, req, ctx).await
  }

  async fn read_email_raw(
    &self,
    blob: &EmailBlobRef,
    offset: u64,
    len: usize,
  ) -> WorkerResult<Vec<u8>> {
    EmailHostAdapter::<E, S>::read_email_raw(self, blob, offset, len).await
  }

  async fn create_account(&self, tenant_id: TenantId, address: &str) -> WorkerResult<u64> {
    EmailHostAdapter::<E, S>::create_account(self, tenant_id, address).await
  }
}

/// Validates pre-built RFC 5322 / MIME bytes for size cap, NUL bytes, and malformed headers.
pub fn validate_raw_mime_bytes(raw: &[u8]) -> WorkerResult<()> {
  if raw.len() > MAX_RAW_MIME_BYTE {
    return Err(WorkerErr::BodyTooLarge {
      limit: MAX_RAW_MIME_BYTE,
    });
  }
  validate_raw_mime(raw).map_err(|msg| WorkerErr::EmailDenied(msg.into_boxed_str()))?;
  reject_reserved_raw_mime_headers(raw).map_err(|msg| WorkerErr::EmailDenied(msg.into_boxed_str()))
}

/// Returns `true` when RFC 3834 or Null Reverse-Path auto-reply suppression applies.
#[must_use]
pub fn should_suppress_auto_reply(sender: &str, header_li: &[HeaderItem]) -> bool {
  should_suppress_auto_reply_iter(sender, header_li.iter().map(|hdr| (&*hdr.name, &*hdr.val)))
}

/// Collects and normalizes unique envelope recipients across `to`, `Cc`, and
/// internal `x-anydb-envelope-bcc` headers of an [`OutboundEmailReq`].
pub fn collect_outbound_recipients(req: &OutboundEmailReq) -> WorkerResult<Vec<Box<str>>> {
  let rcpt_li = collect_recipients_codec(
    req.to.as_ref(),
    req
      .header_li
      .iter()
      .map(|hdr| (hdr.name.as_ref(), hdr.val.as_ref())),
  )
  .ok_or_else(|| WorkerErr::EmailDenied(Box::from("invalid recipient address")))?;
  Ok(rcpt_li.into_iter().map(String::into_boxed_str).collect())
}
