//! In-process Email Workers host bridge over `mail_message`, `mail_outbox`
//! and chunked raw `obj/` reads.

use std::{cell::RefCell, time::Duration};

use anydb_mail_core::{
  MailPlane, OUTBOX_PENDING, OutboundMessageInput, current_ms, domain_global_key, raw_object_key,
};
use anydb_mock_worker::{NoopSocketStream, NoopSqlTx};
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::{ObjKey, ObjStore, RangeSpec};
use anydb_spi_tenant::{DEFAULT_MAX_DEPTH, SysTableId, TenantId, TriggerCtx};
use anydb_spi_worker::{
  EmailBindingSpec, EmailBlobRef, InboundEmailAction, InboundEmailEvent, ObjCall, ObjCallRes,
  OutboundEmailReq, OutboundEmailRes, SqlCallKind, SqlStmt, WorkerErr, WorkerHost, WorkerReq,
  WorkerRes, WorkerResult,
};
use anydb_sys_table::{StoredValue, ValueVer, encode_stored, tenant_row_key};
use ihash::{HashMap, HashMapExt};

const LOOP_DEPTH_ERROR_CODE: u16 = 1001;
const DAY_MS: u64 = 86_400_000;
const MAX_READ_CHUNK_BYTE: usize = 4 * 1024 * 1024;

type SendCounter = HashMap<(u64, u64), u32>;

#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
struct TriggerErrorRow {
  error_id: u64,
  tenant_id: u64,
  rule_id: u64,
  trace_id: u64,
  hop_depth: u8,
  error_code: u16,
  message: String,
  created_ms: u64,
}

/// Per-core host bridge implementing in-process Email Workers send/read.
pub struct EmailHostAdapter<S: KvStore + Clone, O: ObjStore> {
  plane: MailPlane<S, O>,
  obj: O,
  binding_li: Vec<EmailBindingSpec>,
  max_depth: u8,
  send_cnt: RefCell<SendCounter>,
}

fn split_mailbox(raw: &str) -> WorkerResult<(String, String)> {
  let trimmed = raw
    .trim()
    .trim_start_matches('<')
    .trim_end_matches('>')
    .trim();
  let Some((local, domain)) = trimmed.rsplit_once('@') else {
    return Err(WorkerErr::EmailDenied(Box::from("invalid mailbox address")));
  };
  let local = local.trim().to_ascii_lowercase();
  let domain = domain.trim().trim_end_matches('.').to_ascii_lowercase();
  if local.is_empty() || domain.is_empty() {
    return Err(WorkerErr::EmailDenied(Box::from(
      "empty local part or domain",
    )));
  }
  Ok((local, domain))
}

impl<S: KvStore + Clone, O: ObjStore> EmailHostAdapter<S, O> {
  /// Creates an email host adapter over one mail control plane and object store.
  pub fn new(plane: MailPlane<S, O>, obj: O, binding_li: Vec<EmailBindingSpec>) -> Self {
    Self {
      plane,
      obj,
      binding_li,
      max_depth: DEFAULT_MAX_DEPTH,
      send_cnt: RefCell::new(HashMap::new()),
    }
  }

  /// Overrides the maximum allowed trigger hop depth for outbound sends.
  pub fn with_max_depth(mut self, max_depth: u8) -> Self {
    self.max_depth = max_depth;
    self
  }

  fn binding_of(&self, binding: &str) -> WorkerResult<&EmailBindingSpec> {
    self
      .binding_li
      .iter()
      .find(|spec| spec.binding.as_ref() == binding)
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

  async fn lookup_domain(&self, domain: &str) -> WorkerResult<Option<(TenantId, u64)>> {
    let raw = self
      .plane
      .store()
      .get(&domain_global_key(domain), None, None)
      .await
      .map_err(|err| WorkerErr::Db(err.to_string().into()))?;
    let Some(raw) = raw else {
      return Ok(None);
    };
    if raw.len() != 16 {
      return Err(WorkerErr::Db(Box::from("malformed domain ownership value")));
    }
    let tenant_raw = u64::from_be_bytes(raw[..8].try_into().unwrap_or([0; 8]));
    let domain_id = u64::from_be_bytes(raw[8..].try_into().unwrap_or([0; 8]));
    let Some(tenant_id) = TenantId::new(tenant_raw) else {
      return Err(WorkerErr::Db(Box::from("zero domain tenant")));
    };
    Ok(Some((tenant_id, domain_id)))
  }

  async fn record_loop_depth_error(
    &self,
    tenant_id: TenantId,
    ctx: TriggerCtx,
  ) -> WorkerResult<()> {
    let now = current_ms();
    let error_id = ctx.trace_id.max(1);
    let row = TriggerErrorRow {
      error_id,
      tenant_id: tenant_id.get(),
      rule_id: 0,
      trace_id: ctx.trace_id,
      hop_depth: ctx.hop_depth,
      error_code: LOOP_DEPTH_ERROR_CODE,
      message: "LOOP_DEPTH_EXCEEDED".to_owned(),
      created_ms: now,
    };
    let payload = icode::encode(&row);
    let stored = StoredValue {
      ver: ValueVer::V1,
      payload,
      index_li: Vec::new(),
    };
    let key = tenant_row_key(
      tenant_id,
      SysTableId::TRIGGER_ERROR,
      &error_id.to_be_bytes(),
    );
    let item = WriteItem {
      key,
      op: WriteOp::Put(encode_stored(&stored)),
      cond: WriteCond::None,
    };
    self
      .plane
      .store()
      .write_batch(&[item], None)
      .await
      .map(|_| ())
      .map_err(|err| WorkerErr::Db(err.to_string().into()))
  }

  /// Sends one outbound email through a named binding.
  pub async fn send_email(
    &self,
    binding: &str,
    req: OutboundEmailReq,
    ctx: TriggerCtx,
  ) -> WorkerResult<OutboundEmailRes> {
    let spec = self.binding_of(binding)?;
    if spec.max_send_per_call == 0 {
      return Err(WorkerErr::EmailDenied(Box::from(
        "email binding send limit is zero",
      )));
    }
    let (from_local, from_domain) = split_mailbox(&req.from)?;
    if !self.domain_allowed(spec, &from_domain) {
      return Err(WorkerErr::EmailDenied(Box::from(
        "sender domain not in binding allowlist",
      )));
    }
    let Some((tenant_id, domain_id)) = self.lookup_domain(&from_domain).await? else {
      return Err(WorkerErr::EmailDenied(Box::from("sender domain not found")));
    };
    if ctx.hop_depth >= self.max_depth {
      self.record_loop_depth_error(tenant_id, ctx).await?;
      return Err(WorkerErr::LoopDepthExceeded);
    }
    let Some(domain) = self
      .plane
      .get_domain(tenant_id, domain_id)
      .await
      .map_err(|err| WorkerErr::Db(err.to_string().into()))?
    else {
      return Err(WorkerErr::EmailDenied(Box::from("sender domain missing")));
    };
    if !domain.user_send_enabled {
      return Err(WorkerErr::EmailDenied(Box::from("domain sending disabled")));
    }
    let check = self
      .plane
      .get_domain_check(tenant_id, domain_id)
      .await
      .map_err(|err| WorkerErr::Db(err.to_string().into()))?
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("domain check missing")))?;
    if !check.send_gate_ok {
      return Err(WorkerErr::EmailDenied(Box::from(
        "domain send gate blocked",
      )));
    }
    let account = self
      .plane
      .account_by_local(tenant_id, domain_id, &from_local)
      .await
      .map_err(|err| WorkerErr::Db(err.to_string().into()))?
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("sender account missing")))?;
    if !account.send_enabled || !account.enabled {
      return Err(WorkerErr::EmailDenied(Box::from("sender account disabled")));
    }
    let now = current_ms();
    let day = now / DAY_MS;
    if account.daily_send_limit > 0 {
      let used = self
        .send_cnt
        .borrow()
        .get(&(account.account_id, day))
        .copied()
        .unwrap_or(0);
      if used >= account.daily_send_limit {
        return Err(WorkerErr::QuotaExceeded(Box::from(
          "daily send quota exhausted",
        )));
      }
    }
    let to_li: Vec<String> = req
      .to
      .split(',')
      .map(str::trim)
      .filter(|addr| !addr.is_empty())
      .map(str::to_owned)
      .collect();
    if to_li.is_empty() {
      return Err(WorkerErr::EmailDenied(Box::from(
        "outbound email has no recipients",
      )));
    }
    let rcpt_domain = split_mailbox(&to_li[0])?.1;
    let mut raw = Vec::with_capacity(req.body.len() + 256);
    raw.extend_from_slice(format!("From: {}\r\n", req.from).as_bytes());
    raw.extend_from_slice(format!("To: {}\r\n", req.to).as_bytes());
    if !req.subject.is_empty() {
      raw.extend_from_slice(format!("Subject: {}\r\n", req.subject).as_bytes());
    }
    for header in &req.header_li {
      raw.extend_from_slice(
        format!("{}: {}\r\n", header.name.as_ref(), header.val.as_ref()).as_bytes(),
      );
    }
    raw.extend_from_slice(b"MIME-Version: 1.0\r\nContent-Type: text/plain\r\n\r\n");
    raw.extend_from_slice(&req.body);
    let input = OutboundMessageInput {
      envelope_from: &req.from,
      envelope_to_li: &to_li,
      rcpt_domain: &rcpt_domain,
      raw_eml: &raw,
      rfc_message_id: None,
      subject: Some(&req.subject),
      bucket_resource_id: 1,
      trace_id: ctx.trace_id,
      hop_depth: ctx.hop_depth + 1,
      now_ms: now,
    };
    let (message, outbox) = self
      .plane
      .store_outbound_message(tenant_id, account.account_id, &input)
      .await
      .map_err(|err| WorkerErr::Db(err.to_string().into()))?;
    if outbox.state != OUTBOX_PENDING {
      return Err(WorkerErr::Db(Box::from("outbox not pending")));
    }
    let mut cnt = self.send_cnt.borrow_mut();
    let slot = cnt.entry((account.account_id, day)).or_insert(0);
    *slot = slot.saturating_add(1);
    Ok(OutboundEmailRes {
      message_id: message.message_id,
      outbox_id: outbox.outbox_id,
      accepted: u32::try_from(to_li.len()).unwrap_or(u32::MAX),
    })
  }

  /// Reads one bounded chunk of an inbound raw `.eml` object.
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
    let Some(tenant_id) = TenantId::new(blob.tenant_id) else {
      return Err(WorkerErr::InvalidState(Box::from("zero email tenant")));
    };
    let canonical = raw_object_key(tenant_id.get(), blob.account_id, blob.message_id);
    if blob.object_key.as_ref() != canonical {
      return Err(WorkerErr::EmailDenied(Box::from(
        "email blob reference outside message",
      )));
    }
    let message = self
      .plane
      .get_message(tenant_id, blob.account_id, blob.message_id)
      .await
      .map_err(|err| WorkerErr::Db(err.to_string().into()))?
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("message not found")))?;
    if message.account_id != blob.account_id {
      return Err(WorkerErr::EmailDenied(Box::from(
        "message account mismatch",
      )));
    }
    let end = offset
      .checked_add(u64::try_from(len).unwrap_or(u64::MAX))
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("range overflow")))?;
    if end > blob.len || end > message.raw_blob_ref.size_byte {
      return Err(WorkerErr::EmailDenied(Box::from(
        "range outside raw message",
      )));
    }
    if len == 0 {
      return Ok(Vec::new());
    }
    let key = ObjKey::parse(&canonical).map_err(|err| WorkerErr::Obj(err.to_string().into()))?;
    let len_u32 = u32::try_from(len).map_err(|_| WorkerErr::BodyTooLarge {
      limit: MAX_READ_CHUNK_BYTE,
    })?;
    self
      .obj
      .range_read(
        &key,
        RangeSpec {
          off: offset,
          len: len_u32,
        },
      )
      .await
      .map_err(|err| WorkerErr::Obj(err.to_string().into()))
  }

  /// Builds a structured inbound event from one decoded email binding invocation.
  pub fn inbound_event(
    &self,
    blob: EmailBlobRef,
    from: &str,
    to: &str,
  ) -> WorkerResult<InboundEmailEvent> {
    self.inbound_event_ctx(blob, from, to, 0, 0)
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
    Ok(InboundEmailEvent {
      tenant_id: blob.tenant_id,
      message_id: blob.message_id,
      from: from.into(),
      to: to.into(),
      header_li: Vec::new(),
      raw_size_byte: blob.len,
      blob,
      trace_id,
      hop_depth,
    })
  }

  /// Default action mapper for inbound email handlers.
  #[must_use]
  pub const fn accept_action() -> InboundEmailAction {
    InboundEmailAction::Accept
  }
}

impl<S: KvStore + Clone, O: ObjStore> WorkerHost for EmailHostAdapter<S, O> {
  type Stream = NoopSocketStream;
  type Tx = NoopSqlTx;

  async fn fetch(
    &self,
    _req: WorkerReq,
    _timeout: Duration,
    _max_res_byte: usize,
  ) -> WorkerResult<WorkerRes> {
    Err(WorkerErr::EgressDenied(Box::from("fetch disabled")))
  }

  async fn connect_tcp(
    &self,
    _host: &str,
    _port: u16,
    _timeout: Duration,
  ) -> WorkerResult<Self::Stream> {
    Err(WorkerErr::EgressDenied(Box::from("connect disabled")))
  }

  async fn connect_tls(
    &self,
    _host: &str,
    _port: u16,
    _timeout: Duration,
  ) -> WorkerResult<Self::Stream> {
    Err(WorkerErr::EgressDenied(Box::from("connect disabled")))
  }

  async fn sql(
    &self,
    _binding: &str,
    _kind: SqlCallKind,
    _stmt_li: &[SqlStmt],
  ) -> WorkerResult<Vec<anydb_spi_worker::SqlRes>> {
    Err(WorkerErr::Db(Box::from("sql binding disabled")))
  }

  async fn sql_begin(&self, _binding: &str) -> WorkerResult<Self::Tx> {
    Err(WorkerErr::Db(Box::from("sql binding disabled")))
  }

  async fn obj(&self, _binding: &str, _call: ObjCall) -> WorkerResult<ObjCallRes> {
    Err(WorkerErr::Obj(Box::from("obj binding disabled")))
  }

  async fn send_email(
    &self,
    binding: &str,
    req: OutboundEmailReq,
    ctx: TriggerCtx,
  ) -> WorkerResult<OutboundEmailRes> {
    EmailHostAdapter::send_email(self, binding, req, ctx).await
  }

  async fn read_email_raw(
    &self,
    blob: &EmailBlobRef,
    offset: u64,
    len: usize,
  ) -> WorkerResult<Vec<u8>> {
    EmailHostAdapter::read_email_raw(self, blob, offset, len).await
  }
}
