//! In-process Email Workers host policy adapter over [`EmailBinding`] and
//! R03 `trigger_error` diagnostics.

use std::{
  borrow::Cow,
  cell::RefCell,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_rel_sys::{TRIGGER_ERROR_SCHEMA, TriggerErrorRecord};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{ColumnMeta, IndexMeta, RelStaticTable, RelTxn, TableMeta, TableSchema};
use anydb_spi_tenant::{DEFAULT_MAX_DEPTH, TriggerCtx, sys_table_id};
use anydb_spi_type::{DatabaseId, OrgId, SchemaId, SchemaVer, TenantId};
use anydb_spi_worker::{
  EmailBinding, EmailBindingSpec, EmailBlobRef, InboundEmailAction, InboundEmailEvent,
  OutboundEmailReq, OutboundEmailRes, WorkerErr, WorkerResult,
};
use anydb_store::KvRelEngine;
use ihash::{HashMap, HashMapExt};

const LOOP_DEPTH_ERROR_CODE: u16 = 1001;
const MAX_READ_CHUNK_BYTE: usize = 4 * 1024 * 1024;

type SendCounter = HashMap<Box<str>, u32>;

fn current_ms() -> u64 {
  match SystemTime::now().duration_since(UNIX_EPOCH) {
    Ok(dur) => dur
      .as_secs()
      .saturating_mul(1000)
      .saturating_add(u64::from(dur.subsec_millis())),
    Err(_) => 0,
  }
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

fn schema_to_table_meta(schema: &TableSchema) -> TableMeta {
  let column_li = schema
    .col_li
    .iter()
    .map(|col| {
      let mut meta = ColumnMeta::new(col.col_id, Cow::Borrowed(col.name), col.ty);
      meta.not_null = col.not_null;
      meta
    })
    .collect();
  let index_li = schema
    .index_li
    .iter()
    .map(|idx| {
      IndexMeta::new(idx.index_id, idx.name, idx.key_col_li.to_vec()).with_unique(idx.unique)
    })
    .collect();
  TableMeta {
    org_id: OrgId::new(0),
    db_id: DatabaseId::new(0),
    schema_id: SchemaId::new(0),
    table_id: schema.table_id,
    name: schema.name.to_owned(),
    kind: schema.kind,
    version: SchemaVer::new(1),
    handle: schema.handle.to_handle_layout(),
    shard_by: schema.shard_by.to_vec(),
    colocation_group: None,
    column_li,
    index_li,
    partition: None,
    rls: false,
    force_rls: false,
  }
}

fn build_rel_engine<S: KvStore + Clone>(store: S) -> KvRelEngine<S> {
  let rel = KvRelEngine::new(store);
  rel.register_static_table(&TRIGGER_ERROR_SCHEMA);
  rel.register_table(schema_to_table_meta(&TRIGGER_ERROR_SCHEMA));
  rel
}

/// Per-core host adapter enforcing Email Workers binding policies and loop
/// depth diagnostics on top of any [`EmailBinding`] backend.
pub struct EmailHostAdapter<E, S> {
  inner: E,
  rel: KvRelEngine<S>,
  tenant_id: TenantId,
  binding_li: Vec<EmailBindingSpec>,
  max_depth: u8,
  send_cnt: RefCell<SendCounter>,
}

impl<E: EmailBinding, S: KvStore + Clone> EmailHostAdapter<E, S> {
  /// Creates an email host adapter over one [`EmailBinding`] implementation
  /// and backing `KvStore` (used for R03 `trigger_error` diagnostics).
  pub fn new(
    inner: E,
    store: S,
    tenant_id: TenantId,
    binding_li: Vec<EmailBindingSpec>,
  ) -> Self {
    Self {
      inner,
      rel: build_rel_engine(store),
      tenant_id,
      binding_li,
      max_depth: DEFAULT_MAX_DEPTH,
      send_cnt: RefCell::new(HashMap::new()),
    }
  }

  /// Overrides the maximum allowed trigger hop depth for outbound sends.
  #[must_use]
  pub fn with_max_depth(mut self, max_depth: u8) -> Self {
    self.max_depth = max_depth;
    self
  }

  /// Returns total accepted recipient sends observed on `binding`.
  #[must_use]
  pub fn sent_count(&self, binding: &str) -> u32 {
    self.send_cnt.borrow().get(binding).copied().unwrap_or(0)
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

  async fn record_loop_depth_error(&self, ctx: TriggerCtx) -> WorkerResult<()> {
    let error_id = ctx.trace_id.max(1);
    let row = TriggerErrorRecord {
      error_id,
      tenant_id: self.tenant_id.get(),
      rule_id: 0,
      event_id: ctx.trace_id,
      hop_depth: ctx.hop_depth,
      code: LOOP_DEPTH_ERROR_CODE,
      message: "LOOP_DEPTH_EXCEEDED".to_owned(),
      occurred_ms: current_ms(),
    };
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
    TriggerErrorRecord::put(&mut txn, &row)
      .await
      .map_err(|err| WorkerErr::Db(err.to_string().into()))?;
    txn
      .commit()
      .await
      .map(|_| ())
      .map_err(|err| WorkerErr::Db(err.to_string().into()))
  }

  /// Validates binding policy and loop depth, then delegates outbound send.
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
    let (_from_local, from_domain) = split_mailbox(&req.from)?;
    if !self.domain_allowed(spec, &from_domain) {
      return Err(WorkerErr::EmailDenied(Box::from(
        "sender domain not in binding allowlist",
      )));
    }
    let rcpt_cnt = req
      .to
      .split(',')
      .map(str::trim)
      .filter(|addr| !addr.is_empty())
      .count();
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
    let mut cnt = self.send_cnt.borrow_mut();
    let slot = cnt.entry(Box::from(binding)).or_insert(0);
    *slot = slot.saturating_add(res.accepted.max(1));
    Ok(res)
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

  /// Validates tenant ownership, mailbox syntax, and binding domain allowlist,
  /// then delegates mailbox account creation.
  pub async fn create_account(&self, tenant_id: TenantId, address: &str) -> WorkerResult<u64> {
    if tenant_id != self.tenant_id {
      return Err(WorkerErr::EmailDenied(Box::from(
        "email account tenant mismatch",
      )));
    }
    let (_local, domain) = split_mailbox(address)?;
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

  /// Default action mapper for inbound email handlers.
  #[must_use]
  pub const fn accept_action() -> InboundEmailAction {
    InboundEmailAction::Accept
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
