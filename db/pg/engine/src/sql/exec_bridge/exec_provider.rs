//! Static system-view provider carrying the plugin SPI sink of one statement.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  mem::take,
  str,
};
use std::rc::Rc;

use anydb_base::{Oid, OidMap, OwnedDatum, SQLSTATE_INSUFFICIENT_PRIVILEGE, SqlArray};
use anydb_exec::{DataRow, Error as ExecError, SysViewError, SysViewHostSpi};
use anydb_expr::FuncId;
use anydb_pg_proto::{
  DecodeBuf, FormatCode, RecordField, RecordFieldValue, decode_record_binary, encode_datum_text,
  encode_datum_typed, encode_record_binary,
};
use anydb_pg_sysview::{
  AdvisoryCall, GucWrite, PgSysViewProvider, SequenceRefill, eval_aclexplode,
};
use anydb_plugin_core::{PluginAbort, PluginRegistry};
use anydb_rel_sys::{
  CronEngineCmdPayload, CronTriggerEventPayload, CronWireAction, CronWorkerFnPayload,
};
use anydb_spi_kv::KvStore;
use anydb_spi_plugin::{
  PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginResult, PluginScope, PluginSetBuf,
  PluginVolatility,
};
use anydb_spi_tenant::{SessionIdentity, TenantPlaneSpi};
use anydb_spi_type::{Datum as SpiDatum, NodePluginCfg, OwnedDatum as SpiOwnedDatum, SqlType};
use anydb_sql_dialect::SysViewProviderSpi;
use hio_sync::{AbortSource, AbortToken};
use hipstr::LocalHipStr;

pub(crate) use super::engine_hooks::{EngineHooks, UnavailableAdvisory, UnavailableRefill};
use super::{
  GucUpdateLi, OptSpiCache,
  compute_offload::{COMPUTE_OFFLOAD_SLOT_CNT, ComputeOffload, ComputeSlots, PendingJob},
  exec_util::{plugin_err_to_exec, push_composite_field, record_error, to_exec_error},
  plugin_host::ExecPluginHost,
  scalar_cache::{
    CachedScalarDispatch, GucF32Cache, NumericSpan, ScalarTargetCache, drain_set_buf_rows,
    resolve_or_cache_scalar, with_borrowed_spi_args,
  },
};
#[cfg(feature = "cron")]
use crate::engine::cron::EngineCron;
use crate::{
  engine::{
    EngineCtx, auth::EngineAuth, dns::EngineDns, mail::EngineMail, s3::EngineS3,
    tls_cert::EngineTlsCert, trigger::EngineTrigger,
  },
  static_rel::spi_to_base_datum,
};

/// Static system-view provider that also carries the plugin SPI sink of one
/// statement.
///
/// The wrapper keeps [`PgSysViewProvider`] free of engine and plugin types
/// while giving the executor a concrete, non-dynamic implementation of both
/// the compile-time and the session-bound system-view contracts.
#[derive(Clone)]
pub(crate) struct PgExecProvider<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static, A, Q> {
  pub(super) inner: PgSysViewProvider,
  /// Session sink of staged plugin GUC writes; `None` when no live statement
  /// owns this provider, which drops the assignment at statement end.
  pub(super) guc_update_li: Option<GucUpdateLi>,
  spi_cache: OptSpiCache<B, P>,
  advisory_call: A,
  sequence_refill: Q,
  acl_strict: bool,
  pub(super) abort: PluginAbort,
  /// Inert token returned when no statement abort handle is attached.
  pub(super) inert_abort: AbortToken,
  pub(super) plugin_reg: Option<Rc<RefCell<PluginRegistry>>>,
  scalar_cache: RefCell<ScalarTargetCache>,
  /// Off-core compute scalar jobs and their replayed outcomes.
  pub(super) compute_offload: Rc<RefCell<ComputeOffload>>,
  /// Per-core concurrency slots reserved for compute offload jobs.
  pub(super) compute_slots: Rc<ComputeSlots>,
  /// Node-level plugin configuration visible to plugin host calls.
  pub(super) node_plugin_cfg: NodePluginCfg,
  pub(super) guc_f32_cache: RefCell<GucF32Cache>,
  pub(super) guc_epoch: Cell<u64>,
  /// Last observed content hash of `guc_update_li`.
  pub(super) guc_stage_hash: Cell<u64>,
  set_buf: RefCell<PluginSetBuf>,
  pub(super) numeric_scratch: RefCell<Vec<u8>>,
  pub(super) numeric_span_scratch: RefCell<Vec<NumericSpan>>,
  #[cfg(feature = "cron")]
  pub(super) cron: Option<(EngineCron<B>, u64)>,
  pub(super) mail: Option<(EngineMail<B>, u64)>,
  pub(super) auth: Option<(EngineAuth<P>, u64)>,
  pub(super) s3: Option<(EngineS3<B>, u64)>,
  pub(super) tls_cert: Option<(EngineTlsCert<B>, u64)>,
  pub(super) trigger: Option<(EngineTrigger<B>, u64)>,
  pub(super) dns: Option<(EngineDns<B>, u64)>,
  /// Authenticated session identity used by control-plane plugin calls.
  pub(super) session_identity: Option<SessionIdentity>,
}

/// Query-scoped provider with the engine's real distributed hooks.
pub(crate) type PgQueryProvider<B, P> = PgExecProvider<
  B,
  P,
  <EngineCtx<B, P> as EngineHooks>::Advisory,
  <EngineCtx<B, P> as EngineHooks>::Refill,
>;

/// Standalone routine provider; distributed waits are not driven there.
pub(crate) type PgHostProvider<B, P> = PgExecProvider<B, P, UnavailableAdvisory, UnavailableRefill>;

impl<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  A: AdvisoryCall + 'static,
  Q: SequenceRefill + 'static,
> PgExecProvider<B, P, A, Q>
{
  /// Builds a query-scoped provider.
  pub(crate) fn new(
    inner: PgSysViewProvider,
    guc_update_li: Option<GucUpdateLi>,
    spi_cache: OptSpiCache<B, P>,
    advisory_call: A,
    sequence_refill: Q,
  ) -> Self {
    Self {
      inner,
      guc_update_li,
      spi_cache,
      advisory_call,
      sequence_refill,
      acl_strict: false,
      abort: PluginAbort::none(),
      inert_abort: AbortSource::new().token(),
      plugin_reg: None,
      scalar_cache: RefCell::new(ScalarTargetCache::default()),
      compute_offload: Rc::new(RefCell::new(ComputeOffload::default())),
      compute_slots: Rc::new(ComputeSlots::new(COMPUTE_OFFLOAD_SLOT_CNT)),
      node_plugin_cfg: NodePluginCfg::default(),
      guc_f32_cache: RefCell::new(GucF32Cache::default()),
      guc_epoch: Cell::new(0),
      guc_stage_hash: Cell::new(0),
      set_buf: RefCell::new(PluginSetBuf::new()),
      numeric_scratch: RefCell::new(Vec::new()),
      numeric_span_scratch: RefCell::new(Vec::new()),
      #[cfg(feature = "cron")]
      cron: None,
      mail: None,
      auth: None,
      s3: None,
      tls_cert: None,
      trigger: None,
      dns: None,
      session_identity: None,
    }
  }

  /// Builds a provider for standalone routine hosts without an SPI cache.
  pub(crate) fn base(inner: PgSysViewProvider, advisory_call: A, sequence_refill: Q) -> Self {
    Self::new(inner, None, None, advisory_call, sequence_refill)
  }

  fn resolve_cached_scalar(
    &self,
    name: &str,
    sig: &[SqlType],
    scope: PluginScope,
  ) -> Option<CachedScalarDispatch> {
    resolve_or_cache_scalar(
      &self.scalar_cache,
      self.plugin_reg.as_ref(),
      scope,
      name,
      sig,
    )
  }

  pub(super) fn invoke_cached_target(
    &self,
    target: &CachedScalarDispatch,
    args: &[SpiDatum<'_>],
    scope: PluginScope,
  ) -> PluginResult<SpiOwnedDatum> {
    match target {
      CachedScalarDispatch::Ptr(ptr) => ptr(args),
      CachedScalarDispatch::Tagged(ptr, tag) => ptr(*tag, args),
      CachedScalarDispatch::Host(ptr) => {
        let mut host = ExecPluginHost {
          provider: self,
          scope,
        };
        ptr(args, &mut host)
      }
      CachedScalarDispatch::Compute(_) => Err(PluginErr::diag(
        "XX000",
        "compute scalar must run through the offload path",
      )),
      CachedScalarDispatch::ErasedHost { plugin, name } => {
        let mut host = ExecPluginHost {
          provider: self,
          scope,
        };
        plugin
          .borrow()
          .invoke_scalar(name.as_str(), args, &mut host)
      }
      CachedScalarDispatch::Dynamic(func) => {
        let mut host = ExecPluginHost {
          provider: self,
          scope,
        };
        func(args, &mut host)
      }
    }
  }

  /// Marks whether database strict ACL checks apply to builtin sequence calls.
  pub(crate) fn with_acl_strict(mut self, acl_strict: bool) -> Self {
    self.acl_strict = acl_strict;
    self
  }

  /// Attaches a cooperative abort handle observed by plugin host calls.
  pub(crate) fn with_abort(mut self, abort: PluginAbort) -> Self {
    self.abort = abort;
    self
  }

  /// Attaches the query plugin registry carrying live Rust/SQL/C function handlers.
  pub(crate) fn with_plugin_reg(mut self, reg: Rc<RefCell<PluginRegistry>>) -> Self {
    self.plugin_reg = Some(reg);
    self
  }

  /// Shares the per-core compute offload slot limiter.
  pub(crate) fn with_compute_slots(mut self, slots: Rc<ComputeSlots>) -> Self {
    self.compute_slots = slots;
    self
  }

  /// Attaches the node-level plugin configuration of the owning engine.
  pub(crate) const fn with_node_plugin_cfg(mut self, node_cfg: NodePluginCfg) -> Self {
    self.node_plugin_cfg = node_cfg;
    self
  }

  /// Attaches the session cron coordinator so eval replay stays synced with sequences.
  #[cfg(feature = "cron")]
  pub(crate) fn with_cron(mut self, cron: EngineCron<B>, cron_key: u64) -> Self {
    self.cron = Some((cron, cron_key));
    self
  }

  /// Attaches the session mail coordinator so eval replay stays synced with sequences.
  pub(crate) fn with_mail(mut self, mail: EngineMail<B>, mail_key: u64) -> Self {
    self.mail = Some((mail, mail_key));
    self
  }

  /// Attaches the authenticated session identity exposed to plugin hosts.
  pub(crate) fn with_session_identity(mut self, auth: SessionIdentity) -> Self {
    self.session_identity = Some(auth);
    self
  }

  /// Attaches the session API token coordinator so eval replay stays synced with sequences.
  pub(crate) fn with_auth(mut self, auth: EngineAuth<P>, auth_key: u64) -> Self {
    self.auth = Some((auth, auth_key));
    self
  }

  /// Attaches the session S3 coordinator so eval replay stays synced with sequences.
  pub(crate) fn with_s3(mut self, s3: EngineS3<B>, s3_key: u64) -> Self {
    self.s3 = Some((s3, s3_key));
    self
  }

  /// Attaches the session TLS certificate coordinator so eval replay stays synced with sequences.
  pub(crate) fn with_tls_cert(mut self, tls_cert: EngineTlsCert<B>, tls_key: u64) -> Self {
    self.tls_cert = Some((tls_cert, tls_key));
    self
  }

  /// Attaches the session trigger coordinator so eval replay stays synced with sequences.
  pub(crate) fn with_trigger(mut self, trigger: EngineTrigger<B>, trigger_key: u64) -> Self {
    self.trigger = Some((trigger, trigger_key));
    self
  }

  /// Attaches the session DNS coordinator so eval replay stays synced with sequences.
  pub(crate) fn with_dns(mut self, dns: EngineDns<B>, dns_key: u64) -> Self {
    self.dns = Some((dns, dns_key));
    self
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static, A: 'static, Q: 'static>
  SysViewProviderSpi for PgExecProvider<B, P, A, Q>
{
  fn is_system_schema(schema: &str) -> bool {
    <PgSysViewProvider as SysViewProviderSpi>::is_system_schema(schema)
  }
  fn implicit_system_schema() -> Option<&'static str> {
    <PgSysViewProvider as SysViewProviderSpi>::implicit_system_schema()
  }
  fn system_schema_id() -> anydb_base::SchemaId {
    <PgSysViewProvider as SysViewProviderSpi>::system_schema_id()
  }
  fn system_schema_name() -> &'static str {
    <PgSysViewProvider as SysViewProviderSpi>::system_schema_name()
  }
  fn system_schema_of(schema: &str) -> Option<anydb_base::SchemaId> {
    <PgSysViewProvider as SysViewProviderSpi>::system_schema_of(schema)
  }
  fn system_schema_name_of(schema: &str) -> Option<&'static str> {
    <PgSysViewProvider as SysViewProviderSpi>::system_schema_name_of(schema)
  }
  fn system_schema_name_of_id(schema_id: anydb_base::SchemaId) -> Option<&'static str> {
    <PgSysViewProvider as SysViewProviderSpi>::system_schema_name_of_id(schema_id)
  }
  fn is_system_relation(schema: &str, name: &str) -> bool {
    <PgSysViewProvider as SysViewProviderSpi>::is_system_relation(schema, name)
  }
  fn is_billing_view(view_id: u32) -> bool {
    <PgSysViewProvider as SysViewProviderSpi>::is_billing_view(view_id)
  }
  fn is_org_scope_view(view_id: u32) -> bool {
    <PgSysViewProvider as SysViewProviderSpi>::is_org_scope_view(view_id)
  }
  fn is_readonly_system_id(id: u32) -> bool {
    <PgSysViewProvider as SysViewProviderSpi>::is_readonly_system_id(id)
  }
  fn is_typeof_fn(name: &str) -> bool {
    <PgSysViewProvider as SysViewProviderSpi>::is_typeof_fn(name)
  }
}

impl<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  A: AdvisoryCall + 'static,
  Q: SequenceRefill + 'static,
> SysViewHostSpi for PgExecProvider<B, P, A, Q>
{
  type ScanCursor = <PgSysViewProvider as SysViewHostSpi>::ScanCursor;

  fn eval_builtin(&self, name: &str, arg_li: &[OwnedDatum]) -> anydb_exec::Result<OwnedDatum> {
    if name.eq_ignore_ascii_case("anydb_cron_cmd") || name.eq_ignore_ascii_case("anydb_cron_db") {
      let raw = match arg_li.first() {
        Some(OwnedDatum::Bytea(b)) => b.as_slice(),
        Some(OwnedDatum::Null) | None => return Ok(OwnedDatum::Null),
        _ => return Err(ExecError::Invalid("invalid cron action argument")),
      };
      let decoded = CronWireAction::decode(raw)
        .map_err(|_| ExecError::Invalid("corrupt cron action payload"))?;
      let text = if name.eq_ignore_ascii_case("anydb_cron_cmd") {
        match decoded {
          CronWireAction::EngineCmd(CronEngineCmdPayload { cmd, .. }) => cmd,
          CronWireAction::WorkerFn(CronWorkerFnPayload { target, .. }) => {
            format!("worker:///{target}")
          }
          CronWireAction::TriggerEvent(CronTriggerEventPayload { topic, .. }) => topic,
        }
      } else {
        match decoded {
          CronWireAction::EngineCmd(CronEngineCmdPayload { db_name, .. }) => db_name,
          CronWireAction::WorkerFn(_) | CronWireAction::TriggerEvent(_) => String::new(),
        }
      };
      return Ok(OwnedDatum::Text(text.into()));
    }
    if name.eq_ignore_ascii_case("aclexplode") {
      let row_li =
        eval_aclexplode(&self.inner.ctx, &self.inner.source, arg_li).map_err(to_exec_error)?;
      let mut record_li = Vec::with_capacity(row_li.len());
      for row in row_li {
        let encoded = self.encode_record(&[
          (SqlType::Oid, OwnedDatum::Oid(row.grantor)),
          (SqlType::Oid, OwnedDatum::Oid(row.grantee)),
          (SqlType::Text, OwnedDatum::Text(row.privilege_type.into())),
          (SqlType::Bool, OwnedDatum::Bool(row.is_grantable)),
        ])?;
        record_li.push(encoded);
      }
      return SqlArray::from_owned_slice(SqlType::Bytea, &record_li)
        .map(OwnedDatum::Array)
        .map_err(|_| ExecError::Invalid("aclexplode record array"));
    }
    if self.acl_strict && matches!(name, "nextval" | "currval" | "setval") {
      let req_priv = match name {
        "currval" => "USAGE,SELECT",
        "setval" => "UPDATE",
        _ => "USAGE,UPDATE",
      };
      if let Some(arg) = arg_li.first().filter(|d| !matches!(d, OwnedDatum::Null)) {
        let priv_arg = OwnedDatum::Text(LocalHipStr::from(req_priv));
        if let Ok(OwnedDatum::Bool(false)) = self
          .inner
          .eval_builtin("has_sequence_privilege", &[arg.clone(), priv_arg])
        {
          let exists = match arg {
            OwnedDatum::Text(s) => self.inner.resolve_relation_id(s.as_str()).is_ok(),
            OwnedDatum::Oid(v) | OwnedDatum::Uint4(v) => {
              self.inner.resolve_relation_id(&v.to_string()).is_ok()
            }
            OwnedDatum::Uint8(v) => self.inner.resolve_relation_id(&v.to_string()).is_ok(),
            OwnedDatum::Int4(v) => *v > 0 && self.inner.resolve_relation_id(&v.to_string()).is_ok(),
            OwnedDatum::Int8(v) => *v > 0 && self.inner.resolve_relation_id(&v.to_string()).is_ok(),
            _ => false,
          };
          if exists {
            return Err(ExecError::SysView(Box::new(SysViewError {
              sqlstate: SQLSTATE_INSUFFICIENT_PRIVILEGE,
              message: "permission denied for sequence".into(),
            })));
          }
        }
      }
    }
    let out = self.inner.eval_builtin(name, arg_li);
    if name.eq_ignore_ascii_case("set_config") {
      self.bump_guc_epoch();
      self.refresh_guc_stage_hash();
    }
    out
  }

  fn resolve_relation_id(&self, text: &str) -> anydb_exec::Result<u32> {
    self.inner.resolve_relation_id(text)
  }

  fn resolve_namespace_id(&self, text: &str) -> anydb_exec::Result<u32> {
    self.inner.resolve_namespace_id(text)
  }

  fn resolve_reg_id(&self, target: SqlType, text: &str) -> anydb_exec::Result<u32> {
    self.inner.resolve_reg_id(target, text)
  }

  fn render_reg_name(&self, target: SqlType, oid: u32) -> anydb_exec::Result<String> {
    self.inner.render_reg_name(target, oid)
  }

  fn encode_record(&self, field_li: &[(SqlType, OwnedDatum)]) -> anydb_exec::Result<OwnedDatum> {
    let mut value_li = Vec::with_capacity(field_li.len());
    for (ty, value) in field_li {
      let payload = if value.is_null() {
        None
      } else {
        let mut buf = Vec::new();
        encode_datum_typed(*ty, value.as_datum(), FormatCode::Binary, &mut buf)
          .map_err(record_error)?;
        Some(buf)
      };
      value_li.push(RecordFieldValue::new(OidMap::oid(*ty), payload));
    }
    let field_li: Vec<RecordField<'_>> = value_li
      .iter()
      .map(|field| RecordField::new(field.oid, field.payload.as_deref()))
      .collect();
    let mut out = Vec::new();
    encode_record_binary(&field_li, &mut out).map_err(record_error)?;
    Ok(OwnedDatum::Bytea(out.into()))
  }

  fn render_record_text(&self, payload: &[u8]) -> anydb_exec::Result<String> {
    let field_li = decode_record_binary(payload).map_err(record_error)?;
    let mut decode_buf = DecodeBuf::new();
    let mut out = String::from("(");
    let mut cell = Vec::new();
    for (index, field) in field_li.iter().enumerate() {
      if index != 0 {
        out.push(',');
      }
      let Some(raw) = field.payload.as_deref() else {
        continue;
      };
      cell.clear();
      match OidMap::from_oid(field.oid) {
        Some(ty) => {
          let datum = decode_buf.decode_binary(ty, raw).map_err(record_error)?;
          encode_datum_text(datum, &mut cell).map_err(record_error)?;
        }
        None => cell.extend_from_slice(raw),
      }
      let text = str::from_utf8(&cell).map_err(|_| ExecError::Invalid("record text"))?;
      push_composite_field(&mut out, text);
    }
    out.push(')');
    Ok(out)
  }

  fn decode_record_field(
    &self,
    payload: &[u8],
    index: usize,
    target_ty: SqlType,
  ) -> anydb_exec::Result<OwnedDatum> {
    let field_li = decode_record_binary(payload).map_err(record_error)?;
    let Some(field) = field_li.get(index) else {
      return Err(ExecError::Invalid("record field index out of bounds"));
    };
    if field.oid != Oid(0) && field.oid != OidMap::oid(target_ty) {
      return Err(ExecError::Invalid("record field type mismatch"));
    }
    let Some(raw) = field.payload.as_deref() else {
      return Ok(OwnedDatum::Null);
    };
    let mut decode_buf = DecodeBuf::new();
    let datum = decode_buf
      .decode_binary(target_ty, raw)
      .map_err(record_error)?;
    Ok(OwnedDatum::from(datum))
  }

  fn setting(&self, name: &str) -> Option<String> {
    self.inner.setting(name)
  }

  fn open_scan(&self, view_id: u32, key_opt: Option<u32>) -> anydb_exec::Result<Self::ScanCursor> {
    self.inner.open_scan(view_id, key_opt)
  }

  fn next_scan_chunk(
    &self,
    scan: &mut Self::ScanCursor,
    limit: usize,
  ) -> anydb_exec::Result<Option<Vec<DataRow>>> {
    self.inner.next_scan_chunk(scan, limit)
  }

  fn exec_spi(
    &self,
    sql: &str,
    read_only: bool,
    max_row: u64,
  ) -> anydb_spi_plugin::PluginResult<anydb_spi_plugin::PluginSqlResult> {
    if !read_only {
      self.scalar_cache.borrow_mut().clear();
      self.bump_guc_epoch();
    }
    let result = if let Some(cache) = &self.spi_cache {
      cache.borrow_mut().exec(sql, read_only, max_row)
    } else {
      self.inner.exec_spi(sql, read_only, max_row)
    };
    if read_only {
      self.sync_guc_epoch_from_stage();
    }
    result
  }

  fn eval_plugin_scalar(
    &self,
    name: &str,
    arg_li: &[OwnedDatum],
    func_def: &SpiPluginFuncDef,
    scope: PluginScope,
  ) -> anydb_exec::Result<OwnedDatum> {
    let Some(target) = self.resolve_cached_scalar(name, &func_def.arg_ty_li, scope) else {
      return self.inner.eval_builtin(name, arg_li);
    };
    if let CachedScalarDispatch::Compute(ptr) = &target {
      return self.eval_compute_scalar(*ptr, arg_li, scope);
    }
    if func_def.volatility == PluginVolatility::Volatile {
      return self.eval_volatile_plugin_scalar(&target, arg_li, scope);
    }
    with_borrowed_spi_args(
      &self.numeric_scratch,
      &self.numeric_span_scratch,
      arg_li,
      |borrowed| self.invoke_cached_target(&target, borrowed, scope),
    )
    .map(spi_to_base_datum)
    .map_err(plugin_err_to_exec)
  }

  fn eval_plugin_set(
    &self,
    name: &str,
    arg_li: &[OwnedDatum],
    func_def: &SpiPluginFuncDef,
    scope: PluginScope,
  ) -> anydb_exec::Result<Vec<Vec<OwnedDatum>>> {
    let core_def = self.plugin_reg.as_ref().and_then(|reg| {
      reg
        .borrow()
        .resolve_func_typed_in(scope, name, &func_def.arg_ty_li)
        .cloned()
    });
    let Some(core_def) = core_def else {
      return Err(ExecError::Unsupported(
        "extension set-returning functions require a plugin host",
      ));
    };
    let mut set_buf = take(&mut *self.set_buf.borrow_mut());
    let mut host = ExecPluginHost {
      provider: self,
      scope,
    };
    let res = with_borrowed_spi_args(
      &self.numeric_scratch,
      &self.numeric_span_scratch,
      arg_li,
      |borrowed| {
        core_def
          .handler
          .call_set(name, borrowed, &mut host, &mut set_buf)
          .map_err(plugin_err_to_exec)
      },
    );
    let out = res.map(|()| drain_set_buf_rows(&mut set_buf));
    set_buf.clear();
    let mut slot = self.set_buf.borrow_mut();
    if set_buf.cell_li.capacity() > slot.cell_li.capacity() {
      *slot = set_buf;
    }
    out
  }

  fn sync_plugin_guc(&self, name: &str, value: &str) {
    self.bump_guc_epoch();
    if let Some(staged) = &self.guc_update_li {
      // Never write the core-shared registry: stage the assignment so the
      // owning session can apply it to its private GUC map after the statement.
      staged.borrow_mut().push(GucWrite {
        key: name.to_ascii_lowercase(),
        value: Some(value.to_owned()),
        is_local: false,
      });
    }
    self.refresh_guc_stage_hash();
  }

  fn eval_typeof(
    &self,
    value: &OwnedDatum,
    fallback_ty: SqlType,
  ) -> anydb_exec::Result<OwnedDatum> {
    self.inner.eval_typeof(value, fallback_ty)
  }

  fn wait_advisory(&self) -> impl Future<Output = anydb_exec::Result<()>> {
    let remote = self.inner.advisory_remote().cloned();
    let notify = self.inner.take_advisory_notify();
    let call = &self.advisory_call;
    async move {
      if let Some(remote) = remote {
        return remote.resolve_pending(call).await.map_err(to_exec_error);
      }
      if let Some(notify) = notify {
        notify.notified().await;
      }
      Ok(())
    }
  }

  fn refill_sequence(&self) -> impl Future<Output = anydb_exec::Result<()>> {
    let refill = &self.sequence_refill;
    let auth = self.auth.as_ref();
    let s3 = self.s3.as_ref();
    let tls_cert = self.tls_cert.as_ref();
    let trigger = self.trigger.as_ref();
    let dns = self.dns.as_ref();
    async move {
      hio_exec::cold_stack(refill.refill())
        .await
        .map_err(to_exec_error)?;
      if let Some((auth, key)) = auth {
        auth.refill_pending(*key).await.map_err(|err| {
          ExecError::SysView(Box::new(SysViewError {
            sqlstate: err.sqlstate,
            message: err.message,
          }))
        })?;
      }
      if let Some((s3, key)) = s3 {
        s3.refill_pending(*key).await;
      }
      if let Some((tls_cert, key)) = tls_cert {
        tls_cert.refill_pending(*key).await;
      }
      if let Some((trigger, key)) = trigger {
        trigger.refill_pending(*key).await;
      }
      if let Some((dns, key)) = dns {
        dns.refill_pending(*key).await;
      }
      Ok(())
    }
  }

  fn wait_plugin_offload(&self) -> impl Future<Output = anydb_exec::Result<()>> {
    let state = Rc::clone(&self.compute_offload);
    let slots = Rc::clone(&self.compute_slots);
    async move {
      let pending = state.borrow_mut().take_pending();
      let (slot, ptr, handle, _permit) = match pending {
        Some(PendingJob::Running {
          slot,
          ptr,
          handle,
          permit,
        }) => (slot, ptr, handle, permit),
        Some(PendingJob::Queued) => {
          // No compute slot was free on the last attempt. Wait in FIFO order
          // for a permit, then retry the evaluation with the reserved slot.
          let permit = slots.acquire_owned(1).await.map_err(|_| {
            ExecError::SysView(Box::new(SysViewError {
              sqlstate: "XX000",
              message: "compute offload slot limiter closed".into(),
            }))
          })?;
          state.borrow_mut().set_reserved_permit(permit);
          return Ok(());
        }
        None => return Ok(()),
      };
      let outcome = handle.await.map_err(|err| {
        ExecError::SysView(Box::new(SysViewError {
          sqlstate: "XX000",
          message: format!("compute scalar offload failed: {err}").into(),
        }))
      })?;
      state.borrow_mut().push_ready(slot, ptr, outcome);
      Ok(())
    }
  }

  fn replay_volatile_scalar(&self, id: FuncId) -> anydb_exec::Result<Option<OwnedDatum>> {
    self.replay_builtin_value(id)
  }

  fn record_volatile_scalar(&self, id: FuncId, value: OwnedDatum) {
    self.record_builtin_value(id, value);
  }

  fn begin_eval(&self) {
    self.compute_offload.borrow_mut().begin_eval();
    self.inner.begin_eval();
    #[cfg(feature = "cron")]
    forward_session(&self.cron, |cron, key| cron.begin_eval(key));
    forward_session(&self.mail, |mail, key| mail.begin_eval(key));
    forward_session(&self.auth, |auth, key| auth.begin_eval(key));
    forward_session(&self.s3, |s3, key| s3.begin_eval(key));
    forward_session(&self.tls_cert, |tls, key| tls.begin_eval(key));
    forward_session(&self.trigger, |trigger, key| trigger.begin_eval(key));
    forward_session(&self.dns, |dns, key| dns.begin_eval(key));
  }

  fn reset_eval_cursor(&self) {
    self.compute_offload.borrow_mut().reset_replay();
    self.inner.reset_eval_cursor();
    #[cfg(feature = "cron")]
    forward_session(&self.cron, |cron, key| cron.reset_eval_cursor(key));
    forward_session(&self.mail, |mail, key| mail.reset_eval_cursor(key));
    forward_session(&self.auth, |auth, key| auth.reset_eval_cursor(key));
    forward_session(&self.s3, |s3, key| s3.reset_eval_cursor(key));
    forward_session(&self.tls_cert, |tls, key| tls.reset_eval_cursor(key));
    forward_session(&self.trigger, |trigger, key| trigger.reset_eval_cursor(key));
    forward_session(&self.dns, |dns, key| dns.reset_eval_cursor(key));
  }

  fn finish_eval(&self) {
    self.compute_offload.borrow_mut().finish_eval();
    self.inner.finish_eval();
    #[cfg(feature = "cron")]
    forward_session(&self.cron, |cron, key| cron.finish_eval(key));
    forward_session(&self.mail, |mail, key| mail.finish_eval(key));
    forward_session(&self.auth, |auth, key| auth.finish_eval(key));
    forward_session(&self.s3, |s3, key| s3.finish_eval(key));
    forward_session(&self.tls_cert, |tls, key| tls.finish_eval(key));
    forward_session(&self.trigger, |trigger, key| trigger.finish_eval(key));
    forward_session(&self.dns, |dns, key| dns.finish_eval(key));
  }
}

fn forward_session<T>(slot: &Option<(T, u64)>, call: impl FnOnce(&T, u64)) {
  if let Some((target, key)) = slot {
    call(target, *key);
  }
}
