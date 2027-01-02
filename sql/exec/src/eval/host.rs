use core::{
  cell::Cell,
  hash::{Hash, Hasher},
};
use std::{thread_local, vec::IntoIter};

use anydb_sql_dialect::NoSysView;
use hio_sync::AbortToken;
use hipstr::LocalHipStr;
use wsieve::WSieve;

use crate::scan::RowChunkSource;

/// Instance services a linked system-view provider lends to expression
/// evaluation and virtual scans.
///
/// [`SysViewProviderSpi`] deliberately exposes only compile-time facts. Session
/// state such as the catalog snapshot and GUC values lives in the provider
/// value, so the executor can evaluate system functions without knowing any
/// concrete `db/*` type.
pub trait SysViewHostSpi: SysViewProviderSpi + 'static {
  /// Evaluates one system builtin with already evaluated arguments.
  fn eval_builtin(&self, name: &str, arg_li: &[OwnedDatum]) -> Result<OwnedDatum>;

  /// Resolves one relation spelling such as `regclass` against the visible catalog.
  fn resolve_relation_id(&self, text: &str) -> Result<u32>;

  /// Resolves one schema spelling such as `regnamespace` against the visible catalog.
  fn resolve_namespace_id(&self, text: &str) -> Result<u32>;

  /// Resolves one name to an OID for a `regtype`, `regproc` or `regrole` cast.
  fn resolve_reg_id(&self, target: SqlType, text: &str) -> Result<u32>;

  /// Renders one OID as the catalog name of a `reg*` target type.
  fn render_reg_name(&self, target: SqlType, oid: u32) -> Result<String>;

  /// Encodes one composite row in the dialect wire format.
  ///
  /// Every field carries its declared SQL type so the dialect can emit the
  /// matching type OID and binary payload.
  fn encode_record(&self, field_li: &[(SqlType, OwnedDatum)]) -> Result<OwnedDatum>;

  /// Renders one encoded composite row as its PostgreSQL text form.
  fn render_record_text(&self, payload: &[u8]) -> Result<String>;

  /// Decodes one field of an encoded composite row.
  ///
  /// `index` is zero-based and `target_ty` is the declared type of the field,
  /// so the dialect can reject a payload that disagrees with the plan. Hosts
  /// without a composite wire format keep the default rejection.
  fn decode_record_field(
    &self,
    _payload: &[u8],
    _index: usize,
    _target_ty: SqlType,
  ) -> Result<OwnedDatum> {
    Err(Error::Unsupported(
      "composite record fields are unavailable",
    ))
  }

  /// Reads one session or server setting.
  fn setting(&self, name: &str) -> Option<String>;

  /// Cursor of one open virtual-relation scan.
  type ScanCursor: RowChunkSource + 'static;

  /// Opens a streaming scan of one virtual relation.
  ///
  /// `key_opt` carries an optional point-lookup key, such as the
  /// `pg_attribute.attrelid` OID pushed down from a filter.
  fn open_scan(&self, view_id: u32, key_opt: Option<u32>) -> Result<Self::ScanCursor>;

  /// Pulls the next bounded chunk from one open scan cursor.
  ///
  /// Providers override this when their cursor can honor an exact row limit;
  /// the default drains one bounded chunk from the chunk source.
  fn next_scan_chunk(
    &self,
    scan: &mut Self::ScanCursor,
    limit: usize,
  ) -> Result<Option<Vec<DataRow>>> {
    let cap = limit.max(1);
    let mut row_li = Vec::with_capacity(cap);
    while row_li.len() < cap {
      match scan.next_chunk()? {
        Some(chunk) if chunk.is_empty() => {}
        Some(chunk) => row_li.extend(chunk),
        None => break,
      }
    }
    if row_li.is_empty() {
      Ok(None)
    } else {
      Ok(Some(row_li))
    }
  }

  /// Executes one plugin `SPI_execute` call.
  fn exec_spi(&self, _sql: &str, _read_only: bool, _max_row: u64) -> PluginResult<PluginSqlResult> {
    Err(PluginErr::diag(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "SPI SQL execution requires an active SQL session host",
    ))
  }

  /// Evaluates one registered extension scalar function with evaluated arguments.
  fn eval_plugin_scalar(
    &self,
    name: &str,
    arg_li: &[OwnedDatum],
    _func_def: &PluginFuncDef,
    _scope: PluginScope,
  ) -> Result<OwnedDatum> {
    self.eval_builtin(name, arg_li)
  }

  /// Evaluates one registered extension set-returning function with evaluated arguments.
  fn eval_plugin_set(
    &self,
    _name: &str,
    _arg_li: &[OwnedDatum],
    _func_def: &PluginFuncDef,
    _scope: PluginScope,
  ) -> Result<Vec<Vec<OwnedDatum>>> {
    Err(Error::Unsupported(
      "extension set-returning functions require a plugin host",
    ))
  }

  /// Propagates one plugin GUC assignment to the session sinks.
  fn sync_plugin_guc(&self, name: &str, value: &str);

  /// Renders the SQL type name of `value` in this dialect.
  ///
  /// `fallback_ty` supplies the static plan type when the runtime value carries
  /// no type of its own, such as SQL `NULL`.
  fn eval_typeof(&self, value: &OwnedDatum, fallback_ty: SqlType) -> Result<OwnedDatum>;

  /// Waits until any contended advisory lock changes state.
  fn wait_advisory(&self) -> impl Future<Output = Result<()>>;

  /// Reserves the distributed value requested by a failed `nextval` call.
  fn refill_sequence(&self) -> impl Future<Output = Result<()>>;

  /// Waits until the compute scalar offloaded by the failed evaluation finished.
  ///
  /// Hosts without offload support keep the default no-op, so a plugin that
  /// reports `PluginOffloadPending` must be served by a host that implements it.
  fn wait_plugin_offload(&self) -> impl Future<Output = Result<()>> {
    async { Ok::<(), Error>(()) }
  }

  /// Replays the outcome of a volatile builtin recorded at the active cursor.
  fn replay_volatile_scalar(&self, _id: FuncId) -> Result<Option<OwnedDatum>> {
    Ok(None)
  }

  /// Records one volatile builtin outcome for the active replay frame.
  fn record_volatile_scalar(&self, _id: FuncId, _value: OwnedDatum) {}

  /// Marks the start of one retryable expression evaluation.
  fn begin_eval(&self);

  /// Rewinds the per-sequence replay cursors before retrying an expression.
  fn reset_eval_cursor(&self);

  /// Marks the end of one retryable expression evaluation.
  fn finish_eval(&self);
}

/// Session-bound hooks of the no-catalog marker.
///
/// Every lookup reports the missing context, so an unsupported relation yields
/// a regular undefined-relation diagnostic instead of a silent empty scan.
impl RowChunkSource for IntoIter<DataRow> {
  fn next_chunk(&mut self) -> Result<Option<Vec<DataRow>>> {
    Ok(self.next().map(|row| vec![row]))
  }
}

impl SysViewHostSpi for NoSysView {
  type ScanCursor = IntoIter<DataRow>;

  fn eval_builtin(&self, _name: &str, _arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    Err(Error::Invalid(
      "session context is missing for system function",
    ))
  }

  fn resolve_relation_id(&self, text: &str) -> Result<u32> {
    Err(Error::UnknownRelation(text.into()))
  }

  fn setting(&self, _name: &str) -> Option<String> {
    None
  }

  fn open_scan(&self, view_id: u32, _key_opt: Option<u32>) -> Result<Self::ScanCursor> {
    Err(Error::UnknownRelation(view_id.to_string().into_boxed_str()))
  }

  fn sync_plugin_guc(&self, _name: &str, _value: &str) {}

  fn eval_typeof(&self, _value: &OwnedDatum, _fallback_ty: SqlType) -> Result<OwnedDatum> {
    Err(Error::Invalid(
      "session context is missing for type introspection",
    ))
  }

  fn resolve_namespace_id(&self, _text: &str) -> Result<u32> {
    Err(Error::Invalid("regnamespace resolution is unavailable"))
  }

  fn resolve_reg_id(&self, _target: SqlType, _text: &str) -> Result<u32> {
    Err(Error::Invalid("reg* name resolution is unavailable"))
  }

  fn render_reg_name(&self, _target: SqlType, _oid: u32) -> Result<String> {
    Err(Error::Invalid("reg* name rendering is unavailable"))
  }

  fn encode_record(&self, _field_li: &[(SqlType, OwnedDatum)]) -> Result<OwnedDatum> {
    Err(Error::Invalid(
      "composite rows require a PostgreSQL session host",
    ))
  }

  fn render_record_text(&self, _payload: &[u8]) -> Result<String> {
    Err(Error::Invalid(
      "composite rows require a PostgreSQL session host",
    ))
  }

  async fn wait_advisory(&self) -> Result<()> {
    Err(Error::Invalid("advisory locks require a session host"))
  }

  async fn refill_sequence(&self) -> Result<()> {
    Err(Error::SequenceRefill)
  }

  fn begin_eval(&self) {}

  fn reset_eval_cursor(&self) {}

  fn finish_eval(&self) {}
}

/// Evaluation environment: dialect policy, statement time, optional host and
/// the session effect collector bound to the running statement.
pub struct EvalEnv<'a, P: SysViewHostSpi = NoSysView> {
  /// Linked system-view host, when the statement needs one.
  pub host: Option<&'a SysEvalHost<P>>,
  /// Dialect expression policy.
  pub policy: EvalPolicy,
  /// Wall-clock timestamp fixed for the whole statement.
  pub now_micro: Option<i64>,
  /// Session collector for `pg_notify` and `pg_sleep`.
  pub effect: Option<&'a RefCell<EvalEffect>>,
}

impl<P: SysViewHostSpi> Clone for EvalEnv<'_, P> {
  fn clone(&self) -> Self {
    *self
  }
}

impl<P: SysViewHostSpi> Copy for EvalEnv<'_, P> {}

/// Runtime slot values plus the evaluation environment.
#[derive(Clone, Copy)]
pub struct EvalInput<'a, P: SysViewHostSpi = NoSysView> {
  /// Bound parameters, lanes and shared subquery state.
  pub slot: &'a SlotValue,
  /// Dialect policy and optional system-view host.
  pub env: EvalEnv<'a, P>,
}

impl<'a, P: SysViewHostSpi> EvalInput<'a, P> {
  /// Bundles a slot with an environment.
  pub const fn new(slot: &'a SlotValue, env: EvalEnv<'a, P>) -> Self {
    Self { slot, env }
  }
}

impl<'a, P: SysViewHostSpi> EvalEnv<'a, P> {
  /// PostgreSQL environment without a system-view host.
  pub const fn pg() -> Self {
    Self {
      host: None,
      policy: EvalPolicy::PG,
      now_micro: None,
      effect: None,
    }
  }

  /// Environment with an explicit policy and no host.
  pub const fn new(policy: EvalPolicy) -> Self {
    Self {
      host: None,
      policy,
      now_micro: None,
      effect: None,
    }
  }

  /// Attaches a system-view host.
  #[must_use]
  pub const fn with_host(mut self, host: &'a SysEvalHost<P>) -> Self {
    self.host = Some(host);
    self
  }

  /// Binds the session effect collector.
  #[must_use]
  pub const fn with_effect(mut self, effect: &'a RefCell<EvalEffect>) -> Self {
    self.effect = Some(effect);
    self
  }
}

/// Inline capacity of the per-row column and parameter lanes.
///
/// Rows up to this width evaluate without touching the heap.
const LANE_INLINE_CNT: usize = 32;

/// Shared storage of open virtual-scan cursors.
type ScanCursorStore<P> = Rc<RefCell<Vec<Option<<P as SysViewHostSpi>::ScanCursor>>>>;

/// Lease for one open virtual-scan cursor.
///
/// Dropping the lease releases the scan slot and decrements the live cursor
/// count, so early `LIMIT` termination closes the provider scan promptly.
pub struct SysScanLease {
  id: usize,
  live: Rc<Cell<usize>>,
  closed: Rc<RefCell<Vec<usize>>>,
}

impl Drop for SysScanLease {
  fn drop(&mut self) {
    self.live.set(self.live.get().saturating_sub(1));
    self.closed.borrow_mut().push(self.id);
  }
}

/// System-view provider plus plugin services used by one statement.
#[derive(Clone)]
pub struct SysEvalHost<P: SysViewHostSpi = NoSysView> {
  /// Dialect provider carrying the session and catalog snapshot.
  pub provider: P,
  /// Optional per-core extension function/GUC registry.
  pub plugin_reg: Option<Rc<RefCell<dyn PluginRegistryView>>>,
  /// Statement-local cache of resolved plugin function metadata.
  func_cache: Rc<RefCell<FuncCache>>,
  /// Open virtual-scan cursors shared by every operator of the statement.
  pub scan_reg: SysScanRegistry,
  /// Streaming cursors owned by open virtual scans of this host.
  scan_cursor_li: ScanCursorStore<P>,
  /// Handle slots released by dropped scan leases.
  scan_closed_li: Rc<RefCell<Vec<usize>>>,
  /// Number of leases that have not been dropped yet.
  scan_live_cnt: Rc<Cell<usize>>,
  /// Cancellation token of the statement owning this host.
  pub abort: Option<AbortToken>,
  /// Statement deadline observed by extension callbacks.
  pub budget: Cell<TimeoutBudget>,
  /// Session collector for deferred statement effects.
  pub effect: Option<Rc<RefCell<EvalEffect>>>,
}

impl<P: SysViewHostSpi> SysEvalHost<P> {
  /// Builds a baseline host without extensions or SPI callbacks.
  pub fn new(provider: P) -> Self {
    Self {
      provider,
      plugin_reg: None,
      func_cache: Rc::new(RefCell::new(FuncCache::new())),
      scan_reg: SysScanRegistry::default(),
      scan_cursor_li: Rc::new(RefCell::new(Vec::new())),
      scan_closed_li: Rc::new(RefCell::new(Vec::new())),
      scan_live_cnt: Rc::new(Cell::new(0)),
      abort: None,
      budget: Cell::new(TimeoutBudget::empty()),
      effect: None,
    }
  }

  /// Bound session effect collector.
  #[inline]
  pub fn effect(&self) -> Option<&RefCell<EvalEffect>> {
    self.effect.as_deref()
  }

  /// Attaches the session effect collector.
  #[must_use]
  pub fn with_effect(mut self, effect: Rc<RefCell<EvalEffect>>) -> Self {
    self.effect = Some(effect);
    self
  }

  /// Attaches the per-core extension registry.
  #[must_use]
  pub fn with_plugin_reg<R>(mut self, reg: Rc<RefCell<R>>) -> Self
  where
    R: PluginRegistryView + 'static,
  {
    self.plugin_reg = Some(reg);
    self
  }

  /// Attaches the cancellation token of the owning statement.
  #[must_use]
  pub fn with_abort(mut self, abort: AbortToken) -> Self {
    self.abort = Some(abort);
    self
  }

  /// Attaches the statement deadline observed by extension callbacks.
  #[must_use]
  pub fn with_budget(self, budget: TimeoutBudget) -> Self {
    self.set_budget(budget);
    self
  }

  /// Refreshes the statement deadline observed by extension callbacks.
  pub fn set_budget(&self, budget: TimeoutBudget) {
    self.budget.set(budget);
  }

  /// Resolves extension function metadata by exact argument types, using the
  /// statement scope cache. The binder already cast the arguments, so the
  /// runtime types identify the overload.
  pub fn resolve_func_typed_cached(
    &self,
    name: &str,
    sig: &[SqlType],
  ) -> Option<(Rc<PluginFuncDef>, PluginScope)> {
    let reg = self.plugin_reg.as_ref()?;
    let scope = reg.borrow().active_scope();
    let key = FuncCacheKey::Typed {
      scope,
      name: FuncCacheKey::folded_name(name),
      sig: FuncSigKey::new(sig),
    };
    if let Some(hit) = self.func_cache.borrow_mut().get(&key) {
      return hit.map(|def| (def, scope));
    }
    let resolved = reg
      .borrow()
      .resolve_func_typed(name, sig)
      .cloned()
      .map(Rc::new);
    self.func_cache.borrow_mut().insert(key, resolved.clone());
    resolved.map(|def| (def, scope))
  }

  /// Resolves extension set-returning metadata by name and arity without
  /// materializing a sentinel argument-type signature.
  pub fn resolve_srf_cached(
    &self,
    name: &str,
    arg_cnt: usize,
  ) -> Option<(Rc<PluginFuncDef>, PluginScope)> {
    let reg = self.plugin_reg.as_ref()?;
    let scope = reg.borrow().active_scope();
    let key = FuncCacheKey::Arity {
      scope,
      name: FuncCacheKey::folded_name(name),
      arg_cnt,
    };
    if let Some(hit) = self.func_cache.borrow_mut().get(&key) {
      return hit.map(|def| (def, scope));
    }
    let resolved = reg
      .borrow()
      .resolve_func(name, arg_cnt)
      .cloned()
      .map(Rc::new);
    self.func_cache.borrow_mut().insert(key, resolved.clone());
    resolved.map(|def| (def, scope))
  }
}

impl<P: SysViewHostSpi> SysEvalHost<P> {
  /// Evaluates one system function.
  pub fn eval_builtin(&self, name: &str, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    self.provider.eval_builtin(name, arg_li)
  }

  /// Resolves one relation spelling to its catalog identifier.
  pub fn resolve_relation_id(&self, text: &str) -> Result<u32> {
    self.provider.resolve_relation_id(text)
  }

  /// Resolves one schema spelling to its catalog identifier.
  pub fn resolve_namespace_id(&self, text: &str) -> Result<u32> {
    self.provider.resolve_namespace_id(text)
  }

  /// Resolves one `reg*` name to its catalog identifier.
  pub fn resolve_reg_id(&self, target: SqlType, text: &str) -> Result<u32> {
    self.provider.resolve_reg_id(target, text)
  }

  /// Renders one OID as the name of a `reg*` target type.
  pub fn render_reg_name(&self, target: SqlType, oid: u32) -> Result<String> {
    self.provider.render_reg_name(target, oid)
  }

  /// Encodes one composite row in the dialect wire format.
  pub fn encode_record(&self, field_li: &[(SqlType, OwnedDatum)]) -> Result<OwnedDatum> {
    self.provider.encode_record(field_li)
  }

  /// Renders one encoded composite row as its PostgreSQL text form.
  pub fn render_record_text(&self, payload: &[u8]) -> Result<String> {
    self.provider.render_record_text(payload)
  }

  /// Decodes one field of an encoded composite row as `target_ty`.
  pub fn decode_record_field(
    &self,
    payload: &[u8],
    index: usize,
    target_ty: SqlType,
  ) -> Result<OwnedDatum> {
    self.provider.decode_record_field(payload, index, target_ty)
  }

  /// Renders the SQL type name of one runtime value.
  pub fn eval_typeof(&self, value: &OwnedDatum, fallback_ty: SqlType) -> Result<OwnedDatum> {
    self.provider.eval_typeof(value, fallback_ty)
  }

  /// Reads one session setting.
  pub fn setting(&self, name: &str) -> Option<String> {
    self.provider.setting(name)
  }

  /// Opens one streaming virtual system scan with an optional point lookup.
  pub fn open_scan(&self, view_id: u32, key_opt: Option<u32>) -> Result<SysScanLease> {
    let cursor = self.provider.open_scan(view_id, key_opt)?;
    let mut cursor_li = self.scan_cursor_li.borrow_mut();
    for id in self.scan_closed_li.borrow_mut().drain(..) {
      if let Some(slot) = cursor_li.get_mut(id) {
        *slot = None;
      }
    }
    let id = cursor_li
      .iter()
      .position(Option::is_none)
      .unwrap_or(cursor_li.len());
    if id == cursor_li.len() {
      cursor_li.push(Some(cursor));
    } else {
      cursor_li[id] = Some(cursor);
    }
    self.scan_live_cnt.set(self.scan_live_cnt.get() + 1);
    Ok(SysScanLease {
      id,
      live: Rc::clone(&self.scan_live_cnt),
      closed: Rc::clone(&self.scan_closed_li),
    })
  }

  /// Pulls the next bounded chunk from one open virtual system scan.
  pub fn next_scan_chunk(
    &self,
    lease: &mut SysScanLease,
    limit: usize,
  ) -> Result<Option<Vec<DataRow>>> {
    let mut cursor_li = self.scan_cursor_li.borrow_mut();
    let Some(Some(cursor)) = cursor_li.get_mut(lease.id) else {
      return Ok(None);
    };
    match self.provider.next_scan_chunk(cursor, limit) {
      Ok(Some(row_li)) => Ok(Some(row_li)),
      Ok(None) => {
        cursor_li[lease.id] = None;
        Ok(None)
      }
      Err(err) => {
        cursor_li[lease.id] = None;
        Err(err)
      }
    }
  }

  /// Number of virtual scans that are open but not exhausted.
  pub fn open_scan_cnt(&self) -> usize {
    self.scan_live_cnt.get()
  }

  /// Waits until any contended advisory lock changes state.
  pub fn wait_advisory(&self) -> impl Future<Output = Result<()>> {
    self.provider.wait_advisory()
  }

  /// Reserves the value requested by a failed `nextval` call.
  pub fn refill_sequence(&self) -> impl Future<Output = Result<()>> {
    self.provider.refill_sequence()
  }

  /// Waits until the offloaded compute scalar of the failed evaluation finished.
  pub fn wait_plugin_offload(&self) -> impl Future<Output = Result<()>> {
    self.provider.wait_plugin_offload()
  }

  /// Marks the start of one retryable expression evaluation.
  pub fn begin_eval(&self) {
    self.provider.begin_eval();
  }

  /// Rewinds the replay cursors before retrying an expression.
  pub fn reset_eval_cursor(&self) {
    self.provider.reset_eval_cursor();
  }

  /// Marks the end of one retryable expression evaluation.
  pub fn finish_eval(&self) {
    self.provider.finish_eval();
  }
}

/// Output returned when evaluating a registered extension set-returning function.
pub type PluginSrfResult = (PluginFuncDef, Vec<Vec<OwnedDatum>>);

/// Converts one plugin diagnostic back into an executor control/error signal.
pub(crate) fn plugin_diag_to_exec_err(err: PluginErr) -> Error {
  match err {
    PluginErr::Diag(diag) => match diag.sqlstate {
      "XXS01" => Error::SequenceRefill,
      "XXA01" => Error::AdvisoryLockWait,
      _ => Error::Diag(Box::new(SqlDiag::new(diag.sqlstate, diag.msg))),
    },
    PluginErr::Aborted => Error::Canceled,
    PluginErr::UnsupportedType(_) => Error::Unsupported("unsupported plugin type"),
    PluginErr::NotFound(_) | PluginErr::ArityMismatch { .. } => Error::Diag(Box::new(
      SqlDiag::new(SQLSTATE_UNDEFINED_FUNCTION, err.to_string()),
    )),
    other => Error::Diag(Box::new(SqlDiag::new("XX000", other.to_string()))),
  }
}

/// Evaluates a pre-resolved extension set-returning function through `host`.
pub fn eval_resolved_plugin_srf<P: SysViewHostSpi>(
  host: &SysEvalHost<P>,
  name: &str,
  func_def: &PluginFuncDef,
  scope: PluginScope,
  arg_li: &[OwnedDatum],
) -> Result<Vec<Vec<OwnedDatum>>> {
  func_def
    .check_arity(arg_li.len())
    .map_err(plugin_diag_to_exec_err)?;
  if func_def.strict && arg_li.iter().any(OwnedDatum::is_null) {
    return Ok(Vec::new());
  }
  host.provider.eval_plugin_set(name, arg_li, func_def, scope)
}

/// Evaluates an installed extension set-returning function through `host`.
pub fn eval_plugin_srf<P: SysViewHostSpi>(
  host: &SysEvalHost<P>,
  name: &str,
  arg_li: &[OwnedDatum],
) -> Result<PluginSrfResult> {
  let (func_def, scope) = host
    .resolve_srf_cached(name, arg_li.len())
    .ok_or(Error::Invalid(
      "extension set-returning function is not registered",
    ))?;
  let row_li = eval_resolved_plugin_srf(host, name, &func_def, scope, arg_li)?;
  let owned_def = Rc::try_unwrap(func_def).unwrap_or_else(|shared| (*shared).clone());
  Ok((owned_def, row_li))
}

impl<P: SysViewHostSpi> fmt::Debug for SysEvalHost<P> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("SysEvalHost").finish_non_exhaustive()
  }
}
