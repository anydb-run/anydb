use core::cell::Cell;
use std::thread_local;

use anydb_sql_dialect::NoSysView;
use hio::sync::AbortToken;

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

  /// Materializes one virtual relation.
  ///
  /// `key_opt` carries an optional point-lookup key, such as the
  /// `pg_attribute.attrelid` OID pushed down from a filter.
  fn materialize_scan(&self, view_id: u32, key_opt: Option<u32>) -> Result<Vec<DataRow>>;

  /// Executes one plugin `SPI_execute` call.
  fn exec_spi(&self, sql: &str, read_only: bool, max_row: u64) -> PluginResult<PluginSqlResult>;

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
impl SysViewHostSpi for NoSysView {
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

  fn materialize_scan(&self, view_id: u32, _key_opt: Option<u32>) -> Result<Vec<DataRow>> {
    Err(Error::UnknownRelation(view_id.to_string().into_boxed_str()))
  }

  fn exec_spi(&self, _sql: &str, _read_only: bool, _max_row: u64) -> PluginResult<PluginSqlResult> {
    Err(plugin_err(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "SPI SQL execution requires an active SQL session host",
    ))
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

  /// Attaches the statement timestamp.
  #[must_use]
  pub const fn with_now(mut self, now_micro: i64) -> Self {
    self.now_micro = Some(now_micro);
    self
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

/// System-view provider plus plugin services used by one statement.
#[derive(Clone)]
pub struct SysEvalHost<P: SysViewProviderSpi = NoSysView> {
  /// Dialect provider carrying the session and catalog snapshot.
  pub provider: P,
  /// Optional per-core extension function/GUC registry.
  pub plugin_reg: Option<Rc<RefCell<dyn PluginRegistryView>>>,
  /// Open virtual-scan cursors shared by every operator of the statement.
  pub scan_reg: SysScanRegistry,
  /// Cancellation token of the statement owning this host.
  pub abort: Option<AbortToken>,
  /// Statement deadline observed by extension callbacks.
  pub budget: Cell<TimeoutBudget>,
  /// Session collector for deferred statement effects.
  pub effect: Option<Rc<RefCell<EvalEffect>>>,
}

impl<P: SysViewProviderSpi> SysEvalHost<P> {
  /// Builds a baseline host without extensions or SPI callbacks.
  pub fn new(provider: P) -> Self {
    Self {
      provider,
      plugin_reg: None,
      scan_reg: SysScanRegistry::default(),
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

  /// Materializes one virtual system relation with an optional point lookup.
  pub fn materialize_scan(&self, view_id: u32, key_opt: Option<u32>) -> Result<Vec<DataRow>> {
    self.provider.materialize_scan(view_id, key_opt)
  }

  /// Number of virtual scans that are open but not exhausted.
  pub fn open_scan_cnt(&self) -> usize {
    self.scan_reg.open_scan_cnt()
  }

  /// Waits until any contended advisory lock changes state.
  pub fn wait_advisory(&self) -> impl Future<Output = Result<()>> {
    self.provider.wait_advisory()
  }

  /// Reserves the value requested by a failed `nextval` call.
  pub fn refill_sequence(&self) -> impl Future<Output = Result<()>> {
    self.provider.refill_sequence()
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
pub(crate) fn plugin_diag_to_exec_err(diag: PluginErr) -> Error {
  match diag.sqlstate {
    "XXS01" => Error::SequenceRefill,
    "XXA01" => Error::AdvisoryLockWait,
    _ => Error::Diag(diag),
  }
}

/// Evaluates an installed extension set-returning function through `host`.
pub fn eval_plugin_srf<P: SysViewHostSpi>(
  host: &SysEvalHost<P>,
  name: &str,
  arg_li: &[OwnedDatum],
) -> Result<PluginSrfResult> {
  let func_def = host
    .plugin_reg
    .as_ref()
    .and_then(|reg| {
      let reg = reg.borrow();
      reg.resolve_func(name, arg_li.len())
    })
    .ok_or(Error::Invalid(
      "extension set-returning function is not registered",
    ))?;
  let mut call_ctx = ExecPluginCallCtx { host };
  let row_li = func_def
    .eval_set(arg_li, &mut call_ctx)
    .map_err(plugin_diag_to_exec_err)?;
  Ok((func_def, row_li))
}

struct ExecPluginCallCtx<'a, P: SysViewHostSpi> {
  host: &'a SysEvalHost<P>,
}

impl<P: SysViewHostSpi> PluginHost for ExecPluginCallCtx<'_, P> {
  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    if let Some(reg) = &self.host.plugin_reg
      && let Some(val) = reg.borrow().get_guc(name)
    {
      return Some(Cow::Owned(val));
    }
    self.host.setting(name).map(Cow::Owned)
  }

  fn set_guc(&mut self, name: &str, value: &str) -> PluginResult<()> {
    let Some(reg) = &self.host.plugin_reg else {
      return Err(plugin_err(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "GUC writes require an active plugin registry",
      ));
    };
    reg.borrow_mut().set_guc(name, value);
    self.host.provider.sync_plugin_guc(name, value);
    Ok(())
  }

  fn is_aborted(&self) -> bool {
    self.host.abort.as_ref().is_some_and(AbortToken::is_aborted)
      || self
        .host
        .budget
        .get()
        .expired_kind(Instant::now())
        .is_some()
      || cpu::checkpoint().is_err()
  }

  fn is_request_aborted(&self) -> bool {
    self.abort_reason().is_some()
  }

  fn abort_reason(&self) -> Option<PluginAbort> {
    if self.host.abort.as_ref().is_some_and(AbortToken::is_aborted) {
      return Some(PluginAbort::User);
    }
    self
      .host
      .budget
      .get()
      .expired_kind(Instant::now())
      .map(PluginAbort::Timeout)
  }

  fn exec_sql(
    &mut self,
    sql: &str,
    read_only: bool,
    max_row: u64,
  ) -> PluginResult<PluginSqlResult> {
    self.host.provider.exec_spi(sql, read_only, max_row)
  }

  fn scope(&self) -> PluginScope {
    self
      .host
      .plugin_reg
      .as_ref()
      .map_or_else(PluginScope::default, |reg| reg.borrow().active_scope())
  }
}

impl<P: SysViewHostSpi> fmt::Debug for SysEvalHost<P> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("SysEvalHost").finish_non_exhaustive()
  }
}

/// Scalar subquery results shared by one compiled plan.
pub type SubqueryCell = Rc<RefCell<Vec<OwnedDatum>>>;

/// Enclosing rows shared by a correlated subplan.
pub type OuterRowCell = Rc<RefCell<Vec<Vec<OwnedDatum>>>>;

/// Values a row can supply to the runtime slot of one expression.
#[derive(Debug, Clone, Default)]
pub struct SlotValue {
  /// Bound query parameters, indexed by parameter id.
  pub param_li: Vec<OwnedDatum>,
  /// Aggregate results, indexed by aggregate-item id.
  pub agg_li: Vec<OwnedDatum>,
  /// Window results, indexed by window-item id.
  pub window_li: Vec<OwnedDatum>,
  /// Enclosing-scope rows, outermost last.
  pub outer_li: Vec<Vec<OwnedDatum>>,
  /// Scalar results of subqueries, indexed by subquery reference.
  pub subquery_li: Vec<OwnedDatum>,
  /// Subquery results shared by every expression compiled from one plan.
  pub subquery_shared: Option<SubqueryCell>,
  /// Enclosing rows shared by a correlated subplan.
  pub outer_shared: Option<OuterRowCell>,
  /// Maps logical expression column indexes onto a compact payload row.
  ///
  /// Hash-decorrelated subqueries with residual predicates store only the
  /// inner columns those predicates read; evaluation reads the original
  /// column index through this map instead of rebuilding the expression.
  pub col_map: Option<Rc<Vec<u32>>>,
  /// Reusable evaluation buffers shared by one compiled plan.
  pub scratch: Option<Rc<RefCell<EvalScratch>>>,
  /// Monotonic identity of the plan owning `scratch`, or zero for an
  /// ad-hoc expression whose scratch is not reused across plans.
  pub plan_seq: u64,
  /// Session effect collector carrying the statement time zone, so a
  /// constant-folding evaluation outside `ExecContext` still sees it.
  pub effect: Option<Rc<RefCell<EvalEffect>>>,
}

impl PartialEq for SlotValue {
  fn eq(&self, other: &Self) -> bool {
    self.param_li == other.param_li
      && self.agg_li == other.agg_li
      && self.window_li == other.window_li
      && self.outer_li == other.outer_li
      && self.subquery_li == other.subquery_li
      && self.subquery_shared == other.subquery_shared
      && self.outer_shared == other.outer_shared
      && self.col_map == other.col_map
      && self.scratch == other.scratch
      && self.plan_seq == other.plan_seq
    // `effect` carries session state, not identity: two otherwise equal slots
    // stay equal across a `SET TIME ZONE` between statements.
  }
}

impl SlotValue {
  /// Borrows one parameter.
  pub fn param(&self, id: u32) -> &OwnedDatum {
    self.param_li.get(id as usize).unwrap_or(&OwnedDatum::Null)
  }
}

/// Converts one bound literal into an owned datum.
pub fn literal_datum(value: &BoundValue) -> OwnedDatum {
  match value {
    BoundValue::Text(text) => OwnedDatum::Text(text.clone().into()),
    BoundValue::Bytea(raw) => OwnedDatum::Bytea(raw.clone().into()),
    BoundValue::Numeric(text) => match BigDecimal::from_str(text) {
      Ok(decimal) => OwnedDatum::Numeric(SqlDecimal::finite(decimal)),
      Err(_) => OwnedDatum::Text(text.clone().into()),
    },
    BoundValue::Date(day) => OwnedDatum::Date(*day),
    BoundValue::Timestamp(micro) => {
      OwnedDatum::timestamp_micros(*micro).unwrap_or(OwnedDatum::Null)
    }
    BoundValue::Interval(interval) => OwnedDatum::Interval(*interval),
  }
}

/// Resolves one runtime slot to a datum borrowed from the slot values.
fn slot_datum<'a>(
  entry: &'a Slot,
  literal: Option<&'a OwnedDatum>,
  slot: &'a SlotValue,
) -> Result<Datum<'a>> {
  match entry {
    Slot::Literal(_) => Ok(literal.map_or(Datum::Null, OwnedDatum::as_datum)),
    Slot::Param(id) => Ok(slot.param(*id).as_datum()),
    Slot::Aggregate(id) => Ok(
      slot
        .agg_li
        .get(*id as usize)
        .map_or(Datum::Null, OwnedDatum::as_datum),
    ),
    Slot::Window(id) => Ok(
      slot
        .window_li
        .get(*id as usize)
        .map_or(Datum::Null, OwnedDatum::as_datum),
    ),
    Slot::Subquery(reference) => Ok(
      slot
        .subquery_li
        .get(reference.plan.index())
        .map_or(Datum::Null, OwnedDatum::as_datum),
    ),
    Slot::OuterRef(reference) => {
      let depth = usize::from(reference.depth.saturating_sub(1));
      Ok(
        slot
          .outer_li
          .get(depth)
          .or_else(|| slot.outer_li.last())
          .and_then(|row| row.get(reference.col_slot as usize))
          .map_or(Datum::Null, OwnedDatum::as_datum),
      )
    }
  }
}

/// Expands one plan slot table into the kernel's slot-aligned constant vector.
///
/// `core/expr` reads `ExprNode::Param(slot)` as a direct index into the
/// constant vector, while plan IR stores global slot ids that bound literals
/// share. The vector therefore holds one entry per slot with every literal
/// expanded in place; a caller that passes bare parameters instead silently
/// reads the wrong value whenever a literal occupies an earlier slot.
///
/// On success the expanded values live in `out` and the returned view borrows
/// them until `out` changes again. `None` means the plan references a slot
/// kind the caller cannot resolve here, so the caller must keep the per-row
/// scalar path.
pub(crate) fn slot_aligned_param_li<'a>(
  slot: &'a SlotValue,
  plan: &PlanRef<'_>,
  out: &'a mut Vec<OwnedDatum>,
) -> Option<Vec<Datum<'a>>> {
  let resolvable = |entry: &Slot| matches!(entry, Slot::Literal(_) | Slot::Param(_));
  if !plan.slot_li.iter().all(resolvable) {
    return None;
  }
  out.clear();
  out.extend(plan.slot_li.iter().map(|entry| match entry {
    Slot::Literal(value) => literal_datum(value),
    Slot::Param(id) => slot.param(*id).clone(),
    _ => OwnedDatum::Null,
  }));
  Some(out.iter().map(OwnedDatum::as_datum).collect())
}

/// Resolves one slot into an owned datum, consulting shared state first.
fn slot_owned(entry: &Slot, literal: Option<&OwnedDatum>, slot: &SlotValue) -> Result<OwnedDatum> {
  match entry {
    Slot::Subquery(reference) => {
      if let Some(shared) = &slot.subquery_shared {
        return Ok(
          shared
            .borrow()
            .get(reference.plan.index())
            .cloned()
            .unwrap_or(OwnedDatum::Null),
        );
      }
      Ok(
        slot
          .subquery_li
          .get(reference.plan.index())
          .cloned()
          .unwrap_or(OwnedDatum::Null),
      )
    }
    Slot::OuterRef(reference) => {
      if slot.outer_li.is_empty()
        && let Some(shared) = &slot.outer_shared
      {
        let depth = usize::from(reference.depth.saturating_sub(1));
        let stack = shared.borrow();
        return Ok(
          stack
            .get(depth)
            .or_else(|| stack.last())
            .and_then(|row| row.get(reference.col_slot as usize))
            .cloned()
            .unwrap_or(OwnedDatum::Null),
        );
      }
      Ok(OwnedDatum::from(slot_datum(entry, literal, slot)?))
    }
    _ => Ok(OwnedDatum::from(slot_datum(entry, literal, slot)?)),
  }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct ExprScanMeta {
  max_col: Option<usize>,
  max_slot: Option<usize>,
  has_sys: bool,
}

/// Reusable buffers for per-row expression evaluation.
///
/// The literal table and per-expression scan metadata only change when the
/// operator is recompiled, and [`RegexStore`] stays warm across every row.
#[derive(Debug, Clone, Default)]
pub struct EvalScratch {
  literal_li: Vec<Option<OwnedDatum>>,
  has_sys_expr: bool,
  node_cnt: usize,
  slot_cnt: usize,
  root: u32,
  /// Monotonic identity of the plan that owns this scratch.
  owner_seq: u64,
  sys_flag_li: Vec<bool>,
  regex: RefCell<RegexStore>,
  meta_map: HashMap<u32, ExprScanMeta>,
  lane_override_li: Vec<OwnedDatum>,
}

impl PartialEq for EvalScratch {
  fn eq(&self, other: &Self) -> bool {
    self.literal_li == other.literal_li
      && self.has_sys_expr == other.has_sys_expr
      && self.node_cnt == other.node_cnt
      && self.owner_seq == other.owner_seq
  }
}

thread_local! {
  /// Next monotonic plan identity used to invalidate a reused scratch.
  ///
  /// A raw arena pointer is not a stable identity: a later `PlanIr` can reuse
  /// the same heap address, which would make a stale literal table look valid.
  /// Execution is thread-per-core, so a cell suffices.
  static NEXT_PLAN_SEQ: Cell<u64> = const { Cell::new(1) };
}

/// Allocates a fresh plan identity that is never reused on this core.
pub(crate) fn next_plan_seq() -> u64 {
  NEXT_PLAN_SEQ.with(|seq| {
    let value = seq.get();
    seq.set(value.saturating_add(1));
    value
  })
}

/// Reads one field of an encoded composite row through the dialect host.
///
/// A `NULL` record yields `NULL` for every field, matching PostgreSQL
/// `ExecEvalFieldSelect`. The zero-based index and the declared field type are
/// forwarded so the host validates the wire payload against the plan.
fn eval_record_field<P: SysViewHostSpi>(
  host: &SysEvalHost<P>,
  arg_li: &[OwnedDatum],
  target_ty: SqlType,
) -> Result<OwnedDatum> {
  let [record, index] = arg_li else {
    return Err(Error::Invalid(
      "record field requires a composite row and a zero-based index",
    ));
  };
  if record.is_null() {
    return Ok(OwnedDatum::Null);
  }
  let OwnedDatum::Int4(index) = index else {
    return Err(Error::Invalid("record field index must be int4"));
  };
  let index =
    usize::try_from(*index).map_err(|_| Error::Invalid("record field index is negative"))?;
  let OwnedDatum::Bytea(payload) = record else {
    return Err(Error::Invalid("composite row is not a record payload"));
  };
  host.decode_record_field(payload.as_slice(), index, target_ty)
}
