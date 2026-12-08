use core::cell::Cell;
use std::thread_local;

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

  /// Reads one session or server setting.
  fn setting(&self, name: &str) -> Option<String>;

  /// Opens one streaming scan over a virtual relation.
  ///
  /// `key_opt` carries an optional point-lookup key, such as the
  /// `pg_attribute.attrelid` OID pushed down from a filter.
  fn open_scan(&self, view_id: u32, key_opt: Option<u32>) -> Result<u32>;
  /// Pulls up to `limit` rows of one open scan.
  fn next_batch(&self, scan_id: u32, limit: usize) -> Result<Vec<DataRow>>;
  /// Releases one open scan.
  fn close_scan(&self, scan_id: u32);

  /// Renders the SQL type name of `value` in this dialect.
  ///
  /// `fallback_ty` supplies the static plan type when the runtime value carries
  /// no type of its own, such as SQL `NULL`.
  fn eval_typeof(&self, value: &OwnedDatum, fallback_ty: SqlType) -> Result<OwnedDatum>;

  /// Waits until any contended advisory lock changes state.
  fn wait_advisory(&self) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }

  /// Reserves the distributed value requested by a failed `nextval` call.
  ///
  /// The default implementation reports the same cooperative signal again so a
  /// provider without distributed sequences never silently loops forever.
  fn refill_sequence(&self) -> impl Future<Output = Result<()>> {
    async { Err(Error::SequenceRefill) }
  }

  /// Marks the start of one retryable expression evaluation.
  fn begin_eval(&self) {}

  /// Rewinds the per-sequence replay cursors before retrying an expression.
  fn reset_eval_cursor(&self) {}

  /// Marks the end of one retryable expression evaluation.
  fn finish_eval(&self) {}
}

/// Default provider used when the statement needs no linked system catalog.
///
/// Every context-free classification is negative and every session-bound
/// lookup reports the missing context, so an unsupported relation yields a
/// regular undefined-relation diagnostic instead of a silent empty scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NoSysViewProvider;

impl SysViewProviderSpi for NoSysViewProvider {
  fn is_system_schema(_schema: &str) -> bool {
    false
  }

  fn implicit_system_schema() -> Option<&'static str> {
    None
  }

  fn system_schema_id() -> SchemaId {
    SchemaId::new(0)
  }

  fn system_schema_name() -> &'static str {
    ""
  }

  fn system_schema_name_of_id(_schema_id: SchemaId) -> Option<&'static str> {
    None
  }

  fn is_system_relation(_schema: &str, _name: &str) -> bool {
    false
  }

  fn is_billing_view(_view_id: u32) -> bool {
    false
  }

  fn is_tenant_scope_view(_view_id: u32) -> bool {
    false
  }

  fn is_readonly_system_id(_id: u32) -> bool {
    false
  }
}

impl SysViewHostSpi for NoSysViewProvider {
  fn eval_builtin(&self, _name: &str, _arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    Err(Error::Invalid(
      "session context is missing for system function",
    ))
  }

  fn resolve_relation_id(&self, text: &str) -> Result<u32> {
    Err(Error::UnknownRelation(text.to_owned()))
  }

  fn setting(&self, _name: &str) -> Option<String> {
    None
  }

  fn open_scan(&self, view_id: u32, _key_opt: Option<u32>) -> Result<u32> {
    Err(Error::UnknownRelation(view_id.to_string()))
  }

  fn next_batch(&self, _scan_id: u32, _limit: usize) -> Result<Vec<DataRow>> {
    Err(Error::Invalid("session context is missing for system scan"))
  }

  fn close_scan(&self, _scan_id: u32) {}

  fn eval_typeof(&self, _value: &OwnedDatum, _fallback_ty: SqlType) -> Result<OwnedDatum> {
    Err(Error::Invalid(
      "session context is missing for type introspection",
    ))
  }
}

/// Evaluation environment: dialect policy, statement time, optional host and
/// the session effect collector bound to the running statement.
pub struct EvalEnv<'a, P: SysViewHostSpi = NoSysViewProvider> {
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
pub struct EvalInput<'a, P: SysViewHostSpi = NoSysViewProvider> {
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

/// Callback invoked when a plugin function executes internal SQL via `SPI_execute`.
pub type SpiExecFn = Rc<dyn Fn(&str, bool, u64) -> PluginResult<PluginSqlResult>>;

/// Callback invoked when a plugin mutates an extension GUC (syncing both registry and C ABI globals).
pub type PluginGucSyncFn = Rc<dyn Fn(&str, &str)>;

/// System-view provider plus plugin services used by one statement.
#[derive(Clone)]
pub struct SysEvalHost<P: SysViewProviderSpi = NoSysViewProvider> {
  /// Dialect provider carrying the session and catalog snapshot.
  pub provider: P,
  /// Optional per-core extension function/GUC registry.
  pub plugin_reg: Option<Rc<RefCell<PluginRegistry>>>,
  /// Optional synchronous SQL callback backing C `SPI_execute`.
  pub spi_cb: Option<SpiExecFn>,
  /// Optional GUC sync callback propagated to native C variables.
  pub guc_cb: Option<PluginGucSyncFn>,
  /// Session collector for deferred statement effects.
  pub effect: Option<Rc<RefCell<EvalEffect>>>,
}

impl<P: SysViewProviderSpi> SysEvalHost<P> {
  /// Builds a baseline host without extensions or SPI callbacks.
  pub fn new(provider: P) -> Self {
    Self {
      provider,
      plugin_reg: None,
      spi_cb: None,
      guc_cb: None,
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
  pub fn with_plugin_reg(mut self, reg: Rc<RefCell<PluginRegistry>>) -> Self {
    self.plugin_reg = Some(reg);
    self
  }

  /// Attaches an SPI SQL execution callback for native C/extension calls.
  #[must_use]
  pub fn with_spi_cb(mut self, cb: SpiExecFn) -> Self {
    self.spi_cb = Some(cb);
    self
  }

  /// Attaches a GUC sync callback propagated to native C variables.
  #[must_use]
  pub fn with_guc_cb(mut self, cb: PluginGucSyncFn) -> Self {
    self.guc_cb = Some(cb);
    self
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

  /// Renders the SQL type name of one runtime value.
  pub fn eval_typeof(&self, value: &OwnedDatum, fallback_ty: SqlType) -> Result<OwnedDatum> {
    self.provider.eval_typeof(value, fallback_ty)
  }

  /// Reads one session setting.
  pub fn setting(&self, name: &str) -> Option<String> {
    self.provider.setting(name)
  }

  /// Opens one streaming system scan with an optional point-lookup key.
  pub fn open_scan(&self, view_id: u32, key_opt: Option<u32>) -> Result<u32> {
    self.provider.open_scan(view_id, key_opt)
  }

  /// Pulls up to `limit` rows of one open scan.
  pub fn next_batch(&self, scan_id: u32, limit: usize) -> Result<Vec<DataRow>> {
    self.provider.next_batch(scan_id, limit)
  }

  /// Releases one open scan.
  pub fn close_scan(&self, scan_id: u32) {
    self.provider.close_scan(scan_id);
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
      PluginCatalogView::new(&reg)
        .resolve_func(name, arg_li.len())
        .cloned()
    })
    .ok_or(Error::Invalid(
      "extension set-returning function is not registered",
    ))?;
  let mut call_ctx = ExecPluginCallCtx { host };
  let row_li = func_def
    .eval_set(arg_li, &mut call_ctx)
    .map_err(Error::Diag)?;
  Ok((func_def, row_li))
}

struct ExecPluginCallCtx<'a, P: SysViewHostSpi> {
  host: &'a SysEvalHost<P>,
}

impl<P: SysViewHostSpi> PluginHost for ExecPluginCallCtx<'_, P> {
  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    if let Some(reg) = &self.host.plugin_reg {
      let reg = reg.borrow();
      if let Some(val) = PluginCatalogView::new(&reg).get_guc(name) {
        return Some(Cow::Owned(val.to_owned()));
      }
    }
    self.host.setting(name).map(Cow::Owned)
  }

  fn set_guc(&mut self, name: &str, value: &str) -> PluginResult<()> {
    if let Some(reg) = &self.host.plugin_reg {
      reg.borrow_mut().set_guc(name, value);
    }
    if let Some(cb) = &self.host.guc_cb {
      cb(name, value);
    }
    Ok(())
  }

  fn exec_sql(
    &mut self,
    sql: &str,
    read_only: bool,
    max_row: u64,
  ) -> PluginResult<PluginSqlResult> {
    match &self.host.spi_cb {
      Some(cb) => cb(sql, read_only, max_row),
      None => Err(plugin_err(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "SPI SQL execution requires an active SQL session host",
      )),
    }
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
  /// Reusable evaluation buffers shared by one compiled plan.
  pub scratch: Option<Rc<RefCell<EvalScratch>>>,
  /// Monotonic identity of the plan owning `scratch`, or zero for an
  /// ad-hoc expression whose scratch is not reused across plans.
  pub plan_seq: u64,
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
      && self.scratch == other.scratch
      && self.plan_seq == other.plan_seq
  }
}

impl SlotValue {
  /// Borrows one parameter.
  pub fn param(&self, id: u32) -> &OwnedDatum {
    self.param_li.get(id as usize).unwrap_or(&OwnedDatum::Null)
  }
}

/// Converts one bound literal into an owned datum.
pub fn literal_datum(value: &BoundValue, ty: SqlType) -> OwnedDatum {
  match value {
    BoundValue::Text(text) => OwnedDatum::Text(text.clone().into()),
    BoundValue::Bytea(raw) => OwnedDatum::Bytea(raw.clone().into()),
    BoundValue::Numeric(text) => match BigDecimal::from_str(text) {
      Ok(decimal) => OwnedDatum::Numeric(SqlDecimal::finite(decimal)),
      Err(_) => OwnedDatum::Text(text.clone().into()),
    },
    BoundValue::Temporal(text) => match ty {
      SqlType::Date => text
        .parse::<i32>()
        .map_or_else(|_| OwnedDatum::Text(text.clone().into()), OwnedDatum::Date),
      _ => OwnedDatum::Text(text.clone().into()),
    },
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
          .and_then(|row| row.get(reference.col_slot as usize))
          .map_or(Datum::Null, OwnedDatum::as_datum),
      )
    }
  }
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
        return Ok(
          shared
            .borrow()
            .get(depth)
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

fn compute_sys_flag_li(ir: &ExprIr<'_>) -> Vec<bool> {
  let node_cnt = ir.node_li().len();
  let mut flag_li = vec![false; node_cnt];
  let mut state_li = vec![0_u8; node_cnt];
  for index in 0..node_cnt {
    compute_sys_flag(
      ir,
      ExprId(index as u32),
      &mut flag_li,
      &mut state_li,
      0,
    );
  }
  flag_li
}

fn compute_sys_flag(
  ir: &ExprIr<'_>,
  id: ExprId,
  flag_li: &mut [bool],
  state_li: &mut [u8],
  depth: usize,
) -> bool {
  let index = id.index();
  if index >= flag_li.len() || depth > EXPR_MAX_DEPTH {
    return false;
  }
  match state_li.get(index).copied().unwrap_or(2) {
    2 => return flag_li.get(index).copied().unwrap_or(false),
    1 => return false,
    _ => {}
  }
  if let Some(state) = state_li.get_mut(index) {
    *state = 1;
  }
  let Some(node) = ir.node(id) else {
    if let Some(state) = state_li.get_mut(index) {
      *state = 2;
    }
    return false;
  };
  let next = depth.saturating_add(1);
  let mut child_any = |child_li: &[ExprId]| {
    child_li
      .iter()
      .any(|child| compute_sys_flag(ir, *child, flag_li, state_li, next))
  };
  let result = node_is_sys(node)
    || match node {
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        compute_sys_flag(ir, *arg, flag_li, state_li, next)
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        compute_sys_flag(ir, *left, flag_li, state_li, next)
          || compute_sys_flag(ir, *right, flag_li, state_li, next)
      }
      ExprNode::Case { when_li, default } => {
        ir.arg_slice(when_li.clone()).is_some_and(&mut child_any)
          || compute_sys_flag(ir, *default, flag_li, state_li, next)
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        ir.arg_slice(range.clone()).is_some_and(&mut child_any)
      }
      _ => false,
    };
  if let Some(flag) = flag_li.get_mut(index) {
    *flag = result;
  }
  if let Some(state) = state_li.get_mut(index) {
    *state = 2;
  }
  result
}

fn node_is_sys(node: &ExprNode) -> bool {
  matches!(node, ExprNode::FuncCall { id, .. } if id.is_sys_func())
    || matches!(
      node,
      ExprNode::Cast {
        to: SqlType::Regclass,
        ..
      }
    )
}

impl EvalScratch {
  /// Builds a scratch buffer sized for `plan` with no owner identity.
  pub fn new(plan: &PlanRef<'_>) -> Self {
    Self::with_owner(plan, 0)
  }

  /// Builds a scratch buffer owned by the plan identified by `owner_seq`.
  pub(crate) fn with_owner(plan: &PlanRef<'_>, owner_seq: u64) -> Self {
    let mut scratch = Self {
      owner_seq,
      ..Self::default()
    };
    scratch.rebuild(plan);
    scratch
  }

  /// Refreshes a scratch when the plan changed shape.
  ///
  /// The owner identity is kept; callers that reuse one scratch across
  /// separately allocated plans must use [`Self::sync_for`] instead.
  pub fn sync(&mut self, plan: &PlanRef<'_>) {
    if self.node_cnt == plan.expr.node_li().len()
      && self.slot_cnt == plan.slot_li.len()
      && self.root == plan.root.0
    {
      return;
    }
    self.rebuild(plan);
  }

  /// Refreshes a scratch when it is evaluated against a different plan owner.
  ///
  /// The monotonic `owner_seq` replaces the raw arena pointer as the identity
  /// of a plan, so a heap address reused by an unrelated `PlanIr` never keeps
  /// a stale literal table alive.
  pub fn sync_for(&mut self, plan: &PlanRef<'_>, owner_seq: u64) {
    if self.owner_seq == owner_seq
      && self.node_cnt == plan.expr.node_li().len()
      && self.slot_cnt == plan.slot_li.len()
      && self.root == plan.root.0
    {
      return;
    }
    self.owner_seq = owner_seq;
    self.rebuild(plan);
  }

  fn rebuild(&mut self, plan: &PlanRef<'_>) {
    let node_li = plan.expr.node_li();
    self.node_cnt = node_li.len();
    self.slot_cnt = plan.slot_li.len();
    self.root = plan.root.0;
    self.has_sys_expr = node_li.iter().any(node_is_sys);
    self.sys_flag_li = compute_sys_flag_li(&plan.expr);
    self.meta_map.clear();
    // Every cached literal belongs to the previous plan, so always rebuild it.
    self.literal_li.clear();
    self.literal_li.reserve(plan.slot_li.len());
    for entry in plan.slot_li {
      self.literal_li.push(match entry {
        Slot::Literal(value) => Some(literal_datum(value, SqlType::Unknown)),
        _ => None,
      });
    }
  }

  fn meta_of(&mut self, plan: &PlanRef<'_>, expr: ExprId) -> ExprScanMeta {
    if let Some(&meta) = self.meta_map.get(&expr.0) {
      return meta;
    }
    let meta = ExprScanMeta {
      max_col: expr_max_col(&plan.expr, expr),
      max_slot: expr_max_slot(&plan.expr, expr),
      has_sys: self.has_sys_expr && subtree_has_sys(&plan.expr, expr),
    };
    self.meta_map.insert(expr.0, meta);
    meta
  }

  /// Borrows the temporary lane buffer, resizing to fit an aggregate or window lane.
  pub(crate) fn lane_buf_mut(&mut self) -> &mut Vec<OwnedDatum> {
    &mut self.lane_override_li
  }
}
