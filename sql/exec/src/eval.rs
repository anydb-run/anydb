//! Plan-expression evaluation on one materialized row.
//!
//! A bound plan stores runtime-resolved leaves as [`Slot`] entries and refers
//! to them through [`ExprNode::Param`]. The executor materializes every slot
//! into a parameter lane, so the shared scalar kernel can evaluate the rest of
//! the expression without knowing about aggregates, windows or subqueries.

use core::{cell::RefCell, fmt, future::Future, str::FromStr};
use std::{borrow::Cow, rc::Rc};

use anydb_base::{Datum, OwnedDatum, PgNumeric, SQLSTATE_FEATURE_NOT_SUPPORTED, SqlType};
use anydb_expr::{
  EvalCtx, EvalEffect, EvalPolicy, ExprId, ExprIr, ExprNode, RegexStore, cast_datum, eval_row,
};
use anydb_plan::{BoundValue, PlanIr, PlanRef, Slot};
use anydb_plugin_spi::{
  PluginFuncDef, PluginHost, PluginRegistry, PluginSqlResult, Result as PluginResult, plugin_err,
};
use anydb_sql_dialect::{SqlDialect, SysViewProviderSpi};
use bigdecimal::BigDecimal;
use ihash::{HashMap, HashMapExt};
use smallvec::SmallVec;

use crate::{
  builtin::eval_builtin,
  chunk::DataRow,
  context::ExecContext,
  error::{Error, Result},
};

/// Instance services a linked system-view provider lends to expression
/// evaluation and virtual scans.
///
/// [`SysViewProviderSpi`] deliberately exposes only compile-time facts. Session
/// state such as the catalog snapshot and GUC values lives in the provider
/// value, so the executor can evaluate system functions without knowing any
/// concrete `db/*` type.
pub trait SysViewHostSpi: SysViewProviderSpi {
  /// Evaluates one system builtin with already evaluated arguments.
  fn eval_builtin(&self, name: &str, arg_li: &[OwnedDatum]) -> Result<OwnedDatum>;

  /// Resolves one `regclass` spelling against the visible catalog.
  fn regclass_oid(&self, text: &str) -> Result<u32>;

  /// Reads one session or server setting.
  fn setting(&self, name: &str) -> Option<String>;

  /// Materializes one virtual relation.
  ///
  /// `attrelid` carries the `pg_attribute.attrelid = $1` point predicate the
  /// planner pushed into the scan, if any.
  fn scan_row_li(&self, oid: u32, attrelid: Option<u32>) -> Result<Vec<DataRow>>;

  /// Waits until any contended advisory lock changes state.
  fn wait_advisory(&self) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }
}

/// Default provider used when the statement needs no linked system catalog.
///
/// Every context-free classification is negative and every session-bound
/// lookup reports the missing context, so an unsupported relation yields a
/// regular undefined-relation diagnostic instead of a silent empty scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NoSysViewProvider;

impl SysViewProviderSpi for NoSysViewProvider {
  fn is_billing_view(_oid: u32) -> bool {
    false
  }

  fn is_system_relation(_schema: &str, _name: &str) -> bool {
    false
  }
}

impl SysViewHostSpi for NoSysViewProvider {
  fn eval_builtin(&self, _name: &str, _arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    Err(Error::Invalid(
      "session context is missing for system function",
    ))
  }

  fn regclass_oid(&self, text: &str) -> Result<u32> {
    Err(Error::UnknownRelation(text.to_owned()))
  }

  fn setting(&self, _name: &str) -> Option<String> {
    None
  }

  fn scan_row_li(&self, oid: u32, _attrelid: Option<u32>) -> Result<Vec<DataRow>> {
    Err(Error::UnknownRelation(oid.to_string()))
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
  pub now_micros: Option<i64>,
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
      now_micros: None,
      effect: None,
    }
  }

  /// Environment with an explicit policy and no host.
  pub const fn new(policy: EvalPolicy) -> Self {
    Self {
      host: None,
      policy,
      now_micros: None,
      effect: None,
    }
  }

  /// Attaches the statement timestamp.
  #[must_use]
  pub const fn with_now(mut self, now_micros: i64) -> Self {
    self.now_micros = Some(now_micros);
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

  /// Resolves one `regclass` literal.
  pub fn regclass_oid(&self, text: &str) -> Result<u32> {
    self.provider.regclass_oid(text)
  }

  /// Reads one session setting.
  pub fn setting(&self, name: &str) -> Option<String> {
    self.provider.setting(name)
  }

  /// Waits until any contended advisory lock changes state.
  pub fn wait_advisory(&self) -> impl Future<Output = Result<()>> {
    self.provider.wait_advisory()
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
    .and_then(|reg| reg.borrow().resolve_func(name, arg_li.len()).cloned())
    .ok_or(Error::Invalid(
      "extension set-returning function is not registered",
    ))?;
  let mut call_ctx = ExecPluginCallCtx { host };
  let rows = func_def
    .eval_set(arg_li, &mut call_ctx)
    .map_err(Error::Diag)?;
  Ok((func_def, rows))
}

struct ExecPluginCallCtx<'a, P: SysViewHostSpi> {
  host: &'a SysEvalHost<P>,
}

impl<P: SysViewHostSpi> PluginHost for ExecPluginCallCtx<'_, P> {
  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    if let Some(reg) = &self.host.plugin_reg
      && let Some(val) = reg.borrow().get_guc(name)
    {
      return Some(Cow::Owned(val.to_owned()));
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
      Ok(decimal) => OwnedDatum::Numeric(PgNumeric::finite(decimal)),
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
  node_ptr: usize,
  regex: RefCell<RegexStore>,
  meta_map: HashMap<u32, ExprScanMeta>,
  lane_override_li: Vec<OwnedDatum>,
}

impl PartialEq for EvalScratch {
  fn eq(&self, other: &Self) -> bool {
    self.literal_li == other.literal_li
      && self.has_sys_expr == other.has_sys_expr
      && self.node_cnt == other.node_cnt
  }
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
  /// Builds a scratch buffer sized for `plan`.
  pub fn new(plan: &PlanRef<'_>) -> Self {
    let mut literal_li = Vec::with_capacity(plan.slot_li.len());
    for entry in plan.slot_li {
      literal_li.push(match entry {
        Slot::Literal(value) => Some(literal_datum(value, SqlType::Unknown)),
        _ => None,
      });
    }
    let node_li = plan.expr.node_li();
    let node_cnt = node_li.len();
    let node_ptr = node_li.as_ptr() as usize;
    let has_sys_expr = node_li.iter().any(node_is_sys);
    Self {
      literal_li,
      has_sys_expr,
      node_cnt,
      node_ptr,
      regex: RefCell::new(RegexStore::default()),
      meta_map: HashMap::new(),
      lane_override_li: Vec::new(),
    }
  }

  /// Refreshes the literal table when the plan changed shape.
  pub fn sync(&mut self, plan: &PlanRef<'_>) {
    let node_li = plan.expr.node_li();
    let node_cnt = node_li.len();
    let node_ptr = node_li.as_ptr() as usize;
    if self.literal_li.len() == plan.slot_li.len()
      && self.node_cnt == node_cnt
      && self.node_ptr == node_ptr
    {
      return;
    }
    self.node_cnt = node_cnt;
    self.node_ptr = node_ptr;
    self.has_sys_expr = node_li.iter().any(node_is_sys);
    self.meta_map.clear();
    if self.literal_li.len() == plan.slot_li.len() {
      return;
    }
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

fn eval_leaf_fast(
  plan: &PlanRef<'_>,
  expr: ExprId,
  row: &[OwnedDatum],
  col_offset: usize,
  slot: &SlotValue,
  cached_lit: Option<&[Option<OwnedDatum>]>,
) -> Result<Option<OwnedDatum>> {
  let Some(node) = plan.expr.node(expr) else {
    return Ok(None);
  };
  let out = match node {
    ExprNode::Null => OwnedDatum::Null,
    ExprNode::Bool(v) => OwnedDatum::Bool(*v),
    ExprNode::Int1(v) => OwnedDatum::Int1(*v),
    ExprNode::Int2(v) => OwnedDatum::Int2(*v),
    ExprNode::Int4(v) => OwnedDatum::Int4(*v),
    ExprNode::Int8(v) => OwnedDatum::Int8(*v),
    ExprNode::Uint1(v) => OwnedDatum::Uint1(*v),
    ExprNode::Uint2(v) => OwnedDatum::Uint2(*v),
    ExprNode::Uint4(v) => OwnedDatum::Uint4(*v),
    ExprNode::Uint8(v) => OwnedDatum::Uint8(*v),
    ExprNode::Int128(v) => OwnedDatum::Int128(*v),
    ExprNode::Uint128(v) => OwnedDatum::Uint128(*v),
    ExprNode::Float4(v) => OwnedDatum::Float4(*v),
    ExprNode::Float8(v) => OwnedDatum::Float8(*v),
    ExprNode::Text(v) => OwnedDatum::Text((*v).into()),
    ExprNode::Bytea(v) => OwnedDatum::Bytea((*v).into()),
    ExprNode::Column(col_idx) => (*col_idx as usize)
      .checked_sub(col_offset)
      .and_then(|idx| row.get(idx))
      .cloned()
      .unwrap_or(OwnedDatum::Null),
    ExprNode::Param(slot_idx) => {
      let idx = *slot_idx as usize;
      let Some(entry) = plan.slot_li.get(idx) else {
        return Ok(Some(OwnedDatum::Null));
      };
      if let Slot::Literal(val) = entry {
        if let Some(cached) = cached_lit
          .and_then(|li| li.get(idx))
          .and_then(Option::as_ref)
        {
          cached.clone()
        } else {
          literal_datum(val, SqlType::Unknown)
        }
      } else {
        slot_owned(entry, None, slot)?
      }
    }
    _ => return Ok(None),
  };
  Ok(Some(out))
}

fn expr_max_slot(ir: &ExprIr<'_>, id: ExprId) -> Option<usize> {
  let node = ir.node(id)?;
  match node {
    ExprNode::Param(slot_idx) => Some(*slot_idx as usize),
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      expr_max_slot(ir, *arg)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      match (expr_max_slot(ir, *left), expr_max_slot(ir, *right)) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
      }
    }
    ExprNode::Case { when_li, default } => {
      let mut best = expr_max_slot(ir, *default);
      if let Some(arg_li) = ir.arg_slice(when_li.clone()) {
        for child in arg_li {
          if let Some(idx) = expr_max_slot(ir, *child) {
            best = Some(best.map_or(idx, |prev| prev.max(idx)));
          }
        }
      }
      best
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      let mut best: Option<usize> = None;
      if let Some(arg_li) = ir.arg_slice(range.clone()) {
        for child in arg_li {
          if let Some(idx) = expr_max_slot(ir, *child) {
            best = Some(best.map_or(idx, |prev| prev.max(idx)));
          }
        }
      }
      best
    }
    _ => None,
  }
}

fn expr_max_col(ir: &ExprIr<'_>, id: ExprId) -> Option<usize> {
  let node = ir.node(id)?;
  match node {
    ExprNode::Column(col_idx) => Some(*col_idx as usize),
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      expr_max_col(ir, *arg)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => match (expr_max_col(ir, *left), expr_max_col(ir, *right)) {
      (Some(a), Some(b)) => Some(a.max(b)),
      (a, b) => a.or(b),
    },
    ExprNode::Case { when_li, default } => {
      let mut best = expr_max_col(ir, *default);
      if let Some(arg_li) = ir.arg_slice(when_li.clone()) {
        for child in arg_li {
          if let Some(idx) = expr_max_col(ir, *child) {
            best = Some(best.map_or(idx, |prev| prev.max(idx)));
          }
        }
      }
      best
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      let mut best: Option<usize> = None;
      if let Some(arg_li) = ir.arg_slice(range.clone()) {
        for child in arg_li {
          if let Some(idx) = expr_max_col(ir, *child) {
            best = Some(best.map_or(idx, |prev| prev.max(idx)));
          }
        }
      }
      best
    }
    _ => None,
  }
}

/// Binds an optional session effect collector to a newly built context.
#[inline]
pub(crate) fn bind_effect<'a>(
  ctx: EvalCtx<'a>,
  effect: Option<&'a RefCell<EvalEffect>>,
) -> EvalCtx<'a> {
  match effect {
    Some(effect) => ctx.with_effect(effect),
    None => ctx,
  }
}

fn eval_subtree_with<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  input: (&[Datum<'a>], &[Datum<'_>]),
  regex: &RefCell<RegexStore>,
  has_sys: bool,
  args: EvalInput<'a, P>,
) -> Result<OwnedDatum> {
  let (col_li, lane) = input;
  if !has_sys {
    let ir: ExprIr<'a> = plan.expr;
    let ctx = bind_effect(
      EvalCtx::with_regex(col_li, lane, regex)
        .with_now_opt(args.env.now_micros)
        .with_policy(args.env.policy),
      args.env.effect,
    );
    return eval_row(&ir, expr, &ctx)
      .map(OwnedDatum::from)
      .map_err(Error::Expr);
  }
  eval_node_sys(plan, expr, col_li, lane, args.env)
}

fn eval_subtree<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  col_li: &[Datum<'a>],
  lane: &[Datum<'_>],
  args: EvalInput<'a, P>,
) -> Result<OwnedDatum> {
  if !subtree_has_sys(&plan.expr, expr) {
    let ir: ExprIr<'a> = plan.expr;
    let ctx = bind_effect(
      EvalCtx::new(col_li, lane)
        .with_now_opt(args.env.now_micros)
        .with_policy(args.env.policy),
      args.env.effect,
    );
    return eval_row(&ir, expr, &ctx)
      .map(OwnedDatum::from)
      .map_err(Error::Expr);
  }
  eval_node_sys(plan, expr, col_li, lane, args.env)
}

#[derive(Clone, Copy)]
struct EvalRowInput<'a> {
  row: &'a [OwnedDatum],
  col_offset: usize,
  col_li: Option<&'a [Datum<'a>]>,
}

/// Evaluates one plan expression against `row` reusing `scratch` buffers.
pub fn eval_expr_with<'a>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  slot: &'a SlotValue,
  scratch: &mut EvalScratch,
) -> Result<OwnedDatum> {
  eval_expr_with_env(
    plan,
    expr,
    row,
    slot,
    scratch,
    EvalEnv::<NoSysViewProvider>::pg(),
  )
}

/// Evaluates one plan expression under `env`, reusing `scratch` buffers.
pub fn eval_expr_with_env<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  slot: &'a SlotValue,
  scratch: &mut EvalScratch,
  env: EvalEnv<'a, P>,
) -> Result<OwnedDatum> {
  let input = EvalRowInput {
    row,
    col_offset: 0,
    col_li: None,
  };
  eval_expr_inner(plan, expr, input, None, scratch, EvalInput::new(slot, env))
}

/// Evaluates one plan expression against `row` reusing both `scratch` and a
/// pre-built `col_li` datum view across multiple expressions on the same row.
pub fn eval_expr_with_cols<'a>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  col_li: &'a [Datum<'a>],
  slot: &'a SlotValue,
  scratch: &mut EvalScratch,
) -> Result<OwnedDatum> {
  eval_expr_with_cols_env(
    plan,
    expr,
    row,
    col_li,
    scratch,
    EvalInput::new(slot, EvalEnv::<NoSysViewProvider>::pg()),
  )
}

/// Evaluates with a reused column view and an explicit environment.
pub fn eval_expr_with_cols_env<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  col_li: &'a [Datum<'a>],
  scratch: &mut EvalScratch,
  args: EvalInput<'a, P>,
) -> Result<OwnedDatum> {
  let input = EvalRowInput {
    row,
    col_offset: 0,
    col_li: Some(col_li),
  };
  eval_expr_inner(plan, expr, input, None, scratch, args)
}

/// Evaluates one plan expression against a right-side `row` whose columns start at `col_offset`,
/// reusing `scratch` buffers.
pub fn eval_expr_with_offset<'a>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  col_offset: usize,
  slot: &'a SlotValue,
  scratch: &mut EvalScratch,
) -> Result<OwnedDatum> {
  eval_expr_with_offset_env(
    plan,
    expr,
    row,
    col_offset,
    scratch,
    EvalInput::new(slot, EvalEnv::<NoSysViewProvider>::pg()),
  )
}

/// Evaluates a right-side row with an explicit environment.
pub fn eval_expr_with_offset_env<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  col_offset: usize,
  scratch: &mut EvalScratch,
  args: EvalInput<'a, P>,
) -> Result<OwnedDatum> {
  let input = EvalRowInput {
    row,
    col_offset,
    col_li: None,
  };
  eval_expr_inner(plan, expr, input, None, scratch, args)
}

/// Evaluates one plan expression with an overridden aggregate or window lane slice,
/// avoiding per-row cloning of [`SlotValue`].
pub(crate) fn eval_expr_with_lane<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  override_kind: LaneOverride<'_>,
  scratch: &mut EvalScratch,
  args: EvalInput<'a, P>,
) -> Result<OwnedDatum> {
  let input = EvalRowInput {
    row,
    col_offset: 0,
    col_li: None,
  };
  eval_expr_inner(plan, expr, input, Some(override_kind), scratch, args)
}

#[derive(Clone, Copy)]
pub(crate) enum LaneOverride<'a> {
  Agg(&'a [OwnedDatum]),
  Window(&'a [OwnedDatum]),
}

fn slot_owned_with_override(
  entry: &Slot,
  literal: Option<&OwnedDatum>,
  slot: &SlotValue,
  override_kind: Option<LaneOverride<'_>>,
) -> Result<OwnedDatum> {
  match (entry, override_kind) {
    (Slot::Aggregate(id), Some(LaneOverride::Agg(li))) => {
      Ok(li.get(*id as usize).cloned().unwrap_or(OwnedDatum::Null))
    }
    (Slot::Window(id), Some(LaneOverride::Window(li))) => {
      Ok(li.get(*id as usize).cloned().unwrap_or(OwnedDatum::Null))
    }
    _ => slot_owned(entry, literal, slot),
  }
}

fn eval_expr_inner<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  input: EvalRowInput<'a>,
  override_kind: Option<LaneOverride<'_>>,
  scratch: &mut EvalScratch,
  args: EvalInput<'a, P>,
) -> Result<OwnedDatum> {
  let EvalRowInput {
    row,
    col_offset,
    col_li: shared_cols,
  } = input;
  if override_kind.is_none()
    && let Some(fast) = eval_leaf_fast(
      plan,
      expr,
      row,
      col_offset,
      args.slot,
      Some(&scratch.literal_li),
    )?
  {
    return Ok(fast);
  }
  if override_kind.is_none()
    && let Some(ExprNode::Cast { arg, to }) = plan.expr.node(expr)
    && *to != SqlType::Regclass
    && let Some(inner) = eval_leaf_fast(
      plan,
      *arg,
      row,
      col_offset,
      args.slot,
      Some(&scratch.literal_li),
    )?
  {
    let ctx = EvalCtx::new(&[], &[])
      .with_now_opt(args.env.now_micros)
      .with_policy(args.env.policy);
    return cast_datum(inner.as_datum(), *to, &ctx)
      .map(OwnedDatum::from)
      .map_err(Error::Expr);
  }
  scratch.sync(plan);
  let meta = scratch.meta_of(plan, expr);
  let built_cols: SmallVec<[Datum<'a>; LANE_INLINE_CNT]>;
  let col_li: &[Datum<'a>] = match (shared_cols, col_offset) {
    (Some(cols), 0) => match meta.max_col {
      None => &[],
      Some(max) => &cols[..max.saturating_add(1).min(cols.len())],
    },
    _ => {
      built_cols = build_offset_col_li(row, col_offset, meta.max_col);
      &built_cols
    }
  };
  let Some(max_slot) = meta.max_slot else {
    return eval_subtree_with(
      plan,
      expr,
      (col_li, &[]),
      &scratch.regex,
      meta.has_sys,
      args,
    );
  };
  let needed = max_slot
    .saturating_add(1)
    .max(args.slot.param_li.len())
    .min(plan.slot_li.len());
  let mut lane_owned: SmallVec<[OwnedDatum; LANE_INLINE_CNT]> = SmallVec::with_capacity(needed);
  for (entry, literal) in plan
    .slot_li
    .iter()
    .take(needed)
    .zip(&scratch.literal_li[..needed])
  {
    lane_owned.push(slot_owned_with_override(
      entry,
      literal.as_ref(),
      args.slot,
      override_kind,
    )?);
  }
  let lane: SmallVec<[Datum<'_>; LANE_INLINE_CNT]> =
    lane_owned.iter().map(OwnedDatum::as_datum).collect();
  if !meta.has_sys {
    let ir: ExprIr<'a> = plan.expr;
    let ctx = bind_effect(
      EvalCtx::with_regex(col_li, &lane, &scratch.regex)
        .with_now_opt(args.env.now_micros)
        .with_policy(args.env.policy),
      args.env.effect,
    );
    return eval_row(&ir, expr, &ctx)
      .map(OwnedDatum::from)
      .map_err(Error::Expr);
  }
  eval_node_sys(plan, expr, col_li, &lane, args.env)
}

fn subtree_has_sys(ir: &ExprIr<'_>, id: ExprId) -> bool {
  let Some(node) = ir.node(id) else {
    return false;
  };
  if node_is_sys(node) {
    return true;
  }
  match node {
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      subtree_has_sys(ir, *arg)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => subtree_has_sys(ir, *left) || subtree_has_sys(ir, *right),
    ExprNode::Case { when_li, default } => {
      ir.arg_slice(when_li.clone())
        .is_some_and(|arg_li| arg_li.iter().any(|child| subtree_has_sys(ir, *child)))
        || subtree_has_sys(ir, *default)
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => ir
      .arg_slice(range.clone())
      .is_some_and(|arg_li| arg_li.iter().any(|child| subtree_has_sys(ir, *child))),
    _ => false,
  }
}

fn datum_bool_opt(datum: &OwnedDatum) -> Result<Option<bool>> {
  match datum {
    OwnedDatum::Null => Ok(None),
    OwnedDatum::Bool(flag) => Ok(Some(*flag)),
    other => match other.as_datum() {
      Datum::Int1(v) => Ok(Some(v != 0)),
      Datum::Int2(v) => Ok(Some(v != 0)),
      Datum::Int4(v) => Ok(Some(v != 0)),
      Datum::Int8(v) => Ok(Some(v != 0)),
      _ => {
        let ty = other.as_datum().sql_type().map_or("unknown", SqlType::name);
        Err(Error::SysView {
          sqlstate: "42804",
          message: format!("argument of AND must be type boolean, not type {ty}"),
        })
      }
    },
  }
}

fn eval_regclass_cast<P: SysViewHostSpi>(
  val: OwnedDatum,
  host: &SysEvalHost<P>,
) -> Result<OwnedDatum> {
  match val {
    OwnedDatum::Null => Ok(OwnedDatum::Null),
    OwnedDatum::Oid(v) => Ok(OwnedDatum::Oid(v)),
    OwnedDatum::Int1(v) => Ok(OwnedDatum::Int8(i64::from(v))),
    OwnedDatum::Int2(v) => Ok(OwnedDatum::Int8(i64::from(v))),
    OwnedDatum::Int4(v) => Ok(OwnedDatum::Int8(i64::from(v))),
    OwnedDatum::Int8(v) => Ok(OwnedDatum::Int8(v)),
    OwnedDatum::Uint1(v) => Ok(OwnedDatum::Int8(i64::from(v))),
    OwnedDatum::Uint2(v) => Ok(OwnedDatum::Int8(i64::from(v))),
    OwnedDatum::Uint4(v) => Ok(OwnedDatum::Int8(i64::from(v))),
    OwnedDatum::Uint8(v) => Ok(OwnedDatum::Int8(i64::try_from(v).unwrap_or(i64::MAX))),
    OwnedDatum::Text(name) => Ok(OwnedDatum::Oid(host.regclass_oid(name.as_str())?)),
    _ => Err(Error::Invalid("cannot cast operand to regclass")),
  }
}

fn eval_synth_node(
  node: ExprNode,
  child_val_li: &[OwnedDatum],
  policy: EvalPolicy,
) -> Result<OwnedDatum> {
  let child_len = u32::try_from(child_val_li.len())
    .map_err(|_| Error::Invalid("synthetic expression child count overflow"))?;
  let mut node_li = Vec::with_capacity(child_val_li.len() + 1);
  let mut arg_li = Vec::with_capacity(child_val_li.len());
  for idx in 0..child_len {
    node_li.push(ExprNode::Param(idx));
    arg_li.push(ExprId(idx));
  }
  let patched = match node {
    ExprNode::Unary { op, .. } => ExprNode::Unary { op, arg: ExprId(0) },
    ExprNode::Not(_) => ExprNode::Not(ExprId(0)),
    ExprNode::Cast { to, .. } => ExprNode::Cast { arg: ExprId(0), to },
    ExprNode::Binary { op, .. } => ExprNode::Binary {
      op,
      left: ExprId(0),
      right: ExprId(1),
    },
    ExprNode::IsDistinct { negated, .. } => ExprNode::IsDistinct {
      left: ExprId(0),
      right: ExprId(1),
      negated,
    },
    ExprNode::NullIf(..) => ExprNode::NullIf(ExprId(0), ExprId(1)),
    ExprNode::FuncCall { id, .. } => ExprNode::FuncCall {
      id,
      arg_li: 0..child_len,
    },
    other => other,
  };
  node_li.push(patched);
  let param_li: SmallVec<[Datum<'_>; 8]> = child_val_li.iter().map(OwnedDatum::as_datum).collect();
  let ir = ExprIr::new(&node_li, &arg_li);
  let ctx = EvalCtx::new(&[], &param_li).with_policy(policy);
  eval_row(&ir, ExprId(child_len), &ctx)
    .map(OwnedDatum::from)
    .map_err(Error::Expr)
}

fn eval_node_sys<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  col_li: &[Datum<'a>],
  lane: &[Datum<'_>],
  env: EvalEnv<'a, P>,
) -> Result<OwnedDatum> {
  let ir = plan.expr;
  if !subtree_has_sys(&ir, expr) {
    let ctx = bind_effect(
      EvalCtx::new(col_li, lane)
        .with_now_opt(env.now_micros)
        .with_policy(env.policy),
      env.effect,
    );
    return eval_row(&ir, expr, &ctx)
      .map(OwnedDatum::from)
      .map_err(Error::Expr);
  }
  let node = ir
    .node(expr)
    .ok_or(Error::Invalid("expression node out of range"))?;
  match node {
    ExprNode::FuncCall { id, arg_li } if id.is_sys_func() => {
      let arg_id_li = ir
        .arg_slice(arg_li.clone())
        .ok_or(Error::Invalid("function argument range out of bounds"))?;
      let mut eval_arg_li = Vec::with_capacity(arg_id_li.len());
      for child in arg_id_li {
        eval_arg_li.push(eval_node_sys(plan, *child, col_li, lane, env)?);
      }
      let host = env.host.ok_or(Error::Invalid(
        "session context is missing for system function",
      ))?;
      let fname = plan.func_name(expr).unwrap_or("");
      if fname == "pg_typeof" {
        let name = eval_arg_li
          .first()
          .and_then(|val| val.as_datum().sql_type())
          .or_else(|| arg_id_li.first().map(|id| plan.expr_ty(*id).sql_type))
          .unwrap_or(SqlType::Unknown)
          .name();
        return Ok(OwnedDatum::Text(name.into()));
      }
      let func_def = host
        .plugin_reg
        .as_ref()
        .and_then(|reg| reg.borrow().resolve_func(fname, eval_arg_li.len()).cloned());
      if let Some(func_def) = func_def {
        let mut call_ctx = ExecPluginCallCtx { host };
        return func_def
          .eval_scalar(&eval_arg_li, &mut call_ctx)
          .map_err(Error::Diag);
      }
      eval_builtin(host, fname, &eval_arg_li)
    }
    ExprNode::Cast {
      arg,
      to: SqlType::Regclass,
    } => {
      let val = eval_node_sys(plan, *arg, col_li, lane, env)?;
      let host = env.host.ok_or(Error::Invalid(
        "session context is missing for regclass cast",
      ))?;
      eval_regclass_cast(val, host)
    }
    ExprNode::And(left, right) => {
      let left_val = datum_bool_opt(&eval_node_sys(plan, *left, col_li, lane, env)?)?;
      if left_val == Some(false) {
        return Ok(OwnedDatum::Bool(false));
      }
      let right_val = datum_bool_opt(&eval_node_sys(plan, *right, col_li, lane, env)?)?;
      match (left_val, right_val) {
        (_, Some(false)) => Ok(OwnedDatum::Bool(false)),
        (Some(true), Some(true)) => Ok(OwnedDatum::Bool(true)),
        _ => Ok(OwnedDatum::Null),
      }
    }
    ExprNode::Or(left, right) => {
      let left_val = datum_bool_opt(&eval_node_sys(plan, *left, col_li, lane, env)?)?;
      if left_val == Some(true) {
        return Ok(OwnedDatum::Bool(true));
      }
      let right_val = datum_bool_opt(&eval_node_sys(plan, *right, col_li, lane, env)?)?;
      match (left_val, right_val) {
        (_, Some(true)) => Ok(OwnedDatum::Bool(true)),
        (Some(false), Some(false)) => Ok(OwnedDatum::Bool(false)),
        _ => Ok(OwnedDatum::Null),
      }
    }
    ExprNode::Coalesce(range) => {
      let arg_id_li = ir
        .arg_slice(range.clone())
        .ok_or(Error::Invalid("COALESCE range out of bounds"))?;
      for child in arg_id_li {
        let val = eval_node_sys(plan, *child, col_li, lane, env)?;
        if !val.is_null() {
          return Ok(val);
        }
      }
      Ok(OwnedDatum::Null)
    }
    ExprNode::Case { when_li, default } => {
      let pair_li = ir
        .arg_slice(when_li.clone())
        .ok_or(Error::Invalid("CASE range out of bounds"))?;
      for pair in pair_li.as_chunks::<2>().0 {
        let cond = datum_bool_opt(&eval_node_sys(plan, pair[0], col_li, lane, env)?)?;
        if cond == Some(true) {
          return eval_node_sys(plan, pair[1], col_li, lane, env);
        }
      }
      eval_node_sys(plan, *default, col_li, lane, env)
    }
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      let val = eval_node_sys(plan, *arg, col_li, lane, env)?;
      eval_synth_node(node.clone(), &[val], env.policy)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      let left_val = eval_node_sys(plan, *left, col_li, lane, env)?;
      let right_val = eval_node_sys(plan, *right, col_li, lane, env)?;
      eval_synth_node(node.clone(), &[left_val, right_val], env.policy)
    }
    ExprNode::FuncCall { arg_li, .. } => {
      let arg_id_li = ir
        .arg_slice(arg_li.clone())
        .ok_or(Error::Invalid("function argument range out of bounds"))?;
      let mut eval_arg_li = Vec::with_capacity(arg_id_li.len());
      for child in arg_id_li {
        eval_arg_li.push(eval_node_sys(plan, *child, col_li, lane, env)?);
      }
      eval_synth_node(node.clone(), &eval_arg_li, env.policy)
    }
    _ => {
      let ctx = bind_effect(
        EvalCtx::new(col_li, lane)
          .with_now_opt(env.now_micros)
          .with_policy(env.policy),
        env.effect,
      );
      eval_row(&ir, expr, &ctx)
        .map(OwnedDatum::from)
        .map_err(Error::Expr)
    }
  }
}

fn build_offset_col_li<'a>(
  row: &'a [OwnedDatum],
  col_offset: usize,
  max_col: Option<usize>,
) -> SmallVec<[Datum<'a>; LANE_INLINE_CNT]> {
  let Some(max) = max_col else {
    return SmallVec::new();
  };
  if col_offset == 0 {
    let need = max.saturating_add(1).min(row.len());
    return row[..need].iter().map(OwnedDatum::as_datum).collect();
  }
  if max < col_offset {
    return SmallVec::new();
  }
  let need = max
    .saturating_add(1)
    .saturating_sub(col_offset)
    .min(row.len());
  let mut col_li = SmallVec::with_capacity(col_offset + need);
  col_li.resize(col_offset, Datum::Null);
  col_li.extend(row[..need].iter().map(OwnedDatum::as_datum));
  col_li
}

/// Evaluates one plan expression against `row` and its runtime slot.
///
/// `plan.slot_li` is materialized into the scalar kernel's parameter lane in
/// slot order, which is exactly how [`ExprNode::Param`] addresses it.
pub fn eval_expr<'a>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  slot: &'a SlotValue,
) -> Result<OwnedDatum> {
  eval_expr_offset(plan, expr, row, 0, slot)
}

/// Evaluates one plan expression under `env`.
pub fn eval_expr_env<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  slot: &'a SlotValue,
  env: EvalEnv<'a, P>,
) -> Result<OwnedDatum> {
  eval_expr_offset_env(plan, expr, row, 0, slot, env)
}

/// Evaluates one plan expression against a right-side `row` whose columns start at `col_offset`.
pub fn eval_expr_offset<'a>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  col_offset: usize,
  slot: &'a SlotValue,
) -> Result<OwnedDatum> {
  eval_expr_offset_env(
    plan,
    expr,
    row,
    col_offset,
    slot,
    EvalEnv::<NoSysViewProvider>::pg(),
  )
}

/// Evaluates a right-side row under `env`.
pub fn eval_expr_offset_env<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  col_offset: usize,
  slot: &'a SlotValue,
  env: EvalEnv<'a, P>,
) -> Result<OwnedDatum> {
  if let Some(fast) = eval_leaf_fast(plan, expr, row, col_offset, slot, None)? {
    return Ok(fast);
  }
  if let Some(ExprNode::Cast { arg, to }) = plan.expr.node(expr)
    && *to != SqlType::Regclass
    && let Some(inner) = eval_leaf_fast(plan, *arg, row, col_offset, slot, None)?
  {
    return eval_synth_node(ExprNode::Cast { arg: *arg, to: *to }, &[inner], env.policy);
  }
  if expr_max_slot(&plan.expr, expr).is_none() {
    let max_col = expr_max_col(&plan.expr, expr);
    let col_li = build_offset_col_li(row, col_offset, max_col);
    return eval_subtree(plan, expr, &col_li, &[], EvalInput::new(slot, env));
  }
  let mut scratch = EvalScratch::new(plan);
  eval_expr_with_offset_env(
    plan,
    expr,
    row,
    col_offset,
    &mut scratch,
    EvalInput::new(slot, env),
  )
}

/// Evaluates one expression to a boolean under SQL three-valued logic.
pub fn eval_bool(
  plan: &PlanRef<'_>,
  expr: ExprId,
  row: &[OwnedDatum],
  slot: &SlotValue,
) -> Result<Option<bool>> {
  eval_bool_env(plan, expr, row, slot, EvalEnv::<NoSysViewProvider>::pg())
}

/// Evaluates one expression to a boolean under `env`.
pub fn eval_bool_env<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  slot: &'a SlotValue,
  env: EvalEnv<'a, P>,
) -> Result<Option<bool>> {
  match eval_expr_env(plan, expr, row, slot, env)? {
    OwnedDatum::Bool(value) => Ok(Some(value)),
    OwnedDatum::Null => Ok(None),
    other => match other.as_datum() {
      Datum::Int1(value) => Ok(Some(value != 0)),
      Datum::Int2(value) => Ok(Some(value != 0)),
      Datum::Int4(value) => Ok(Some(value != 0)),
      Datum::Int8(value) => Ok(Some(value != 0)),
      _ => {
        let ty = other.as_datum().sql_type().map_or("unknown", SqlType::name);
        Err(Error::SysView {
          sqlstate: "42804",
          message: format!("argument of AND must be type boolean, not type {ty}"),
        })
      }
    },
  }
}

/// Whether a predicate passes: only `TRUE` selects a row.
pub fn predicate_holds(
  plan: &PlanRef<'_>,
  expr: ExprId,
  row: &[OwnedDatum],
  slot: &SlotValue,
) -> Result<bool> {
  Ok(eval_bool(plan, expr, row, slot)?.unwrap_or(false))
}

/// Whether a predicate passes under `env`: only `TRUE` selects a row.
pub fn predicate_holds_env<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  slot: &'a SlotValue,
  env: EvalEnv<'a, P>,
) -> Result<bool> {
  Ok(eval_bool_env(plan, expr, row, slot, env)?.unwrap_or(false))
}

/// Runs one row-level evaluation closure inside an async operator,
/// cooperatively waiting whenever [`Error::AdvisoryLockWait`] is returned.
pub async fn eval_row_async<D: SqlDialect, P: SysViewHostSpi, T>(
  ctx: &mut ExecContext<D, P>,
  mut eval_fn: impl FnMut(&ExecContext<D, P>) -> Result<T>,
) -> Result<T> {
  loop {
    ctx.checkpoint().await?;
    match eval_fn(ctx) {
      Ok(value) => return Ok(value),
      Err(Error::AdvisoryLockWait) => {
        let Some(host) = ctx.sys_host.clone() else {
          return Err(Error::AdvisoryLockWait);
        };
        ctx.race(host.wait_advisory()).await??;
      }
      Err(err) => return Err(err),
    }
  }
}

/// Evaluates one plan expression inside an async operator, cooperatively
/// waiting whenever [`Error::AdvisoryLockWait`] is returned.
pub async fn eval_expr_async<D: SqlDialect, P: SysViewHostSpi>(
  plan: &PlanIr,
  expr: ExprId,
  row: &[OwnedDatum],
  slot: &SlotValue,
  scratch: &mut EvalScratch,
  ctx: &mut ExecContext<D, P>,
) -> Result<OwnedDatum> {
  eval_row_async(ctx, |ctx| {
    let plan_ref = PlanIr::as_ref(plan);
    let env = EvalEnv {
      host: ctx.sys_host.as_deref(),
      policy: ctx.policy(),
      now_micros: Some(ctx.now_micros),
      effect: ctx
        .effect()
        .or_else(|| ctx.sys_host.as_ref().and_then(|host| host.effect())),
    };
    eval_expr_with_env(&plan_ref, expr, row, slot, scratch, env)
  })
  .await
}
