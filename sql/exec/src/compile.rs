//! Lowering of a bound [`PlanIr`] into a [`PhysExec`] pipeline.
//!
//! Storage-backed leaves (TiKV DAG, point get, index lookup, system scan,
//! DML and `ANALYZE`) need a live keyspace handle, so the caller supplies a
//! [`LeafFn`]. Every pure operator — scan wrappers, filters, projections,
//! aggregation with grouping sets, windows, sorts (including top-N), joins,
//! set operations and lateral subqueries — is lowered here.

use core::{cell::RefCell, marker::PhantomData, slice::from_ref};
use std::rc::Rc;

use anydb_base::{OwnedDatum, SqlType};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_plan::{
  AggFunc, AggregateNode, FrameBoundKind, JoinNode, PlanId, PlanIr, PlanNode, PlanRef,
  SetOpKind as AnyDbPlanSetOpKind, Slot, SortKey, SubqueryKind, SubqueryRef, WindowFrame,
  WindowFunc, WindowItem, WindowNode,
};
use anydb_sql_dialect::{NoopSysViewProvider, PgDialect, SqlDialect};
use anydb_sql_ir::JoinKind as AstJoinKind;
use ihash::HashMap;

use crate::{
  aggregate::{AggSpec, AggregateExec},
  chunk::DataRow,
  context::dialect_policy,
  error::{Error, Result},
  eval::{
    EvalEnv, EvalScratch, OuterRowCell, SlotValue, SubqueryCell, SysEvalHost, SysViewHostSpi,
    eval_expr_env,
  },
  expr::{Predicate, ScalarExpr, SlotLane},
  operator::{
    CorrelatedExecMode, CorrelatedMode, CorrelatedSubqueryExec, CorrelatedSubqueryPlan,
    CorrelatedSubquerySpec, CteExec, DecorrelatedExists, DecorrelatedScalarAgg, DeltaExec,
    DistinctExec, FilterExec, HashJoinExec, JoinKind, LateralFactory, LateralJoinExec, LimitExec,
    OuterKeyExpr, PhysExec, PkKeySource, PkLookupJoinCfg, PkLookupJoinExec, ProjectExec,
    RecursiveCteExec, RecursiveFactory, SetOpExec, SetOpKind, SingleRowExec, SortKeySpec,
    SortedExec, SubqueryExec, SubqueryFactory, SubqueryPlan, ValuesExec,
  },
  scan::{ScanExec, TableScanExec, pk_col_li},
  window::{FrameBound, FrameSpec, WindowExec, WindowFuncSpec, WindowSpec, validate_frame},
};

/// Join key expressions for the build and probe sides.
type KeyPairLi = (Vec<ScalarExpr>, Vec<ScalarExpr>);

/// Slot lane, first appended column and item index per lane position.
type LaneInfo = (SlotLane, usize, Vec<u32>);

/// Builds one storage-backed or DML leaf.
///
/// Returning `None` asks the compiler to report the node as unsupported.
pub type LeafFn = dyn FnMut(&PlanRef<'_>, PlanId) -> Result<Option<Box<PhysExec>>>;

/// Compiles one plan with caller-provided leaf construction.
///
/// The leaf is shared so a correlated `LATERAL` or a recursive CTE can rebuild
/// its subplan once per iteration.
pub fn compile(plan: &PlanIr, leaf: Rc<RefCell<LeafFn>>) -> Result<PhysExec> {
  compile_rc(Rc::new(plan.clone()), leaf)
}

/// Compiles one shared [`PlanIr`] without cloning the plan tree.
pub fn compile_rc(plan: Rc<PlanIr>, leaf: Rc<RefCell<LeafFn>>) -> Result<PhysExec> {
  Compiler::<PgDialect, NoopSysViewProvider>::new_rc(plan, leaf).build_root()
}

type CompiledAggSpecs = (Vec<u32>, Vec<AggSpec>, Vec<SqlType>);
type DecorrelatedInner = (Box<PhysExec>, Vec<ScalarExpr>, Vec<OuterKeyExpr>);

/// Materialized rows of one data-modifying CTE shared across references.
pub type CteRowState = Rc<RefCell<Option<Vec<DataRow>>>>;
/// Data-modifying CTE plan to buffered rows.
pub type CteStateMap = HashMap<PlanId, CteRowState>;

/// Plan-to-physical lowering state.
pub struct Compiler<D: SqlDialect = PgDialect, P: SysViewHostSpi = NoopSysViewProvider> {
  plan: Rc<PlanIr>,
  leaf: Rc<RefCell<LeafFn>>,
  /// Reusable evaluation buffers shared by every expression of this plan.
  scratch: Rc<RefCell<EvalScratch>>,
  /// Subquery results shared by every expression of this plan.
  subquery_shared: SubqueryCell,
  /// Enclosing rows shared by a rebuilt correlated subplan.
  outer_shared: Option<OuterRowCell>,
  /// Work table of a recursive CTE step.
  delta: Option<Rc<RefCell<Vec<DataRow>>>>,
  /// Recursive CTE reference that lowers to the work-table leaf.
  recursive_id: Option<PlanId>,
  /// Output types of the recursive work table.
  recursive_ty: Vec<SqlType>,
  /// Bound query parameters forwarded to runtime expression slots.
  param_li: Vec<OwnedDatum>,
  /// Subquery plan IDs lowered to per-row correlated execution.
  correlated_set: Vec<PlanId>,
  /// Materialized rows of data-modifying CTEs shared across references.
  cte_state: CteStateMap,
  /// Optional system-view host for system functions and `::regclass`.
  sys_host: Option<Rc<SysEvalHost<P>>>,
  /// Compile-time dialect marker.
  _dialect: PhantomData<D>,
}

/// Builds a literal table for one plan.
fn scratch_of(plan: &PlanIr) -> Rc<RefCell<EvalScratch>> {
  Rc::new(RefCell::new(EvalScratch::new(&PlanIr::as_ref(plan))))
}

impl<D: SqlDialect, P: SysViewHostSpi> Compiler<D, P> {
  /// Creates a compiler over one bound plan.
  pub fn new(plan: &PlanIr, leaf: Rc<RefCell<LeafFn>>) -> Self {
    Self::new_rc(Rc::new(plan.clone()), leaf)
  }

  /// Creates a compiler sharing an existing `Rc<PlanIr>` without cloning it.
  pub fn new_rc(plan: Rc<PlanIr>, leaf: Rc<RefCell<LeafFn>>) -> Self {
    Self {
      scratch: scratch_of(&plan),
      plan,
      leaf,
      subquery_shared: Rc::new(RefCell::new(Vec::new())),
      outer_shared: None,
      delta: None,
      recursive_id: None,
      recursive_ty: Vec::new(),
      param_li: Vec::new(),
      correlated_set: Vec::new(),
      cte_state: HashMap::default(),
      sys_host: None,
      _dialect: PhantomData,
    }
  }

  /// Attaches bound query parameters for `$1..$N` slots.
  pub fn with_param_li(mut self, param_li: Vec<OwnedDatum>) -> Self {
    self.param_li = param_li;
    self
  }

  /// Attaches rows already materialized by data-modifying CTEs.
  pub fn with_cte_state(mut self, cte_state: CteStateMap) -> Self {
    self.cte_state = cte_state;
    self
  }

  /// Attaches the session and catalog context used by system functions and `::regclass`.
  pub fn with_sys_host(mut self, sys_host: Rc<SysEvalHost<P>>) -> Self {
    self.sys_host = Some(sys_host);
    self
  }

  /// Evaluation environment used for compile-time constant folding.
  fn env(&self) -> EvalEnv<'_, P> {
    EvalEnv {
      host: self.sys_host.as_deref(),
      policy: dialect_policy::<D>(),
      now_micros: None,
      effect: self.sys_host.as_ref().and_then(|host| host.effect()),
    }
  }

  /// Compiler whose expressions read one shared enclosing-row stack.
  fn with_outer(
    plan: Rc<PlanIr>,
    leaf: Rc<RefCell<LeafFn>>,
    outer: OuterRowCell,
    param_li: Vec<OwnedDatum>,
    sys_host: Option<Rc<SysEvalHost<P>>>,
    cte_state: CteStateMap,
  ) -> Self {
    Self {
      scratch: scratch_of(&plan),
      plan,
      leaf,
      subquery_shared: Rc::new(RefCell::new(Vec::new())),
      outer_shared: Some(outer),
      delta: None,
      recursive_id: None,
      recursive_ty: Vec::new(),
      param_li,
      correlated_set: Vec::new(),
      cte_state,
      sys_host,
      _dialect: PhantomData,
    }
  }

  /// Compiler whose recursive reference reads the current work table.
  fn with_recursive(
    plan: Rc<PlanIr>,
    leaf: Rc<RefCell<LeafFn>>,
    delta: Rc<RefCell<Vec<DataRow>>>,
    recursive_id: PlanId,
    recursive_ty: Vec<SqlType>,
    param_li: Vec<OwnedDatum>,
  ) -> Self {
    Self {
      scratch: scratch_of(&plan),
      plan,
      leaf,
      subquery_shared: Rc::new(RefCell::new(Vec::new())),
      outer_shared: None,
      delta: Some(delta),
      recursive_id: Some(recursive_id),
      recursive_ty,
      param_li,
      correlated_set: Vec::new(),
      cte_state: HashMap::default(),
      sys_host: None,
      _dialect: PhantomData,
    }
  }

  /// Lowers the plan root.
  pub fn build_root(mut self) -> Result<PhysExec> {
    let root = self.plan.root();
    let exec = self.build(root)?;
    self.wrap_subquery(root, exec)
  }

  /// Executes every pre-bound non-correlated subquery reachable from `root`
  /// once and publishes the scalar results into [`Self::subquery_shared`].
  fn wrap_subquery(&mut self, root: PlanId, input: PhysExec) -> Result<PhysExec> {
    let mut ref_li = Vec::new();
    {
      let plan_ref = PlanIr::as_ref(&self.plan);
      collect_plan_subquery_li(&plan_ref, root, &mut ref_li);
      ref_li.retain(|item| !self.correlated_set.contains(&item.plan));
    }
    if ref_li.is_empty() {
      return Ok(input);
    }
    let out_ty = input.schema().to_vec();
    let mut plan_li = Vec::with_capacity(ref_li.len());
    for reference in ref_li {
      let child = self.build(reference.plan)?;
      let child = self.wrap_subquery(reference.plan, child)?;
      plan_li.push(SubqueryPlan {
        kind: reference.kind,
        left: reference.left.map(|expr| self.expr(expr)),
        elem_ty: reference.elem_ty,
        child: Box::new(child),
        index: reference.plan.index(),
      });
    }
    Ok(PhysExec::Subquery(SubqueryExec::new(
      Box::new(input),
      plan_li,
      Rc::clone(&self.subquery_shared),
      out_ty,
    )))
  }

  fn build(&mut self, id: PlanId) -> Result<PhysExec> {
    // Non-recursive CTE references reuse the CTE plan directly, so detect a
    // data-modifying root before any ordinary lowering.
    if let Some(out_ty) = self
      .plan
      .dml_cte_li
      .iter()
      .find_map(|(cte_id, ty_li)| (*cte_id == id).then(|| ty_li.clone()))
    {
      let state = {
        let entry = self
          .cte_state
          .entry(id)
          .or_insert_with(|| Rc::new(RefCell::new(None)));
        Rc::clone(entry)
      };
      if state.borrow().is_none() {
        return Err(Error::Unsupported(
          "data-modifying CTE was not executed before the main query",
        ));
      }
      return Ok(PhysExec::Cte(CteExec::new(None, state, out_ty)));
    }
    if self.recursive_id == Some(id) {
      let delta = self
        .delta
        .clone()
        .ok_or(Error::Invalid("recursive work table is missing"))?;
      return Ok(PhysExec::Delta(DeltaExec::new(
        delta,
        self.recursive_ty.clone(),
      )));
    }
    let node = self
      .plan
      .node(id)
      .cloned()
      .ok_or(Error::UnresolvedSlot("plan node"))?;
    match node {
      PlanNode::SingleRow => Ok(PhysExec::SingleRow(SingleRowExec::new(Vec::new()))),
      PlanNode::Values(values) => {
        let plan = PlanIr::as_ref(&self.plan);
        let expr_li = plan
          .expr_ref_li
          .get(values.item_li.start as usize..values.item_li.end as usize)
          .ok_or(Error::Invalid("VALUES range is out of range"))?;
        let col_len = values.col_len as usize;
        let out_ty: Vec<SqlType> = expr_li
          .iter()
          .take(col_len)
          .map(|expr| plan.expr_ty(*expr).sql_type)
          .collect();
        let mut expr_row_li: Vec<Vec<ScalarExpr>> = Vec::new();
        for row in expr_li.chunks(col_len.max(1)) {
          let mut out = Vec::with_capacity(row.len());
          for expr in row {
            out.push(self.expr(*expr));
          }
          expr_row_li.push(out);
        }
        Ok(PhysExec::Values(ValuesExec::from_expr_li(
          out_ty,
          expr_row_li,
        )))
      }
      PlanNode::Filter { input, pred } => {
        if self.correlated_subqueries(&[pred]).is_empty()
          && let Some(PlanNode::Join(join)) = self.plan.node(input).cloned()
          && matches!(join.kind, AstJoinKind::Inner | AstJoinKind::Cross)
          && !matches!(self.plan.node(join.right), Some(PlanNode::Lateral { .. }))
        {
          return self.build_join_with_filter(join, vec![pred]);
        }
        let child = self.build(input)?;
        let out_ty = child.schema().to_vec();
        let corr_li = self.correlated_subqueries(&[pred]);
        if !corr_li.is_empty() {
          let (plan_li, outer) = self.build_correlated_plans(&corr_li);
          return Ok(PhysExec::CorrelatedSubquery(Box::new(
            CorrelatedSubqueryExec::new(CorrelatedSubquerySpec {
              out_ty,
              input: Box::new(child),
              mode: CorrelatedMode::Filter(Box::new(self.pred(pred))),
              plan_li,
              outer,
              parent_outer: self.outer_shared.clone(),
              subquery: Rc::clone(&self.subquery_shared),
            }),
          )));
        }
        Ok(PhysExec::Filter(FilterExec::new(
          Box::new(child),
          self.pred(pred),
          out_ty,
        )))
      }
      PlanNode::Project { input, item_li } => {
        let child = self.build(input)?;
        let plan_ref = PlanIr::as_ref(&self.plan);
        let item_slice = plan_ref
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)
          .ok_or(Error::Invalid("projection range is out of range"))?
          .to_vec();
        let out_ty = self.item_out_ty(&item_slice);
        let lane = self.lane_info(input);
        let proj_expr_li: Vec<ExprId> = item_slice.iter().map(|item| item.expr).collect();
        let corr_li = self.correlated_subqueries(&proj_expr_li);
        let expr_li: Vec<ScalarExpr> = item_slice
          .iter()
          .map(|item| {
            let expr = self.project_expr(item.expr);
            if expr.unnest_arg().is_some() {
              // A set-returning projection never reads aggregate lanes; the
              // projection operator expands it before any lane is appended.
              return expr;
            }
            match &lane {
              Some((lane, base, index_li)) => {
                ScalarExpr::lane_bound(expr, *lane, *base, index_li.clone())
              }
              None => expr,
            }
          })
          .collect();
        if !corr_li.is_empty() {
          let (plan_li, outer) = self.build_correlated_plans(&corr_li);
          return Ok(PhysExec::CorrelatedSubquery(Box::new(
            CorrelatedSubqueryExec::new(CorrelatedSubquerySpec {
              out_ty,
              input: Box::new(child),
              mode: CorrelatedMode::Project(expr_li),
              plan_li,
              outer,
              parent_outer: self.outer_shared.clone(),
              subquery: Rc::clone(&self.subquery_shared),
            }),
          )));
        }
        Ok(PhysExec::Project(ProjectExec::new(
          Box::new(child),
          expr_li,
          out_ty,
        )))
      }
      PlanNode::Limit {
        input,
        limit,
        offset,
      } => {
        let limit = match limit {
          Some(expr) => usize::try_from(self.int_const(expr)?)
            .map_err(|_| Error::InvalidLimit("LIMIT must not be negative"))?,
          None => usize::MAX,
        };
        let offset = match offset {
          Some(expr) => usize::try_from(self.int_const(expr)?)
            .map_err(|_| Error::InvalidOffset("OFFSET must not be negative"))?,
          None => 0,
        };
        // `LIMIT n` directly above a sort becomes a bounded top-N heap.
        if offset == 0
          && limit != usize::MAX
          && let Some(PlanNode::Sort { input, key_li }) = self.plan.node(input).cloned()
        {
          let child = self.build(input)?;
          let out_ty = child.schema().to_vec();
          let key_slice = PlanIr::as_ref(&self.plan)
            .sort_key_li
            .get(key_li.start as usize..key_li.end as usize)
            .ok_or(Error::Invalid("sort range is out of range"))?
            .to_vec();
          let mut spec_li = Vec::with_capacity(key_slice.len());
          for key in key_slice {
            spec_li.push(self.sort_key_spec(key)?);
          }
          return Ok(PhysExec::Sort(
            SortedExec::new(Box::new(child), out_ty, spec_li)
              .with_dialect::<D>()
              .with_limit(limit),
          ));
        }
        let child = self.build(input)?;
        let out_ty = child.schema().to_vec();
        Ok(PhysExec::Limit(LimitExec::new(
          Box::new(child),
          out_ty,
          limit,
          offset,
        )))
      }
      PlanNode::Distinct { input, on_li } => {
        let child = self.build(input)?;
        let out_ty = child.schema().to_vec();
        let key_col_li = if on_li.start == on_li.end {
          (0..out_ty.len()).collect()
        } else {
          self.column_slot_li(on_li.start, on_li.end)?
        };
        Ok(PhysExec::Distinct(DistinctExec::new(
          Box::new(child),
          out_ty,
          key_col_li,
        )))
      }
      PlanNode::Sort { input, key_li } => {
        let child = self.build(input)?;
        let out_ty = child.schema().to_vec();
        let key_slice = PlanIr::as_ref(&self.plan)
          .sort_key_li
          .get(key_li.start as usize..key_li.end as usize)
          .ok_or(Error::Invalid("sort range is out of range"))?
          .to_vec();
        let mut spec_li = Vec::with_capacity(key_slice.len());
        for key in key_slice {
          spec_li.push(self.sort_key_spec(key)?);
        }
        Ok(PhysExec::Sort(
          SortedExec::new(Box::new(child), out_ty, spec_li).with_dialect::<D>(),
        ))
      }
      PlanNode::Aggregate(agg) => self.build_aggregate(agg),
      PlanNode::Window(window) => self.build_window(window),
      PlanNode::Join(join) => self.build_join(join),
      PlanNode::SetOp {
        op,
        all,
        left,
        right,
      } => {
        let recursive_ref = PlanIr::as_ref(&self.plan).recursive_cte_ref(id);
        if let Some(reference) = recursive_ref {
          return self.build_recursive(left, right, all, reference);
        }
        let left = Box::new(self.build(left)?);
        let right = Box::new(self.build(right)?);
        let out_ty = left.schema().to_vec();
        let kind = match op {
          AnyDbPlanSetOpKind::Union => SetOpKind::Union,
          AnyDbPlanSetOpKind::Intersect => SetOpKind::Intersect,
          AnyDbPlanSetOpKind::Except => SetOpKind::Except,
        };
        Ok(PhysExec::SetOp(SetOpExec::new(
          left, right, kind, all, out_ty,
        )))
      }
      PlanNode::Lateral { input, .. } => self.build(input),
      PlanNode::CteRef(inner) => {
        // A recursive CTE points back at itself, so lower it to a work-table
        // iteration instead of walking the cyclic plan graph.
        if let Some(PlanNode::SetOp {
          op: AnyDbPlanSetOpKind::Union,
          all,
          left,
          right,
        }) = self.plan.node(inner).cloned()
          && subtree_contains(&self.plan, right, id)
        {
          return self.build_recursive(left, right, all, id);
        }
        // A data-modifying CTE runs once in the session before the main
        // query; every reference replays the same buffered `RETURNING` rows.
        if let Some(out_ty) = self
          .plan
          .dml_cte_li
          .iter()
          .find_map(|(cte_id, ty_li)| (*cte_id == inner).then(|| ty_li.clone()))
        {
          let state = {
            let entry = self
              .cte_state
              .entry(inner)
              .or_insert_with(|| Rc::new(RefCell::new(None)));
            Rc::clone(entry)
          };
          let child = if state.borrow().is_some() {
            None
          } else {
            Some(Box::new(self.build(inner)?))
          };
          return Ok(PhysExec::Cte(CteExec::new(child, state, out_ty)));
        }
        self.build(inner)
      }
      _ => {
        let plan = Rc::clone(&self.plan);
        let plan_ref = PlanIr::as_ref(&plan);
        (self.leaf.borrow_mut())(&plan_ref, id)?
          .map(PhysExec::from)
          .ok_or(Error::Unsupported("plan node needs a storage leaf"))
      }
    }
  }

  fn build_aggregate(&mut self, agg: AggregateNode) -> Result<PhysExec> {
    let mut child = self.build(agg.input)?;
    let child_width = child.schema().len();
    // Aggregate arguments, FILTER predicates and non-column grouping
    // expressions may contain correlated subqueries. Their results are
    // projected as extra input columns behind one `CorrelatedSubqueryExec`,
    // then the aggregate specs read those columns instead of re-evaluating
    // the subquery without a populated shared cell.
    let (group_expr_li, extra_expr_li, extra_ty_li, arg_extra_li, delim_extra_li, filter_extra_li) = {
      let plan_ref = PlanIr::as_ref(&self.plan);
      let group_expr_li = plan_ref
        .expr_ref_li
        .get(agg.group_li.start as usize..agg.group_li.end as usize)
        .ok_or(Error::Invalid("grouping range is out of range"))?
        .to_vec();
      let agg_ref_li = plan_ref
        .agg_ref_li
        .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
        .ok_or(Error::Invalid("aggregate range is out of range"))?
        .to_vec();
      let mut extra_expr_li = Vec::new();
      let mut extra_ty_li = Vec::new();
      for expr in &group_expr_li {
        if column_of(&plan_ref, *expr).is_none() {
          extra_expr_li.push(*expr);
          extra_ty_li.push(plan_ref.expr_ty(*expr).sql_type);
        }
      }
      let group_extra_cnt = extra_expr_li.len();
      let base = child_width.saturating_add(group_extra_cnt);
      let mut arg_extra_li = Vec::with_capacity(agg_ref_li.len());
      let mut delim_extra_li = Vec::with_capacity(agg_ref_li.len());
      let mut filter_extra_li = Vec::with_capacity(agg_ref_li.len());
      let mut pos = base;
      for index in &agg_ref_li {
        let item = plan_ref
          .agg_item_li
          .get(*index as usize)
          .ok_or(Error::Invalid("aggregate item is out of range"))?;
        let entry = item
          .arg
          .filter(|expr| !self.correlated_subqueries(from_ref(expr)).is_empty())
          .map(|expr| {
            let entry = (expr, pos);
            pos = pos.saturating_add(1);
            entry
          });
        arg_extra_li.push(entry);
      }
      for index in &agg_ref_li {
        let item = plan_ref
          .agg_item_li
          .get(*index as usize)
          .ok_or(Error::Invalid("aggregate item is out of range"))?;
        let entry = item
          .delim
          .filter(|expr| !self.correlated_subqueries(from_ref(expr)).is_empty())
          .map(|expr| {
            let entry = (expr, pos);
            pos = pos.saturating_add(1);
            entry
          });
        delim_extra_li.push(entry);
      }
      for index in &agg_ref_li {
        let item = plan_ref
          .agg_item_li
          .get(*index as usize)
          .ok_or(Error::Invalid("aggregate item is out of range"))?;
        let entry = item
          .filter
          .filter(|expr| !self.correlated_subqueries(from_ref(expr)).is_empty())
          .map(|expr| {
            let entry = (expr, pos);
            pos = pos.saturating_add(1);
            entry
          });
        filter_extra_li.push(entry);
      }
      (
        group_expr_li,
        extra_expr_li,
        extra_ty_li,
        arg_extra_li,
        delim_extra_li,
        filter_extra_li,
      )
    };
    let mut group_col_li = Vec::with_capacity(group_expr_li.len());
    let mut extra_pos = 0;
    for expr in &group_expr_li {
      if let Some(col) = column_of(&PlanIr::as_ref(&self.plan), *expr) {
        group_col_li.push(col);
      } else {
        group_col_li.push(child_width.saturating_add(extra_pos));
        extra_pos = extra_pos.saturating_add(1);
      }
    }
    // A non-column grouping expression or an aggregate operand carrying a
    // correlated subquery is evaluated once and appended as a new column.
    let append_cnt = extra_expr_li
      .len()
      .saturating_add(arg_extra_li.iter().filter(|entry| entry.is_some()).count())
      .saturating_add(
        delim_extra_li
          .iter()
          .filter(|entry| entry.is_some())
          .count(),
      )
      .saturating_add(
        filter_extra_li
          .iter()
          .filter(|entry| entry.is_some())
          .count(),
      );
    if append_cnt > 0 {
      let mut item_li = Vec::with_capacity(child_width.saturating_add(append_cnt));
      for col in 0..child_width {
        item_li.push(ScalarExpr::Col(col));
      }
      for expr in &extra_expr_li {
        item_li.push(self.expr(*expr));
      }
      for (expr, _) in arg_extra_li.iter().flatten() {
        item_li.push(self.expr(*expr));
      }
      for (expr, _) in delim_extra_li.iter().flatten() {
        item_li.push(self.expr(*expr));
      }
      for (expr, _) in filter_extra_li.iter().flatten() {
        item_li.push(self.expr(*expr));
      }
      let mut out_ty = child.schema().to_vec();
      out_ty.extend(extra_ty_li);
      for (expr, _) in arg_extra_li.iter().flatten() {
        out_ty.push(PlanIr::as_ref(&self.plan).expr_ty(*expr).sql_type);
      }
      for (expr, _) in delim_extra_li.iter().flatten() {
        out_ty.push(PlanIr::as_ref(&self.plan).expr_ty(*expr).sql_type);
      }
      for (expr, _) in filter_extra_li.iter().flatten() {
        out_ty.push(PlanIr::as_ref(&self.plan).expr_ty(*expr).sql_type);
      }
      let mut corr_li = Vec::new();
      for expr in &extra_expr_li {
        corr_li.extend(self.correlated_subqueries(from_ref(expr)));
      }
      for (expr, _) in arg_extra_li.iter().flatten() {
        corr_li.extend(self.correlated_subqueries(from_ref(expr)));
      }
      for (expr, _) in delim_extra_li.iter().flatten() {
        corr_li.extend(self.correlated_subqueries(from_ref(expr)));
      }
      for (expr, _) in filter_extra_li.iter().flatten() {
        corr_li.extend(self.correlated_subqueries(from_ref(expr)));
      }
      if corr_li.is_empty() {
        child = PhysExec::Project(ProjectExec::new(Box::new(child), item_li, out_ty));
      } else {
        let (plan_li, outer) = self.build_correlated_plans(&dedupe_subquery_li(corr_li));
        child = PhysExec::CorrelatedSubquery(Box::new(CorrelatedSubqueryExec::new(
          CorrelatedSubquerySpec {
            out_ty,
            input: Box::new(child),
            mode: CorrelatedMode::Project(item_li),
            plan_li,
            outer,
            parent_outer: self.outer_shared.clone(),
            subquery: Rc::clone(&self.subquery_shared),
          },
        )));
      }
    }
    let mut out_ty: Vec<SqlType> = group_col_li
      .iter()
      .map(|col| {
        child
          .schema()
          .get(*col)
          .copied()
          .unwrap_or(SqlType::Unknown)
      })
      .collect();
    let (agg_ref_li, mut spec_li, agg_ty_li) = self.compile_agg_specs(&agg)?;
    for (pos, spec) in spec_li.iter_mut().enumerate() {
      if let Some(Some((_, col))) = arg_extra_li.get(pos) {
        spec.arg = Some(ScalarExpr::Col(*col));
      }
      if let Some(Some((_, col))) = delim_extra_li.get(pos) {
        spec.delim = Some(ScalarExpr::Col(*col));
      }
      if let Some(Some((_, col))) = filter_extra_li.get(pos) {
        spec.filter = Some(Predicate::Bound(ScalarExpr::Col(*col)));
      }
    }
    out_ty.extend(agg_ty_li);
    let grouping_set_li: Vec<Vec<usize>> = agg
      .grouping_set_li
      .iter()
      .map(|set| {
        set
          .iter()
          .filter_map(|pos| group_col_li.get(*pos as usize).copied())
          .collect()
      })
      .collect();
    let group_cnt = group_col_li.len();
    let mut exec = PhysExec::Aggregate(AggregateExec::new(
      Box::new(child),
      group_col_li,
      grouping_set_li,
      spec_li,
      out_ty,
    ));
    if let Some(having) = agg.having {
      let pred = self.lane_pred(having, SlotLane::Aggregate, group_cnt, agg_ref_li);
      let out_ty = exec.schema().to_vec();
      exec = PhysExec::Filter(FilterExec::new(Box::new(exec), pred, out_ty));
    }
    Ok(exec)
  }

  fn build_window(&mut self, window: WindowNode) -> Result<PhysExec> {
    let child = self.build(window.input)?;
    let out_ty = child.schema().to_vec();
    let plan_ref = PlanIr::as_ref(&self.plan);
    let item_li = plan_ref
      .window_item_li
      .get(window.window_li.start as usize..window.window_li.end as usize)
      .ok_or(Error::Invalid("window range is out of range"))?
      .to_vec();
    let window_ref_li = plan_ref
      .window_ref_li
      .get(window.window_li.start as usize..window.window_li.end as usize)
      .ok_or(Error::Invalid("window range is out of range"))?
      .to_vec();
    let mut spec_li = Vec::with_capacity(item_li.len());
    let mut result_ty = out_ty.clone();
    for item in item_li {
      let partition_col_li = self.column_slot_li(item.partition_li.start, item.partition_li.end)?;
      let order_key_li = self.window_order_li(item.order_li.start, item.order_li.end)?;
      let frame = self.frame_spec(item.frame)?;
      let (func, ty) = self.window_func(item)?;
      spec_li.push(WindowSpec {
        partition_col_li,
        order_key_li,
        func,
        frame,
      });
      result_ty.push(ty);
    }
    let base = window.input_col_len as usize;
    let mut exec = PhysExec::Window(
      WindowExec::new(Box::new(child), spec_li, base, result_ty).with_dialect::<D>(),
    );
    if let Some(qualify) = window.qualify {
      let pred = self.lane_pred(qualify, SlotLane::Window, base, window_ref_li);
      let out_ty = exec.schema().to_vec();
      exec = PhysExec::Filter(FilterExec::new(Box::new(exec), pred, out_ty));
    }
    Ok(exec)
  }

  /// Lowers a join whose right input is a correlated `LATERAL` subplan.
  ///
  /// The subplan is rebuilt for every left row against a shared slot cell that
  /// receives the outer row, so `Slot::OuterRef` resolves to that row.
  fn build_lateral_join(&mut self, join: JoinNode, right: PlanId, depth: u16) -> Result<PhysExec> {
    if depth > 1 {
      return Err(Error::Unsupported("nested LATERAL binding"));
    }
    let kind = match join.kind {
      AstJoinKind::Inner => JoinKind::Inner,
      AstJoinKind::Left => JoinKind::Left,
      AstJoinKind::Cross => JoinKind::Cross,
      AstJoinKind::Right | AstJoinKind::Full => {
        return Err(Error::Unsupported(
          "LATERAL on the nullable side of an outer join",
        ));
      }
    };
    let left = self.build(join.left)?;
    let mut out_ty = left.schema().to_vec();
    // Build once to learn the right-side schema; this template is discarded.
    let template = self.build(right)?;
    let right_width = template.schema().len();
    out_ty.extend_from_slice(template.schema());
    let outer: OuterRowCell = Rc::new(RefCell::new(Vec::new()));
    let plan = Rc::clone(&self.plan);
    let leaf = Rc::clone(&self.leaf);
    let builder_outer = Rc::clone(&outer);
    let on = join.on;
    let param_li = self.param_li.clone();
    let sys_host = self.sys_host.clone();
    let cte_state = self.cte_state.clone();
    let factory: LateralFactory = Box::new(move || {
      let mut compiler = Compiler::<D, P>::with_outer(
        Rc::clone(&plan),
        Rc::clone(&leaf),
        Rc::clone(&builder_outer),
        param_li.clone(),
        sys_host.clone(),
        cte_state.clone(),
      );
      let child = compiler.build(right)?;
      let pred = on.map(|expr| compiler.pred(expr));
      Ok((Box::new(child), pred))
    });
    Ok(PhysExec::LateralJoin(LateralJoinExec::new(
      Box::new(left),
      factory,
      outer,
      kind,
      out_ty,
      right_width,
    )))
  }

  /// Lowers a recursive CTE to work-table iteration.
  fn build_recursive(
    &mut self,
    seed: PlanId,
    step: PlanId,
    all: bool,
    id: PlanId,
  ) -> Result<PhysExec> {
    let seed = self.build(seed)?;
    let out_ty = seed.schema().to_vec();
    let delta = Rc::new(RefCell::new(Vec::new()));
    let plan = Rc::clone(&self.plan);
    let leaf = Rc::clone(&self.leaf);
    let step_delta = Rc::clone(&delta);
    let step_ty = out_ty.clone();
    let param_li = self.param_li.clone();
    let sys_host = self.sys_host.clone();
    let cte_state = self.cte_state.clone();
    let factory: RecursiveFactory = Box::new(move || {
      let mut compiler = Compiler::<D, P>::with_recursive(
        Rc::clone(&plan),
        Rc::clone(&leaf),
        Rc::clone(&step_delta),
        id,
        step_ty.clone(),
        param_li.clone(),
      );
      compiler.cte_state = cte_state.clone();
      compiler.sys_host = sys_host.clone();
      compiler.build(step).map(Box::new)
    });
    Ok(PhysExec::RecursiveCte(RecursiveCteExec::new(
      Box::new(seed),
      factory,
      all,
      out_ty,
      delta,
    )))
  }

  fn build_join(&mut self, join: JoinNode) -> Result<PhysExec> {
    if matches!(join.kind, AstJoinKind::Inner | AstJoinKind::Cross) {
      return self.build_join_with_filter(join, Vec::new());
    }
    if let Some(PlanNode::Lateral { input, depth }) = self.plan.node(join.right).cloned() {
      return self.build_lateral_join(join, input, depth);
    }
    let left = self.build(join.left)?;
    let right = self.build(join.right)?;
    let mut out_ty = left.schema().to_vec();
    out_ty.extend_from_slice(right.schema());
    let kind = match join.kind {
      AstJoinKind::Inner => JoinKind::Inner,
      AstJoinKind::Left => JoinKind::Left,
      AstJoinKind::Right => JoinKind::Right,
      AstJoinKind::Full => JoinKind::Full,
      AstJoinKind::Cross => JoinKind::Cross,
    };
    let ((build_key_li, probe_key_li), residual_li) = match join.on {
      Some(expr) => self.equi_key_li(&[expr], left.schema().len())?,
      None => ((Vec::new(), Vec::new()), Vec::new()),
    };
    let mut exec = HashJoinExec::new(
      Box::new(right),
      Box::new(left),
      build_key_li,
      probe_key_li,
      kind,
      out_ty,
    );
    // The residual conjuncts are evaluated on `left || right`, the layout the
    // binder used for the `ON` expression.
    if !residual_li.is_empty() {
      let pred_li = residual_li.iter().map(|expr| self.pred(*expr)).collect();
      exec = exec.with_residual(Predicate::And(pred_li));
    }
    Ok(PhysExec::HashJoin(exec))
  }

  /// Builds an inner or cross join with an enclosing `WHERE` filter folded in,
  /// pushing left-only conjuncts down and promoting equi-join conjuncts into
  /// hash keys.
  fn build_join_with_filter(
    &mut self,
    join: JoinNode,
    mut extra_pred_li: Vec<ExprId>,
  ) -> Result<PhysExec> {
    if let Some(PlanNode::Lateral { input, depth }) = self.plan.node(join.right).cloned() {
      let mut exec = self.build_lateral_join(join, input, depth)?;
      if !extra_pred_li.is_empty() {
        let out_ty = exec.schema().to_vec();
        let pred_li = extra_pred_li
          .into_iter()
          .map(|expr| self.pred(expr))
          .collect();
        exec = PhysExec::Filter(FilterExec::new(
          Box::new(exec),
          Predicate::And(pred_li),
          out_ty,
        ));
      }
      return Ok(exec);
    }
    if let Some(on) = join.on {
      extra_pred_li.push(on);
    }
    let mut conjunct_li = Vec::new();
    {
      let plan_ref = PlanIr::as_ref(&self.plan);
      let mut stack = extra_pred_li;
      while let Some(id) = stack.pop() {
        match plan_ref.expr.node(id) {
          Some(ExprNode::And(left, right)) => {
            stack.push(*right);
            stack.push(*left);
          }
          Some(_) => conjunct_li.push(id),
          None => return Err(Error::Invalid("join predicate is out of range")),
        }
      }
    }

    let (left, join_conjunct_li) = if let Some(left_len) = self.plan_width(join.left)
      && let Some(PlanNode::Join(left_join)) = self.plan.node(join.left).cloned()
      && matches!(left_join.kind, AstJoinKind::Inner | AstJoinKind::Cross)
      && !matches!(
        self.plan.node(left_join.right),
        Some(PlanNode::Lateral { .. })
      ) {
      let (left_only_li, rest_li) = self.partition_left_conjuncts(&conjunct_li, left_len);
      (
        self.build_join_with_filter(left_join, left_only_li)?,
        rest_li,
      )
    } else {
      let child = self.build(join.left)?;
      let left_len = child.schema().len();
      let (left_only_li, rest_li) = self.partition_left_conjuncts(&conjunct_li, left_len);
      let left = if left_only_li.is_empty() {
        child
      } else {
        let out_ty = child.schema().to_vec();
        let pred_li = left_only_li
          .into_iter()
          .map(|expr| self.pred(expr))
          .collect();
        PhysExec::Filter(FilterExec::new(
          Box::new(child),
          Predicate::And(pred_li),
          out_ty,
        ))
      };
      (left, rest_li)
    };

    let mut right = self.build(join.right)?;
    let left_len = left.schema().len();
    let (right_only_li, join_conjunct_li) =
      self.partition_right_conjuncts(&join_conjunct_li, left_len);
    if !is_plain_unbounded_scan(&left)
      && as_pk_lookup_target(&right).is_some()
      && let Some(pk_join) = self.try_build_pk_lookup_join(PkLookupBuildReq {
        inner: &right,
        inner_offset: left_len,
        outer_offset: 0,
        inner_only_li: &right_only_li,
        join_conjunct_li: &join_conjunct_li,
        swap_output: false,
        out_ty: combined_out_ty(&left, &right),
      })?
    {
      return finish_pk_lookup_join(left, right, pk_join);
    }
    if !right_only_li.is_empty() {
      let out_ty = right.schema().to_vec();
      let pred_li = right_only_li
        .iter()
        .map(|expr| Predicate::col_offset(self.expr(*expr), left_len))
        .collect();
      right = PhysExec::Filter(FilterExec::new(
        Box::new(right),
        Predicate::And(pred_li),
        out_ty,
      ));
    }
    if as_pk_lookup_target(&left).is_some()
      && !is_plain_unbounded_scan(&right)
      && let Some(pk_join) = self.try_build_pk_lookup_join(PkLookupBuildReq {
        inner: &left,
        inner_offset: 0,
        outer_offset: left_len,
        inner_only_li: &[],
        join_conjunct_li: &join_conjunct_li,
        swap_output: true,
        out_ty: combined_out_ty(&left, &right),
      })?
    {
      return finish_pk_lookup_join(right, left, pk_join);
    }
    let mut out_ty = left.schema().to_vec();
    out_ty.extend_from_slice(right.schema());
    let ((build_key_li, probe_key_li), residual_li) =
      self.equi_key_li(&join_conjunct_li, left_len)?;
    let kind = if !build_key_li.is_empty() || !residual_li.is_empty() {
      JoinKind::Inner
    } else {
      match join.kind {
        AstJoinKind::Inner => JoinKind::Inner,
        AstJoinKind::Cross => JoinKind::Cross,
        _ => JoinKind::Inner,
      }
    };
    let mut exec = HashJoinExec::new(
      Box::new(right),
      Box::new(left),
      build_key_li,
      probe_key_li,
      kind,
      out_ty,
    );
    if !residual_li.is_empty() {
      let pred_li = residual_li.iter().map(|expr| self.pred(*expr)).collect();
      exec = exec.with_residual(Predicate::And(pred_li));
    }
    Ok(PhysExec::HashJoin(exec))
  }

  fn partition_left_conjuncts(
    &self,
    conjunct_li: &[ExprId],
    left_len: usize,
  ) -> (Vec<ExprId>, Vec<ExprId>) {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut left_only_li = Vec::new();
    let mut rest_li = Vec::new();
    for &expr in conjunct_li {
      let uses_right =
        walk_expr_slots(&plan_ref, expr, |col| (col as usize) >= left_len, |_| false);
      if !uses_right && self.correlated_subqueries(&[expr]).is_empty() {
        left_only_li.push(expr);
      } else {
        rest_li.push(expr);
      }
    }
    (left_only_li, rest_li)
  }

  fn partition_right_conjuncts(
    &self,
    conjunct_li: &[ExprId],
    left_len: usize,
  ) -> (Vec<ExprId>, Vec<ExprId>) {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut right_only_li = Vec::new();
    let mut rest_li = Vec::new();
    for &expr in conjunct_li {
      let uses_left = walk_expr_slots(&plan_ref, expr, |col| (col as usize) < left_len, |_| false);
      let uses_right =
        walk_expr_slots(&plan_ref, expr, |col| (col as usize) >= left_len, |_| false);
      if !uses_left && uses_right && self.correlated_subqueries(&[expr]).is_empty() {
        right_only_li.push(expr);
      } else {
        rest_li.push(expr);
      }
    }
    (right_only_li, rest_li)
  }

  fn try_build_pk_lookup_join(&self, req: PkLookupBuildReq<'_>) -> Result<Option<PkLookupJoinCfg>> {
    let Some(table_scan) = as_pk_lookup_target(req.inner) else {
      return Ok(None);
    };
    let Some(meta) = table_scan.single_meta() else {
      return Ok(None);
    };
    let Some(pk_cols) = pk_col_li(meta) else {
      return Ok(None);
    };
    let inner_proj = table_scan.projection();
    let inner_width = inner_proj.len();
    let mut pk_slot_li: Vec<usize> = Vec::with_capacity(pk_cols.len());
    for &pk_cid in pk_cols {
      let Some(slot_pos) = inner_proj.iter().position(|cid| *cid == pk_cid) else {
        return Ok(None);
      };
      pk_slot_li.push(slot_pos);
    }
    if pk_slot_li.is_empty() {
      return Ok(None);
    }

    let plan_ref = PlanIr::as_ref(&self.plan);
    let slot_val = SlotValue {
      param_li: self.param_li.clone(),
      ..SlotValue::default()
    };
    let outer_range = if req.swap_output {
      req.outer_offset..usize::MAX
    } else {
      0..req.inner_offset
    };
    let inner_end = req.inner_offset.saturating_add(inner_width);
    let mut sources: Vec<Option<PkKeySource>> = vec![None; pk_cols.len()];

    for &pred_expr in req.inner_only_li.iter().chain(req.join_conjunct_li.iter()) {
      let Some(ExprNode::Binary {
        op: BinaryOp::Eq,
        left,
        right,
      }) = plan_ref.expr.node(pred_expr)
      else {
        continue;
      };
      let sides = [(*left, *right), (*right, *left)];
      for (lhs, rhs) in sides {
        let Some(inner_joint_slot) = unwrap_same_family_slot(&plan_ref, lhs) else {
          continue;
        };
        if inner_joint_slot < req.inner_offset || inner_joint_slot >= inner_end {
          continue;
        }
        let local_slot = inner_joint_slot - req.inner_offset;
        let Some(&inner_cid) = inner_proj.get(local_slot) else {
          continue;
        };
        let Some(pk_idx) = pk_cols.iter().position(|cid| *cid == inner_cid) else {
          continue;
        };
        if let Some(other_joint_slot) = unwrap_same_family_slot(&plan_ref, rhs)
          && outer_range.contains(&other_joint_slot)
        {
          let outer_slot = other_joint_slot - req.outer_offset;
          sources[pk_idx] = Some(PkKeySource::OuterCol(outer_slot));
          break;
        }
        if !walk_expr_slots(&plan_ref, rhs, |_| true, |_| false)
          && let Ok(val) = eval_expr_env(&plan_ref, rhs, &[], &slot_val, self.env())
          && !val.is_null()
        {
          sources[pk_idx].get_or_insert(PkKeySource::Const(val));
          break;
        }
      }
    }

    let mut pk_source_li = Vec::with_capacity(pk_cols.len());
    let mut has_outer = false;
    for src_opt in sources {
      let Some(src) = src_opt else {
        return Ok(None);
      };
      if matches!(src, PkKeySource::OuterCol(_)) {
        has_outer = true;
      }
      pk_source_li.push(src);
    }
    if !has_outer {
      return Ok(None);
    }

    let inner_right_residual = if req.inner_only_li.is_empty() {
      None
    } else {
      let li = req
        .inner_only_li
        .iter()
        .map(|expr| Predicate::col_offset(self.expr(*expr), req.inner_offset))
        .collect();
      Some(Predicate::And(li))
    };
    let join_residual = if req.join_conjunct_li.is_empty() {
      None
    } else {
      let li = req
        .join_conjunct_li
        .iter()
        .map(|expr| self.pred(*expr))
        .collect();
      Some(Predicate::And(li))
    };

    Ok(Some(PkLookupJoinCfg {
      projection: Vec::new(),
      pk_source_li,
      inner_scan_residual: None,
      inner_right_residual,
      join_residual,
      swap_output: req.swap_output,
      out_ty: req.out_ty,
    }))
  }

  fn plan_width(&self, id: PlanId) -> Option<usize> {
    let node = self.plan.node(id)?;
    match node {
      PlanNode::SingleRow => Some(0),
      PlanNode::Scan(scan) => {
        Some((scan.col_li.end - scan.col_li.start) as usize + scan.sys_col_li.len())
      }
      PlanNode::IndexScan(scan) => Some((scan.col_li.end - scan.col_li.start) as usize),
      PlanNode::Values(vals) => Some(vals.col_len as usize),
      PlanNode::TableFunc(tf) => Some(tf.col_len as usize),
      PlanNode::Filter { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => self.plan_width(*input),
      PlanNode::Project { item_li, .. } => Some((item_li.end - item_li.start) as usize),
      PlanNode::Aggregate(agg) => Some(
        (agg.group_li.end - agg.group_li.start) as usize
          + (agg.agg_li.end - agg.agg_li.start) as usize,
      ),
      PlanNode::Window(win) => {
        Some(win.input_col_len as usize + (win.window_li.end - win.window_li.start) as usize)
      }
      PlanNode::Join(join) => Some(self.plan_width(join.left)? + self.plan_width(join.right)?),
      PlanNode::SetOp { left, .. } => self.plan_width(*left),
      PlanNode::ViewScan(_)
      | PlanNode::SysViewScan(_)
      | PlanNode::Insert(_)
      | PlanNode::Update(_)
      | PlanNode::Delete(_)
      | PlanNode::Merge(_)
      | PlanNode::Copy(_)
      | PlanNode::Ddl(_)
      | PlanNode::Explain(_) => None,
    }
  }

  /// Splits conjunctive `ON` predicates into hash keys and residual filters.
  ///
  /// An equality between columns of the two inputs becomes a hash key; every
  /// other conjunct, including an equality that does not span both sides, is
  /// returned as a residual predicate rather than rejected.
  fn equi_key_li(
    &self,
    root_li: &[anydb_expr::ExprId],
    left_len: usize,
  ) -> Result<(KeyPairLi, Vec<anydb_expr::ExprId>)> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut build_key_li = Vec::new();
    let mut probe_key_li = Vec::new();
    let mut residual_li = Vec::new();
    let mut stack: Vec<ExprId> = root_li.iter().rev().copied().collect();
    while let Some(id) = stack.pop() {
      let node = plan_ref
        .expr
        .node(id)
        .ok_or(Error::Invalid("join predicate is out of range"))?;
      match node {
        ExprNode::And(left, right) => {
          stack.push(*right);
          stack.push(*left);
        }
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left,
          right,
        } => match (column_of(&plan_ref, *left), column_of(&plan_ref, *right)) {
          (Some(left_col), Some(right_col)) => match (left_col < left_len, right_col < left_len) {
            (true, false) => {
              probe_key_li.push(ScalarExpr::Col(left_col));
              build_key_li.push(ScalarExpr::Col(right_col - left_len));
            }
            (false, true) => {
              probe_key_li.push(ScalarExpr::Col(right_col));
              build_key_li.push(ScalarExpr::Col(left_col - left_len));
            }
            _ => residual_li.push(id),
          },
          _ => residual_li.push(id),
        },
        _ => residual_li.push(id),
      }
    }
    Ok(((build_key_li, probe_key_li), residual_li))
  }

  fn window_func(&self, item: WindowItem) -> Result<(WindowFuncSpec, SqlType)> {
    match item.func {
      WindowFunc::RowNumber => Ok((WindowFuncSpec::RowNumber, SqlType::Int8)),
      WindowFunc::Rank => Ok((WindowFuncSpec::Rank, SqlType::Int8)),
      WindowFunc::DenseRank => Ok((WindowFuncSpec::DenseRank, SqlType::Int8)),
      WindowFunc::PercentRank => Ok((WindowFuncSpec::PercentRank, SqlType::Float8)),
      WindowFunc::CumeDist => Ok((WindowFuncSpec::CumeDist, SqlType::Float8)),
      WindowFunc::Ntile => {
        let arg = item
          .arg
          .ok_or(Error::Invalid("ntile requires an argument"))?;
        let raw = self.int_const(arg)?;
        if raw <= 0 {
          return Err(Error::InvalidArgument(
            "argument of ntile must be greater than zero",
          ));
        }
        let bucket = u32::try_from(raw).unwrap_or(u32::MAX);
        Ok((WindowFuncSpec::Ntile(bucket), SqlType::Int8))
      }
      WindowFunc::Lag | WindowFunc::Lead => {
        let arg_expr = item
          .arg
          .ok_or(Error::Invalid("lag/lead requires an argument"))?;
        let arg = column_of(&PlanIr::as_ref(&self.plan), arg_expr)
          .ok_or(Error::Unsupported("lag/lead over a non-column"))?;
        let offset = self.offset_value(item.offset)?;
        let default = match item.default {
          Some(expr) => {
            let slot = SlotValue {
              param_li: self.param_li.clone(),
              ..SlotValue::default()
            };
            Some(eval_expr_env(
              &PlanIr::as_ref(&self.plan),
              expr,
              &[],
              &slot,
              self.env(),
            )?)
          }
          None => None,
        };
        let ty = self.plan.as_ref().expr_ty(arg_expr).sql_type;
        let spec = if item.func == WindowFunc::Lag {
          WindowFuncSpec::Lag {
            arg,
            offset,
            default,
          }
        } else {
          WindowFuncSpec::Lead {
            arg,
            offset,
            default,
          }
        };
        Ok((spec, ty))
      }
      WindowFunc::Aggregate(func) => {
        let ty = match item.arg {
          Some(arg) => agg_out_ty(func, Some(self.plan.as_ref().expr_ty(arg).sql_type)),
          None => agg_out_ty(func, None),
        };
        if let Some(arg) = item.arg
          && let Some(second) = item.offset
        {
          Ok((
            WindowFuncSpec::AggregatePairExpr(func, self.expr(arg), self.expr(second)),
            ty,
          ))
        } else if let Some(arg) = item.arg
          && let Some(col) = column_of(&PlanIr::as_ref(&self.plan), arg)
        {
          Ok((WindowFuncSpec::Aggregate(func, col), ty))
        } else {
          Ok((
            WindowFuncSpec::AggregateExpr(func, item.arg.map(|expr| self.expr(expr))),
            ty,
          ))
        }
      }
    }
  }

  fn frame_spec(&self, frame: Option<WindowFrame>) -> Result<Option<FrameSpec>> {
    let Some(frame) = frame else {
      return Ok(None);
    };
    let spec = FrameSpec {
      unit: frame.unit,
      start: self.frame_bound(frame.start)?,
      end: frame.end.map(|bound| self.frame_bound(bound)).transpose()?,
      exclusion: frame.exclusion,
    };
    validate_frame(spec)?;
    Ok(Some(spec))
  }

  fn frame_bound(&self, bound: FrameBoundKind) -> Result<FrameBound> {
    Ok(match bound {
      FrameBoundKind::UnboundedPreceding => FrameBound::UnboundedPreceding,
      FrameBoundKind::Preceding(expr) => FrameBound::Preceding(self.offset_value(expr)?),
      FrameBoundKind::CurrentRow => FrameBound::CurrentRow,
      FrameBoundKind::Following(expr) => FrameBound::Following(self.offset_value(expr)?),
      FrameBoundKind::UnboundedFollowing => FrameBound::UnboundedFollowing,
    })
  }

  fn offset_value(&self, expr: Option<anydb_expr::ExprId>) -> Result<i64> {
    match expr {
      Some(expr) => {
        let value = self.int_const(expr)?;
        if value < 0 {
          return Err(Error::InvalidWindowFrame(
            "argument of PRECEDING/FOLLOWING must not be negative",
          ));
        }
        Ok(value)
      }
      None => Ok(1),
    }
  }

  fn window_order_li(&self, start: u32, end: u32) -> Result<Vec<SortKeySpec>> {
    let key_li = PlanIr::as_ref(&self.plan)
      .sort_key_li
      .get(start as usize..end as usize)
      .ok_or(Error::Invalid("window order range is out of range"))?;
    key_li.iter().map(|key| self.sort_key_spec(*key)).collect()
  }

  fn sort_key_spec(&self, key: SortKey) -> Result<SortKeySpec> {
    let col = column_of(&PlanIr::as_ref(&self.plan), key.expr)
      .ok_or(Error::Unsupported("sort key is not a column"))?;
    Ok(
      SortKeySpec {
        col,
        dir: key.dir,
        null_order: key.null_order,
      }
      .resolved::<D>(),
    )
  }

  fn column_slot_li(&self, start: u32, end: u32) -> Result<Vec<usize>> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let expr_li = plan_ref
      .expr_ref_li
      .get(start as usize..end as usize)
      .ok_or(Error::Invalid("expression range is out of range"))?;
    expr_li
      .iter()
      .map(|expr| {
        column_of(&plan_ref, *expr).ok_or(Error::Unsupported("grouping expression is not a column"))
      })
      .collect()
  }

  /// Aggregate or window result lane produced directly by `id`, if any.
  fn lane_info(&self, id: PlanId) -> Option<LaneInfo> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    match plan_ref.node(id)? {
      PlanNode::Aggregate(agg) => {
        let base = agg.group_li.end.saturating_sub(agg.group_li.start) as usize;
        let index_li = plan_ref
          .agg_ref_li
          .get(agg.agg_li.start as usize..agg.agg_li.end as usize)?
          .to_vec();
        Some((SlotLane::Aggregate, base, index_li))
      }
      PlanNode::Window(window) => {
        let index_li = plan_ref
          .window_ref_li
          .get(window.window_li.start as usize..window.window_li.end as usize)?
          .to_vec();
        Some((SlotLane::Window, window.input_col_len as usize, index_li))
      }
      _ => None,
    }
  }

  fn item_out_ty(&self, item_li: &[anydb_plan::ProjectItem]) -> Vec<SqlType> {
    item_li
      .iter()
      .map(|item| self.plan.as_ref().expr_ty(item.expr).sql_type)
      .collect()
  }

  fn expr(&self, expr: anydb_expr::ExprId) -> ScalarExpr {
    let slot = SlotValue {
      param_li: self.param_li.clone(),
      scratch: Some(Rc::clone(&self.scratch)),
      subquery_shared: Some(Rc::clone(&self.subquery_shared)),
      outer_shared: self.outer_shared.clone(),
      ..SlotValue::default()
    };
    ScalarExpr::Bound {
      plan: Rc::clone(&self.plan),
      expr,
      slot,
    }
  }

  /// Lowers one projection item, wrapping a top-level `unnest` so the
  /// projection executor can expand it into multiple rows.
  fn project_expr(&self, expr: ExprId) -> ScalarExpr {
    let plan_ref = PlanIr::as_ref(&self.plan);
    if let Some(ExprNode::FuncCall {
      id: FuncId::Unnest,
      arg_li,
    }) = plan_ref.expr.node(expr)
      && arg_li.end == arg_li.start.saturating_add(1)
      && let Some(&arg) = self.plan.expr_arg_li.get(arg_li.start as usize)
    {
      return ScalarExpr::Unnest(Box::new(self.expr(arg)));
    }
    self.expr(expr)
  }

  /// Wraps a predicate so its aggregate or window slots are read from the
  /// columns the producing operator appended to each row.
  fn lane_pred(
    &self,
    expr: anydb_expr::ExprId,
    lane: SlotLane,
    base: usize,
    index_li: Vec<u32>,
  ) -> Predicate {
    Predicate::Bound(ScalarExpr::lane_bound(
      self.expr(expr),
      lane,
      base,
      index_li,
    ))
  }

  fn compile_agg_specs(&self, agg: &AggregateNode) -> Result<CompiledAggSpecs> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let agg_ref_li = plan_ref
      .agg_ref_li
      .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
      .ok_or(Error::Invalid("aggregate range is out of range"))?
      .to_vec();
    let mut spec_li = Vec::with_capacity(agg_ref_li.len());
    let mut agg_ty_li = Vec::with_capacity(agg_ref_li.len());
    for index in &agg_ref_li {
      let item = plan_ref
        .agg_item_li
        .get(*index as usize)
        .ok_or(Error::Invalid("aggregate item is out of range"))?;
      let arg = item.arg.map(|expr| self.expr(expr));
      let delim = item.delim.map(|expr| self.expr(expr));
      let filter = item.filter.map(|expr| self.pred(expr));
      let arg_ty = item.arg.map(|expr| self.plan.as_ref().expr_ty(expr));
      agg_ty_li.push(agg_out_ty(item.func, arg_ty.map(|ty| ty.sql_type)));
      spec_li.push(AggSpec {
        func: item.func,
        arg,
        delim,
        order_by: item.order_by,
        distinct: item.distinct,
        filter,
        partial: None,
      });
    }
    Ok((agg_ref_li, spec_li, agg_ty_li))
  }

  fn pred(&self, expr: anydb_expr::ExprId) -> Predicate {
    Predicate::Bound(self.expr(expr))
  }

  fn correlated_subqueries(&self, root_li: &[anydb_expr::ExprId]) -> Vec<SubqueryRef> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut all = Vec::new();
    for &root in root_li {
      collect_expr_subquery_li(&plan_ref, root, &mut all);
    }
    all
      .into_iter()
      .filter(|reference| {
        plan_uses_outer(&plan_ref, reference.plan)
          || (matches!(reference.kind, SubqueryKind::In)
            && reference
              .left
              .is_some_and(|left| expr_uses_outer_or_col(&plan_ref, left)))
      })
      .collect()
  }

  fn build_correlated_plans(
    &mut self,
    corr_li: &[SubqueryRef],
  ) -> (Vec<CorrelatedSubqueryPlan>, OuterRowCell) {
    let outer: OuterRowCell = Rc::new(RefCell::new(Vec::new()));
    let mut plan_li = Vec::with_capacity(corr_li.len());
    for reference in corr_li {
      if !self.correlated_set.contains(&reference.plan) {
        self.correlated_set.push(reference.plan);
      }
      let mode = match self.try_build_decorrelated(reference, &outer) {
        Ok(Some(mode)) => mode,
        _ => {
          let plan = Rc::clone(&self.plan);
          let leaf = Rc::clone(&self.leaf);
          let builder_outer = Rc::clone(&outer);
          let param_li = self.param_li.clone();
          let sys_host = self.sys_host.clone();
          let cte_state = self.cte_state.clone();
          let sub_plan_id = reference.plan;
          let factory: SubqueryFactory = Box::new(move || {
            let mut compiler = Compiler::<D, P>::with_outer(
              Rc::clone(&plan),
              Rc::clone(&leaf),
              Rc::clone(&builder_outer),
              param_li.clone(),
              sys_host.clone(),
              cte_state.clone(),
            );
            let child = compiler.build(sub_plan_id)?;
            compiler.wrap_subquery(sub_plan_id, child).map(Box::new)
          });
          CorrelatedExecMode::PerRow(factory)
        }
      };
      plan_li.push(CorrelatedSubqueryPlan {
        kind: reference.kind,
        left: reference.left.map(|expr| self.expr(expr)),
        elem_ty: reference.elem_ty,
        mode,
        index: reference.plan.index(),
      });
    }
    (plan_li, outer)
  }

  fn outer_key_expr(&self, expr: ExprId, outer: &OuterRowCell) -> OuterKeyExpr {
    let plan_ref = PlanIr::as_ref(&self.plan);
    if let Some(ExprNode::Param(slot)) = plan_ref.expr.node(expr)
      && let Some(Slot::OuterRef(reference)) = plan_ref.slot_li.get(*slot as usize)
      && reference.depth == 1
    {
      return OuterKeyExpr::Col(reference.col_slot as usize);
    }
    let slot = SlotValue {
      param_li: self.param_li.clone(),
      scratch: Some(Rc::clone(&self.scratch)),
      subquery_shared: Some(Rc::clone(&self.subquery_shared)),
      outer_shared: Some(Rc::clone(outer)),
      ..SlotValue::default()
    };
    OuterKeyExpr::Expr(ScalarExpr::Bound {
      plan: Rc::clone(&self.plan),
      expr,
      slot,
    })
  }

  fn build_decorrelated_inner(
    &mut self,
    filter_root: PlanId,
    outer: &OuterRowCell,
  ) -> Result<Option<DecorrelatedInner>> {
    let plan_rc = Rc::clone(&self.plan);
    let plan_ref = PlanIr::as_ref(&plan_rc);
    let mut cur = filter_root;
    let mut filter_pred_li = Vec::new();
    while let Some(PlanNode::Filter { input, pred }) = plan_ref.node(cur) {
      filter_pred_li.push(*pred);
      cur = *input;
    }
    if filter_pred_li.is_empty() || plan_uses_outer(&plan_ref, cur) {
      return Ok(None);
    }
    let mut stack = filter_pred_li;
    let mut conjunct_li = Vec::new();
    while let Some(id) = stack.pop() {
      match plan_ref.expr.node(id) {
        Some(ExprNode::And(left, right)) => {
          stack.push(*right);
          stack.push(*left);
        }
        Some(_) => conjunct_li.push(id),
        None => return Ok(None),
      }
    }
    let mut corr_pair_li = Vec::new();
    let mut local_pred_li = Vec::new();
    for expr in conjunct_li {
      if !self.correlated_subqueries(&[expr]).is_empty() {
        return Ok(None);
      }
      if !expr_uses_outer(&plan_ref, expr) {
        local_pred_li.push(expr);
        continue;
      }
      let Some(ExprNode::Binary {
        op: BinaryOp::Eq,
        left,
        right,
      }) = plan_ref.expr.node(expr)
      else {
        return Ok(None);
      };
      let left_outer = expr_uses_outer(&plan_ref, *left);
      let right_outer = expr_uses_outer(&plan_ref, *right);
      let (inner_expr, outer_expr) = if !left_outer
        && right_outer
        && self.correlated_subqueries(&[*left]).is_empty()
        && expr_only_outer_depth1(&plan_ref, *right)
      {
        (*left, *right)
      } else if left_outer
        && !right_outer
        && self.correlated_subqueries(&[*right]).is_empty()
        && expr_only_outer_depth1(&plan_ref, *left)
      {
        (*right, *left)
      } else {
        return Ok(None);
      };
      corr_pair_li.push((inner_expr, outer_expr));
    }
    if corr_pair_li.is_empty() {
      return Ok(None);
    }

    let inner_exec = if let Some(PlanNode::Join(join)) = plan_ref.node(cur).cloned()
      && matches!(join.kind, AstJoinKind::Inner | AstJoinKind::Cross)
      && !matches!(plan_ref.node(join.right), Some(PlanNode::Lateral { .. }))
      && !local_pred_li.is_empty()
      && self.correlated_subqueries(&local_pred_li).is_empty()
    {
      self.build_join_with_filter(join, local_pred_li)?
    } else {
      let base = self.build(cur)?;
      if local_pred_li.is_empty() {
        base
      } else {
        let out_ty = base.schema().to_vec();
        let pred_li = local_pred_li.iter().map(|e| self.pred(*e)).collect();
        PhysExec::Filter(FilterExec::new(
          Box::new(base),
          Predicate::And(pred_li),
          out_ty,
        ))
      }
    };

    let mut inner_key_li = Vec::with_capacity(corr_pair_li.len());
    let mut outer_key_li = Vec::with_capacity(corr_pair_li.len());
    for (inner_expr, outer_expr) in corr_pair_li {
      inner_key_li.push(self.expr(inner_expr));
      outer_key_li.push(self.outer_key_expr(outer_expr, outer));
    }
    Ok(Some((Box::new(inner_exec), inner_key_li, outer_key_li)))
  }

  fn try_build_decorrelated(
    &mut self,
    reference: &SubqueryRef,
    outer: &OuterRowCell,
  ) -> Result<Option<CorrelatedExecMode>> {
    if !matches!(reference.kind, SubqueryKind::Exists | SubqueryKind::Scalar) {
      return Ok(None);
    }
    let plan_rc = Rc::clone(&self.plan);
    let plan_ref = PlanIr::as_ref(&plan_rc);
    if plan_has_deep_outer(&plan_ref, reference.plan) {
      return Ok(None);
    }

    let mut cur = reference.plan;
    let mut top_proj_expr: Option<(ExprId, Option<LaneInfo>)> = None;
    if let Some(PlanNode::Project { input, item_li }) = plan_ref.node(cur) {
      let Some(item_slice) = plan_ref
        .project_item_li
        .get(item_li.start as usize..item_li.end as usize)
      else {
        return Ok(None);
      };
      for item in item_slice {
        if expr_uses_outer(&plan_ref, item.expr)
          || !self.correlated_subqueries(&[item.expr]).is_empty()
        {
          return Ok(None);
        }
      }
      if reference.kind == SubqueryKind::Scalar {
        let [single] = item_slice else {
          return Ok(None);
        };
        top_proj_expr = Some((single.expr, self.lane_info(*input)));
      }
      cur = *input;
    }

    if reference.kind == SubqueryKind::Exists {
      if let Some(PlanNode::Limit {
        input,
        limit,
        offset,
      }) = plan_ref.node(cur)
      {
        if offset.is_some()
          || limit.is_some_and(|expr| self.int_const(expr).is_ok_and(|val| val <= 0))
        {
          return Ok(None);
        }
        cur = *input;
      }
      let Some((inner, inner_key_li, outer_key_li)) = self.build_decorrelated_inner(cur, outer)?
      else {
        return Ok(None);
      };
      return Ok(Some(CorrelatedExecMode::HashExists(DecorrelatedExists {
        inner: Some(inner),
        inner_key_li,
        outer_key_li,
        set: None,
      })));
    }

    let Some(PlanNode::Aggregate(agg)) = plan_ref.node(cur).cloned() else {
      return Ok(None);
    };
    if agg.group_li.start != agg.group_li.end
      || agg.having.is_some()
      || agg.grouping_set_li.iter().any(|set| !set.is_empty())
    {
      return Ok(None);
    }
    let Some(agg_ref_slice) = plan_ref
      .agg_ref_li
      .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
    else {
      return Ok(None);
    };
    if agg_ref_slice.is_empty() {
      return Ok(None);
    }
    for &idx in agg_ref_slice {
      let Some(item) = plan_ref.agg_item_li.get(idx as usize) else {
        return Ok(None);
      };
      for expr_opt in [item.arg, item.delim, item.filter] {
        if let Some(expr) = expr_opt
          && (expr_uses_outer(&plan_ref, expr) || !self.correlated_subqueries(&[expr]).is_empty())
        {
          return Ok(None);
        }
      }
    }
    let (_, agg_li, agg_out_ty) = self.compile_agg_specs(&agg)?;
    let top_project = top_proj_expr.map(|(expr, lane)| {
      let bound = self.expr(expr);
      match lane {
        Some((lane, base, index_li)) => ScalarExpr::lane_bound(bound, lane, base, index_li),
        None => bound,
      }
    });
    let Some((inner, inner_key_li, outer_key_li)) =
      self.build_decorrelated_inner(agg.input, outer)?
    else {
      return Ok(None);
    };
    Ok(Some(CorrelatedExecMode::HashScalarAgg(Box::new(
      DecorrelatedScalarAgg {
        inner: Some(inner),
        inner_key_li,
        outer_key_li,
        agg_li,
        agg_out_ty,
        top_project,
        result_map: None,
        empty_value: OwnedDatum::Null,
      },
    ))))
  }

  fn int_const(&self, expr: anydb_expr::ExprId) -> Result<i64> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let slot = SlotValue {
      param_li: self.param_li.clone(),
      ..SlotValue::default()
    };
    let value = eval_expr_env(&plan_ref, expr, &[], &slot, self.env())?;
    datum_i64(&value).ok_or(Error::Invalid("constant is not an integer"))
  }
}

/// Children of one plan node, restricted to the operators a CTE can nest in.
fn plan_child_li(node: &PlanNode) -> Vec<PlanId> {
  match node {
    PlanNode::Filter { input, .. }
    | PlanNode::Project { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => vec![*input],
    PlanNode::Aggregate(agg) => vec![agg.input],
    PlanNode::Window(window) => vec![window.input],
    PlanNode::Join(join) => vec![join.left, join.right],
    PlanNode::SetOp { left, right, .. } => vec![*left, *right],
    _ => Vec::new(),
  }
}

/// Whether `target` is reachable from `root`, which detects a recursive CTE.
fn subtree_contains(plan: &PlanIr, root: PlanId, target: PlanId) -> bool {
  let mut stack = vec![root];
  let mut seen = Vec::new();
  while let Some(id) = stack.pop() {
    if id == target {
      return true;
    }
    if seen.contains(&id) {
      continue;
    }
    seen.push(id);
    if let Some(node) = plan.node(id) {
      stack.extend(plan_child_li(node));
    }
  }
  false
}

fn as_plain_unbounded_scan(exec: &PhysExec) -> Option<&TableScanExec> {
  match exec {
    PhysExec::Scan(scan) => match scan.as_ref() {
      ScanExec::Table(ts) if ts.is_plain_unbounded() => Some(ts),
      _ => None,
    },
    _ => None,
  }
}

fn as_pk_lookup_target(exec: &PhysExec) -> Option<&TableScanExec> {
  match exec {
    PhysExec::Scan(scan) => match scan.as_ref() {
      ScanExec::Table(ts) if ts.is_pk_lookup_target() => Some(ts),
      _ => None,
    },
    _ => None,
  }
}

fn is_plain_unbounded_scan(exec: &PhysExec) -> bool {
  as_plain_unbounded_scan(exec).is_some()
}

fn combined_out_ty(left: &PhysExec, right: &PhysExec) -> Vec<SqlType> {
  let mut out_ty = left.schema().to_vec();
  out_ty.extend_from_slice(right.schema());
  out_ty
}

fn finish_pk_lookup_join(
  outer: PhysExec,
  inner: PhysExec,
  mut cfg: PkLookupJoinCfg,
) -> Result<PhysExec> {
  let PhysExec::Scan(scan_box) = inner else {
    return Err(Error::Invalid("pk lookup inner is not a scan"));
  };
  let ScanExec::Table(table_scan) = *scan_box else {
    return Err(Error::Invalid("pk lookup inner is not a table scan"));
  };
  let Some((store, txn, projection, inner_scan_residual, _)) = table_scan.into_pk_lookup_parts()
  else {
    return Err(Error::Invalid("pk lookup inner scan is not eligible"));
  };
  cfg.projection = projection;
  cfg.inner_scan_residual = inner_scan_residual;
  Ok(PhysExec::PkLookupJoin(Box::new(PkLookupJoinExec::new(
    Box::new(outer),
    store,
    txn,
    cfg,
  ))))
}

struct PkLookupBuildReq<'a> {
  inner: &'a PhysExec,
  inner_offset: usize,
  outer_offset: usize,
  inner_only_li: &'a [ExprId],
  join_conjunct_li: &'a [ExprId],
  swap_output: bool,
  out_ty: Vec<SqlType>,
}

fn unwrap_same_family_slot(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<usize> {
  while let Some(node) = plan.expr.node(expr) {
    match node {
      ExprNode::Column(slot) => return Some(*slot as usize),
      ExprNode::Cast { arg, to } => {
        let from_ty = plan.expr_ty(*arg).sql_type;
        let same_int = matches!(
          from_ty,
          SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8
        ) && matches!(
          to,
          SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8
        );
        let same_text = matches!(from_ty, SqlType::Text | SqlType::Varchar | SqlType::Char)
          && matches!(to, SqlType::Text | SqlType::Varchar | SqlType::Char);
        if same_int || same_text {
          expr = *arg;
        } else {
          return None;
        }
      }
      _ => return None,
    }
  }
  None
}

fn column_of(plan: &PlanRef<'_>, expr: anydb_expr::ExprId) -> Option<usize> {
  match plan.expr.node(expr)? {
    ExprNode::Column(slot) => Some(*slot as usize),
    _ => None,
  }
}

/// Keeps the first reference to each subquery plan so one shared slot is
/// populated once even when several aggregate operands use the same subquery.
fn dedupe_subquery_li(mut ref_li: Vec<SubqueryRef>) -> Vec<SubqueryRef> {
  let mut seen_li: Vec<usize> = Vec::with_capacity(ref_li.len());
  ref_li.retain(|reference| {
    let index = reference.plan.index();
    if seen_li.contains(&index) {
      false
    } else {
      seen_li.push(index);
      true
    }
  });
  ref_li
}

fn datum_i64(value: &OwnedDatum) -> Option<i64> {
  match value {
    OwnedDatum::Int1(value) => Some(i64::from(*value)),
    OwnedDatum::Int2(value) => Some(i64::from(*value)),
    OwnedDatum::Int4(value) => Some(i64::from(*value)),
    OwnedDatum::Int8(value) => Some(*value),
    OwnedDatum::Uint1(value) => Some(i64::from(*value)),
    OwnedDatum::Uint2(value) => Some(i64::from(*value)),
    OwnedDatum::Uint4(value) => Some(i64::from(*value)),
    OwnedDatum::Uint8(value) => i64::try_from(*value).ok(),
    _ => None,
  }
}

fn agg_out_ty(func: AggFunc, arg: Option<SqlType>) -> SqlType {
  let arg = arg.unwrap_or(SqlType::Int8);
  match func {
    AggFunc::Count => SqlType::Int8,
    AggFunc::Sum => match arg {
      SqlType::Int1
      | SqlType::Uint1
      | SqlType::Int2
      | SqlType::Uint2
      | SqlType::Int4
      | SqlType::Uint4 => SqlType::Int8,
      SqlType::Float4 => SqlType::Float4,
      SqlType::Float8 => SqlType::Float8,
      _ => SqlType::Numeric,
    },
    AggFunc::Avg | AggFunc::VarPop | AggFunc::VarSamp => match arg {
      SqlType::Float4 | SqlType::Float8 => SqlType::Float8,
      _ => SqlType::Numeric,
    },
    AggFunc::Min | AggFunc::Max => match arg {
      SqlType::Unknown => SqlType::Text,
      other => other,
    },
    AggFunc::ArrayAgg => SqlType::AnyArray,
    AggFunc::BoolAnd | AggFunc::BoolOr | AggFunc::Every => SqlType::Bool,
    AggFunc::BitAnd | AggFunc::BitOr => match arg {
      SqlType::Unknown => SqlType::Int8,
      other => other,
    },
    AggFunc::StringAgg => SqlType::Text,
    AggFunc::JsonbAgg | AggFunc::JsonbObjectAgg => SqlType::Jsonb,
  }
}

impl From<Box<PhysExec>> for PhysExec {
  fn from(value: Box<PhysExec>) -> Self {
    *value
  }
}

/// Walks every `Slot` index reachable from `root` in an expression DAG.
fn walk_expr_slots(
  plan: &PlanRef<'_>,
  root: ExprId,
  mut on_col: impl FnMut(u32) -> bool,
  mut on_slot: impl FnMut(&Slot) -> bool,
) -> bool {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      continue;
    };
    match node {
      ExprNode::Column(col) => {
        if on_col(*col) {
          return true;
        }
      }
      ExprNode::Param(slot) => {
        if let Some(entry) = plan.slot_li.get(*slot as usize)
          && on_slot(entry)
        {
          return true;
        }
      }
      ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        if let Some(slice) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let Some(slice) = plan.expr.arg_slice(range.clone()) {
          stack.extend_from_slice(slice);
        }
      }
      _ => {}
    }
  }
  false
}

fn collect_expr_subquery_li(plan: &PlanRef<'_>, expr_id: ExprId, out: &mut Vec<SubqueryRef>) {
  let mut left_extra = Vec::new();
  walk_expr_slots(
    plan,
    expr_id,
    |_| false,
    |entry| {
      if let Slot::Subquery(reference) = entry
        && !out.iter().any(|existing| existing.plan == reference.plan)
      {
        out.push(*reference);
        if let Some(left) = reference.left {
          left_extra.push(left);
        }
      }
      false
    },
  );
  for extra in left_extra {
    collect_expr_subquery_li(plan, extra, out);
  }
}

fn expr_uses_outer(plan: &PlanRef<'_>, expr_id: ExprId) -> bool {
  walk_expr_slots(
    plan,
    expr_id,
    |_| false,
    |entry| matches!(entry, Slot::OuterRef(_)),
  )
}

fn expr_uses_outer_or_col(plan: &PlanRef<'_>, expr_id: ExprId) -> bool {
  walk_expr_slots(
    plan,
    expr_id,
    |_| true,
    |entry| matches!(entry, Slot::OuterRef(_)),
  )
}

/// Collects direct `ExprId`s and child `PlanId`s referenced by one `PlanNode`.
fn visit_plan_node(
  plan: &PlanRef<'_>,
  node: &PlanNode,
  mut on_expr: impl FnMut(ExprId),
  stack: &mut Vec<PlanId>,
) {
  match node {
    PlanNode::Scan(scan) => {
      if let Some(expr) = scan.filter {
        on_expr(expr);
      }
    }
    PlanNode::IndexScan(scan) => {
      if let Some(expr) = scan.filter {
        on_expr(expr);
      }
    }
    PlanNode::ViewScan(scan) => {
      if let Some(expr) = scan.filter {
        on_expr(expr);
      }
    }
    PlanNode::SysViewScan(scan) => {
      if let Some(expr) = scan.filter {
        on_expr(expr);
      }
    }
    PlanNode::Values(vals) => {
      if let Some(slice) = plan
        .expr_ref_li
        .get(vals.item_li.start as usize..vals.item_li.end as usize)
      {
        for &expr in slice {
          on_expr(expr);
        }
      }
    }
    PlanNode::TableFunc(tf) => {
      if let Some(slice) = plan
        .expr_ref_li
        .get(tf.arg_li.start as usize..tf.arg_li.end as usize)
      {
        for &expr in slice {
          on_expr(expr);
        }
      }
    }
    PlanNode::Filter { input, pred } => {
      on_expr(*pred);
      stack.push(*input);
    }
    PlanNode::Project { input, item_li } => {
      if let Some(slice) = plan
        .project_item_li
        .get(item_li.start as usize..item_li.end as usize)
      {
        for item in slice {
          on_expr(item.expr);
        }
      }
      stack.push(*input);
    }
    PlanNode::Join(join) => {
      if let Some(expr) = join.on {
        on_expr(expr);
      }
      stack.push(join.left);
      stack.push(join.right);
    }
    PlanNode::Aggregate(agg) => {
      if let Some(expr) = agg.having {
        on_expr(expr);
      }
      if let Some(slice) = plan
        .expr_ref_li
        .get(agg.group_li.start as usize..agg.group_li.end as usize)
      {
        for &expr in slice {
          on_expr(expr);
        }
      }
      if let Some(agg_ref_slice) = plan
        .agg_ref_li
        .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
      {
        for &idx in agg_ref_slice {
          if let Some(item) = plan.agg_item_li.get(idx as usize) {
            if let Some(expr) = item.arg {
              on_expr(expr);
            }
            if let Some(expr) = item.delim {
              on_expr(expr);
            }
            if let Some(expr) = item.filter {
              on_expr(expr);
            }
          }
        }
      }
      stack.push(agg.input);
    }
    PlanNode::Window(win) => {
      if let Some(expr) = win.qualify {
        on_expr(expr);
      }
      if let Some(win_ref_slice) = plan
        .window_ref_li
        .get(win.window_li.start as usize..win.window_li.end as usize)
      {
        for &idx in win_ref_slice {
          if let Some(item) = plan.window_item_li.get(idx as usize) {
            if let Some(expr) = item.arg {
              on_expr(expr);
            }
            if let Some(expr) = item.offset {
              on_expr(expr);
            }
            if let Some(expr) = item.default {
              on_expr(expr);
            }
            if let Some(slice) = plan
              .expr_ref_li
              .get(item.partition_li.start as usize..item.partition_li.end as usize)
            {
              for &expr in slice {
                on_expr(expr);
              }
            }
            if let Some(slice) = plan
              .sort_key_li
              .get(item.order_li.start as usize..item.order_li.end as usize)
            {
              for key in slice {
                on_expr(key.expr);
              }
            }
          }
        }
      }
      stack.push(win.input);
    }
    PlanNode::Sort { input, key_li } => {
      if let Some(slice) = plan
        .sort_key_li
        .get(key_li.start as usize..key_li.end as usize)
      {
        for key in slice {
          on_expr(key.expr);
        }
      }
      stack.push(*input);
    }
    PlanNode::Limit {
      input,
      limit,
      offset,
    } => {
      if let Some(expr) = *limit {
        on_expr(expr);
      }
      if let Some(expr) = *offset {
        on_expr(expr);
      }
      stack.push(*input);
    }
    PlanNode::Distinct { input, on_li } => {
      if let Some(slice) = plan
        .expr_ref_li
        .get(on_li.start as usize..on_li.end as usize)
      {
        for &expr in slice {
          on_expr(expr);
        }
      }
      stack.push(*input);
    }
    PlanNode::Lateral { input, .. } | PlanNode::CteRef(input) => {
      stack.push(*input);
    }
    PlanNode::SetOp { left, right, .. } => {
      stack.push(*left);
      stack.push(*right);
    }
    PlanNode::SingleRow
    | PlanNode::Insert(_)
    | PlanNode::Update(_)
    | PlanNode::Delete(_)
    | PlanNode::Merge(_)
    | PlanNode::Copy(_)
    | PlanNode::Ddl(_)
    | PlanNode::Explain(_) => {}
  }
}

fn collect_plan_subquery_li(plan: &PlanRef<'_>, root: PlanId, out: &mut Vec<SubqueryRef>) {
  let mut visited = Vec::new();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if visited.contains(&id) {
      continue;
    }
    visited.push(id);
    let Some(node) = plan.node(id) else {
      continue;
    };
    visit_plan_node(
      plan,
      node,
      |expr| collect_expr_subquery_li(plan, expr, out),
      &mut stack,
    );
  }
}

fn expr_only_outer_depth1(plan: &PlanRef<'_>, expr_id: ExprId) -> bool {
  let mut has_outer = false;
  let bad = walk_expr_slots(
    plan,
    expr_id,
    |_| true,
    |entry| match entry {
      Slot::OuterRef(r) if r.depth == 1 => {
        has_outer = true;
        false
      }
      Slot::OuterRef(_) | Slot::Subquery(_) => true,
      _ => false,
    },
  );
  !bad && has_outer
}

fn expr_has_deep_outer(plan: &PlanRef<'_>, expr_id: ExprId) -> bool {
  walk_expr_slots(
    plan,
    expr_id,
    |_| false,
    |entry| matches!(entry, Slot::OuterRef(r) if r.depth != 1),
  )
}

fn plan_has_deep_outer(plan: &PlanRef<'_>, root: PlanId) -> bool {
  let mut visited = Vec::new();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if visited.contains(&id) {
      continue;
    }
    visited.push(id);
    let Some(node) = plan.node(id) else {
      continue;
    };
    let mut expr_li = Vec::new();
    let mut sub_li = Vec::new();
    visit_plan_node(plan, node, |expr| expr_li.push(expr), &mut stack);
    for expr in expr_li {
      if expr_has_deep_outer(plan, expr) {
        return true;
      }
      collect_expr_subquery_li(plan, expr, &mut sub_li);
    }
    for sub in sub_li {
      if !visited.contains(&sub.plan) {
        stack.push(sub.plan);
      }
    }
  }
  false
}

fn plan_uses_outer(plan: &PlanRef<'_>, root: PlanId) -> bool {
  let mut visited = Vec::new();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    if visited.contains(&id) {
      continue;
    }
    visited.push(id);
    let Some(node) = plan.node(id) else {
      continue;
    };
    let mut expr_li = Vec::new();
    let mut sub_li = Vec::new();
    visit_plan_node(plan, node, |expr| expr_li.push(expr), &mut stack);
    for expr in expr_li {
      if expr_uses_outer(plan, expr) {
        return true;
      }
      collect_expr_subquery_li(plan, expr, &mut sub_li);
    }
    for sub in sub_li {
      if !visited.contains(&sub.plan) {
        stack.push(sub.plan);
      }
    }
  }
  false
}
