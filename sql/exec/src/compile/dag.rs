use core::ops::Range;

use anydb_base::{ColId, HandleKind, IndexId};
use anydb_catalog::{ColumnMeta, ConstraintKind, TableMeta};
use anydb_copr::{column_ref, compile_expr_ir, int_literal, order_by};
use anydb_expr::{ExprIr, SchemaHint};
use anydb_kv::{DagPlan, ExecNode, REQ_TYPE_DAG, storage_field_type};
use anydb_kv_proto::tipb;
use anydb_plan::{
  AggItem, column_hint, numeric_bounds,
  opt::{
    PushdownPlan, SCOPE_COL_ID, TiKvExec, param_schema_hint_with_value,
    splitter::{ResolvedAggExpr, resolve_agg_operand},
  },
};
use anydb_sql_ir::SortDir;
use anydb_tuple::{encode_tikv_column_default, is_tikv_table_scan_wire};

use crate::{aggregate::PartialStateCol, scan::is_int_handle_ty};

/// Compiled scan executor, one-row types, column hints and logical output width.
type CompiledScan = (DagPlan, Vec<SqlType>, Vec<ColumnHint>, usize);
/// Compiled index scan executor, one-row types and column hints.
type CompiledIndexScan = (DagPlan, Vec<SqlType>, Vec<ColumnHint>);

/// One compiled coprocessor plan plus the request options the splitter chose.
#[derive(Debug, Clone, PartialEq)]
pub struct CompiledDag {
  /// Executor tree sent to TiKV.
  pub plan: DagPlan,
  /// Effective page size; zero disables paging.
  pub paging_size: u32,
  /// Column layout when the pushed prefix ends in a partial aggregate.
  pub partial_agg: Option<PartialAggLayout>,
}

impl CompiledDag {
  /// Effective page size of the next request.
  #[inline]
  pub const fn paging_size(&self) -> u32 {
    self.paging_size
  }

  /// Whether a `TopN`, `Limit` or partial aggregate forbids paging.
  fn paging_blocked(plan: &DagPlan) -> bool {
    plan.disables_paging() || plan.contains_partial_agg()
  }
}

trait ContainsPartialAgg {
  /// Whether the tree contains a pushed partial aggregation.
  fn contains_partial_agg(&self) -> bool;
}

impl ContainsPartialAgg for DagPlan {
  fn contains_partial_agg(&self) -> bool {
    fn walk(node: &ExecNode) -> bool {
      match node {
        ExecNode::Aggregation { .. } => true,
        ExecNode::Selection { child, .. }
        | ExecNode::Projection { child, .. }
        | ExecNode::TopN { child, .. }
        | ExecNode::Limit { child, .. } => walk(child),
        ExecNode::TableScan { .. } | ExecNode::IndexScan { .. } => false,
      }
    }
    walk(&self.root)
  }
}

/// Schema and catalog facts the compiler needs beyond [`PushdownPlan`].
///
/// `PushdownPlan` carries only operator shapes and expression identifiers.
/// Building `tipb::ColumnInfo` still needs the physical table id and declared
/// column types, so the caller supplies the descriptor the splitter analyzed.
pub struct DagCompileCtx<'a> {
  /// Analyzed table.
  pub table: &'a TableMeta,
  /// Runtime values of statement parameters, indexed by parameter slot.
  pub param_value_li: &'a [OwnedDatum],
}

impl<'a> DagCompileCtx<'a> {
  /// Creates a context over one table descriptor.
  #[inline]
  pub const fn new(table: &'a TableMeta) -> DagCompileCtx<'a> {
    DagCompileCtx {
      table,
      param_value_li: &[],
    }
  }

  /// Supplies the runtime values of statement parameters.
  #[inline]
  pub const fn with_param_value_li(mut self, param_value_li: &'a [OwnedDatum]) -> Self {
    self.param_value_li = param_value_li;
    self
  }
}

/// Compiles one bound expression from an arbitrary IR arena against the
/// operator's column hints.
fn compile_dag_expr_ir<D: SqlDialect>(
  plan: &PlanIr,
  expr_ir: &ExprIr<'_>,
  expr: ExprId,
  col_hint_li: &[ColumnHint],
  param_value_li: &[OwnedDatum],
) -> Result<tipb::Expr> {
  // The splitter proved this expression pushable with the same bound
  // parameter values, so the compiler must inline exactly those bytes.
  let (param_hint_li, param_value_li) =
    param_schema_hint_with_value(&plan.slot_li, &plan.param_li, param_value_li);
  let schema = SchemaHint::with_param_value(col_hint_li, &param_hint_li, &param_value_li);
  compile_expr_ir(expr_ir, expr, &schema, dialect_policy::<D>()).map_err(Error::from)
}

/// Compiles one bound expression against the operator's column hints.
fn compile_dag_expr<D: SqlDialect>(
  plan: &PlanIr,
  expr: ExprId,
  col_hint_li: &[ColumnHint],
  param_value_li: &[OwnedDatum],
) -> Result<tipb::Expr> {
  compile_dag_expr_ir::<D>(plan, &plan.expr_ir(), expr, col_hint_li, param_value_li)
}

/// Partial state type of `sum`/`avg` over one argument type.
///
/// Floating arguments stay in TiKV's double partial state. Integer and
/// decimal arguments use a `NewDecimal` partial state, which TiKV widens
/// exactly instead of losing mantissa bits above `2^53`.
fn sum_avg_wire_ty(arg_ty: SqlType) -> Result<SqlType> {
  match arg_ty {
    SqlType::Float4 | SqlType::Float8 => Ok(SqlType::Float8),
    SqlType::Int1
    | SqlType::Int2
    | SqlType::Int4
    | SqlType::Int8
    | SqlType::Uint1
    | SqlType::Uint2
    | SqlType::Uint4
    | SqlType::Uint8
    | SqlType::Oid
    | SqlType::Numeric
    | SqlType::Money => Ok(SqlType::Numeric),
    _ => Err(Error::Unsupported(
      "aggregate argument has no exact partial state type",
    )),
  }
}

/// Aggregate wire type and declared result type of one pushed aggregate.
fn agg_wire(func: AggFunc, arg_ty: SqlType) -> Result<(tipb::ExprType, SqlType)> {
  let pair = match func {
    AggFunc::Count => (tipb::ExprType::Count, SqlType::Uint8),
    AggFunc::Sum => (tipb::ExprType::Sum, sum_avg_wire_ty(arg_ty)?),
    AggFunc::Avg => (tipb::ExprType::Avg, sum_avg_wire_ty(arg_ty)?),
    AggFunc::Min => (tipb::ExprType::Min, arg_ty),
    AggFunc::Max => (tipb::ExprType::Max, arg_ty),
    AggFunc::BitAnd => (tipb::ExprType::AggBitAnd, arg_ty),
    AggFunc::BitOr => (tipb::ExprType::AggBitOr, arg_ty),
    AggFunc::BitXor => (tipb::ExprType::AggBitXor, arg_ty),
    AggFunc::BoolAnd | AggFunc::BoolOr | AggFunc::Every => {
      return Err(Error::Unsupported("aggregate is not partially pushable"));
    }
    _ => return Err(Error::Unsupported("aggregate is not pushable")),
  };
  Ok(pair)
}

/// Finds the single direct `Project` sitting between the `Aggregate` that owns
/// `agg_li` and `scan_plan_id`, skipping only `Filter` nodes.
fn find_partial_agg_project(
  plan: &PlanIr,
  scan_plan_id: Option<PlanId>,
  agg_li: &[u32],
) -> Option<Vec<ExprId>> {
  let scan_id = scan_plan_id?;
  if agg_li.is_empty() {
    return None;
  }
  let agg = plan.node_li.iter().find_map(|node| match node {
    PlanNode::Aggregate(agg)
      if agg_li
        .iter()
        .all(|&idx| idx >= agg.agg_li.start && idx < agg.agg_li.end) =>
    {
      Some(agg)
    }
    _ => None,
  })?;
  let mut cur = agg.input;
  let mut found_proj: Option<Range<u32>> = None;
  let mut steps = 0usize;
  while steps < plan.node_li.len() {
    steps = steps.saturating_add(1);
    if cur == scan_id {
      let range = found_proj?;
      return plan
        .project_item_li
        .get(range.start as usize..range.end as usize)
        .map(|slice| slice.iter().map(|item| item.expr).collect());
    }
    match plan.node(cur)? {
      PlanNode::Filter { input, .. } => cur = *input,
      PlanNode::Project { input, item_li } if found_proj.is_none() => {
        found_proj = Some(item_li.clone());
        cur = *input;
      }
      _ => return None,
    }
  }
  None
}

/// Compiles one pushed aggregate item, recursively inlining `Project` output
/// slots onto raw scan columns when `proj_li` is present.
fn compile_dag_agg<D: SqlDialect>(
  plan: &PlanIr,
  item: &AggItem,
  proj_li: Option<&[ExprId]>,
  col_hint_li: &[ColumnHint],
  param_value_li: &[OwnedDatum],
) -> Result<(tipb::Expr, SqlType)> {
  if item.filter.is_some() || item.distinct {
    return Err(Error::Unsupported(
      "filtered or distinct aggregate is not partially pushable",
    ));
  }
  let (child_li, arg_ty) = match item.arg {
    Some(raw_arg) => match proj_li {
      Some(proj_li) => {
        let plan_ref = PlanIr::as_ref(plan);
        let resolved = resolve_agg_operand(&plan_ref, raw_arg, proj_li)
          .ok_or(Error::Unsupported(
            "partial aggregate projection cannot be inlined",
          ))?;
        match resolved {
          ResolvedAggExpr::Existing(id) => (
            vec![compile_dag_expr::<D>(
              plan,
              id,
              col_hint_li,
              param_value_li,
            )?],
            plan.expr_ty(id).sql_type,
          ),
          ResolvedAggExpr::Inlined(inlined) => (
            vec![compile_dag_expr_ir::<D>(
              plan,
              &inlined.expr_ir(),
              inlined.root,
              col_hint_li,
              param_value_li,
            )?],
            inlined.root_ty(),
          ),
        }
      }
      None => (
        vec![compile_dag_expr::<D>(
          plan,
          raw_arg,
          col_hint_li,
          param_value_li,
        )?],
        plan.expr_ty(raw_arg).sql_type,
      ),
    },
    // TiKV's aggregate parsers require exactly one child expression; `COUNT(*)`
    // counts rows through a non-null constant child.
    None if item.func == AggFunc::Count => (vec![int_literal(1)], SqlType::Unknown),
    None => return Err(Error::Unsupported("aggregate argument is missing")),
  };
  let (wire, ret_ty) = agg_wire(item.func, arg_ty)?;
  Ok((
    tipb::Expr {
      tp: wire as i32,
      val: Vec::new(),
      child_li,
      sig: 0,
      field_type: Some(storage_field_type(ret_ty)),
      rpn_arg_len: 0,
      has_distinct: false,
      order_by_li: Vec::new(),
      agg_func_mode: tipb::AggFunctionMode::Partial1Mode as i32,
    },
    ret_ty,
  ))
}

/// Compiles one ordering item over a row of `row_ty`.
fn compile_dag_order<D: SqlDialect>(
  plan: &PlanIr,
  key: &SortKey,
  col_hint_li: &[ColumnHint],
  param_value_li: &[OwnedDatum],
) -> Result<tipb::ByItem> {
  let expr = compile_dag_expr::<D>(plan, key.expr, col_hint_li, param_value_li)?;
  Ok(order_by(expr, key.dir == SortDir::Desc))
}

/// One partition column slot of a pushed top-N or limit.
fn compile_dag_partition(slot: u32, row_ty: &[SqlType]) -> Result<tipb::ByItem> {
  let kind = row_ty
    .get(slot as usize)
    .copied()
    .ok_or(Error::Invalid("pushed partition slot is out of range"))?;
  Ok(order_by(column_ref(slot, kind), false))
}

impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvClient> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  /// Compiles the splitter output into a TiKV `DagPlan`.
  ///
  /// The splitter owns pushdown legality, so the compiler only lowers the
  /// operator shapes it emitted. A shape the wire protocol cannot express, or
  /// a plan that is not a DAG request, is rejected instead of silently
  /// degrading to a full scan.
  pub fn compile_dag(
    &self,
    pushdown: &PushdownPlan,
    ctx: DagCompileCtx<'_>,
  ) -> Result<CompiledDag> {
    compile_dag_plan::<D>(&self.plan, pushdown, ctx)
  }
}

/// Compiles one splitter output into a TiKV `DagPlan` without a compiler.
///
/// Callers that build the leaf executor before the [`Compiler`] exists use this
/// free function so the splitter remains the only source of pushdown legality.
pub fn compile_dag_plan<D: SqlDialect>(
  plan: &PlanIr,
  pushdown: &PushdownPlan,
  ctx: DagCompileCtx<'_>,
) -> Result<CompiledDag> {
  if pushdown.req_type != REQ_TYPE_DAG {
    return Err(Error::Unsupported("analyze pushdown has no DAG plan"));
  }
  let param_value_li = ctx.param_value_li;
  let table = ctx.table;
  let mut exec_iter = pushdown.exec_li.iter();
  let scan = exec_iter
    .next()
    .ok_or(Error::Invalid("pushed DAG has no scan operator"))?;
  let (mut dag, mut row_ty, mut col_hint_li, mut logical_cnt) =
    compile_dag_scan(plan, pushdown, scan, table)?;
  let mut partial_agg = None;
  for op in exec_iter {
    let next_ty = match op {
      TiKvExec::Selection { pred_li } => {
        let mut condition_li = Vec::with_capacity(pred_li.len());
        for pred in pred_li {
          condition_li.push(compile_dag_expr::<D>(
            plan,
            *pred,
            &col_hint_li,
            param_value_li,
          )?);
        }
        dag = dag.with_selection(condition_li);
        row_ty.clone()
      }
      TiKvExec::Projection { expr_li } => {
        let mut compiled_li = Vec::with_capacity(expr_li.len());
        let mut out_hint_li = Vec::with_capacity(expr_li.len());
        for expr in expr_li {
          compiled_li.push(compile_dag_expr::<D>(
            plan,
            *expr,
            &col_hint_li,
            param_value_li,
          )?);
          out_hint_li.push(match plan.expr_node_li.get(expr.index()) {
            Some(ExprNode::Column(slot)) => col_hint_li
              .get(*slot as usize)
              .copied()
              .unwrap_or_else(|| ColumnHint::new(plan.expr_ty(*expr).sql_type)),
            _ => ColumnHint::new(plan.expr_ty(*expr).sql_type),
          });
        }
        let out_ty = expr_li
          .iter()
          .map(|expr| plan.expr_ty(*expr).sql_type)
          .collect();
        dag = dag.with_projection(compiled_li);
        col_hint_li = out_hint_li;
        logical_cnt = expr_li.len();
        out_ty
      }
      TiKvExec::PartialAgg {
        group_by_li,
        agg_li,
        streamed,
      } => {
        let mut group_compiled_li = Vec::with_capacity(group_by_li.len());
        for expr in group_by_li {
          group_compiled_li.push(compile_dag_expr::<D>(
            plan,
            *expr,
            &col_hint_li,
            param_value_li,
          )?);
        }
        let proj_li = find_partial_agg_project(plan, pushdown.scan_plan_id, agg_li);
        let mut agg_compiled_li = Vec::with_capacity(agg_li.len());
        let mut out_ty = Vec::with_capacity(agg_li.len() + group_by_li.len());
        let mut agg_state_li = Vec::with_capacity(agg_li.len());
        let mut out_hint_li = Vec::with_capacity(agg_li.len() + group_by_li.len());
        for agg_ref in agg_li {
          let item = usize::try_from(*agg_ref)
            .ok()
            .and_then(|index| plan.agg_ref_li.get(index))
            .and_then(|item_ref| plan.agg_item_li.get(*item_ref as usize))
            .ok_or(Error::Invalid(
              "partial aggregate reference is out of range",
            ))?;
          let (compiled_agg, ret_ty) = compile_dag_agg::<D>(
            plan,
            item,
            proj_li.as_deref(),
            &col_hint_li,
            param_value_li,
          )?;
          agg_compiled_li.push(compiled_agg);
          let row_pos = out_ty.len();
          match item.func {
            AggFunc::Count => {
              out_ty.push(SqlType::Uint8);
              out_hint_li.push(ColumnHint::new(SqlType::Uint8));
              agg_state_li.push(PartialStateCol {
                count: row_pos,
                sum: 0,
                variance: None,
              });
            }
            AggFunc::Avg => {
              // `avg` expands to a `(count, sum)` pair on the wire.
              out_ty.push(SqlType::Uint8);
              out_hint_li.push(ColumnHint::new(SqlType::Uint8));
              out_ty.push(ret_ty);
              out_hint_li.push(ColumnHint::new(ret_ty));
              agg_state_li.push(PartialStateCol {
                count: row_pos,
                sum: row_pos.saturating_add(1),
                variance: None,
              });
            }
            _ => {
              out_ty.push(ret_ty);
              out_hint_li.push(ColumnHint::new(ret_ty));
              agg_state_li.push(PartialStateCol {
                count: 0,
                sum: row_pos,
                variance: None,
              });
            }
          }
        }
        let group_start = out_ty.len();
        for expr in group_by_li {
          out_ty.push(plan.expr_ty(*expr).sql_type);
          out_hint_li.push(match plan.expr_node_li.get(expr.index()) {
            Some(ExprNode::Column(slot)) => col_hint_li
              .get(*slot as usize)
              .copied()
              .unwrap_or_else(|| ColumnHint::new(plan.expr_ty(*expr).sql_type)),
            _ => ColumnHint::new(plan.expr_ty(*expr).sql_type),
          });
        }
        let group_col_li = (group_start..out_ty.len()).collect();
        dag = dag.with_aggregation(group_compiled_li, agg_compiled_li, *streamed);
        col_hint_li = out_hint_li;
        // `avg` expands to a `(count, sum)` pair on the wire, so the logical
        // output is narrower than the wire width.
        logical_cnt = group_by_li.len() + agg_li.len();
        partial_agg = Some(PartialAggLayout {
          out_ty: out_ty.clone(),
          agg_state_li,
          group_col_li,
          group_expr_li: group_by_li.clone(),
          streamed: *streamed,
        });
        out_ty
      }
      TiKvExec::TopN {
        k,
        order_by_li,
        partition_by_li,
        ..
      } => {
        let mut compiled_order_li = Vec::with_capacity(order_by_li.len());
        for key in order_by_li {
          compiled_order_li.push(compile_dag_order::<D>(
            plan,
            key,
            &col_hint_li,
            param_value_li,
          )?);
        }
        let mut compiled_partition_li = Vec::with_capacity(partition_by_li.len());
        for slot in partition_by_li {
          compiled_partition_li.push(compile_dag_partition(*slot, &row_ty)?);
        }
        dag = dag.with_top_n(compiled_order_li, *k, compiled_partition_li);
        row_ty.clone()
      }
      TiKvExec::Limit {
        limit,
        partition_by_li,
      } => {
        let mut compiled_partition_li = Vec::with_capacity(partition_by_li.len());
        for slot in partition_by_li {
          compiled_partition_li.push(compile_dag_partition(*slot, &row_ty)?);
        }
        dag = dag.with_limit(*limit, compiled_partition_li);
        row_ty.clone()
      }
      TiKvExec::TableScan { .. } | TiKvExec::IndexScan { .. } | TiKvExec::IndexLookUp { .. } => {
        return Err(Error::Invalid("pushed DAG has more than one scan operator"));
      }
    };
    row_ty = next_ty;
  }
  // The splitter records the offsets over its logical output width. That
  // width differs from the DAG wire width when `avg` expands to `(count,
  // sum)` or a lookup index scan exposes only its key and handle columns
  // before the local table projection, so compare against the logical count
  // instead of `dag.out_col_cnt()`.
  if pushdown.output_offset_li.len() != logical_cnt {
    return Err(Error::Invalid("pushed output offsets do not match the DAG"));
  }
  let paging_size = if CompiledDag::paging_blocked(&dag) {
    0
  } else {
    pushdown.paging_size
  };
  Ok(CompiledDag {
    plan: dag,
    paging_size,
    partial_agg,
  })
}

/// Builds the scan executor, the type of one scan row and the logical number
/// of columns the scan exposes before any local projection.
fn compile_dag_scan(
  plan: &PlanIr,
  pushdown: &PushdownPlan,
  scan: &TiKvExec,
  table: &TableMeta,
) -> Result<CompiledScan> {
  let node = pushdown
    .scan_plan_id
    .and_then(|id| plan.node(id))
    .ok_or(Error::Invalid("pushed scan node is missing"))?;
  match scan {
    TiKvExec::TableScan { desc, .. } => {
      let PlanNode::Scan(scan_node) = node else {
        return Err(Error::Invalid(
          "pushed table scan does not match its plan node",
        ));
      };
      let mut col_li = dag_scan_col_li(plan, scan_node.col_li.clone())?;
      // TiKV derives a batch's row count from its first output column, so a
      // zero-column table scan reports every row as absent. `COUNT(*)` prunes
      // the scan to zero columns; expose the synthetic integer handle when
      // possible so TiKV stays key-only, otherwise keep one physical column.
      if col_li.is_empty()
        && table.scope_id.is_none()
        && table.try_handle_kind()? == HandleKind::IntHandle
      {
        let mut dag = DagPlan::table_scan(table.phys_table_id, vec![synthetic_handle_column()]);
        if *desc {
          dag = dag.with_desc();
        }
        return Ok((
          dag,
          vec![SqlType::Int8],
          vec![ColumnHint::new(SqlType::Int8)],
          scan_node_col_cnt(node),
        ));
      }
      if col_li.is_empty()
        && let Some(fallback) = scan_fallback_col(table)
      {
        col_li.push(fallback);
      }
      let pk_li = pk_col_li(table).unwrap_or(&[]);
      let int_handle_col = (table.scope_id.is_none() && pk_li.len() == 1)
        .then(|| pk_li[0])
        .filter(|cid| {
          table
            .column(*cid)
            .is_some_and(|col| is_int_handle_ty(col.pg_type))
        });
      let mut column_info_li = Vec::with_capacity(col_li.len());
      let mut row_ty = Vec::with_capacity(col_li.len());
      for col in &col_li {
        column_info_li.push(column_info_of(table, *col, int_handle_col == Some(*col))?);
        row_ty.push(column_ty(table, *col)?);
      }
      let mut dag = DagPlan::table_scan(table.phys_table_id, column_info_li);
      if *desc {
        dag = dag.with_desc();
      }
      Ok((
        dag,
        row_ty,
        column_hint_li(table, &col_li)?,
        scan_node_col_cnt(node),
      ))
    }
    TiKvExec::IndexScan {
      desc,
      index_id,
      primary_col_id_li,
      ..
    } => {
      let (dag, row_ty, hint_li) =
        compile_dag_index(table, node, *desc, *index_id, primary_col_id_li)?;
      Ok((dag, row_ty, hint_li, scan_node_col_cnt(node)))
    }
    TiKvExec::IndexLookUp {
      index_id,
      primary_col_id_li,
      ..
    } => {
      let (dag, row_ty, hint_li) =
        compile_dag_index(table, node, false, *index_id, primary_col_id_li)?;
      Ok((dag, row_ty, hint_li, scan_node_col_cnt(node)))
    }
    _ => Err(Error::Invalid("pushed DAG does not start with a scan")),
  }
}

/// Synthetic TiKV column carrying the integer row handle as a key-only value.
fn synthetic_handle_column() -> tipb::ColumnInfo {
  let field = storage_field_type(SqlType::Int8);
  tipb::ColumnInfo {
    column_id: -1,
    tp: field.tp,
    collation: field.collate,
    column_len: field.flen,
    decimal: field.decimal,
    flag: i32::try_from(field.flag).unwrap_or(0),
    elem_li: Vec::new(),
    default_val: Vec::new(),
    pk_handle: true,
    array: false,
  }
}

/// First physical column carried by a zero-column table scan.
///
/// Prefers the table handle column so TiKV can stay key-only for an integer
/// primary key; any live pushable column preserves the row stream for tables
/// without a primary key.
fn scan_fallback_col(table: &TableMeta) -> Option<ColId> {
  let wire_ok = |column: &ColumnMeta| {
    if column.dropped {
      return false;
    }
    let (prec, scale) = if column.pg_type == SqlType::Numeric {
      numeric_bounds(column.typmod).unzip()
    } else {
      (None, None)
    };
    let numeric_finite = !column.has_non_finite_numeric;
    is_tikv_table_scan_wire(column.pg_type, prec, scale, numeric_finite)
      && column.missing_val.as_ref().is_none_or(|datum| {
        encode_tikv_column_default(column.pg_type, prec, scale, numeric_finite, datum).is_some()
      })
  };
  let live_ok = |col_id: ColId| table.column(col_id).is_some_and(wire_ok);
  table
    .constraint_li
    .iter()
    .filter(|constraint| {
      matches!(
        constraint.kind,
        ConstraintKind::PrimaryKey | ConstraintKind::Unique
      )
    })
    .find_map(|constraint| constraint.col_li.first().copied())
    .filter(|col_id| live_ok(*col_id))
    .or_else(|| {
      table
        .column_li
        .iter()
        .find(|column| wire_ok(column))
        .map(|column| column.col_id)
    })
}

/// Builds an index scan over the key columns plus the handle columns.
fn compile_dag_index(
  table: &TableMeta,
  node: &PlanNode,
  desc: bool,
  index_id: IndexId,
  primary_col_id_li: &[ColId],
) -> Result<CompiledIndexScan> {
  if !matches!(node, PlanNode::IndexScan(_) | PlanNode::Scan(_)) {
    return Err(Error::Invalid(
      "pushed index scan does not match its plan node",
    ));
  }
  let index = table
    .index_li
    .iter()
    .find(|index| index.index_id == index_id)
    .ok_or(Error::Invalid("pushed index is missing from the table"))?;
  let (column_info_li, mut row_ty, primary_wire_li) =
    index_scan_col_li(table, &index.key_col_li, primary_col_id_li)?;
  let scoped = table.scope_id.is_some();
  let hint_li = index
    .key_col_li
    .iter()
    .chain(
      primary_col_id_li
        .iter()
        .filter(|col_id| !scoped || **col_id != SCOPE_COL_ID),
    )
    .map(|col_id| {
      table
        .column(*col_id)
        .map_or_else(|| ColumnHint::new(SqlType::Unknown), column_hint)
    })
    .collect();
  let mut dag = DagPlan::index_scan(
    table.phys_table_id,
    i64::try_from(index_id.get())
      .map_err(|_| Error::Invalid("index identifier exceeds the wire width"))?,
    column_info_li,
    index.unique,
    primary_wire_li,
  );
  if desc
    && let ExecNode::IndexScan {
      desc: node_desc, ..
    } = &mut dag.root
  {
    *node_desc = true;
  }
  if scoped {
    let mut proj_li = Vec::with_capacity(row_ty.len().saturating_sub(1));
    for (idx, ty) in row_ty.iter().enumerate().skip(1) {
      let slot =
        u32::try_from(idx).map_err(|_| Error::Invalid("column offset exceeds the wire width"))?;
      proj_li.push(column_ref(slot, *ty));
    }
    row_ty.remove(0);
    dag = dag.with_projection(proj_li);
  }
  Ok((dag, row_ty, hint_li))
}

/// Declared hints of one pushed table scan's projected columns.
fn column_hint_li(table: &TableMeta, col_li: &[ColId]) -> Result<Vec<ColumnHint>> {
  let mut out = Vec::with_capacity(col_li.len());
  for col in col_li {
    let hint = match table.column(*col) {
      Some(meta) => column_hint(meta),
      None => ColumnHint::new(column_ty(table, *col)?),
    };
    out.push(hint);
  }
  Ok(out)
}

/// Resolves the column identifiers of one pushed scan.
fn dag_scan_col_li(plan: &PlanIr, range: Range<u32>) -> Result<Vec<ColId>> {
  let start = range.start as usize;
  let end = range.end as usize;
  plan
    .col_ref_li
    .get(start..end)
    .map(<[ColId]>::to_vec)
    .ok_or(Error::Invalid("pushed scan has no columns"))
}

/// Number of logical output columns one pushed scan node exposes.
///
/// A lookup index scan yields the table columns named by its plan node, which
/// can be wider than the `(key, handle)` wire columns the index DAG returns
/// before the local table projection.
fn scan_node_col_cnt(node: &PlanNode) -> usize {
  match node {
    PlanNode::Scan(scan) => scan.col_li.end.saturating_sub(scan.col_li.start) as usize,
    PlanNode::IndexScan(scan) => scan.col_li.end.saturating_sub(scan.col_li.start) as usize,
    _ => 0,
  }
}
