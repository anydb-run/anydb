use core::ops::Range;

use anydb_base::{ColId, IndexId};
use anydb_catalog::TableMeta;
use anydb_copr::{column_ref, compile_expr_ir, order_by};
use anydb_expr::{ColumnHint, SchemaHint};
use anydb_kv::{DagPlan, ExecNode, REQ_TYPE_DAG, field_type};
use anydb_kv_proto::tipb;
use anydb_plan::{
  AggItem,
  opt::{PushdownPlan, TiKvExec, param_schema_hint},
};
use anydb_sql_ir::SortDir;

use crate::scan::is_int_handle_ty;

/// Compiled scan executor, one-row types and logical output width.
type CompiledScan = (DagPlan, Vec<SqlType>, usize);

/// One compiled coprocessor plan plus the request options the splitter chose.
#[derive(Debug, Clone, PartialEq)]
pub struct CompiledDag {
  /// Executor tree sent to TiKV.
  pub plan: DagPlan,
  /// Effective page size; zero disables paging.
  pub paging_size: u32,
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
}

impl DagCompileCtx<'_> {
  /// Creates a context over one table descriptor.
  #[inline]
  pub const fn new(table: &TableMeta) -> DagCompileCtx<'_> {
    DagCompileCtx { table }
  }
}

/// Column hints describing one operator row.
fn row_hint_li(row_ty: &[SqlType]) -> Vec<ColumnHint> {
  row_ty.iter().copied().map(ColumnHint::new).collect()
}

/// Compiles one bound expression against a row of `row_ty`.
fn compile_dag_expr<D: SqlDialect>(
  plan: &PlanIr,
  expr: ExprId,
  row_ty: &[SqlType],
) -> Result<tipb::Expr> {
  let col_hint_li = row_hint_li(row_ty);
  // The splitter proved this expression pushable with the same bound
  // parameter values, so the compiler must inline exactly those bytes.
  let (param_hint_li, param_value_li) = param_schema_hint(&plan.slot_li, &plan.param_li);
  let schema = SchemaHint::with_param_value(&col_hint_li, &param_hint_li, &param_value_li);
  compile_expr_ir(&plan.expr_ir(), expr, &schema, dialect_policy::<D>()).map_err(Error::Kv)
}

/// Aggregate wire type and declared result type of one pushed aggregate.
fn agg_wire(func: AggFunc, arg_ty: SqlType) -> Result<(tipb::ExprType, SqlType)> {
  let pair = match func {
    AggFunc::Count => (tipb::ExprType::Count, SqlType::Int8),
    // TiKV widens both `sum` and `avg` to a double precision partial state;
    // an integer sum is carried as a double rather than its narrow width.
    AggFunc::Sum => (tipb::ExprType::Sum, SqlType::Float8),
    AggFunc::Avg => (tipb::ExprType::Avg, SqlType::Float8),
    AggFunc::Min => (tipb::ExprType::Min, arg_ty),
    AggFunc::Max => (tipb::ExprType::Max, arg_ty),
    AggFunc::BitAnd => (tipb::ExprType::AggBitAnd, arg_ty),
    AggFunc::BitOr => (tipb::ExprType::AggBitOr, arg_ty),
    AggFunc::BoolAnd | AggFunc::BoolOr | AggFunc::Every => {
      return Err(Error::Unsupported("aggregate is not partially pushable"));
    }
    _ => return Err(Error::Unsupported("aggregate is not pushable")),
  };
  Ok(pair)
}

/// Compiles one pushed aggregate item.
fn compile_dag_agg<D: SqlDialect>(
  plan: &PlanIr,
  item: &AggItem,
  row_ty: &[SqlType],
) -> Result<tipb::Expr> {
  if item.filter.is_some() || item.distinct {
    return Err(Error::Unsupported(
      "filtered or distinct aggregate is not partially pushable",
    ));
  }
  let arg_ty = item
    .arg
    .map_or(SqlType::Unknown, |arg| plan.expr_ty(arg).sql_type);
  let (wire, ret_ty) = agg_wire(item.func, arg_ty)?;
  let child_li = match item.arg {
    Some(arg) => vec![compile_dag_expr::<D>(plan, arg, row_ty)?],
    None if item.func == AggFunc::Count => Vec::new(),
    None => return Err(Error::Unsupported("aggregate argument is missing")),
  };
  Ok(tipb::Expr {
    tp: wire as i32,
    val: Vec::new(),
    child_li,
    sig: 0,
    field_type: Some(field_type(ret_ty)),
    rpn_arg_len: 0,
    has_distinct: false,
    order_by_li: Vec::new(),
    agg_func_mode: tipb::AggFunctionMode::Partial1Mode as i32,
  })
}

/// Compiles one ordering item over a row of `row_ty`.
fn compile_dag_order<D: SqlDialect>(
  plan: &PlanIr,
  key: &SortKey,
  row_ty: &[SqlType],
) -> Result<tipb::ByItem> {
  let expr = compile_dag_expr::<D>(plan, key.expr, row_ty)?;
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
  L: LeafBuilder<B> + 'static,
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
  let table = ctx.table;
  let mut exec_iter = pushdown.exec_li.iter();
  let scan = exec_iter
    .next()
    .ok_or(Error::Invalid("pushed DAG has no scan operator"))?;
  let (mut dag, mut row_ty, mut logical_cnt) = compile_dag_scan(plan, pushdown, scan, table)?;
  for op in exec_iter {
    let next_ty = match op {
      TiKvExec::Selection { pred_li } => {
        let mut condition_li = Vec::with_capacity(pred_li.len());
        for pred in pred_li {
          condition_li.push(compile_dag_expr::<D>(plan, *pred, &row_ty)?);
        }
        dag = dag.with_selection(condition_li);
        row_ty.clone()
      }
      TiKvExec::Projection { expr_li } => {
        let mut compiled_li = Vec::with_capacity(expr_li.len());
        for expr in expr_li {
          compiled_li.push(compile_dag_expr::<D>(plan, *expr, &row_ty)?);
        }
        let out_ty = expr_li
          .iter()
          .map(|expr| plan.expr_ty(*expr).sql_type)
          .collect();
        dag = dag.with_projection(compiled_li);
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
          group_compiled_li.push(compile_dag_expr::<D>(plan, *expr, &row_ty)?);
        }
        let mut agg_compiled_li = Vec::with_capacity(agg_li.len());
        let mut out_ty = Vec::with_capacity(agg_li.len() + group_by_li.len());
        for agg_ref in agg_li {
          let item = usize::try_from(*agg_ref)
            .ok()
            .and_then(|index| plan.agg_ref_li.get(index))
            .and_then(|item_ref| plan.agg_item_li.get(*item_ref as usize))
            .ok_or(Error::Invalid(
              "partial aggregate reference is out of range",
            ))?;
          agg_compiled_li.push(compile_dag_agg::<D>(plan, item, &row_ty)?);
          let (_, ret_ty) = agg_wire(
            item.func,
            item
              .arg
              .map_or(SqlType::Unknown, |arg| plan.expr_ty(arg).sql_type),
          )?;
          if item.func == AggFunc::Avg {
            // `avg` expands to a `(count, sum)` pair on the wire.
            out_ty.push(SqlType::Uint8);
            out_ty.push(ret_ty);
          } else {
            out_ty.push(ret_ty);
          }
        }
        for expr in group_by_li {
          out_ty.push(plan.expr_ty(*expr).sql_type);
        }
        dag = dag.with_aggregation(group_compiled_li, agg_compiled_li, *streamed);
        // `avg` expands to a `(count, sum)` pair on the wire, so the logical
        // output is narrower than the wire width.
        logical_cnt = group_by_li.len() + agg_li.len();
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
          compiled_order_li.push(compile_dag_order::<D>(plan, key, &row_ty)?);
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
      if *desc {
        return Err(Error::Unsupported("descending table scan has no DAG shape"));
      }
      let PlanNode::Scan(scan_node) = node else {
        return Err(Error::Invalid(
          "pushed table scan does not match its plan node",
        ));
      };
      let col_li = dag_scan_col_li(plan, scan_node.col_li.clone())?;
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
      Ok((
        DagPlan::table_scan(table.phys_table_id, column_info_li),
        row_ty,
        scan_node_col_cnt(node),
      ))
    }
    TiKvExec::IndexScan {
      desc,
      index_id,
      primary_col_id_li,
      ..
    } => {
      let (dag, row_ty) = compile_dag_index(table, node, *desc, *index_id, primary_col_id_li)?;
      Ok((dag, row_ty, scan_node_col_cnt(node)))
    }
    TiKvExec::IndexLookUp {
      index_id,
      primary_col_id_li,
      ..
    } => {
      let (dag, row_ty) = compile_dag_index(table, node, false, *index_id, primary_col_id_li)?;
      Ok((dag, row_ty, scan_node_col_cnt(node)))
    }
    _ => Err(Error::Invalid("pushed DAG does not start with a scan")),
  }
}

/// Builds an index scan over the key columns plus the handle columns.
fn compile_dag_index(
  table: &TableMeta,
  node: &PlanNode,
  desc: bool,
  index_id: IndexId,
  primary_col_id_li: &[ColId],
) -> Result<(DagPlan, Vec<SqlType>)> {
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
  let (column_info_li, row_ty, primary_wire_li) =
    index_scan_col_li(table, &index.key_col_li, primary_col_id_li)?;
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
  Ok((dag, row_ty))
}

/// Resolves the column identifiers of one pushed scan.
fn dag_scan_col_li(plan: &PlanIr, range: Range<u32>) -> Result<Vec<ColId>> {
  let start = range.start as usize;
  let end = range.end as usize;
  plan
    .col_ref_li
    .get(start..end)
    .filter(|col_li| !col_li.is_empty())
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
