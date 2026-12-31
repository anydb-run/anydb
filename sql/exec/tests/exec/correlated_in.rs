//! r7d16: single-pass hash decorrelation for correlated and column-LHS `IN` / `ROW IN`.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_base::{ColId, OwnedDatum, SqlDecimal, TableId, TierPolicy};
use anydb_exec::{
  ChunkRowsExec, DataRow, Error as ExecError, ExecContext, LeafBuilder, PhysExec,
  Result as ExecResult, RowChunkSource, ScanExec, compile_rc,
};
use anydb_expr::{BinaryOp, ExprNode};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  ExprTy, OuterRef, OutputCol, PlanId, PlanIr, PlanNode, PlanRef, ProjectItem, ScanNode, Slot,
  SubqueryKind, SubqueryRef,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use bigdecimal::BigDecimal;

type TestResult = Result<(), Box<dyn error::Error>>;

const OUTER_TABLE_ID: u64 = 101;
const INNER_TABLE_ID: u64 = 102;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn int4(value: i32) -> OwnedDatum {
  OwnedDatum::Int4(value)
}

fn decimal(text: &str) -> OwnedDatum {
  OwnedDatum::Numeric(SqlDecimal::finite(
    text.parse::<BigDecimal>().expect("valid decimal"),
  ))
}

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

/// Chunked scan source that counts how many full scans were initiated.
struct CountingRowSource {
  batches: Vec<Vec<DataRow>>,
  cursor: usize,
  scan_cnt: Rc<Cell<usize>>,
}

impl CountingRowSource {
  fn new(rows: Vec<DataRow>, batch_size: usize, scan_cnt: Rc<Cell<usize>>) -> Self {
    let batches = if rows.is_empty() {
      Vec::new()
    } else {
      rows
        .chunks(batch_size.max(1))
        .map(<[DataRow]>::to_vec)
        .collect()
    };
    Self {
      batches,
      cursor: 0,
      scan_cnt,
    }
  }
}

impl RowChunkSource for CountingRowSource {
  fn next_chunk(&mut self) -> ExecResult<Option<Vec<DataRow>>> {
    if self.cursor == 0 {
      self.scan_cnt.set(self.scan_cnt.get().saturating_add(1));
    }
    let Some(batch) = self.batches.get(self.cursor).cloned() else {
      return Ok(None);
    };
    self.cursor = self.cursor.saturating_add(1);
    Ok(Some(batch))
  }

  fn reset(&mut self) {
    self.cursor = 0;
  }
}

struct TableSpec {
  schema: Vec<SqlType>,
  rows: Vec<DataRow>,
  batch_size: usize,
  scan_cnt: Rc<Cell<usize>>,
}

struct TestLeaf {
  outer: TableSpec,
  inner: TableSpec,
}

impl LeafBuilder<ScopedMemKvStore> for TestLeaf {
  fn build_leaf(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
  ) -> ExecResult<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    let Some(PlanNode::Scan(scan)) = plan.node(id) else {
      return Ok(None);
    };
    let spec = if scan.table_id.get() == OUTER_TABLE_ID {
      &self.outer
    } else if scan.table_id.get() == INNER_TABLE_ID {
      &self.inner
    } else {
      return Ok(None);
    };
    let chunk_exec = ChunkRowsExec::new(
      spec.schema.clone(),
      Box::new(CountingRowSource::new(
        spec.rows.clone(),
        spec.batch_size,
        Rc::clone(&spec.scan_cnt),
      )),
    );
    Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
      chunk_exec,
    ))))))
  }
}

fn push_scan(plan: &mut PlanIr, table_id: u64, col_cnt: usize) -> ExecResult<PlanId> {
  let start = u32::try_from(plan.col_ref_li.len()).map_err(|_| ExecError::Invalid("overflow"))?;
  for idx in 1..=col_cnt {
    plan
      .col_ref_li
      .push(ColId::new(u32::try_from(idx).unwrap_or(1)));
  }
  let end = u32::try_from(plan.col_ref_li.len()).map_err(|_| ExecError::Invalid("overflow"))?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 0,
    col_li: start..end,
    key_slot: None,
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

type CompiledInPlan = (PhysExec<ScopedMemKvStore>, Rc<Cell<usize>>, Rc<Cell<usize>>);

struct InFilterSpec<'a> {
  outer_schema: Vec<SqlType>,
  outer_rows: Vec<DataRow>,
  inner_schema: Vec<SqlType>,
  inner_rows: Vec<DataRow>,
  left_col_li: &'a [usize],
  correlated: bool,
  negated: bool,
  distinct_inner: bool,
  batch_size: usize,
}

/// Builds a compiled `SELECT * FROM outer WHERE <left_cols> [NOT] IN (SELECT <val_cols> FROM inner [WHERE inner.k = outer.k])`.
/// When `correlated` is `true`, inner col 0 is matched against outer col 0 (`inner.k = outer.k`)
/// and inner value cols are `1..=left_cols.len()`.
/// When `correlated` is `false`, inner value cols are `0..left_cols.len()`.
fn compile_in_filter_plan(spec: InFilterSpec<'_>) -> Result<CompiledInPlan, Box<dyn error::Error>> {
  let InFilterSpec {
    outer_schema,
    outer_rows,
    inner_schema,
    inner_rows,
    left_col_li,
    correlated,
    negated,
    distinct_inner,
    batch_size,
  } = spec;
  let mut plan = PlanIr::default();
  let outer_scan = push_scan(&mut plan, OUTER_TABLE_ID, outer_schema.len())?;
  let inner_scan = push_scan(&mut plan, INNER_TABLE_ID, inner_schema.len())?;

  let inner_root = if correlated {
    let inner_k = plan.push_expr(ExprNode::Column(0), ty(inner_schema[0]))?;
    let outer_slot = plan.push_slot(Slot::OuterRef(OuterRef {
      depth: 1,
      col_slot: 0,
    }))?;
    let outer_k = plan.push_expr(ExprNode::Param(outer_slot), ty(outer_schema[0]))?;
    let corr_eq = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: inner_k,
        right: outer_k,
      },
      ty(SqlType::Bool),
    )?;
    let filter_id = plan.push_node(PlanNode::Filter {
      input: inner_scan,
      pred: corr_eq,
    })?;
    let p_start = u32::try_from(plan.project_item_li.len())?;
    for idx in 0..left_col_li.len() {
      let col_slot = idx + 1;
      let expr = plan.push_expr(
        ExprNode::Column(u32::try_from(col_slot)?),
        ty(inner_schema[col_slot]),
      )?;
      plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
    }
    let p_end = u32::try_from(plan.project_item_li.len())?;
    let proj_id = plan.push_node(PlanNode::Project {
      input: filter_id,
      item_li: p_start..p_end,
    })?;
    if distinct_inner {
      plan.push_node(PlanNode::Distinct {
        input: proj_id,
        on_li: 0..0,
      })?
    } else {
      proj_id
    }
  } else {
    let p_start = u32::try_from(plan.project_item_li.len())?;
    for (idx, &col_ty) in inner_schema.iter().enumerate().take(left_col_li.len()) {
      let expr = plan.push_expr(ExprNode::Column(u32::try_from(idx)?), ty(col_ty))?;
      plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
    }
    let p_end = u32::try_from(plan.project_item_li.len())?;
    plan.push_node(PlanNode::Project {
      input: inner_scan,
      item_li: p_start..p_end,
    })?
  };

  let l_start = u32::try_from(plan.expr_arg_li.len())?;
  for &col in left_col_li {
    let expr = plan.push_expr(ExprNode::Column(u32::try_from(col)?), ty(outer_schema[col]))?;
    plan.push_expr_arg(expr)?;
  }
  let l_end = u32::try_from(plan.expr_arg_li.len())?;

  let kind = if left_col_li.len() == 1 {
    SubqueryKind::In
  } else {
    SubqueryKind::RowIn
  };
  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: inner_root,
    kind,
    left_li: l_start..l_end,
    elem_ty: SqlType::Unknown,
  }))?;
  let sub_expr = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Bool))?;
  let pred_expr = if negated {
    plan.push_expr(ExprNode::Not(sub_expr), ty(SqlType::Bool))?
  } else {
    sub_expr
  };
  let root = plan.push_node(PlanNode::Filter {
    input: outer_scan,
    pred: pred_expr,
  })?;
  plan.root = root;
  plan.output_li = outer_schema
    .iter()
    .map(|&sql_type| OutputCol {
      name_id: 0,
      sql_type,
      type_mod: -1,
      elem_type: None,
      enum_type_oid: None,
      nullable: true,
      hidden: false,
    })
    .collect();

  let outer_scan_cnt = Rc::new(Cell::new(0));
  let inner_scan_cnt = Rc::new(Cell::new(0));
  let leaf = Rc::new(RefCell::new(TestLeaf {
    outer: TableSpec {
      schema: outer_schema,
      rows: outer_rows,
      batch_size,
      scan_cnt: Rc::clone(&outer_scan_cnt),
    },
    inner: TableSpec {
      schema: inner_schema,
      rows: inner_rows,
      batch_size,
      scan_cnt: Rc::clone(&inner_scan_cnt),
    },
  }));
  let exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
  Ok((exec, outer_scan_cnt, inner_scan_cnt))
}

async fn drain_exec(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut ExecContext<PgDialect, NoSysView, ScopedMemKvStore>,
) -> ExecResult<Vec<DataRow>> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

#[path = "correlated_in/in_case.rs"]
mod in_case;

#[path = "correlated_in/exists_case.rs"]
mod exists_case;
