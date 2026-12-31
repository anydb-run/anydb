//! r7d20: single-pass hash decorrelation for correlated `ANY` / `ALL` and
//! correlated scalar aggregate subqueries with full SQL 3VL semantics.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_base::{ColId, OwnedDatum, TableId, TierPolicy, TimeoutBudget};
use anydb_exec::{
  ChunkRowsExec, DataRow, Error as ExecError, ExecContext, LeafBuilder, PhysExec,
  Result as ExecResult, RowChunkSource, ScanExec, compile_rc,
};
use anydb_expr::{BinaryOp, ExprNode, FuncId};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  ExprTy, OuterRef, OutputCol, PlanId, PlanIr, PlanNode, PlanRef, ProjectItem, ScanNode, Slot,
  SubqueryKind, SubqueryRef,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

const OUTER_TABLE_ID: u64 = 201;
const INNER_TABLE_ID: u64 = 202;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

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

async fn drain_exec(exec: &mut PhysExec<ScopedMemKvStore>) -> ExecResult<Vec<DataRow>> {
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

struct QuantifiedPlanSpec {
  outer_schema: Vec<SqlType>,
  outer_rows: Vec<DataRow>,
  inner_schema: Vec<SqlType>,
  inner_rows: Vec<DataRow>,
  op_code: i32,
  all: bool,
  correlated: bool,
  project_verdict: bool,
}

type CompiledPlanResult =
  Result<(PhysExec<ScopedMemKvStore>, Rc<Cell<usize>>), Box<dyn error::Error>>;

/// Compiles `SELECT outer.id [, verdict] FROM outer [WHERE outer.x <op> ANY/ALL (SELECT inner.y FROM inner [WHERE inner.k = outer.k])]`.
/// Outer columns: `(id, k, x)`. Inner columns: `(k, y)` when correlated, `(y)` when uncorrelated.
fn compile_quantified_plan(spec: QuantifiedPlanSpec) -> CompiledPlanResult {
  let mut plan = PlanIr::default();
  let outer_scan = push_scan(&mut plan, OUTER_TABLE_ID, spec.outer_schema.len())?;
  let inner_scan = push_scan(&mut plan, INNER_TABLE_ID, spec.inner_schema.len())?;

  let inner_root = if spec.correlated {
    let inner_k = plan.push_expr(ExprNode::Column(0), ty(spec.inner_schema[0]))?;
    let outer_slot = plan.push_slot(Slot::OuterRef(OuterRef {
      depth: 1,
      col_slot: 1,
    }))?;
    let outer_k = plan.push_expr(ExprNode::Param(outer_slot), ty(spec.outer_schema[1]))?;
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
    let val_expr = plan.push_expr(ExprNode::Column(1), ty(spec.inner_schema[1]))?;
    let p_start = u32::try_from(plan.project_item_li.len())?;
    plan.project_item_li.push(ProjectItem {
      expr: val_expr,
      name_id: 0,
    });
    let p_end = u32::try_from(plan.project_item_li.len())?;
    plan.push_node(PlanNode::Project {
      input: filter_id,
      item_li: p_start..p_end,
    })?
  } else {
    inner_scan
  };

  let elem_ty = if spec.correlated {
    spec.inner_schema[1]
  } else {
    spec.inner_schema[0]
  };
  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: inner_root,
    kind: SubqueryKind::Array,
    left_li: 0..0,
    elem_ty,
  }))?;
  let left_expr = plan.push_expr(ExprNode::Column(2), ty(spec.outer_schema[2]))?;
  let arr_expr = plan.push_expr(ExprNode::Param(sub_slot), ty(elem_ty.array_of()))?;
  let code_expr = plan.push_expr(
    ExprNode::Int4(spec.op_code),
    ExprTy {
      sql_type: SqlType::Int4,
      nullable: false,
    },
  )?;
  let a_start = u32::try_from(plan.expr_arg_li.len())?;
  plan.expr_arg_li.extend([left_expr, arr_expr, code_expr]);
  let a_end = u32::try_from(plan.expr_arg_li.len())?;
  let func_id = if spec.all {
    FuncId::ArrayAllOp
  } else {
    FuncId::ArrayAnyOp
  };
  let q_expr = plan.push_expr(
    ExprNode::FuncCall {
      id: func_id,
      arg_li: a_start..a_end,
    },
    ty(SqlType::Bool),
  )?;

  if spec.project_verdict {
    let id_col = plan.push_expr(ExprNode::Column(0), ty(spec.outer_schema[0]))?;
    let p_start = u32::try_from(plan.project_item_li.len())?;
    plan.project_item_li.push(ProjectItem {
      expr: id_col,
      name_id: 0,
    });
    plan.project_item_li.push(ProjectItem {
      expr: q_expr,
      name_id: 0,
    });
    let p_end = u32::try_from(plan.project_item_li.len())?;
    plan.root = plan.push_node(PlanNode::Project {
      input: outer_scan,
      item_li: p_start..p_end,
    })?;
    plan.output_li = vec![
      OutputCol {
        name_id: 0,
        sql_type: spec.outer_schema[0],
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: true,
        hidden: false,
      },
      OutputCol {
        name_id: 0,
        sql_type: SqlType::Bool,
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: true,
        hidden: false,
      },
    ];
  } else {
    plan.root = plan.push_node(PlanNode::Filter {
      input: outer_scan,
      pred: q_expr,
    })?;
    plan.output_li = spec
      .outer_schema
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
  }

  let outer_scan_cnt = Rc::new(Cell::new(0));
  let inner_scan_cnt = Rc::new(Cell::new(0));
  let leaf = Rc::new(RefCell::new(TestLeaf {
    outer: TableSpec {
      schema: spec.outer_schema,
      rows: spec.outer_rows,
      batch_size: 2,
      scan_cnt: outer_scan_cnt,
    },
    inner: TableSpec {
      schema: spec.inner_schema,
      rows: spec.inner_rows,
      batch_size: 2,
      scan_cnt: Rc::clone(&inner_scan_cnt),
    },
  }));
  let exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
  Ok((exec, inner_scan_cnt))
}

#[test]
fn correlated_quantified_any_all_scans_inner_once_with_3vl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Outer rows: (id, k, x)
    // Group k=1: inner y in {10, 20}
    // Group k=2: inner y in {10, NULL}
    // Group k=3: inner y in {NULL}
    // Group k=4: empty inner group
    // k=NULL: empty group via NULL correlation key
    let outer_rows = vec![
      vec![int(1), int(1), int(15)],
      vec![int(2), int(1), int(5)],
      vec![int(3), int(1), OwnedDatum::Null],
      vec![int(4), int(2), int(15)],
      vec![int(5), int(2), int(5)],
      vec![int(6), int(3), int(15)],
      vec![int(7), int(4), int(15)],
      vec![int(8), int(4), OwnedDatum::Null],
      vec![int(9), OwnedDatum::Null, int(15)],
    ];
    let inner_rows = vec![
      vec![int(1), int(10)],
      vec![int(1), int(20)],
      vec![int(2), int(10)],
      vec![int(2), OwnedDatum::Null],
      vec![int(3), OwnedDatum::Null],
    ];

    // Test `x > ANY (SELECT y ...)` (`op_code = 4, all = false`) in SELECT list.
    let (mut exec, inner_cnt) = compile_quantified_plan(QuantifiedPlanSpec {
      outer_schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      outer_rows: outer_rows.clone(),
      inner_schema: vec![SqlType::Int8, SqlType::Int8],
      inner_rows: inner_rows.clone(),
      op_code: 4,
      all: false,
      correlated: true,
      project_verdict: true,
    })?;
    let rows = drain_exec(&mut exec).await?;
    assert_eq!(inner_cnt.get(), 1, "x > ANY must scan inner once");
    assert_eq!(
      rows,
      vec![
        vec![int(1), OwnedDatum::Bool(true)], // 15 > ANY {10, 20} => true
        vec![int(2), OwnedDatum::Bool(false)], // 5 > ANY {10, 20} => false
        vec![int(3), OwnedDatum::Null],       // NULL > ANY {10, 20} => NULL
        vec![int(4), OwnedDatum::Bool(true)], // 15 > ANY {10, NULL} => true
        vec![int(5), OwnedDatum::Null],       // 5 > ANY {10, NULL} => NULL
        vec![int(6), OwnedDatum::Null],       // 15 > ANY {NULL} => NULL
        vec![int(7), OwnedDatum::Bool(false)], // 15 > ANY {} => false
        vec![int(8), OwnedDatum::Bool(false)], // NULL > ANY {} => false
        vec![int(9), OwnedDatum::Bool(false)], // k=NULL -> empty {} => false
      ]
    );

    // Reset & re-execute gives identical output.
    exec.reset()?;
    let rows2 = drain_exec(&mut exec).await?;
    assert_eq!(rows2, rows);
    assert_eq!(inner_cnt.get(), 2);

    // Test `x <= ALL (SELECT y ...)` (`op_code = 3, all = true`) in SELECT list.
    let (mut exec_all, inner_cnt_all) = compile_quantified_plan(QuantifiedPlanSpec {
      outer_schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      outer_rows: outer_rows.clone(),
      inner_schema: vec![SqlType::Int8, SqlType::Int8],
      inner_rows: inner_rows.clone(),
      op_code: 3,
      all: true,
      correlated: true,
      project_verdict: true,
    })?;
    let rows_all = drain_exec(&mut exec_all).await?;
    assert_eq!(inner_cnt_all.get(), 1, "x <= ALL must scan inner once");
    assert_eq!(
      rows_all,
      vec![
        vec![int(1), OwnedDatum::Bool(false)], // 15 <= ALL {10, 20} => false
        vec![int(2), OwnedDatum::Bool(true)],  // 5 <= ALL {10, 20} => true
        vec![int(3), OwnedDatum::Null],        // NULL <= ALL {10, 20} => NULL
        vec![int(4), OwnedDatum::Bool(false)], // 15 <= ALL {10, NULL} => false
        vec![int(5), OwnedDatum::Null],        // 5 <= ALL {10, NULL} => NULL
        vec![int(6), OwnedDatum::Null],        // 15 <= ALL {NULL} => NULL
        vec![int(7), OwnedDatum::Bool(true)],  // 15 <= ALL {} => true
        vec![int(8), OwnedDatum::Bool(true)],  // NULL <= ALL {} => true
        vec![int(9), OwnedDatum::Bool(true)],  // k=NULL -> empty {} => true
      ]
    );

    // Test `x = ANY (...)` (`op_code = 0, all = false`) and `x <> ALL (...)` (`op_code = 1, all = true`).
    let (mut exec_eq_any, eq_cnt) = compile_quantified_plan(QuantifiedPlanSpec {
      outer_schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      outer_rows: vec![
        vec![int(1), int(1), int(10)],
        vec![int(2), int(2), int(99)],
        vec![int(3), int(4), int(10)],
      ],
      inner_schema: vec![SqlType::Int8, SqlType::Int8],
      inner_rows: inner_rows.clone(),
      op_code: 0,
      all: false,
      correlated: true,
      project_verdict: true,
    })?;
    let rows_eq_any = drain_exec(&mut exec_eq_any).await?;
    assert_eq!(eq_cnt.get(), 1);
    assert_eq!(
      rows_eq_any,
      vec![
        vec![int(1), OwnedDatum::Bool(true)],
        vec![int(2), OwnedDatum::Null],
        vec![int(3), OwnedDatum::Bool(false)],
      ]
    );

    let (mut exec_ne_all, ne_all_cnt) = compile_quantified_plan(QuantifiedPlanSpec {
      outer_schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      outer_rows: vec![
        vec![int(1), int(1), int(10)],
        vec![int(2), int(1), int(99)],
        vec![int(3), int(2), int(99)],
        vec![int(4), int(4), int(10)],
      ],
      inner_schema: vec![SqlType::Int8, SqlType::Int8],
      inner_rows: inner_rows.clone(),
      op_code: 1,
      all: true,
      correlated: true,
      project_verdict: true,
    })?;
    let rows_ne_all = drain_exec(&mut exec_ne_all).await?;
    assert_eq!(ne_all_cnt.get(), 1);
    assert_eq!(
      rows_ne_all,
      vec![
        vec![int(1), OwnedDatum::Bool(false)],
        vec![int(2), OwnedDatum::Bool(true)],
        vec![int(3), OwnedDatum::Null],
        vec![int(4), OwnedDatum::Bool(true)],
      ]
    );

    // Test `x = ALL (...)` (`op_code = 0, all = true`) and `x <> ANY (...)` (`op_code = 1, all = false`).
    let single_inner = vec![
      vec![int(1), int(10)],
      vec![int(1), int(10)],
      vec![int(2), int(10)],
      vec![int(2), int(20)],
      vec![int(3), int(10)],
      vec![int(3), OwnedDatum::Null],
    ];
    let (mut exec_eq_all, eq_all_cnt) = compile_quantified_plan(QuantifiedPlanSpec {
      outer_schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      outer_rows: vec![
        vec![int(1), int(1), int(10)],
        vec![int(2), int(1), int(99)],
        vec![int(3), int(2), int(10)],
        vec![int(4), int(3), int(10)],
        vec![int(5), int(3), int(99)],
        vec![int(6), int(4), int(10)],
      ],
      inner_schema: vec![SqlType::Int8, SqlType::Int8],
      inner_rows: single_inner.clone(),
      op_code: 0,
      all: true,
      correlated: true,
      project_verdict: true,
    })?;
    let rows_eq_all = drain_exec(&mut exec_eq_all).await?;
    assert_eq!(eq_all_cnt.get(), 1);
    assert_eq!(
      rows_eq_all,
      vec![
        vec![int(1), OwnedDatum::Bool(true)],  // 10 = ALL {10, 10}
        vec![int(2), OwnedDatum::Bool(false)], // 99 = ALL {10, 10}
        vec![int(3), OwnedDatum::Bool(false)], // 10 = ALL {10, 20}
        vec![int(4), OwnedDatum::Null],        // 10 = ALL {10, NULL}
        vec![int(5), OwnedDatum::Bool(false)], // 99 = ALL {10, NULL}
        vec![int(6), OwnedDatum::Bool(true)],  // 10 = ALL {}
      ]
    );

    let (mut exec_ne_any, ne_any_cnt) = compile_quantified_plan(QuantifiedPlanSpec {
      outer_schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      outer_rows: vec![
        vec![int(1), int(1), int(10)],
        vec![int(2), int(2), int(10)],
        vec![int(3), int(3), int(10)],
        vec![int(4), int(4), int(10)],
      ],
      inner_schema: vec![SqlType::Int8, SqlType::Int8],
      inner_rows: single_inner,
      op_code: 1,
      all: false,
      correlated: true,
      project_verdict: true,
    })?;
    let rows_ne_any = drain_exec(&mut exec_ne_any).await?;
    assert_eq!(ne_any_cnt.get(), 1);
    assert_eq!(
      rows_ne_any,
      vec![
        vec![int(1), OwnedDatum::Bool(false)], // 10 <> ANY {10, 10}
        vec![int(2), OwnedDatum::Bool(true)],  // 10 <> ANY {10, 20}
        vec![int(3), OwnedDatum::Null],        // 10 <> ANY {10, NULL}
        vec![int(4), OwnedDatum::Bool(false)], // 10 <> ANY {}
      ]
    );

    // Test uncorrelated `LIKE ANY` (`op_code = 6, all = false`) in WHERE with column LHS.
    let (mut exec_like, like_cnt) = compile_quantified_plan(QuantifiedPlanSpec {
      outer_schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Text],
      outer_rows: vec![
        vec![int(1), int(1), text("apple")],
        vec![int(2), int(1), text("banana")],
        vec![int(3), int(1), OwnedDatum::Null],
      ],
      inner_schema: vec![SqlType::Text],
      inner_rows: vec![vec![text("app%")], vec![text("cherry%")]],
      op_code: 6,
      all: false,
      correlated: false,
      project_verdict: false,
    })?;
    let rows_like = drain_exec(&mut exec_like).await?;
    assert_eq!(like_cnt.get(), 1);
    assert_eq!(rows_like.len(), 1);
    assert_eq!(rows_like[0][0], int(1));
    Ok(())
  }))
}

#[path = "r7d20_decorrelate/scalar_agg.rs"]
mod scalar_agg;

#[path = "r7d20_decorrelate/scalar_agg_overflow.rs"]
mod scalar_agg_overflow;
