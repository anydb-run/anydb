//! r7d20: single-pass hash decorrelation for correlated `ANY` / `ALL` and
//! correlated scalar aggregate subqueries with full SQL 3VL semantics.

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_base::{ColId, OwnedDatum, SqlDecimal, SqlType, TableId, TierPolicy, TimeoutBudget};
use anydb_exec::{
  ChunkRowsExec, DataRow, Error as ExecError, ExecContext, LeafBuilder, PhysExec,
  Result as ExecResult, RowChunkSource, ScanExec, compile_rc,
};
use anydb_expr::{BinaryOp, ExprNode, FuncId};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, OuterRef, OutputCol, PlanId, PlanIr, PlanNode, PlanRef,
  ProjectItem, ScanNode, Slot, SubqueryKind, SubqueryRef,
};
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

impl LeafBuilder for TestLeaf {
  fn build_leaf(&mut self, plan: &PlanRef<'_>, id: PlanId) -> ExecResult<Option<Box<PhysExec>>> {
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
    scope_id: None,
    col_li: start..end,
    key_slot: None,
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

async fn drain_exec(exec: &mut PhysExec) -> ExecResult<Vec<DataRow>> {
  let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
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

type CompiledPlanResult = Result<(PhysExec, Rc<Cell<usize>>), Box<dyn error::Error>>;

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
  let exec = compile_rc::<PgDialect, NoSysView, _>(Rc::new(plan), leaf)?;
  Ok((exec, inner_scan_cnt))
}

#[test]
fn correlated_quantified_any_all_scans_inner_once_with_3vl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })
}

#[test]
fn correlated_scalar_agg_handles_count_sum_having_group_by_and_outer_proj() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let outer_rows = vec![
      vec![int(1), int(10), int(100)], // k=10: 2 inner rows (y=5, 15)
      vec![int(2), int(20), int(200)], // k=20: 1 inner row (y=NULL)
      vec![int(3), int(30), int(300)], // k=30: 0 inner rows
      vec![int(4), OwnedDatum::Null, int(400)], // k=NULL: 0 matching rows
    ];
    let inner_rows = vec![
      vec![int(10), int(5)],
      vec![int(10), int(15)],
      vec![int(20), OwnedDatum::Null],
    ];

    // 1. `SELECT o.id, (SELECT COUNT(*) ...), (SELECT SUM(y) ...) FROM outer o`
    //    Empty group: COUNT(*)=0, SUM(y)=NULL.
    let mut plan = PlanIr::default();
    let o_scan = push_scan(&mut plan, OUTER_TABLE_ID, 3)?;

    let make_agg_sub = |plan: &mut PlanIr,
                        func: AggFunc,
                        arg_col: Option<u32>,
                        having_ne_two: bool,
                        group_by_k: bool,
                        add_outer_bias: bool|
     -> Result<anydb_expr::ExprId, Box<dyn error::Error>> {
      let i_scan = push_scan(plan, INNER_TABLE_ID, 2)?;
      let ik = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
      let o_slot = plan.push_slot(Slot::OuterRef(OuterRef {
        depth: 1,
        col_slot: 1,
      }))?;
      let ok = plan.push_expr(ExprNode::Param(o_slot), ty(SqlType::Int8))?;
      let eq = plan.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left: ik,
          right: ok,
        },
        ty(SqlType::Bool),
      )?;
      let flt = plan.push_node(PlanNode::Filter {
        input: i_scan,
        pred: eq,
      })?;
      let arg = match arg_col {
        Some(col) => Some(plan.push_expr(ExprNode::Column(col), ty(SqlType::Int8))?),
        None => None,
      };
      let agg_idx = plan.push_agg_item(AggItem {
        func,
        arg,
        delim: None,
        order_li: 0..0,
        distinct: false,
        filter: None,
        within_group_dir: None,
      })?;
      let ref_start = u32::try_from(plan.agg_ref_li.len())?;
      plan.agg_ref_li.push(agg_idx);
      let ref_end = u32::try_from(plan.agg_ref_li.len())?;

      let g_start = u32::try_from(plan.expr_ref_li.len())?;
      if group_by_k {
        let g_expr = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
        plan.expr_ref_li.push(g_expr);
      }
      let g_end = u32::try_from(plan.expr_ref_li.len())?;

      let having = if having_ne_two {
        let agg_expr = plan.push_slot(Slot::Aggregate(agg_idx))?;
        let agg_ref = plan.push_expr(ExprNode::Param(agg_expr), ty(SqlType::Int8))?;
        let two = plan.push_expr(ExprNode::Int8(2), ty(SqlType::Int8))?;
        Some(plan.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Ne,
            left: agg_ref,
            right: two,
          },
          ty(SqlType::Bool),
        )?)
      } else {
        None
      };

      let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
        input: flt,
        group_li: g_start..g_end,
        agg_li: ref_start..ref_end,
        having,
        grouping_set_li: Vec::new(),
      })))?;

      let sub_root = if add_outer_bias {
        let agg_slot = plan.push_slot(Slot::Aggregate(agg_idx))?;
        let agg_expr = plan.push_expr(ExprNode::Param(agg_slot), ty(SqlType::Int8))?;
        let bias_slot = plan.push_slot(Slot::OuterRef(OuterRef {
          depth: 1,
          col_slot: 2,
        }))?;
        let bias_expr = plan.push_expr(ExprNode::Param(bias_slot), ty(SqlType::Int8))?;
        let sum_expr = plan.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Add,
            left: agg_expr,
            right: bias_expr,
          },
          ty(SqlType::Int8),
        )?;
        let p_start = u32::try_from(plan.project_item_li.len())?;
        plan.project_item_li.push(ProjectItem {
          expr: sum_expr,
          name_id: 0,
        });
        let p_end = u32::try_from(plan.project_item_li.len())?;
        plan.push_node(PlanNode::Project {
          input: agg_node,
          item_li: p_start..p_end,
        })?
      } else if group_by_k {
        let agg_slot = plan.push_slot(Slot::Aggregate(agg_idx))?;
        let agg_expr = plan.push_expr(ExprNode::Param(agg_slot), ty(SqlType::Int8))?;
        let p_start = u32::try_from(plan.project_item_li.len())?;
        plan.project_item_li.push(ProjectItem {
          expr: agg_expr,
          name_id: 0,
        });
        let p_end = u32::try_from(plan.project_item_li.len())?;
        plan.push_node(PlanNode::Project {
          input: agg_node,
          item_li: p_start..p_end,
        })?
      } else {
        agg_node
      };

      let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
        plan: sub_root,
        kind: SubqueryKind::Scalar,
        left_li: 0..0,
        elem_ty: SqlType::Unknown,
      }))?;
      Ok(plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Int8))?)
    };

    let c_sub = make_agg_sub(&mut plan, AggFunc::Count, None, false, false, false)?;
    let s_sub = make_agg_sub(&mut plan, AggFunc::Sum, Some(1), false, false, false)?;
    let h_sub = make_agg_sub(&mut plan, AggFunc::Count, None, true, false, false)?;
    let g_sub = make_agg_sub(&mut plan, AggFunc::Count, None, false, true, false)?;
    let b_sub = make_agg_sub(&mut plan, AggFunc::Max, Some(1), false, false, true)?;

    let id_col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let p_start = u32::try_from(plan.project_item_li.len())?;
    for expr in [id_col, c_sub, s_sub, h_sub, g_sub, b_sub] {
      plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
    }
    let p_end = u32::try_from(plan.project_item_li.len())?;
    plan.root = plan.push_node(PlanNode::Project {
      input: o_scan,
      item_li: p_start..p_end,
    })?;
    plan.output_li = vec![
      OutputCol {
        name_id: 0,
        sql_type: SqlType::Int8,
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: true,
        hidden: false,
      };
      6
    ];

    let outer_scan_cnt = Rc::new(Cell::new(0));
    let inner_scan_cnt = Rc::new(Cell::new(0));
    let leaf = Rc::new(RefCell::new(TestLeaf {
      outer: TableSpec {
        schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
        rows: outer_rows,
        batch_size: 2,
        scan_cnt: outer_scan_cnt,
      },
      inner: TableSpec {
        schema: vec![SqlType::Int8, SqlType::Int8],
        rows: inner_rows,
        batch_size: 2,
        scan_cnt: Rc::clone(&inner_scan_cnt),
      },
    }));
    let mut exec = compile_rc::<PgDialect, NoSysView, _>(Rc::new(plan), leaf)?;
    let rows = drain_exec(&mut exec).await?;
    assert_eq!(
      inner_scan_cnt.get(),
      5,
      "each of the 5 correlated scalar aggregate subqueries must scan inner once across all 4 outer rows (never 4x)"
    );
    assert_eq!(
      rows,
      vec![
        // id=1 (k=10, bias=100): COUNT=2, SUM=20, HAVING!=2=>NULL, GROUP BY COUNT=2, MAX+bias=115
        vec![
          int(1),
          int(2),
          OwnedDatum::Numeric(SqlDecimal::from(20_i64)),
          OwnedDatum::Null,
          int(2),
          int(115),
        ],
        // id=2 (k=20, bias=200): COUNT=1, SUM=NULL, HAVING!=2=>1, GROUP BY COUNT=1, MAX+bias=NULL
        vec![
          int(2),
          int(1),
          OwnedDatum::Null,
          int(1),
          int(1),
          OwnedDatum::Null,
        ],
        // id=3 (k=30, bias=300): empty -> COUNT=0, SUM=NULL, HAVING!=2=>0, GROUP BY COUNT=NULL, MAX+bias=NULL
        vec![
          int(3),
          int(0),
          OwnedDatum::Null,
          int(0),
          OwnedDatum::Null,
          OwnedDatum::Null,
        ],
        // id=4 (k=NULL, bias=400): empty -> COUNT=0, SUM=NULL, HAVING!=2=>0, GROUP BY COUNT=NULL, MAX+bias=NULL
        vec![
          int(4),
          int(0),
          OwnedDatum::Null,
          int(0),
          OwnedDatum::Null,
          OwnedDatum::Null,
        ],
      ]
    );
    Ok(())
  })
}

#[test]
fn correlated_scalar_agg_q17_q20_key_shapes_scan_inner_once() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // Outer columns: `(id, partkey, suppkey)`.
    let outer_rows = vec![
      vec![int(1), int(10), int(1)],
      vec![int(2), int(10), int(2)],
      vec![int(3), int(20), int(1)],
      vec![int(4), OwnedDatum::Null, int(1)],
      vec![int(5), int(30), OwnedDatum::Null],
    ];
    // Inner columns: `(partkey, suppkey, quantity)`.
    let inner_rows = vec![
      vec![int(10), int(1), int(2)],
      vec![int(10), int(1), int(3)],
      vec![int(10), int(1), OwnedDatum::Null],
      vec![int(10), int(2), int(5)],
      vec![int(20), OwnedDatum::Null, int(4)],
      vec![int(30), int(7), int(7)],
      vec![OwnedDatum::Null, int(1), int(9)],
    ];

    let mut plan = PlanIr::default();
    let o_scan = push_scan(&mut plan, OUTER_TABLE_ID, 3)?;

    let make_sub =
      |plan: &mut PlanIr, two_keys: bool| -> Result<anydb_expr::ExprId, Box<dyn error::Error>> {
        let i_scan = push_scan(plan, INNER_TABLE_ID, 3)?;
        let ik1 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
        let ok1_slot = plan.push_slot(Slot::OuterRef(OuterRef {
          depth: 1,
          col_slot: 1,
        }))?;
        let ok1 = plan.push_expr(ExprNode::Param(ok1_slot), ty(SqlType::Int8))?;
        let eq1 = plan.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Eq,
            left: ik1,
            right: ok1,
          },
          ty(SqlType::Bool),
        )?;
        let pred = if two_keys {
          let ik2 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
          let ok2_slot = plan.push_slot(Slot::OuterRef(OuterRef {
            depth: 1,
            col_slot: 2,
          }))?;
          let ok2 = plan.push_expr(ExprNode::Param(ok2_slot), ty(SqlType::Int8))?;
          let eq2 = plan.push_expr(
            ExprNode::Binary {
              op: BinaryOp::Eq,
              left: ik2,
              right: ok2,
            },
            ty(SqlType::Bool),
          )?;
          plan.push_expr(ExprNode::And(eq1, eq2), ty(SqlType::Bool))?
        } else {
          eq1
        };
        let flt = plan.push_node(PlanNode::Filter {
          input: i_scan,
          pred,
        })?;
        let arg = plan.push_expr(ExprNode::Column(2), ty(SqlType::Int8))?;
        let agg_idx = plan.push_agg_item(AggItem {
          func: AggFunc::Sum,
          arg: Some(arg),
          delim: None,
          order_li: 0..0,
          distinct: false,
          filter: None,
          within_group_dir: None,
        })?;
        let ref_start = u32::try_from(plan.agg_ref_li.len())?;
        plan.agg_ref_li.push(agg_idx);
        let ref_end = u32::try_from(plan.agg_ref_li.len())?;
        let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
          input: flt,
          group_li: 0..0,
          agg_li: ref_start..ref_end,
          having: None,
          grouping_set_li: Vec::new(),
        })))?;
        let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
          plan: agg_node,
          kind: SubqueryKind::Scalar,
          left_li: 0..0,
          elem_ty: SqlType::Unknown,
        }))?;
        Ok(plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Int8))?)
      };

    let by_part = make_sub(&mut plan, false)?;
    let by_part_supp = make_sub(&mut plan, true)?;
    let id_col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let p_start = u32::try_from(plan.project_item_li.len())?;
    for expr in [id_col, by_part, by_part_supp] {
      plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
    }
    let p_end = u32::try_from(plan.project_item_li.len())?;
    plan.root = plan.push_node(PlanNode::Project {
      input: o_scan,
      item_li: p_start..p_end,
    })?;
    plan.output_li = vec![
      OutputCol {
        name_id: 0,
        sql_type: SqlType::Int8,
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: true,
        hidden: false,
      },
      OutputCol {
        name_id: 0,
        sql_type: SqlType::Numeric,
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: true,
        hidden: false,
      },
      OutputCol {
        name_id: 0,
        sql_type: SqlType::Numeric,
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: true,
        hidden: false,
      },
    ];

    let outer_scan_cnt = Rc::new(Cell::new(0));
    let inner_scan_cnt = Rc::new(Cell::new(0));
    let leaf = Rc::new(RefCell::new(TestLeaf {
      outer: TableSpec {
        schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
        rows: outer_rows,
        batch_size: 2,
        scan_cnt: outer_scan_cnt,
      },
      inner: TableSpec {
        schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
        rows: inner_rows,
        batch_size: 3,
        scan_cnt: Rc::clone(&inner_scan_cnt),
      },
    }));
    let mut exec = compile_rc::<PgDialect, NoSysView, _>(Rc::new(plan), leaf)?;
    let rows = drain_exec(&mut exec).await?;
    let sum = |value: i64| OwnedDatum::Numeric(SqlDecimal::from(value));
    assert_eq!(
      inner_scan_cnt.get(),
      2,
      "Q17-style and Q20-style scalar aggregates must each scan inner once across all outer rows"
    );
    assert_eq!(
      rows,
      vec![
        // (id, SUM by partkey, SUM by (partkey, suppkey))
        vec![int(1), sum(10), sum(5)],
        vec![int(2), sum(10), sum(5)],
        // (20, NULL) contributes to the part-key group; the pair-key group skips it.
        vec![int(3), sum(4), OwnedDatum::Null],
        // NULL outer key never probes a group.
        vec![int(4), OwnedDatum::Null, OwnedDatum::Null],
        // NULL suppkey matches no pair; the single-key group still sums (30, *, 7).
        vec![int(5), sum(7), OwnedDatum::Null],
      ]
    );
    Ok(())
  })
}

#[test]
fn quantified_ne_all_direct_subquery_kind_preserves_3vl_and_single_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // Correlated `x <> ALL (SELECT y FROM inner WHERE inner.k = outer.k)`:
    // op_code = 1 (<>), all = true (ALL).
    let outer_rows = vec![
      vec![int(1), int(1), int(15)],           // S={10, 20} -> TRUE
      vec![int(2), int(1), int(10)],           // S={10, 20} -> FALSE
      vec![int(3), int(1), OwnedDatum::Null],  // S={10, 20}, x=NULL -> NULL
      vec![int(4), int(2), int(15)],           // S={10, NULL} -> NULL
      vec![int(5), int(2), int(10)],           // S={10, NULL} -> FALSE
      vec![int(6), int(3), int(15)],           // S={NULL} -> NULL
      vec![int(7), int(4), int(15)],           // S=empty -> TRUE
      vec![int(8), int(4), OwnedDatum::Null],  // S=empty, x=NULL -> TRUE
      vec![int(9), OwnedDatum::Null, int(15)], // k=NULL -> S=empty -> TRUE
    ];
    let inner_rows = vec![
      vec![int(1), int(10)],
      vec![int(1), int(20)],
      vec![int(2), int(10)],
      vec![int(2), OwnedDatum::Null],
      vec![int(3), OwnedDatum::Null],
    ];

    let (mut exec, inner_cnt) = compile_quantified_plan(QuantifiedPlanSpec {
      outer_schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      outer_rows: outer_rows.clone(),
      inner_schema: vec![SqlType::Int8, SqlType::Int8],
      inner_rows,
      op_code: 1,
      all: true,
      correlated: true,
      project_verdict: true,
    })?;
    let rows = drain_exec(&mut exec).await?;
    assert_eq!(inner_cnt.get(), 1, "correlated <> ALL must scan inner once");
    assert_eq!(
      rows,
      vec![
        vec![int(1), OwnedDatum::Bool(true)],
        vec![int(2), OwnedDatum::Bool(false)],
        vec![int(3), OwnedDatum::Null],
        vec![int(4), OwnedDatum::Null],
        vec![int(5), OwnedDatum::Bool(false)],
        vec![int(6), OwnedDatum::Null],
        vec![int(7), OwnedDatum::Bool(true)],
        vec![int(8), OwnedDatum::Bool(true)],
        vec![int(9), OwnedDatum::Bool(true)],
      ]
    );

    // Uncorrelated `x <> ALL (SELECT y FROM inner)` with {10, 20, NULL} and empty S.
    let (mut u_exec, u_cnt) = compile_quantified_plan(QuantifiedPlanSpec {
      outer_schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      outer_rows: vec![
        vec![int(1), int(1), int(10)],
        vec![int(2), int(1), int(99)],
        vec![int(3), int(1), OwnedDatum::Null],
      ],
      inner_schema: vec![SqlType::Int8],
      inner_rows: vec![vec![int(10)], vec![int(20)], vec![OwnedDatum::Null]],
      op_code: 1,
      all: true,
      correlated: false,
      project_verdict: true,
    })?;
    let u_rows = drain_exec(&mut u_exec).await?;
    assert_eq!(u_cnt.get(), 1);
    assert_eq!(
      u_rows,
      vec![
        vec![int(1), OwnedDatum::Bool(false)],
        vec![int(2), OwnedDatum::Null],
        vec![int(3), OwnedDatum::Null],
      ]
    );

    // Uncorrelated `<> ALL` over an empty set returns TRUE even when left is NULL.
    let (mut empty_exec, empty_cnt) = compile_quantified_plan(QuantifiedPlanSpec {
      outer_schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      outer_rows: vec![
        vec![int(1), int(1), int(10)],
        vec![int(2), int(1), OwnedDatum::Null],
      ],
      inner_schema: vec![SqlType::Int8],
      inner_rows: Vec::new(),
      op_code: 1,
      all: true,
      correlated: false,
      project_verdict: true,
    })?;
    let empty_rows = drain_exec(&mut empty_exec).await?;
    assert_eq!(empty_cnt.get(), 1);
    assert_eq!(
      empty_rows,
      vec![
        vec![int(1), OwnedDatum::Bool(true)],
        vec![int(2), OwnedDatum::Bool(true)],
      ]
    );
    Ok(())
  })
}

#[test]
fn correlated_scalar_agg_enforces_work_mem_for_group_state() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let outer_rows = vec![vec![int(1), int(1)]];
    let inner_rows: Vec<DataRow> = (1..=80_i64)
      .map(|key| vec![int(key), int(key)])
      .collect();
    let mut plan = PlanIr::default();
    let o_scan = push_scan(&mut plan, OUTER_TABLE_ID, 2)?;
    let i_scan = push_scan(&mut plan, INNER_TABLE_ID, 2)?;
    let ik = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let o_slot = plan.push_slot(Slot::OuterRef(OuterRef {
      depth: 1,
      col_slot: 1,
    }))?;
    let ok = plan.push_expr(ExprNode::Param(o_slot), ty(SqlType::Int8))?;
    let eq = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: ik,
        right: ok,
      },
      ty(SqlType::Bool),
    )?;
    let flt = plan.push_node(PlanNode::Filter {
      input: i_scan,
      pred: eq,
    })?;
    let agg_idx = plan.push_agg_item(AggItem {
      func: AggFunc::Count,
      arg: None,
      delim: None,
      order_li: 0..0,
      distinct: false,
      filter: None,
      within_group_dir: None,
    })?;
    let ref_start = u32::try_from(plan.agg_ref_li.len())?;
    plan.agg_ref_li.push(agg_idx);
    let ref_end = u32::try_from(plan.agg_ref_li.len())?;
    let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: flt,
      group_li: 0..0,
      agg_li: ref_start..ref_end,
      having: None,
      grouping_set_li: Vec::new(),
    })))?;
    let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
      plan: agg_node,
      kind: SubqueryKind::Scalar,
      left_li: 0..0,
      elem_ty: SqlType::Unknown,
    }))?;
    let s_sub = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Int8))?;
    let id_col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let p_start = u32::try_from(plan.project_item_li.len())?;
    for expr in [id_col, s_sub] {
      plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
    }
    let p_end = u32::try_from(plan.project_item_li.len())?;
    plan.root = plan.push_node(PlanNode::Project {
      input: o_scan,
      item_li: p_start..p_end,
    })?;
    plan.output_li = vec![
      OutputCol {
        name_id: 0,
        sql_type: SqlType::Int8,
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: true,
        hidden: false,
      };
      2
    ];
    let outer_cnt = Rc::new(Cell::new(0));
    let inner_cnt = Rc::new(Cell::new(0));
    let leaf = Rc::new(RefCell::new(TestLeaf {
      outer: TableSpec {
        schema: vec![SqlType::Int8, SqlType::Int8],
        rows: outer_rows,
        batch_size: 2,
        scan_cnt: outer_cnt,
      },
      inner: TableSpec {
        schema: vec![SqlType::Int8, SqlType::Int8],
        rows: inner_rows,
        batch_size: 4,
        scan_cnt: inner_cnt,
      },
    }));
    let mut exec = compile_rc::<PgDialect, NoSysView, _>(Rc::new(plan), leaf)?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty()).with_work_mem(64);
    let err = loop {
      match exec.next_chunk(&mut ctx).await {
        Ok(Some(_)) => continue,
        Ok(None) => panic!("scalar aggregate state must honor work_mem"),
        Err(err) => break err,
      }
    };
    assert!(
      matches!(err, ExecError::WorkMemExceeded),
      "unexpected error: {err:?}"
    );
    Ok(())
  })
}
