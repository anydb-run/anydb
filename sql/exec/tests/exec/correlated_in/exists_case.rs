use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{
  BoundScalar, ChunkRowsExec, CorrelatedExecMode, CorrelatedMode, CorrelatedSubqueryExec,
  CorrelatedSubqueryPlan, CorrelatedSubquerySpec, DataRow, Error as ExecError, ExecContext,
  OuterRowCell, PhysExec, Predicate, Result as ExecResult, ScalarExpr, ScanExec, SlotValue,
  SubqueryCell, ValuesExec, compile_rc,
};
use anydb_expr::{BinaryOp, ExprId, ExprNode, UnaryOp};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{OuterRef, OutputCol, PlanIr, PlanNode, Slot, SubqueryKind, SubqueryRef};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

use super::{
  CountingRowSource, INNER_TABLE_ID, OUTER_TABLE_ID, TableSpec, TestLeaf, TestResult, drain_exec,
  int, push_scan, ty,
};

#[test]
fn decorrelated_exists_with_residual_scans_inner_once() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let outer_schema = vec![SqlType::Int8, SqlType::Int8];
    let inner_schema = vec![SqlType::Int8, SqlType::Int8];
    let outer_rows = vec![
      vec![int(1), int(10)],
      vec![int(1), int(11)],
      vec![int(1), int(99)],
      vec![int(2), int(20)],
      vec![int(3), int(30)],
      vec![OwnedDatum::Null, int(40)],
    ];
    let inner_rows = vec![
      vec![int(1), int(10)],
      vec![int(1), int(11)],
      vec![int(2), int(20)],
      vec![int(3), int(31)],
    ];

    let mut plan = PlanIr::default();
    let outer_scan = push_scan(&mut plan, OUTER_TABLE_ID, outer_schema.len())?;
    let inner_scan = push_scan(&mut plan, INNER_TABLE_ID, inner_schema.len())?;

    let inner_order = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let outer_order_slot = plan.push_slot(Slot::OuterRef(OuterRef {
      depth: 1,
      col_slot: 0,
    }))?;
    let outer_order = plan.push_expr(ExprNode::Param(outer_order_slot), ty(SqlType::Int8))?;
    let order_eq = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: inner_order,
        right: outer_order,
      },
      ty(SqlType::Bool),
    )?;
    let inner_supp = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
    let outer_supp_slot = plan.push_slot(Slot::OuterRef(OuterRef {
      depth: 1,
      col_slot: 1,
    }))?;
    let outer_supp = plan.push_expr(ExprNode::Param(outer_supp_slot), ty(SqlType::Int8))?;
    let supp_ne = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Ne,
        left: inner_supp,
        right: outer_supp,
      },
      ty(SqlType::Bool),
    )?;
    let inner_pred = plan.push_expr(ExprNode::And(order_eq, supp_ne), ty(SqlType::Bool))?;
    let inner_root = plan.push_node(PlanNode::Filter {
      input: inner_scan,
      pred: inner_pred,
    })?;
    let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
      plan: inner_root,
      kind: SubqueryKind::Exists,
      left_li: 0..0,
      elem_ty: SqlType::Unknown,
    }))?;
    let exists_expr = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Bool))?;
    let root = plan.push_node(PlanNode::Filter {
      input: outer_scan,
      pred: exists_expr,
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
        batch_size: 2,
        scan_cnt: Rc::clone(&outer_scan_cnt),
      },
      inner: TableSpec {
        schema: inner_schema,
        rows: inner_rows,
        batch_size: 2,
        scan_cnt: Rc::clone(&inner_scan_cnt),
      },
    }));
    let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let rows = drain_exec(&mut exec, &mut ctx).await?;
    assert_eq!(
      rows,
      vec![
        vec![int(1), int(10)],
        vec![int(1), int(11)],
        vec![int(1), int(99)],
        vec![int(3), int(30)],
      ]
    );
    assert_eq!(
      inner_scan_cnt.get(),
      1,
      "EXISTS with inequality residual must hash-decorrelate and scan inner once"
    );
    Ok(())
  }))
}

enum ExistsResidualSpec {
  SingleCmp {
    inner_col: u32,
    outer_col: u32,
    op: BinaryOp,
  },
  OrNeIsNull {
    inner_col: u32,
    outer_col: u32,
  },
}

type CompiledExistsPlan = (PhysExec<ScopedMemKvStore>, Rc<Cell<usize>>);

fn exists_inner_expr(plan: &mut PlanIr, col: u32, sql_type: SqlType) -> ExecResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Column(col), ty(sql_type))?)
}

fn exists_outer_expr(plan: &mut PlanIr, col_slot: u32, sql_type: SqlType) -> ExecResult<ExprId> {
  let slot = plan.push_slot(Slot::OuterRef(OuterRef { depth: 1, col_slot }))?;
  Ok(plan.push_expr(ExprNode::Param(slot), ty(sql_type))?)
}

/// Compiles `SELECT * FROM outer WHERE EXISTS (SELECT * FROM inner WHERE inner.k = outer.k AND <residual>)`.
fn compile_exists_filter_plan(
  outer_schema: Vec<SqlType>,
  outer_row_li: Vec<DataRow>,
  inner_schema: Vec<SqlType>,
  inner_row_li: Vec<DataRow>,
  batch_size: usize,
  spec: ExistsResidualSpec,
) -> Result<CompiledExistsPlan, Box<dyn error::Error>> {
  let mut plan = PlanIr::default();
  let outer_scan = push_scan(&mut plan, OUTER_TABLE_ID, outer_schema.len())?;
  let inner_scan = push_scan(&mut plan, INNER_TABLE_ID, inner_schema.len())?;
  let inner_k = exists_inner_expr(&mut plan, 0, inner_schema[0])?;
  let outer_k = exists_outer_expr(&mut plan, 0, outer_schema[0])?;
  let corr_eq = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: inner_k,
      right: outer_k,
    },
    ty(SqlType::Bool),
  )?;
  let residual = match spec {
    ExistsResidualSpec::SingleCmp {
      inner_col,
      outer_col,
      op,
    } => {
      let inner_val = exists_inner_expr(&mut plan, inner_col, inner_schema[inner_col as usize])?;
      let outer_val = exists_outer_expr(&mut plan, outer_col, outer_schema[outer_col as usize])?;
      plan.push_expr(
        ExprNode::Binary {
          op,
          left: inner_val,
          right: outer_val,
        },
        ty(SqlType::Bool),
      )?
    }
    ExistsResidualSpec::OrNeIsNull {
      inner_col,
      outer_col,
    } => {
      let inner_val = exists_inner_expr(&mut plan, inner_col, inner_schema[inner_col as usize])?;
      let outer_val = exists_outer_expr(&mut plan, outer_col, outer_schema[outer_col as usize])?;
      let ne = plan.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Ne,
          left: inner_val,
          right: outer_val,
        },
        ty(SqlType::Bool),
      )?;
      let is_null = plan.push_expr(
        ExprNode::Unary {
          op: UnaryOp::IsNull,
          arg: inner_val,
        },
        ty(SqlType::Bool),
      )?;
      plan.push_expr(ExprNode::Or(ne, is_null), ty(SqlType::Bool))?
    }
  };
  let inner_pred = plan.push_expr(ExprNode::And(corr_eq, residual), ty(SqlType::Bool))?;
  let inner_root = plan.push_node(PlanNode::Filter {
    input: inner_scan,
    pred: inner_pred,
  })?;
  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: inner_root,
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }))?;
  let exists_expr = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Bool))?;
  let root = plan.push_node(PlanNode::Filter {
    input: outer_scan,
    pred: exists_expr,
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
      rows: outer_row_li,
      batch_size,
      scan_cnt: Rc::clone(&outer_scan_cnt),
    },
    inner: TableSpec {
      schema: inner_schema,
      rows: inner_row_li,
      batch_size,
      scan_cnt: Rc::clone(&inner_scan_cnt),
    },
  }));
  let exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
  Ok((exec, inner_scan_cnt))
}

#[test]
fn decorrelated_exists_residual_summary_handles_nulls_and_duplicates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let outer_schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let inner_schema = vec![SqlType::Int8, SqlType::Int8];
    let outer_row_li = vec![
      vec![int(1), int(10), int(1)],
      vec![int(1), int(11), int(2)],
      vec![int(1), int(99), int(3)],
      vec![int(2), int(20), int(4)],
      vec![int(2), int(21), int(5)],
      vec![int(2), OwnedDatum::Null, int(6)],
      vec![int(3), int(10), int(7)],
      vec![int(4), int(10), int(8)],
      vec![int(5), int(30), int(9)],
      vec![int(5), int(31), int(10)],
      vec![int(5), int(99), int(11)],
      vec![OwnedDatum::Null, int(10), int(12)],
    ];
    let inner_row_li = vec![
      vec![int(1), int(10)],
      vec![int(1), int(10)],
      vec![int(1), int(11)],
      vec![int(2), int(20)],
      vec![int(2), OwnedDatum::Null],
      vec![int(3), OwnedDatum::Null],
      vec![int(5), int(30)],
      vec![int(5), int(30)],
      vec![int(5), int(31)],
    ];
    let (mut exec, inner_scan_cnt) = compile_exists_filter_plan(
      outer_schema,
      outer_row_li.clone(),
      inner_schema,
      inner_row_li,
      2,
      ExistsResidualSpec::SingleCmp {
        inner_col: 1,
        outer_col: 1,
        op: BinaryOp::Ne,
      },
    )?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let rows = drain_exec(&mut exec, &mut ctx).await?;
    assert_eq!(
      rows,
      vec![
        outer_row_li[0].clone(),
        outer_row_li[1].clone(),
        outer_row_li[2].clone(),
        outer_row_li[4].clone(),
        outer_row_li[8].clone(),
        outer_row_li[9].clone(),
        outer_row_li[10].clone(),
      ]
    );
    assert_eq!(inner_scan_cnt.get(), 1);
    Ok(())
  }))
}

#[test]
fn decorrelated_exists_residual_min_max_summaries_keep_3vl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let outer_schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let inner_schema = vec![SqlType::Int8, SqlType::Int8];
    let outer_row_li = vec![
      vec![int(1), int(15), int(1)],
      vec![int(1), int(20), int(2)],
      vec![int(1), int(9), int(3)],
      vec![int(2), int(0), int(4)],
      vec![int(3), int(-1), int(5)],
      vec![OwnedDatum::Null, int(0), int(6)],
      vec![int(1), int(10), int(7)],
    ];
    let inner_row_li = vec![
      vec![int(1), int(10)],
      vec![int(1), int(20)],
      vec![int(1), OwnedDatum::Null],
      vec![int(2), OwnedDatum::Null],
    ];

    let (mut gt_exec, gt_scan_cnt) = compile_exists_filter_plan(
      outer_schema.clone(),
      outer_row_li.clone(),
      inner_schema.clone(),
      inner_row_li.clone(),
      2,
      ExistsResidualSpec::SingleCmp {
        inner_col: 1,
        outer_col: 1,
        op: BinaryOp::Gt,
      },
    )?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let gt_rows = drain_exec(&mut gt_exec, &mut ctx).await?;
    assert_eq!(
      gt_rows,
      vec![
        outer_row_li[0].clone(),
        outer_row_li[2].clone(),
        outer_row_li[6].clone(),
      ]
    );
    assert_eq!(gt_scan_cnt.get(), 1);

    let (mut lt_exec, lt_scan_cnt) = compile_exists_filter_plan(
      outer_schema,
      outer_row_li.clone(),
      inner_schema,
      inner_row_li,
      2,
      ExistsResidualSpec::SingleCmp {
        inner_col: 1,
        outer_col: 1,
        op: BinaryOp::Lt,
      },
    )?;
    let lt_rows = drain_exec(&mut lt_exec, &mut ctx).await?;
    assert_eq!(
      lt_rows,
      vec![outer_row_li[0].clone(), outer_row_li[1].clone()]
    );
    assert_eq!(lt_scan_cnt.get(), 1);
    Ok(())
  }))
}

#[test]
fn decorrelated_exists_residual_generic_path_keeps_or_null_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let outer_schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let inner_schema = vec![SqlType::Int8, SqlType::Int8];
    let outer_row_li = vec![
      vec![int(1), int(10), int(1)],
      vec![int(1), int(20), int(2)],
      vec![int(2), int(10), int(3)],
      vec![int(3), int(10), int(4)],
      vec![int(4), int(10), int(5)],
      vec![OwnedDatum::Null, int(10), int(6)],
    ];
    let inner_row_li = vec![
      vec![int(1), int(10)],
      vec![int(1), OwnedDatum::Null],
      vec![int(2), OwnedDatum::Null],
      vec![int(3), int(10)],
    ];
    let (mut exec, inner_scan_cnt) = compile_exists_filter_plan(
      outer_schema,
      outer_row_li.clone(),
      inner_schema,
      inner_row_li,
      2,
      ExistsResidualSpec::OrNeIsNull {
        inner_col: 1,
        outer_col: 1,
      },
    )?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let rows = drain_exec(&mut exec, &mut ctx).await?;
    assert_eq!(
      rows,
      vec![
        outer_row_li[0].clone(),
        outer_row_li[1].clone(),
        outer_row_li[2].clone(),
      ]
    );
    assert_eq!(inner_scan_cnt.get(), 1);
    Ok(())
  }))
}

#[test]
fn uncorrelated_scalar_subquery_is_evaluated_once() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let scan_cnt = Rc::new(Cell::new(0));
    let inner_exec = PhysExec::Scan(Box::new(ScanExec::Chunk(ChunkRowsExec::new(
      vec![SqlType::Int8],
      Box::new(CountingRowSource::new(
        vec![vec![int(7)]],
        1,
        Rc::clone(&scan_cnt),
      )),
    ))));
    let shared = SubqueryCell::default();
    let mut plan = PlanIr::default();
    let sub_plan_id = plan.push_node(PlanNode::SingleRow)?;
    let slot = plan.push_slot(Slot::Subquery(SubqueryRef {
      plan: sub_plan_id,
      kind: SubqueryKind::Scalar,
      left_li: 0..0,
      elem_ty: SqlType::Int8,
    }))?;
    let sub_expr = plan.push_expr(ExprNode::Param(slot), ty(SqlType::Int8))?;
    let seven = plan.push_expr(ExprNode::Int8(7), ty(SqlType::Int8))?;
    let pred_expr = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: sub_expr,
        right: seven,
      },
      ty(SqlType::Bool),
    )?;
    let pred = Predicate::Bound(ScalarExpr::Bound(Box::new(BoundScalar {
      plan: Rc::new(plan),
      expr: pred_expr,
      slot: Rc::new(SlotValue {
        subquery_shared: Some(Rc::clone(&shared)),
        ..SlotValue::default()
      }),
    })));
    let outer_rows = vec![vec![int(1)], vec![int(2)], vec![int(3)]];
    let mut exec = PhysExec::CorrelatedSubquery(Box::new(CorrelatedSubqueryExec::new(
      CorrelatedSubquerySpec {
        out_ty: vec![SqlType::Int8],
        input: Box::new(PhysExec::Values(ValuesExec::new(
          vec![SqlType::Int8],
          outer_rows.clone(),
        ))),
        mode: CorrelatedMode::Filter(Box::new(pred)),
        plan_li: vec![CorrelatedSubqueryPlan {
          kind: SubqueryKind::Scalar,
          left_li: Vec::new(),
          elem_ty: SqlType::Int8,
          mode: CorrelatedExecMode::PerRow(Box::new(inner_exec)),
          index: sub_plan_id.index(),
          cacheable: true,
          cached: None,
        }],
        outer: OuterRowCell::default(),
        parent_outer: None,
        subquery: shared,
      },
    )));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let rows = drain_exec(&mut exec, &mut ctx).await?;
    assert_eq!(rows, outer_rows);
    assert_eq!(scan_cnt.get(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn decorrelated_exists_enforces_work_mem_for_payload_tables() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let outer_schema = vec![SqlType::Int8, SqlType::Int8];
    let inner_schema = vec![SqlType::Int8, SqlType::Int8];
    let outer_rows = vec![vec![int(1), int(0)]];
    let inner_rows: Vec<DataRow> = (1..=60_i64).map(|key| vec![int(key), int(key)]).collect();
    for spec in [
      ExistsResidualSpec::SingleCmp {
        inner_col: 1,
        outer_col: 1,
        op: BinaryOp::Gt,
      },
      ExistsResidualSpec::OrNeIsNull {
        inner_col: 1,
        outer_col: 1,
      },
    ] {
      let (mut exec, _) = compile_exists_filter_plan(
        outer_schema.clone(),
        outer_rows.clone(),
        inner_schema.clone(),
        inner_rows.clone(),
        4,
        spec,
      )?;
      let mut ctx =
        ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
          .with_work_mem(64);
      let err = drain_exec(&mut exec, &mut ctx)
        .await
        .expect_err("EXISTS payload table must honor work_mem");
      assert!(
        matches!(err, ExecError::WorkMemExceeded),
        "unexpected error: {err:?}"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
