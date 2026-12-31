use std::{
  cell::{Cell, RefCell},
  env, error, fs, process,
  rc::Rc,
};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{
  BoundScalar, ChunkRowsExec, CorrelatedExecMode, CorrelatedMode, CorrelatedSubqueryExec,
  CorrelatedSubqueryPlan, CorrelatedSubquerySpec, DataRow, DecorrelatedIn, Error as ExecError,
  ExecContext, HioSpillDevice, OuterKeyExpr, OuterRowCell, PhysExec, Predicate, ScalarExpr,
  ScanExec, SequenceExec, SequenceMeta, SequenceState, SlotValue, SpillManager, SubqueryCell,
  ValuesExec,
};
use anydb_expr::ExprNode;
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  PlanIr, PlanNode, SequenceCall, SequenceCallKind, Slot, SubqueryKind, SubqueryRef,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::{MockRuntime, Runtime};
use hio_sync::AbortSource;

use super::{
  CountingRowSource, InFilterSpec, TestResult, compile_in_filter_plan, decimal, drain_exec, int,
  int4, ty,
};

#[test]
fn decorrelated_in_scans_inner_once_and_preserves_3vl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Outer rows: (k, x, row_id)
    // k=1: inner has {10, 20}
    // k=2: inner has {10, NULL}
    // k=3: inner has {NULL}
    // k=4: inner is empty
    // k=NULL: outer correlation key is NULL -> empty candidate set
    let outer_schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let outer_rows = vec![
      vec![int(1), int(10), int(1)],
      vec![int(1), int(99), int(2)],
      vec![int(1), OwnedDatum::Null, int(3)],
      vec![int(2), int(10), int(4)],
      vec![int(2), int(99), int(5)],
      vec![int(2), OwnedDatum::Null, int(6)],
      vec![int(3), int(10), int(7)],
      vec![int(3), OwnedDatum::Null, int(8)],
      vec![int(4), int(10), int(9)],
      vec![int(4), OwnedDatum::Null, int(10)],
      vec![OwnedDatum::Null, int(10), int(11)],
      vec![OwnedDatum::Null, OwnedDatum::Null, int(12)],
    ];
    let inner_schema = vec![SqlType::Int8, SqlType::Int8];
    let inner_rows = vec![
      vec![int(1), int(10)],
      vec![int(1), int(10)], // duplicate key
      vec![int(1), int(20)],
      vec![int(2), int(10)],
      vec![int(2), OwnedDatum::Null],
      vec![int(3), OwnedDatum::Null],
      vec![OwnedDatum::Null, int(10)], // NULL inner correlation key must not match
    ];

    // Correlated IN (WHERE x IN (SELECT v FROM inner WHERE inner.k = outer.k))
    let (mut exec_in, outer_cnt, inner_cnt) = compile_in_filter_plan(InFilterSpec {
      outer_schema: outer_schema.clone(),
      outer_rows: outer_rows.clone(),
      inner_schema: inner_schema.clone(),
      inner_rows: inner_rows.clone(),
      left_col_li: &[1],
      correlated: true,
      negated: false,
      distinct_inner: true,
      batch_size: 3,
    })?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let in_rows = drain_exec(&mut exec_in, &mut ctx).await?;
    let in_ids: Vec<i64> = in_rows
      .into_iter()
      .map(|r| match r[2] {
        OwnedDatum::Int8(v) => v,
        _ => -1,
      })
      .collect();
    assert_eq!(in_ids, vec![1, 4]);
    assert_eq!(outer_cnt.get(), 1);
    assert_eq!(
      inner_cnt.get(),
      1,
      "correlated IN must scan inner table exactly once"
    );

    // Correlated NOT IN (WHERE x NOT IN (SELECT v FROM inner WHERE inner.k = outer.k))
    // True ONLY when candidate set is empty (rows 9, 10, 11, 12) OR non-null & no NULL in group (row 2).
    let (mut exec_not_in, _, inner_cnt_not) = compile_in_filter_plan(InFilterSpec {
      outer_schema,
      outer_rows,
      inner_schema,
      inner_rows,
      left_col_li: &[1],
      correlated: true,
      negated: true,
      distinct_inner: false,
      batch_size: 3,
    })?;
    let not_in_rows = drain_exec(&mut exec_not_in, &mut ctx).await?;
    let not_in_ids: Vec<i64> = not_in_rows
      .into_iter()
      .map(|r| match r[2] {
        OwnedDatum::Int8(v) => v,
        _ => -1,
      })
      .collect();
    assert_eq!(not_in_ids, vec![2, 9, 10, 11, 12]);
    assert_eq!(
      inner_cnt_not.get(),
      1,
      "correlated NOT IN must scan inner table exactly once"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn decorrelated_row_in_preserves_multi_col_nullability_and_3vl() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let outer_schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let outer_rows = vec![
      // Group 1: inner has (1, 2), (1, NULL), (NULL, 5), (3, 4)
      vec![int(1), int(1), int(2), int(1)], // (1, 2) -> TRUE
      vec![int(1), int(1), int(9), int(2)], // (1, 9) vs (1, NULL) -> NULL
      vec![int(1), int(2), int(2), int(3)], // (2, 2) vs (1, NULL) -> FALSE, vs (NULL, 5) -> FALSE
      vec![int(1), int(2), int(5), int(4)], // (2, 5) vs (NULL, 5) -> NULL
      vec![int(1), int(1), OwnedDatum::Null, int(5)], // (1, NULL) vs (1, 2) -> NULL
      vec![int(1), int(9), OwnedDatum::Null, int(6)], // (9, NULL) vs (NULL, 5) -> NULL! (disjoint masks)
      vec![int(1), OwnedDatum::Null, OwnedDatum::Null, int(7)], // (NULL, NULL) -> NULL
      // Group 2: inner has ONLY (10, 20)
      vec![int(2), int(10), OwnedDatum::Null, int(8)], // (10, NULL) vs (10, 20) -> NULL
      vec![int(2), int(99), OwnedDatum::Null, int(9)], // (99, NULL) vs (10, 20) -> FALSE
      vec![int(2), OwnedDatum::Null, int(20), int(10)], // (NULL, 20) vs (10, 20) -> NULL
      vec![int(2), OwnedDatum::Null, int(99), int(11)], // (NULL, 99) vs (10, 20) -> FALSE
      // Group 3: inner has (NULL, NULL)
      vec![int(3), int(7), int(8), int(12)], // (7, 8) vs (NULL, NULL) -> NULL
      // Group 4: empty
      vec![int(4), OwnedDatum::Null, OwnedDatum::Null, int(13)], // empty -> FALSE
    ];
    let inner_schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let inner_rows = vec![
      vec![int(1), int(1), int(2)],
      vec![int(1), int(1), OwnedDatum::Null],
      vec![int(1), OwnedDatum::Null, int(5)],
      vec![int(1), int(3), int(4)],
      vec![int(2), int(10), int(20)],
      vec![int(3), OwnedDatum::Null, OwnedDatum::Null],
    ];

    let (mut exec_in, _, inner_cnt) = compile_in_filter_plan(InFilterSpec {
      outer_schema: outer_schema.clone(),
      outer_rows: outer_rows.clone(),
      inner_schema: inner_schema.clone(),
      inner_rows: inner_rows.clone(),
      left_col_li: &[1, 2],
      correlated: true,
      negated: false,
      distinct_inner: false,
      batch_size: 4,
    })?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let in_ids: Vec<i64> = drain_exec(&mut exec_in, &mut ctx)
      .await?
      .into_iter()
      .map(|r| match r[3] {
        OwnedDatum::Int8(v) => v,
        _ => -1,
      })
      .collect();
    assert_eq!(in_ids, vec![1]);
    assert_eq!(inner_cnt.get(), 1);

    let (mut exec_not_in, _, inner_cnt_not) = compile_in_filter_plan(InFilterSpec {
      outer_schema,
      outer_rows,
      inner_schema,
      inner_rows,
      left_col_li: &[1, 2],
      correlated: true,
      negated: true,
      distinct_inner: false,
      batch_size: 4,
    })?;
    let not_in_ids: Vec<i64> = drain_exec(&mut exec_not_in, &mut ctx)
      .await?
      .into_iter()
      .map(|r| match r[3] {
        OwnedDatum::Int8(v) => v,
        _ => -1,
      })
      .collect();
    assert_eq!(not_in_ids, vec![3, 9, 11, 13]);
    assert_eq!(inner_cnt_not.get(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn decorrelated_uncorrelated_in_and_empty_sets_scan_once() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // 40 outer rows, 20 inner rows -> uncorrelated column-LHS `IN` must scan inner ONCE.
    let outer_schema = vec![SqlType::Int8];
    let outer_rows: Vec<DataRow> = (0..40).map(|v| vec![int(v)]).collect();
    let inner_schema = vec![SqlType::Int8];
    let inner_rows: Vec<DataRow> = (0..20).map(|v| vec![int(v * 2)]).collect();

    let (mut exec, outer_cnt, inner_cnt) = compile_in_filter_plan(InFilterSpec {
      outer_schema: outer_schema.clone(),
      outer_rows: outer_rows.clone(),
      inner_schema: inner_schema.clone(),
      inner_rows: inner_rows.clone(),
      left_col_li: &[0],
      correlated: false,
      negated: false,
      distinct_inner: false,
      batch_size: 5,
    })?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let rows = drain_exec(&mut exec, &mut ctx).await?;
    assert_eq!(rows.len(), 20);
    assert_eq!(outer_cnt.get(), 1);
    assert_eq!(
      inner_cnt.get(),
      1,
      "uncorrelated IN with column LHS must scan inner once across all 40 outer rows"
    );

    // Empty inner set with NULL outer values: `NULL IN ()` -> FALSE, `NULL NOT IN ()` -> TRUE.
    let (mut exec_empty_in, ..) = compile_in_filter_plan(InFilterSpec {
      outer_schema: outer_schema.clone(),
      outer_rows: vec![vec![OwnedDatum::Null], vec![int(1)]],
      inner_schema: inner_schema.clone(),
      inner_rows: Vec::new(),
      left_col_li: &[0],
      correlated: false,
      negated: false,
      distinct_inner: false,
      batch_size: 5,
    })?;
    assert!(drain_exec(&mut exec_empty_in, &mut ctx).await?.is_empty());

    let (mut exec_empty_not_in, ..) = compile_in_filter_plan(InFilterSpec {
      outer_schema,
      outer_rows: vec![vec![OwnedDatum::Null], vec![int(1)]],
      inner_schema,
      inner_rows: Vec::new(),
      left_col_li: &[0],
      correlated: false,
      negated: true,
      distinct_inner: false,
      batch_size: 5,
    })?;
    assert_eq!(drain_exec(&mut exec_empty_not_in, &mut ctx).await?.len(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn decorrelated_in_evaluates_lhs_once_per_outer_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Wrap 3 outer rows with `nextval('lhs_seq')`, appending col 1 (`seq_val`).
    // Inner has 100 rows across batches for k=1 and empty for k=2.
    // Even with spilled / multi-batch inner rows, each outer row must advance `lhs_seq` once.
    let state = Rc::new(RefCell::new(SequenceState::<ScopedMemKvStore>::new()));
    let seq_meta = SequenceMeta {
      start: 1,
      increment: 1,
      min_value: 1,
      max_value: 1_000,
      cycle: false,
    };
    let outer_base = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![vec![int(1)], vec![int(1)], vec![int(2)]],
    )));
    let outer_seq = SequenceExec::new(
      outer_base,
      vec![SqlType::Int8, SqlType::Int8],
      vec![SequenceCall {
        kind: SequenceCallKind::NextVal,
        name: String::from("lhs_seq"),
      }],
    )?
    .with_state(Rc::clone(&state))
    .with_meta(seq_meta);

    let mut inner_rows = Vec::new();
    for v in 1..=50 {
      inner_rows.push(vec![int(1), int(v * 10)]);
    }
    inner_rows.push(vec![int(1), int(2)]); // matches 2nd outer row (seq=2)
    let inner_scan_cnt = Rc::new(Cell::new(0));
    let inner_exec = PhysExec::Scan(Box::new(ScanExec::Chunk(ChunkRowsExec::new(
      vec![SqlType::Int8, SqlType::Int8],
      Box::new(CountingRowSource::new(
        inner_rows,
        7,
        Rc::clone(&inner_scan_cnt),
      )),
    ))));

    let shared = SubqueryCell::default();
    let outer_cell = OuterRowCell::default();
    let mut plan = PlanIr::default();
    let sub_plan_id = plan.push_node(PlanNode::SingleRow)?;
    let slot = plan.push_slot(Slot::Subquery(SubqueryRef {
      plan: sub_plan_id,
      kind: SubqueryKind::In,
      left_li: 0..0,
      elem_ty: SqlType::Unknown,
    }))?;
    let sub_expr = plan.push_expr(ExprNode::Param(slot), ty(SqlType::Bool))?;
    let pred = Predicate::Bound(ScalarExpr::Bound(Box::new(BoundScalar {
      plan: Rc::new(plan),
      expr: sub_expr,
      slot: Rc::new(SlotValue {
        subquery_shared: Some(Rc::clone(&shared)),
        ..SlotValue::default()
      }),
    })));

    let mut exec = PhysExec::CorrelatedSubquery(Box::new(CorrelatedSubqueryExec::new(
      CorrelatedSubquerySpec {
        out_ty: vec![SqlType::Int8, SqlType::Int8],
        input: Box::new(PhysExec::Sequence(Box::new(outer_seq))),
        mode: CorrelatedMode::Filter(Box::new(pred)),
        plan_li: vec![CorrelatedSubqueryPlan {
          kind: SubqueryKind::In,
          left_li: vec![ScalarExpr::Col(1)],
          elem_ty: SqlType::Unknown,
          mode: CorrelatedExecMode::HashIn(Box::new(DecorrelatedIn {
            inner: Some(Box::new(inner_exec)),
            inner_corr_key_li: vec![ScalarExpr::Col(0)],
            outer_corr_key_li: vec![OuterKeyExpr::Col(0)],
            inner_val_li: vec![ScalarExpr::Col(1)],
            spill_schema: vec![SqlType::Int8, SqlType::Int8],
            work_mem: 64 * 1024,
            spill: None,
            state: None,
          })),
          index: sub_plan_id.index(),
          cacheable: false,
          cached: None,
        }],
        outer: outer_cell,
        parent_outer: None,
        subquery: shared,
      },
    )));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let rows = drain_exec(&mut exec, &mut ctx).await?;
    assert_eq!(rows, vec![vec![int(1), int(2)]]);
    assert_eq!(inner_scan_cnt.get(), 1);

    // Next sequence call must yield 4 (exactly 3 outer rows consumed 1, 2, 3).
    let mut follow_up = PhysExec::Sequence(Box::new(
      SequenceExec::new(
        Box::new(PhysExec::Values(ValuesExec::new(
          vec![SqlType::Int8],
          vec![vec![int(0)]],
        ))),
        vec![SqlType::Int8, SqlType::Int8],
        vec![SequenceCall {
          kind: SequenceCallKind::NextVal,
          name: String::from("lhs_seq"),
        }],
      )?
      .with_state(state)
      .with_meta(seq_meta),
    ));
    let next_row = drain_exec(&mut follow_up, &mut ctx).await?;
    assert_eq!(next_row[0][1], int(4));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn decorrelated_in_enforces_work_mem_and_spills_preserving_3vl() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // 1) Without spill manager and tight `work_mem`, DecorrelatedIn must reject with WorkMemExceeded.
    let mut plan = PlanIr::default();
    let sub_id = plan.push_node(PlanNode::SingleRow)?;
    let slot = plan.push_slot(Slot::Subquery(SubqueryRef {
      plan: sub_id,
      kind: SubqueryKind::In,
      left_li: 0..0,
      elem_ty: SqlType::Unknown,
    }))?;
    let sub_expr = plan.push_expr(ExprNode::Param(slot), ty(SqlType::Bool))?;
    let shared = SubqueryCell::default();
    let pred = Predicate::Bound(ScalarExpr::Bound(Box::new(BoundScalar {
      plan: Rc::new(plan),
      expr: sub_expr,
      slot: Rc::new(SlotValue {
        subquery_shared: Some(Rc::clone(&shared)),
        ..SlotValue::default()
      }),
    })));
    let big_inner: Vec<DataRow> = (0..100).map(|v| vec![int(v % 5), int(v)]).collect();
    let mut unspilled = PhysExec::CorrelatedSubquery(Box::new(CorrelatedSubqueryExec::new(
      CorrelatedSubquerySpec {
        out_ty: vec![SqlType::Int8, SqlType::Int8],
        input: Box::new(PhysExec::Values(ValuesExec::new(
          vec![SqlType::Int8, SqlType::Int8],
          vec![vec![int(1), int(11)]],
        ))),
        mode: CorrelatedMode::Filter(Box::new(pred)),
        plan_li: vec![CorrelatedSubqueryPlan {
          kind: SubqueryKind::In,
          left_li: vec![ScalarExpr::Col(1)],
          elem_ty: SqlType::Unknown,
          mode: CorrelatedExecMode::HashIn(Box::new(DecorrelatedIn {
            inner: Some(Box::new(PhysExec::Values(ValuesExec::new(
              vec![SqlType::Int8, SqlType::Int8],
              big_inner.clone(),
            )))),
            inner_corr_key_li: vec![ScalarExpr::Col(0)],
            outer_corr_key_li: vec![OuterKeyExpr::Col(0)],
            inner_val_li: vec![ScalarExpr::Col(1)],
            spill_schema: vec![SqlType::Int8, SqlType::Int8],
            work_mem: 64,
            spill: None,
            state: None,
          })),
          index: sub_id.index(),
          cacheable: false,
          cached: None,
        }],
        outer: OuterRowCell::default(),
        parent_outer: None,
        subquery: shared,
      },
    )));
    let mut no_spill_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_work_mem(64);
    let err = drain_exec(&mut unspilled, &mut no_spill_ctx)
      .await
      .expect_err("resident index over tight work_mem without spill must fail");
    assert!(matches!(err, ExecError::WorkMemExceeded));

    // 2) Compiled correlated ROW IN and IN with tiny work_mem=64 and spill dir:
    //    must spill, keep O(1) partition streaming when a single partition > 64B,
    //    and preserve exact 3VL for IN, NOT IN, ROW IN, NULLs, and reset().
    let spill_root = env::temp_dir().join(format!("anydb-exec-r7d16-spill-{}", process::id()));
    fs::create_dir_all(&spill_root)?;
    let _ = HioSpillDevice::new(spill_root.clone());

    let outer_schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let outer_rows = vec![
      vec![int(1), int(10), int(20), int(1)],          // hit
      vec![int(1), int(10), int(99), int(2)],          // vs (10, NULL) -> NULL
      vec![int(1), int(99), int(99), int(3)],          // miss -> FALSE
      vec![int(2), int(10), OwnedDatum::Null, int(4)], // partial NULL outer vs (10, 20) -> NULL
      vec![int(2), int(77), OwnedDatum::Null, int(5)], // partial NULL outer miss -> FALSE
      vec![int(3), int(1), int(2), int(6)],            // empty group -> FALSE
    ];
    let inner_schema = vec![SqlType::Int8, SqlType::Int8, SqlType::Int8];
    let mut spill_inner_rows: Vec<DataRow> = (0..120)
      .map(|i| vec![int(1), int(1000 + i), int(2000 + i)])
      .collect();
    spill_inner_rows.push(vec![int(1), int(10), int(20)]);
    spill_inner_rows.push(vec![int(1), int(10), OwnedDatum::Null]);
    spill_inner_rows.push(vec![int(2), int(10), int(20)]);

    let (mut exec_spilled_in, _, inner_cnt) = compile_in_filter_plan(InFilterSpec {
      outer_schema: outer_schema.clone(),
      outer_rows: outer_rows.clone(),
      inner_schema: inner_schema.clone(),
      inner_rows: spill_inner_rows.clone(),
      left_col_li: &[1, 2],
      correlated: true,
      negated: false,
      distinct_inner: false,
      batch_size: 13,
    })?;
    let mut spill_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_work_mem(64)
        .with_spill_dir(spill_root.clone());
    let rows1 = drain_exec(&mut exec_spilled_in, &mut spill_ctx).await?;
    assert_eq!(rows1.len(), 1);
    assert_eq!(rows1[0][3], int(1));
    assert_eq!(inner_cnt.get(), 1);

    // Reset and re-run spilled correlated ROW IN -> identical result, inner scanned once more.
    exec_spilled_in.reset()?;
    let rows2 = drain_exec(&mut exec_spilled_in, &mut spill_ctx).await?;
    assert_eq!(rows2, rows1);
    assert_eq!(inner_cnt.get(), 2);

    // Spilled correlated ROW NOT IN -> rows 3, 5, 6.
    let (mut exec_spilled_not_in, ..) = compile_in_filter_plan(InFilterSpec {
      outer_schema,
      outer_rows,
      inner_schema,
      inner_rows: spill_inner_rows,
      left_col_li: &[1, 2],
      correlated: true,
      negated: true,
      distinct_inner: false,
      batch_size: 13,
    })?;
    let not_rows = drain_exec(&mut exec_spilled_not_in, &mut spill_ctx).await?;
    let not_ids: Vec<i64> = not_rows
      .into_iter()
      .map(|r| match r[3] {
        OwnedDatum::Int8(v) => v,
        _ => -1,
      })
      .collect();
    assert_eq!(not_ids, vec![3, 5, 6]);

    // Uncorrelated spilled ROW IN (with partial NULL inner & partial NULL outer).
    let uncorr_outer = vec![
      vec![int(10), int(20), int(1)],
      vec![int(10), int(99), int(2)],
      vec![int(88), int(99), int(3)],
      vec![int(10), OwnedDatum::Null, int(4)],
      vec![int(88), OwnedDatum::Null, int(5)],
    ];
    let mut uncorr_inner: Vec<DataRow> = (0..120)
      .map(|i| vec![int(1000 + i), int(2000 + i)])
      .collect();
    uncorr_inner.push(vec![int(10), int(20)]);
    uncorr_inner.push(vec![int(10), OwnedDatum::Null]);
    let (mut exec_uncorr_not_in, _, uncorr_cnt) = compile_in_filter_plan(InFilterSpec {
      outer_schema: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      outer_rows: uncorr_outer,
      inner_schema: vec![SqlType::Int8, SqlType::Int8],
      inner_rows: uncorr_inner,
      left_col_li: &[0, 1],
      correlated: false,
      negated: true,
      distinct_inner: false,
      batch_size: 11,
    })?;
    let uncorr_ids: Vec<i64> = drain_exec(&mut exec_uncorr_not_in, &mut spill_ctx)
      .await?
      .into_iter()
      .map(|r| match r[2] {
        OwnedDatum::Int8(v) => v,
        _ => -1,
      })
      .collect();
    assert_eq!(uncorr_ids, vec![3, 5]);
    assert_eq!(uncorr_cnt.get(), 1);

    let _ = fs::remove_dir_all(&spill_root);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn decorrelated_in_handles_mixed_numeric_types_exact_ints_and_cancellation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // 1) Mixed numeric widths + exact 64-bit ints > 2^53.
    let base = (1_i64 << 56) + 1;
    let outer_schema = vec![SqlType::Int8, SqlType::Numeric, SqlType::Int8];
    let outer_rows = vec![
      vec![int(1), decimal("5.00"), int(base)],
      vec![int(1), decimal("5.00"), int(base + 1)],
      vec![int(2), decimal("7.50"), int(100)],
    ];
    let inner_schema = vec![SqlType::Int4, SqlType::Int8, SqlType::Int8];
    let inner_rows = vec![
      vec![int4(1), int(5), int(base)],
      vec![int4(2), decimal("7.5"), int(100)],
    ];
    let (mut exec, _, inner_cnt) = compile_in_filter_plan(InFilterSpec {
      outer_schema: outer_schema.clone(),
      outer_rows: outer_rows.clone(),
      inner_schema: inner_schema.clone(),
      inner_rows: inner_rows.clone(),
      left_col_li: &[1, 2],
      correlated: true,
      negated: false,
      distinct_inner: false,
      batch_size: 2,
    })?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let rows = drain_exec(&mut exec, &mut ctx).await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][2], int(base));
    assert_eq!(rows[1][2], int(100));
    assert_eq!(inner_cnt.get(), 1);

    // 2) Cancellation checkpoint stops inner materialization promptly.
    let (mut abort_exec, ..) = compile_in_filter_plan(InFilterSpec {
      outer_schema,
      outer_rows,
      inner_schema,
      inner_rows,
      left_col_li: &[1, 2],
      correlated: true,
      negated: false,
      distinct_inner: false,
      batch_size: 1,
    })?;
    let abort = AbortSource::new();
    abort.abort();
    let mut cancel_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_abort(abort.token());
    let err = drain_exec(&mut abort_exec, &mut cancel_ctx)
      .await
      .expect_err("pre-cancelled context must abort correlated IN");
    assert!(matches!(err, ExecError::Canceled));

    // Unused helper sanity check so spill manager import is exercised directly.
    let _ = SpillManager::new(HioSpillDevice::new(env::temp_dir()), 1024);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn rl8_01_in_partial_distinct_and_group_by_preserve_multiplicity() -> TestResult {
  use anydb_expr::EvalPolicy;
  use anydb_plan::{AggregateNode, OutputCol, ProjectItem, opt::OptimizerPipeline};
  use anydb_sql_ir::JoinKind;

  use super::{INNER_TABLE_ID, OUTER_TABLE_ID, TableSpec, TestLeaf, compile_rc, push_scan};

  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // 1. `t(1) WHERE t.k IN (SELECT a FROM s GROUP BY a, b)` with s = [(1, 10), (1, 20)]
    // 2. `t(1) WHERE t.k IN (SELECT a FROM (SELECT DISTINCT a, b FROM s) d)`
    for use_distinct in [false, true] {
      let mut plan = PlanIr::new();
      let outer = push_scan(&mut plan, OUTER_TABLE_ID, 1)?;
      let inner_scan = push_scan(&mut plan, INNER_TABLE_ID, 2)?;
      let dedup_node = if use_distinct {
        plan.push_node(PlanNode::Distinct {
          input: inner_scan,
          on_li: 0..0,
        })?
      } else {
        let g_start = u32::try_from(plan.expr_ref_li.len())?;
        for col in [0_u32, 1_u32] {
          let e = plan.push_expr(ExprNode::Column(col), ty(SqlType::Int8))?;
          plan.push_expr_ref(e)?;
        }
        let g_end = u32::try_from(plan.expr_ref_li.len())?;
        plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
          input: inner_scan,
          group_li: g_start..g_end,
          agg_li: 0..0,
          having: None,
          grouping_set_li: Vec::new(),
        })))?
      };
      let proj_col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
      let p_start = u32::try_from(plan.project_item_li.len())?;
      plan.project_item_li.push(ProjectItem {
        expr: proj_col,
        name_id: 0,
      });
      let p_end = u32::try_from(plan.project_item_li.len())?;
      let sub_root = plan.push_node(PlanNode::Project {
        input: dedup_node,
        item_li: p_start..p_end,
      })?;
      let lhs = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
      let l_start = u32::try_from(plan.expr_arg_li.len())?;
      plan.push_expr_arg(lhs)?;
      let l_end = u32::try_from(plan.expr_arg_li.len())?;
      let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
        plan: sub_root,
        kind: SubqueryKind::In,
        left_li: l_start..l_end,
        elem_ty: SqlType::Int8,
      }))?;
      let pred = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Bool))?;
      plan.root = plan.push_node(PlanNode::Filter { input: outer, pred })?;
      plan.output_li = vec![OutputCol {
        name_id: 0,
        sql_type: SqlType::Int8,
        type_mod: -1,
        elem_type: None,
        enum_type_oid: None,
        nullable: true,
        hidden: false,
      }];

      assert!(OptimizerPipeline::optimize_logical(
        &mut plan,
        EvalPolicy::PG
      ));
      assert!(matches!(
        plan.node(plan.root()),
        Some(PlanNode::Join(j)) if j.kind == JoinKind::Semi
      ));

      let outer_cnt = Rc::new(Cell::new(0));
      let inner_cnt = Rc::new(Cell::new(0));
      let leaf = Rc::new(RefCell::new(TestLeaf {
        outer: TableSpec {
          schema: vec![SqlType::Int8],
          rows: vec![vec![int(1)]],
          batch_size: 2,
          scan_cnt: outer_cnt,
        },
        inner: TableSpec {
          schema: vec![SqlType::Int8, SqlType::Int8],
          rows: vec![vec![int(1), int(10)], vec![int(1), int(20)]],
          batch_size: 2,
          scan_cnt: inner_cnt,
        },
      }));
      let mut exec = compile_rc::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
      let mut ctx =
        ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
      let rows = drain_exec(&mut exec, &mut ctx).await?;
      assert_eq!(rows, vec![vec![int(1)]]);
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
