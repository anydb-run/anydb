//! End-to-end sparse-selection pipeline over the columnar operators.

use std::{cell::RefCell, env, error, fs, process, rc::Rc};

use anydb_base::{OwnedDatum, SqlArray, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, BoundScalar, DataRow, Error, EvalScratch, ExecContext, FilterExec,
  HashJoinExec, HioSpillDevice, JoinKind, LimitExec, PhysExec, Predicate, ProjectExec, ScalarExpr,
  SlotValue, SortKeySpec, SortedExec, SpillManager, ValuesExec,
};
use anydb_expr::{BinaryOp as PlanBinaryOp, ExprNode};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{AggFunc, ExprTy, PlanIr};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::Runtime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn hio_spill(work_mem: usize) -> SpillManager<HioSpillDevice> {
  let root = env::temp_dir().join(format!("anydb-exec-spill-{}", process::id()));
  fs::create_dir_all(&root).ok();
  SpillManager::new(HioSpillDevice::new(root), work_mem)
}

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn row(value_li: &[i64]) -> DataRow {
  value_li.iter().map(|value| int(*value)).collect()
}

fn values(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

async fn collect(exec: &mut PhysExec<ScopedMemKvStore>) -> Result<Vec<DataRow>, anydb_exec::Error> {
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

#[test]
fn sparse_pipeline_before_sort() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let input = values(
      vec![SqlType::Int8; 3],
      vec![
        row(&[1, 10, 1]),
        row(&[2, 10, 2]),
        row(&[3, 10, 3]),
        row(&[4, 20, 4]),
        row(&[5, 30, 5]),
        row(&[6, 30, 6]),
      ],
    );
    let filter = Box::new(PhysExec::Filter(FilterExec::new(
      input,
      Predicate::Gt(ScalarExpr::Col(0), ScalarExpr::Const(int(1))),
      vec![SqlType::Int8; 3],
    )));
    let project = Box::new(PhysExec::Project(ProjectExec::new(
      filter,
      vec![
        ScalarExpr::Col(0),
        ScalarExpr::Col(1),
        ScalarExpr::Const(int(100)),
      ],
      vec![SqlType::Int8; 3],
    )));
    let limit = Box::new(PhysExec::Limit(LimitExec::new(
      project,
      vec![SqlType::Int8; 3],
      4,
      0,
    )));
    let build = values(vec![SqlType::Int8], vec![row(&[10]), row(&[30])]);
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      limit,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(1)],
      JoinKind::Inner,
      vec![SqlType::Int8; 4],
    )));
    let row_li = collect(&mut join).await?;
    assert_eq!(
      row_li,
      vec![
        row(&[2, 10, 100, 10]),
        row(&[3, 10, 100, 10]),
        row(&[5, 30, 100, 30]),
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn sparse_pipeline_after_sort() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let input = values(
      vec![SqlType::Int8; 3],
      vec![
        row(&[1, 10, 1]),
        row(&[2, 10, 2]),
        row(&[3, 10, 3]),
        row(&[4, 20, 4]),
        row(&[5, 30, 5]),
        row(&[6, 30, 6]),
      ],
    );
    let filter = Box::new(PhysExec::Filter(FilterExec::new(
      input,
      Predicate::Gt(ScalarExpr::Col(0), ScalarExpr::Const(int(1))),
      vec![SqlType::Int8; 3],
    )));
    let project = Box::new(PhysExec::Project(ProjectExec::new(
      filter,
      vec![
        ScalarExpr::Col(0),
        ScalarExpr::Col(1),
        ScalarExpr::Const(int(100)),
      ],
      vec![SqlType::Int8; 3],
    )));
    let limit = Box::new(PhysExec::Limit(LimitExec::new(
      project,
      vec![SqlType::Int8; 3],
      4,
      0,
    )));
    let build = values(vec![SqlType::Int8], vec![row(&[10]), row(&[30])]);
    let join = Box::new(PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      limit,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(1)],
      JoinKind::Inner,
      vec![SqlType::Int8; 4],
    ))));
    let mut exec = PhysExec::Sort(Box::new(
      SortedExec::new(join, vec![SqlType::Int8; 4], vec![SortKeySpec::asc(0)]).with_limit(2),
    ));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li, vec![row(&[2, 10, 100, 10]), row(&[3, 10, 100, 10])]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn aggregate_over_sorted_rows() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let input = values(
      vec![SqlType::Int8; 4],
      vec![row(&[2, 10, 100, 10]), row(&[3, 10, 100, 10])],
    );
    let agg = AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(2)));
    let mut exec = PhysExec::Aggregate(Box::new(
      AggregateExec::new(
        input,
        vec![1],
        Vec::new(),
        vec![agg],
        vec![SqlType::Int8; 2],
      )
      .with_work_mem(1)
      .with_spill(hio_spill(1)),
    ));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li, vec![row(&[10, 200])]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn aggregate_spill_merges_equal_keys() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let input = values(
      vec![SqlType::Int8; 2],
      vec![row(&[10, 100]), row(&[10, 200])],
    );
    let agg = AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1)));
    let mut exec = PhysExec::Aggregate(Box::new(
      AggregateExec::new(
        input,
        vec![0],
        Vec::new(),
        vec![agg],
        vec![SqlType::Int8; 2],
      )
      .with_work_mem(1)
      .with_spill(hio_spill(1)),
    ));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li, vec![row(&[10, 300])]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn sparse_selection_survives_join_sort_and_spill() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let input = values(
      vec![SqlType::Int8; 3],
      vec![
        row(&[1, 10, 1]),
        row(&[2, 10, 2]),
        row(&[3, 10, 3]),
        row(&[4, 20, 4]),
        row(&[5, 30, 5]),
        row(&[6, 30, 6]),
      ],
    );
    let filter = Box::new(PhysExec::Filter(FilterExec::new(
      input,
      Predicate::Gt(ScalarExpr::Col(0), ScalarExpr::Const(int(1))),
      vec![SqlType::Int8; 3],
    )));
    let project = Box::new(PhysExec::Project(ProjectExec::new(
      filter,
      vec![
        ScalarExpr::Col(0),
        ScalarExpr::Col(1),
        ScalarExpr::Const(int(100)),
      ],
      vec![SqlType::Int8; 3],
    )));
    let limit = Box::new(PhysExec::Limit(LimitExec::new(
      project,
      vec![SqlType::Int8; 3],
      4,
      0,
    )));
    let build = values(vec![SqlType::Int8], vec![row(&[10]), row(&[30])]);
    let join = Box::new(PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      limit,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(1)],
      JoinKind::Inner,
      vec![SqlType::Int8; 4],
    ))));
    let top = Box::new(PhysExec::Sort(Box::new(
      SortedExec::new(join, vec![SqlType::Int8; 4], vec![SortKeySpec::asc(0)]).with_limit(2),
    )));
    let agg = AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(2)));
    let mut exec = PhysExec::Aggregate(Box::new(
      AggregateExec::new(top, vec![1], Vec::new(), vec![agg], vec![SqlType::Int8; 2])
        .with_work_mem(1)
        .with_spill(hio_spill(1)),
    ));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li, vec![row(&[10, 200])]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn project_unnest_null_and_empty_array_emit_empty() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let input = values(vec![SqlType::Int8], vec![row(&[1]), row(&[2]), row(&[3])]);
    // A sparse selection keeps rows 2 and 3; neither spread source produces a
    // single output row, so the projection must not fabricate row indices.
    let filter = Box::new(PhysExec::Filter(FilterExec::new(
      input,
      Predicate::Gt(ScalarExpr::Col(0), ScalarExpr::Const(int(1))),
      vec![SqlType::Int8],
    )));
    let empty = OwnedDatum::Array(SqlArray::empty(SqlType::Int4));
    let mut exec = PhysExec::Project(ProjectExec::new(
      filter,
      vec![
        ScalarExpr::Col(0),
        ScalarExpr::Unnest(Box::new(ScalarExpr::Const(OwnedDatum::Null))),
        ScalarExpr::Unnest(Box::new(ScalarExpr::Const(empty))),
      ],
      vec![SqlType::Int8, SqlType::Int4, SqlType::Int4],
    ));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let chunk = exec
      .next_chunk(&mut ctx)
      .await?
      .ok_or("unnest projection must emit an empty batch")?;
    assert_eq!(chunk.row_len(), 0);
    assert_eq!(chunk.physical_row_len(), 0);
    assert_eq!(chunk.col_len(), 3);
    assert!(chunk.datum(0, 0).is_none());
    assert_eq!(collect(&mut exec).await?, Vec::<DataRow>::new());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn top_n_compact_wide_batch_within_work_mem() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // The inner sort emits multi-row batches; each one carries payloads far
    // above the top-N budget, so the retained batch must be compacted down to
    // the rows the heap still references.
    let wide = "x".repeat(2048);
    let input_li: Vec<DataRow> = (0..1_400_i64)
      .rev()
      .map(|value| vec![int(value), OwnedDatum::Text(wide.clone().into())])
      .collect();
    let scan = values(vec![SqlType::Int8, SqlType::Text], input_li);
    let batched = Box::new(PhysExec::Sort(Box::new(
      SortedExec::new(
        scan,
        vec![SqlType::Int8, SqlType::Text],
        vec![SortKeySpec::asc(0)],
      )
      .with_work_mem(1 << 20)
      .with_spill(hio_spill(1 << 20)),
    )));
    let mut exec = PhysExec::Sort(Box::new(
      SortedExec::new(
        batched,
        vec![SqlType::Int8, SqlType::Text],
        vec![SortKeySpec::asc(0)],
      )
      .with_limit(3)
      .with_work_mem(64 * 1024),
    ));
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![
        vec![int(0), OwnedDatum::Text(wide.clone().into())],
        vec![int(1), OwnedDatum::Text(wide.clone().into())],
        vec![int(2), OwnedDatum::Text(wide.into())],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn wide_sort_count_lane_byte_against_work_mem() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let wide = "y".repeat(2048);
    let input_li: Vec<DataRow> = (0..1_400_i64)
      .rev()
      .map(|value| vec![int(value), OwnedDatum::Text(wide.clone().into())])
      .collect();
    // Without a spill device the wide batch must fail the `work_mem` gate
    // instead of silently retaining every lane.
    let mut no_spill = PhysExec::Sort(Box::new(
      SortedExec::new(
        values(vec![SqlType::Int8, SqlType::Text], input_li.clone()),
        vec![SqlType::Int8, SqlType::Text],
        vec![SortKeySpec::asc(0)],
      )
      .with_work_mem(256 * 1024),
    ));
    let err = collect(&mut no_spill)
      .await
      .expect_err("a wide sort must respect work_mem");
    assert!(matches!(err, Error::WorkMemExceeded));

    // A configured spill device makes the same input sort to completion.
    let mut spilled = PhysExec::Sort(Box::new(
      SortedExec::new(
        values(vec![SqlType::Int8, SqlType::Text], input_li),
        vec![SqlType::Int8, SqlType::Text],
        vec![SortKeySpec::asc(0)],
      )
      .with_work_mem(256 * 1024)
      .with_spill(hio_spill(1 << 20)),
    ));
    let row_li = collect(&mut spilled).await?;
    assert_eq!(row_li.len(), 1_400);
    assert!(
      row_li
        .iter()
        .enumerate()
        .all(|(index, row)| row[0] == int(index as i64))
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn bound_expression_read_borrowed_lane() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let int_ty = || ExprTy {
      sql_type: SqlType::Int8,
      nullable: true,
    };
    let bool_ty = || ExprTy {
      sql_type: SqlType::Bool,
      nullable: true,
    };
    let mut plan = PlanIr::default();
    let col = plan.push_expr(ExprNode::Column(0), int_ty())?;
    let four = plan.push_expr(ExprNode::Int8(4), int_ty())?;
    let gt = plan.push_expr(
      ExprNode::Binary {
        op: PlanBinaryOp::Gt,
        left: col,
        right: four,
      },
      bool_ty(),
    )?;
    let two = plan.push_expr(ExprNode::Int8(2), int_ty())?;
    let doubled = plan.push_expr(
      ExprNode::Binary {
        op: PlanBinaryOp::Mul,
        left: col,
        right: two,
      },
      int_ty(),
    )?;
    let plan = Rc::new(plan);
    let plan_ref = PlanIr::as_ref(&plan);
    let scratch = Rc::new(RefCell::new(EvalScratch::new(&plan_ref)));
    let bound = |expr| {
      ScalarExpr::Bound(Box::new(BoundScalar {
        plan: Rc::clone(&plan),
        expr,
        slot: Rc::new(SlotValue {
          scratch: Some(Rc::clone(&scratch)),
          ..SlotValue::default()
        }),
      }))
    };
    // A scratch-owning bound expression must evaluate from the borrowed lane
    // view instead of forcing a full owning-row clone per input row.
    assert!(!bound(gt).needs_row());

    let input = values(vec![SqlType::Int8], vec![row(&[1]), row(&[5]), row(&[9])]);
    let filter = Box::new(PhysExec::Filter(FilterExec::new(
      input,
      Predicate::Bound(bound(gt)),
      vec![SqlType::Int8],
    )));
    let mut exec = PhysExec::Project(ProjectExec::new(
      filter,
      vec![bound(doubled)],
      vec![SqlType::Int8],
    ));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li, vec![row(&[10]), row(&[18])]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn aggregate_single_text_key_merges_equal_rows() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let input = values(
      vec![SqlType::Text, SqlType::Int8],
      vec![
        vec![OwnedDatum::Text("alpha".into()), int(1)],
        vec![OwnedDatum::Text("alpha".into()), int(2)],
        vec![OwnedDatum::Text("beta".into()), int(3)],
      ],
    );
    let agg = AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1)));
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      input,
      vec![0],
      Vec::new(),
      vec![agg],
      vec![SqlType::Text, SqlType::Int8],
    )));
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![
        vec![OwnedDatum::Text("alpha".into()), int(3)],
        vec![OwnedDatum::Text("beta".into()), int(3)],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn spilled_text_key_merges_with_its_seed_group() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let input = values(
      vec![SqlType::Text, SqlType::Int8],
      vec![
        vec![OwnedDatum::Text("alpha".into()), int(100)],
        vec![OwnedDatum::Text("alpha".into()), int(200)],
        vec![OwnedDatum::Text("beta".into()), int(300)],
      ],
    );
    let agg = AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1)));
    let mut exec = PhysExec::Aggregate(Box::new(
      AggregateExec::new(
        input,
        vec![0],
        Vec::new(),
        vec![agg],
        vec![SqlType::Text, SqlType::Int8],
      )
      .with_work_mem(1)
      .with_spill(hio_spill(1)),
    ));
    let row_li = collect(&mut exec).await?;
    // Partition order is independent of insertion order, so compare the group
    // set rather than a fixed sequence.
    assert_eq!(row_li.len(), 2);
    assert!(row_li.contains(&vec![OwnedDatum::Text("alpha".into()), int(300)]));
    assert!(row_li.contains(&vec![OwnedDatum::Text("beta".into()), int(300)]));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
