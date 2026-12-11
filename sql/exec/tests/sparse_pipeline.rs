//! End-to-end sparse-selection pipeline over the columnar operators.

use std::error;

use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, ExecContext, FilterExec, HashJoinExec, JoinKind, LimitExec,
  MemSpillDevice, PhysExec, Predicate, ProjectExec, ScalarExpr, SortKeySpec, SortedExec,
  SpillBackend, SpillManager, ValuesExec,
};
use anydb_plan::AggFunc;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn row(value_li: &[i64]) -> DataRow {
  value_li.iter().map(|value| int(*value)).collect()
}

fn values(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

async fn collect(exec: &mut PhysExec) -> Result<Vec<DataRow>, anydb_exec::Error> {
  let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

#[test]
fn sparse_pipeline_before_sort() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })?;
  Ok(())
}

#[test]
fn sparse_pipeline_after_sort() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })?;
  Ok(())
}

#[test]
fn aggregate_over_sorted_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
      .with_spill(SpillManager::new(
        SpillBackend::Mem(MemSpillDevice::new()),
        1,
      )),
    ));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li, vec![row(&[10, 200])]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn aggregate_spill_merges_equal_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
      .with_spill(SpillManager::new(
        SpillBackend::Mem(MemSpillDevice::new()),
        1,
      )),
    ));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li, vec![row(&[10, 300])]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn sparse_selection_survives_join_sort_and_spill() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
        .with_spill(SpillManager::new(
          SpillBackend::Mem(MemSpillDevice::new()),
          1,
        )),
    ));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li, vec![row(&[10, 200])]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
