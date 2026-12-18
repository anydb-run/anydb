//! r7a2c: end-to-end ordering for spill-less sort callers and their tight work_mem
//! in-place fallback.

use core::mem::size_of;
use std::error;

use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
use anydb_exec::{
  AggOrderKey, AggSpec, AggregateExec, DataRow, ExecContext, HierarchyCfg, HierarchyExec, JoinKind,
  MergeJoinExec, PhysExec, Predicate, ScalarExpr, SiblingKey, ValuesExec,
};
use anydb_plan::AggFunc;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn value_exec(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

fn context() -> ExecContext<PgDialect, NoSysView> {
  ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty())
}

fn int_row(value: i64) -> DataRow {
  vec![int(value)]
}

async fn drain(
  exec: &mut PhysExec,
  ctx: &mut ExecContext<PgDialect, NoSysView>,
) -> Result<Vec<DataRow>, anydb_exec::Error> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

#[test]
fn aggregate_order_and_percentile_return_ordered_output() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let row_li: Vec<DataRow> = (0..64i64).map(|value| int_row((value * 37) % 64)).collect();
    let mut array_spec = AggSpec::new(AggFunc::ArrayAgg, Some(ScalarExpr::Col(0)));
    array_spec.order_li.push(AggOrderKey {
      expr: ScalarExpr::Col(0),
      dir: SortDir::Desc,
      null_order: NullOrder::Last,
    });
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      value_exec(vec![SqlType::Int8], row_li.clone()),
      Vec::new(),
      Vec::new(),
      vec![array_spec],
      vec![SqlType::Int8Array],
    )));
    // This integration path keeps the aggregate state resident above the sort
    // index budget; the tight-memory in-place fallback is covered by the
    // aggregate.rs unit tests.
    let mut ctx = context().with_work_mem(1 << 20);
    let out = drain(&mut exec, &mut ctx).await?;
    assert_eq!(out.len(), 1);
    match &out[0][0] {
      OwnedDatum::Array(array) => {
        let view = array.as_ref();
        assert_eq!(view.len(), 64);
        for index in 0..64usize {
          let want = 63i64 - index as i64;
          let got = view.get_owned(index);
          assert_eq!(got, Some(int(want)), "ordered index {index}");
        }
      }
      other => return Err(format!("expected array_agg output, got {other:?}").into()),
    }

    let percentile_row_li: Vec<DataRow> = (0..64i64)
      .map(|value| vec![int(value), OwnedDatum::Float8(0.5)])
      .collect();
    let mut percentile = AggSpec::new(AggFunc::PercentileCont, Some(ScalarExpr::Col(0)));
    percentile.delim = Some(ScalarExpr::Col(1));
    percentile.within_group_dir = Some(SortDir::Asc);
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Float8], percentile_row_li),
      Vec::new(),
      Vec::new(),
      vec![percentile],
      vec![SqlType::Float8],
    )));
    let mut ctx = context().with_work_mem(1 << 20);
    let out = drain(&mut exec, &mut ctx).await?;
    match out.first().and_then(|row| row.first()) {
      Some(OwnedDatum::Float8(value)) => assert!((value - 31.5).abs() < f64::EPSILON),
      other => return Err(format!("expected percentile_cont value, got {other:?}").into()),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_join_sort_falls_back_under_tight_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let row_cnt = 64usize;
    let left_row_li: Vec<DataRow> = (0..row_cnt as i64)
      .map(|value| int_row((value * 37) % row_cnt as i64))
      .collect();
    let right_row_li = vec![int_row(0), int_row(1)];
    let left = value_exec(vec![SqlType::Int8], left_row_li);
    let right = value_exec(vec![SqlType::Int8], right_row_li);
    let join = MergeJoinExec::new(
      left,
      right,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::MergeJoin(Box::new(join));
    let used_byte = row_cnt.saturating_mul(size_of::<OwnedDatum>().saturating_add(24));
    let mut ctx = context().with_work_mem(used_byte);
    let out = drain(&mut exec, &mut ctx).await?;
    assert_eq!(out.len(), 2);
    assert!(out.iter().all(|row| row.len() == 2));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn hierarchy_sibling_sort_stays_ordered_within_input_budget() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let row_li: Vec<DataRow> = [4i64, 1, 5, 2, 3].into_iter().map(int_row).collect();
    let cfg = HierarchyCfg {
      out_ty: vec![
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Bool,
        SqlType::Bool,
      ],
      base_width: 1,
      start_with: None,
      connect_by: Predicate::always(false),
      nocycle: false,
      path_li: Vec::new(),
      sibling_key_li: vec![SiblingKey {
        expr: ScalarExpr::Col(0),
        dir: SortDir::Asc,
        null_order: NullOrder::Last,
      }],
      max_depth: 1,
      uses_prior: false,
    };
    let mut exec = PhysExec::Hierarchy(Box::new(HierarchyExec::new(
      value_exec(vec![SqlType::Int8], row_li),
      cfg,
    )));
    let used_byte = 5usize.saturating_mul(size_of::<OwnedDatum>().saturating_add(24));
    // Materializing the input already charges more than the sibling index
    // buffers; the tight-memory in-place fallback is covered by the
    // hierarchy.rs unit tests.
    let mut ctx = context().with_work_mem(used_byte);
    let out = drain(&mut exec, &mut ctx).await?;
    let got: Vec<i64> = out
      .iter()
      .filter_map(|row| match row.first() {
        Some(OwnedDatum::Int8(value)) => Some(*value),
        _ => None,
      })
      .collect();
    assert_eq!(got, vec![1, 2, 3, 4, 5]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
