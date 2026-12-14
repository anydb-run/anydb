//! Aggregation, grouping sets, windows and recursive CTEs.

use std::{
  cell::RefCell,
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{OwnedDatum, SchemaId, SqlArray, SqlType, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, BoundScalar, DataRow, DeltaExec, Error, ExecContext, FilterExec,
  FrameBound, FrameSpec, PartialAvg, PartialStateCol, PartialVar, PhysExec, Predicate, ProjectExec,
  RecursiveCteExec, ScalarExpr, SlotValue, SortKeySpec, ValuesExec, WindowExec, WindowFuncSpec,
  WindowSpec, rollup_set_li,
};
use anydb_expr::{BinaryOp as PlanBinaryOp, ExprNode};
use anydb_plan::{AggFunc, PlanIr};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{FrameExclusion, FrameUnit, NullOrder, SortDir};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn value_exec(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

/// One `string_agg` item with the SQL default comma separator.
fn string_agg(col: usize) -> AggSpec {
  let mut spec = AggSpec::new(AggFunc::StringAgg, Some(ScalarExpr::Col(col)));
  spec.delim = Some(ScalarExpr::Const(OwnedDatum::Text(",".into())));
  spec
}

async fn collect(
  exec: &mut PhysExec,
  ctx: &mut ExecContext<PgDialect, NoSysView>,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

include!("query/window_agg.rs");

include!("query/partial_agg.rs");

include!("query/window_range.rs");

include!("query/advisory.rs");

#[test]
fn recursive_growth_over_work_mem_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let seed = value_exec(vec![SqlType::Int8], vec![vec![int(0)]]);
    let step_row_li = (0..20).map(|value| vec![int(value)]).collect();
    let step = value_exec(vec![SqlType::Int8], step_row_li);
    let delta = Rc::new(RefCell::new(Vec::new()));
    let exec = RecursiveCteExec::new(seed, step, true, vec![SqlType::Int8], Rc::clone(&delta));
    let mut exec = PhysExec::RecursiveCte(Box::new(exec));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty()).with_work_mem(2_048);
    let err = loop {
      match exec.next_chunk(&mut ctx).await {
        Ok(Some(_)) => continue,
        Ok(None) => panic!("expected WorkMemExceeded, got end of stream"),
        Err(err) => break err,
      }
    };
    assert!(matches!(err, Error::WorkMemExceeded));
    Ok(())
  })
}
