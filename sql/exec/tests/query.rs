//! Aggregation, grouping sets, windows and recursive CTEs.

use std::{
  error,
  time::{Duration, Instant},
};

use anydb_base::{OwnedDatum, SchemaId, SqlType, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, ExecContext, FrameBound, FrameSpec, NoSysViewProvider,
  PartialAvg, PartialStateCol, PartialVar, PhysExec, RecursiveExec, ScalarExpr, SortKeySpec,
  ValuesExec, WindowExec, WindowFuncSpec, WindowSpec, rollup_set_li,
};
use anydb_plan::AggFunc;
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::{FrameExclusion, FrameUnit, NullOrder, SortDir};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn value_exec(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

async fn collect(
  exec: &mut PhysExec,
  ctx: &mut ExecContext<PgDialect, NoSysViewProvider>,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.into_row_li());
  }
  Ok(out)
}

include!("query/window_agg.rs");

include!("query/advisory.rs");
