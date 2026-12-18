//! Aggregation, grouping sets, windows and recursive CTEs.

use std::{
  cell::RefCell,
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{
  ColId, OwnedDatum, SchemaId, SqlArray, SqlDecimal, SqlType, TableId, TierPolicy, TimeoutBudget,
};
use anydb_exec::{
  AggSpec, AggregateExec, BoundScalar, DataRow, DeltaExec, Error, ExecContext, FilterExec,
  FrameBound, FrameSpec, LeafBuilder, PartialAggLayout, PartialStateCol, PartialVar, PhysExec,
  Predicate, ProjectExec, RecursiveCteExec, ScalarExpr, SlotValue, SortKeySpec, ValuesExec,
  WindowExec, WindowFuncSpec, WindowSpec, compile, rollup_set_li,
};
use anydb_expr::{BinaryOp as PlanBinaryOp, ExprNode};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, BoundValue, ExprTy, FrameBoundKind, PlanId, PlanIr, PlanNode,
  PlanRef, ScanNode, Slot, SortKey, ValuesNode, WindowFrame, WindowFunc, WindowItem, WindowNode,
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{FrameExclusion, FrameUnit, NullOrder, SortDir};
use hio::MockRuntime;
use jiff::Timestamp;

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

#[path = "support/plugin_reg.rs"]
mod plugin_reg;

include!("query/window_agg.rs");

include!("query/partial_agg.rs");

include!("query/window_range.rs");

include!("query/window_range_type.rs");

include!("query/advisory.rs");

#[path = "query/aggregate_sqlancer.rs"]
mod aggregate_sqlancer;
#[path = "query/analyze_stats.rs"]
mod analyze_stats;
#[path = "query/dialect_exec.rs"]
mod dialect_exec;
#[path = "query/issue07f2_json_agg.rs"]
mod issue07f2_json_agg;
#[path = "query/r4d2a_table_func.rs"]
mod r4d2a_table_func;
#[path = "query/r4d2b2_analyze_histogram_merge.rs"]
mod r4d2b2_analyze_histogram_merge;
#[path = "query/r4e3a_record_field_test.rs"]
mod r4e3a_record_field_test;
#[path = "query/r4e3b_srf_spread.rs"]
mod r4e3b_srf_spread;
#[path = "query/r5a2b_exec_plugin_scope_test.rs"]
mod r5a2b_exec_plugin_scope_test;
#[path = "query/r5p2_plugin_srf.rs"]
mod r5p2_plugin_srf;
#[path = "query/r7a2c_json_table_func_test.rs"]
mod r7a2c_json_table_func_test;
#[path = "query/r7d19_index_merge.rs"]
mod r7d19_index_merge;
#[path = "query/r9p11_index_merge.rs"]
mod r9p11_index_merge;
#[path = "query/r7d20_decorrelate.rs"]
mod r7d20_decorrelate;
#[path = "query/r7d23_outer_agg.rs"]
mod r7d23_outer_agg;
#[path = "query/r7d23_outer_agg_edge.rs"]
mod r7d23_outer_agg_edge;
#[path = "query/reg_array_cast.rs"]
mod reg_array_cast;
#[path = "query/window_aggregate_type_test.rs"]
mod window_aggregate_type_test;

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
