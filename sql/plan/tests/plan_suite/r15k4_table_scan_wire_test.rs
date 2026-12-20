//! Planner guard blocking unsupported column types from `TiKvExec::TableScan` (`r15k4`).

use anydb_base::SqlType;
use anydb_expr::ColumnHint;
use anydb_plan::{
  Error, PlanIr,
  opt::{LocalExec, SplitterCtx, TiKvExec},
};

use crate::support::{build_scan, split_plan};

#[test]
fn unsupported_table_scan_types_stay_local() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let scan = build_scan(&mut plan, 1, None)?;
  let plan = plan.with_root(scan);

  for hint in [
    ColumnHint::new(SqlType::Interval),
    ColumnHint::new(SqlType::Int128),
    ColumnHint::new(SqlType::Uint128),
    ColumnHint::new(SqlType::TimeTz),
    ColumnHint::new(SqlType::Int4Array),
    ColumnHint::new(SqlType::AnyArray),
    ColumnHint::new(SqlType::Json),
    ColumnHint::new(SqlType::Jsonb),
    ColumnHint::new(SqlType::Numeric),
    ColumnHint::numeric(39, 2),
    ColumnHint::numeric(38, 31),
  ] {
    let ctx = SplitterCtx {
      col_hint_li: vec![hint],
      ..SplitterCtx::default()
    };
    let split = split_plan(&plan, ctx)?;
    assert!(
      !split.has_exec(|op| matches!(op, TiKvExec::TableScan { .. })),
      "{hint:?} must not push TableScan"
    );
    assert!(
      split.has_local(|op| matches!(op, LocalExec::KvScan)),
      "{hint:?} must fall back to local KvScan"
    );
  }
  Ok(())
}

#[test]
fn table_scan_pushdown_flag_blocks_base_scan() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let scan = build_scan(&mut plan, 1, None)?;
  let plan = plan.with_root(scan);
  let ctx = SplitterCtx {
    col_hint_li: vec![ColumnHint::new(SqlType::Int4)],
    table_scan_pushdown_ok: false,
    ..SplitterCtx::default()
  };
  let split = split_plan(&plan, ctx)?;
  assert!(!split.has_exec(|op| matches!(op, TiKvExec::TableScan { .. })));
  assert!(split.has_local(|op| matches!(op, LocalExec::KvScan)));
  Ok(())
}

#[test]
fn tpch_and_clickbench_table_scan_types_push() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let scan = build_scan(&mut plan, 9, None)?;
  let plan = plan.with_root(scan);
  let ctx = SplitterCtx {
    col_hint_li: vec![
      ColumnHint::new(SqlType::Int8),
      ColumnHint::new(SqlType::Int4),
      ColumnHint::new(SqlType::Int2),
      ColumnHint::new(SqlType::Char),
      ColumnHint::new(SqlType::Bpchar),
      ColumnHint::new(SqlType::Varchar),
      ColumnHint::new(SqlType::Text),
      ColumnHint::new(SqlType::Date),
      ColumnHint::new(SqlType::Timestamp),
      ColumnHint::numeric(15, 2),
    ],
    ..SplitterCtx::default()
  };
  let split = split_plan(&plan, ctx)?;
  assert!(
    split.has_exec(|op| matches!(op, TiKvExec::TableScan { .. })),
    "TPC-H and ClickBench column types must push TableScan"
  );
  Ok(())
}
