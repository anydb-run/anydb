//! r7a2c: bounded CPU checkpoints inside long operator loops.

use core::cell::{Cell, RefCell};
use std::{error, num::NonZeroU32, rc::Rc};

use anydb_base::{
  OwnedDatum, Result as BaseResult, SqlType, TimeoutBudget,
  cpu::{CpuClock, CpuMeter},
};
use anydb_exec::{
  AggOrderKey, AggSpec, AggregateExec, DataRow, Error as ExecError, ExecContext, HashJoinExec,
  HierarchyCfg, HierarchyExec, JoinKind, PhysExec, Predicate, RecursiveCteExec,
  Result as ExecResult, ScalarExpr, SortKeySpec, SortedExec, TableFuncExec, TableFuncSpec,
  ValuesExec, WindowExec, WindowFuncSpec, WindowSpec,
};
use anydb_plan::{AggFunc, TableFunc};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

thread_local! {
  static CLOCK_NS: Cell<u64> = const { Cell::new(0) };
  static CLOCK_STEP: Cell<u64> = const { Cell::new(1_000_000) };
}

struct SteppingClock;

impl CpuClock for SteppingClock {
  fn thread_ns() -> BaseResult<u64> {
    CLOCK_NS.with(|now| {
      let next = now.get().saturating_add(CLOCK_STEP.with(Cell::get));
      now.set(next);
      Ok(next)
    })
  }
}

fn meter(step_ns: u64) -> CpuMeter {
  CLOCK_NS.with(|cell| cell.set(0));
  CLOCK_STEP.with(|cell| cell.set(step_ns));
  CpuMeter::with_clock::<SteppingClock>(Some(NonZeroU32::new(1).unwrap()))
}

fn context() -> ExecContext<PgDialect, NoSysView> {
  ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty())
}

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn value_exec(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

fn assert_cpu_limit(outcome: BaseResult<ExecResult<()>>) -> TestResult {
  match outcome {
    Ok(Err(err)) => {
      assert_eq!(err.sqlstate(), "57014", "{err:?}");
      assert!(err.to_string().contains("CPU"), "{err:?}");
      Ok(())
    }
    Err(err) => {
      assert_eq!(err.sqlstate(), "57014", "{err:?}");
      assert!(err.to_string().contains("CPU"), "{err:?}");
      Ok(())
    }
    Ok(Ok(())) => Err("long computation finished without observing the CPU limit".into()),
  }
}

async fn drain(exec: &mut PhysExec, ctx: &mut ExecContext<PgDialect, NoSysView>) -> ExecResult<()> {
  while exec.next_chunk(ctx).await?.is_some() {}
  Ok(())
}

#[test]
fn sort_loop_observes_cpu_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let row_li: Vec<DataRow> = (0..20_000i64)
      .map(|value| vec![int((value * 7_919) % 20_000)])
      .collect();
    let input = value_exec(vec![SqlType::Int8], row_li);
    let sorted = SortedExec::new(input, vec![SqlType::Int8], vec![SortKeySpec::asc(0)]);
    let mut exec = PhysExec::Sort(Box::new(sorted));
    let mut ctx = context();
    let mut meter = meter(5_000);
    let outcome = meter
      .track(async { drain(&mut exec, &mut ctx).await })
      .await;
    assert_cpu_limit(outcome)
  })?;
  Ok(())
}

#[test]
fn stable_sort_keeps_equal_key_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let row_li: Vec<DataRow> = (0..64i64)
      .map(|value| vec![int(value % 7), int(value)])
      .collect();
    let input = value_exec(vec![SqlType::Int8, SqlType::Int8], row_li);
    let sorted = SortedExec::new(
      input,
      vec![SqlType::Int8, SqlType::Int8],
      vec![SortKeySpec::asc(0)],
    );
    let mut exec = PhysExec::Sort(Box::new(sorted));
    let mut ctx = context();
    let mut out = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      out.extend(chunk.row_iter());
    }
    for key in 0..7i64 {
      let key_row: Vec<i64> = out
        .iter()
        .filter(|row| row[0] == int(key))
        .filter_map(|row| match row.get(1) {
          Some(OwnedDatum::Int8(value)) => Some(*value),
          _ => None,
        })
        .collect();
      let want: Vec<i64> = (0..64i64).filter(|value| value % 7 == key).collect();
      assert_eq!(key_row, want);
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn ordered_aggregate_loop_observes_cpu_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let row_li: Vec<DataRow> = (0..1_200i64)
      .map(|value| vec![int((value * 37) % 1_200)])
      .collect();
    let mut spec = AggSpec::new(AggFunc::ArrayAgg, Some(ScalarExpr::Col(0)));
    spec.order_li.push(AggOrderKey {
      expr: ScalarExpr::Col(0),
      dir: SortDir::Desc,
      null_order: NullOrder::Last,
    });
    let aggregate = AggregateExec::new(
      value_exec(vec![SqlType::Int8], row_li),
      Vec::new(),
      Vec::new(),
      vec![spec],
      vec![SqlType::Int8Array],
    );
    let mut exec = PhysExec::Aggregate(Box::new(aggregate));
    let mut ctx = context();
    let mut meter = meter(130_000);
    let outcome = meter
      .track(async {
        let chunk = exec.next_chunk(&mut ctx).await?;
        if chunk.is_none() {
          return Err(ExecError::Invalid("expected an aggregate row"));
        }
        Ok(())
      })
      .await;
    assert_cpu_limit(outcome)
  })?;
  Ok(())
}

#[test]
fn hash_join_null_probe_observes_cpu_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let build_row_li: Vec<DataRow> = (0..20_000).map(|_| vec![OwnedDatum::Null]).collect();
    let probe_row_li: Vec<DataRow> = (0..100i64).map(|value| vec![int(value)]).collect();
    let join = HashJoinExec::new(
      value_exec(vec![SqlType::Int8], build_row_li),
      value_exec(vec![SqlType::Int8], probe_row_li),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::AntiNullAware,
      vec![SqlType::Int8],
    );
    let mut exec = PhysExec::HashJoin(Box::new(join));
    let mut ctx = context();
    let mut meter = meter(5_000);
    let outcome = meter
      .track(async { drain(&mut exec, &mut ctx).await })
      .await;
    assert_cpu_limit(outcome)
  })?;
  Ok(())
}

#[test]
fn window_loop_observes_cpu_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let row_li: Vec<DataRow> = (0..20_000i64)
      .rev()
      .map(|value| vec![int(value), int(value)])
      .collect();
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 1),
      filter: None,
      frame: None,
    };
    let window = WindowExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], row_li),
      vec![spec],
      2,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Float8],
    );
    let mut exec = PhysExec::Window(Box::new(window));
    let mut ctx = context();
    let mut meter = meter(5_000);
    let outcome = meter
      .track(async { drain(&mut exec, &mut ctx).await })
      .await;
    assert_cpu_limit(outcome)
  })?;
  Ok(())
}

#[test]
fn hierarchy_root_scan_observes_cpu_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let row_li: Vec<DataRow> = (0..60_000i64).map(|value| vec![int(value)]).collect();
    let cfg = HierarchyCfg {
      out_ty: vec![
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Bool,
        SqlType::Bool,
      ],
      base_width: 1,
      start_with: Some(Predicate::always(false)),
      connect_by: Predicate::always(false),
      nocycle: false,
      path_li: Vec::new(),
      sibling_key_li: Vec::new(),
      max_depth: u32::MAX,
      uses_prior: false,
    };
    let hierarchy = HierarchyExec::new(value_exec(vec![SqlType::Int8], row_li), cfg);
    let mut exec = PhysExec::Hierarchy(Box::new(hierarchy));
    let mut ctx = context();
    let mut meter = meter(7_000);
    let outcome = meter
      .track(async { drain(&mut exec, &mut ctx).await })
      .await;
    assert_cpu_limit(outcome)
  })?;
  Ok(())
}

#[test]
fn recursive_seed_loop_observes_cpu_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let seed_row_li: Vec<DataRow> = (0..60_000i64).map(|value| vec![int(value)]).collect();
    let seed = value_exec(vec![SqlType::Int8], seed_row_li);
    let step = value_exec(vec![SqlType::Int8], Vec::new());
    let delta = Rc::new(RefCell::new(Vec::new()));
    let recursive = RecursiveCteExec::new(seed, step, true, vec![SqlType::Int8], delta);
    let mut exec = PhysExec::RecursiveCte(Box::new(recursive));
    let mut ctx = context();
    let mut meter = meter(10_000);
    let outcome = meter
      .track(async { drain(&mut exec, &mut ctx).await })
      .await;
    assert_cpu_limit(outcome)
  })?;
  Ok(())
}

#[test]
fn table_function_generation_observes_cpu_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let spec = TableFuncSpec {
      func: TableFunc::GenerateSeries,
      arg_li: vec![ScalarExpr::Const(int(1)), ScalarExpr::Const(int(200_000))],
      col_def_li: Vec::new(),
      ordinality: false,
      col_len: 1,
      out_ty: vec![SqlType::Int8],
      ext_name: None,
      sql_srf_row_li: None,
    };
    let mut exec = PhysExec::TableFunc(Box::new(TableFuncExec::new(spec)));
    let mut ctx = context();
    let mut meter = meter(10_000);
    let outcome = meter
      .track(async {
        let chunk = exec.next_chunk(&mut ctx).await?;
        if chunk.is_none() {
          return Err(ExecError::Invalid("expected a generated batch"));
        }
        Ok(())
      })
      .await;
    assert_cpu_limit(outcome)
  })?;
  Ok(())
}

#[test]
fn predicate_membership_loop_observes_cpu_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let value_li: Vec<ScalarExpr> = (0..2_048i64)
      .map(|value| ScalarExpr::Const(int(value)))
      .collect();
    let pred = Predicate::In {
      expr: ScalarExpr::Col(0),
      value_li,
      negated: false,
    };
    let row = vec![int(9_999)];
    let ctx = context();
    let mut meter = meter(5_000);
    let outcome = meter
      .track(async {
        for _ in 0..150 {
          if pred.matches_in(&row, &ctx)? {
            return Err(ExecError::Invalid("unexpected membership match"));
          }
        }
        Ok(())
      })
      .await;
    assert_cpu_limit(outcome)
  })?;
  Ok(())
}

#[test]
fn small_work_finishes_without_cpu_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let row_li: Vec<DataRow> = (0..16i64).rev().map(|value| vec![int(value)]).collect();
    let input = value_exec(vec![SqlType::Int8], row_li);
    let sorted = SortedExec::new(input, vec![SqlType::Int8], vec![SortKeySpec::asc(0)]);
    let mut exec = PhysExec::Sort(Box::new(sorted));
    let mut ctx = context();
    let mut meter = meter(5_000);
    let outcome = meter
      .track(async { drain(&mut exec, &mut ctx).await })
      .await;
    match outcome {
      Ok(Ok(())) => {}
      Ok(Err(err)) => return Err(format!("small sort failed: {err:?}").into()),
      Err(err) => return Err(format!("small sort exhausted CPU budget: {err:?}").into()),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
