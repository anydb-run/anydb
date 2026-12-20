//! r7a2c: boundary regressions for synchronous checkpoints and adaptive sort.

use core::cell::Cell;
use std::{
  env, error, fs,
  num::NonZeroU32,
  process,
  time::{Duration, Instant},
};

use anydb_base::{
  OwnedDatum, Result as BaseResult, SqlArray, SqlType, TimeoutBudget,
  cpu::{CpuClock, CpuMeter},
};
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, Error as ExecError, ExecContext, FrameBound, FrameSpec,
  HashJoinExec, HioSpillDevice, JoinKind, PhysExec, Predicate, Result as ExecResult, ScalarExpr,
  SortKeySpec, SortedExec, SpillBackend, SpillManager, SyncCheckpoint, ValuesExec, WindowExec,
  WindowFuncSpec, WindowSpec, datum_element_li, generate_subscripts,
};
use anydb_plan::AggFunc;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{FrameExclusion, FrameUnit};
use hio::{MockRuntime, Runtime, sync::AbortSource};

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

fn meter(step_ns: u64) -> Result<CpuMeter, Box<dyn error::Error>> {
  CLOCK_NS.with(|cell| cell.set(0));
  CLOCK_STEP.with(|cell| cell.set(step_ns));
  let limit = NonZeroU32::new(1).ok_or("one millisecond limit")?;
  Ok(CpuMeter::with_clock::<SteppingClock>(Some(limit)))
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
    Ok(Err(err)) => assert_cpu_diag(err.sqlstate(), &err.to_string()),
    Err(err) => assert_cpu_diag(err.sqlstate(), &err.to_string()),
    Ok(Ok(())) => Err("long computation finished without observing the CPU limit".into()),
  }
}

fn assert_cpu_diag(sqlstate: &str, message: &str) -> TestResult {
  assert_eq!(sqlstate, "57014", "{message}");
  assert!(message.contains("CPU"), "{message}");
  Ok(())
}

async fn drain(exec: &mut PhysExec, ctx: &mut ExecContext<PgDialect, NoSysView>) -> ExecResult<()> {
  while exec.next_chunk(ctx).await?.is_some() {}
  Ok(())
}

fn sorted_i64(row_li: &[DataRow]) -> bool {
  row_li.windows(2).all(|pair| {
    matches!(
      (pair[0].first(), pair[1].first()),
      (Some(OwnedDatum::Int8(left)), Some(OwnedDatum::Int8(right))) if left <= right
    )
  })
}

fn hio_spill(tag: &str) -> Result<SpillManager<SpillBackend>, Box<dyn error::Error>> {
  let root = env::temp_dir().join(format!("anydb-r7a2c-{}-{tag}", process::id()));
  fs::create_dir_all(&root)?;
  Ok(SpillManager::new(
    SpillBackend::Hio(HioSpillDevice::new(root)),
    64 * 1024,
  ))
}

#[test]
fn predicate_membership_observes_cancel_and_deadline() -> TestResult {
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
    let source = AbortSource::new();
    source.abort();
    let ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty())
      .with_abort(source.token());
    let err = match pred.matches_in(&row, &ctx) {
      Ok(_) => return Err("expected cancellation".into()),
      Err(err) => err,
    };
    assert_eq!(err.sqlstate(), "57014", "{err:?}");

    let past = Instant::now() - Duration::from_millis(1);
    let ctx =
      ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::new(Some(past), None, None));
    let err = match pred.matches_in(&row, &ctx) {
      Ok(_) => return Err("expected deadline expiry".into()),
      Err(err) => err,
    };
    assert_eq!(err.sqlstate(), "57014", "{err:?}");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn membership_stride_boundary_controls_cpu_samples() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let row = vec![int(i64::MAX)];
    let ctx = context();
    let pred_of = |len: i64| Predicate::In {
      expr: ScalarExpr::Col(0),
      value_li: (0..len)
        .map(|value| ScalarExpr::Const(int(value)))
        .collect(),
      negated: false,
    };
    // A sub-stride membership list never samples the CPU clock, including step 0.
    let mut budget = meter(1_000_000)?;
    let pred = pred_of(1_023);
    let outcome = budget
      .track(async { pred.matches_in(&row, &ctx).map(|_| ()) })
      .await;
    match outcome {
      Ok(Ok(())) => {}
      Ok(Err(err)) => return Err(format!("sub-stride predicate failed: {err:?}").into()),
      Err(err) => return Err(format!("sub-stride predicate sampled CPU: {err:?}").into()),
    }
    // The 1024th entry is the stride tail and observes the exhausted budget.
    let mut budget = meter(1_000_000)?;
    let pred = pred_of(1_024);
    let outcome = budget
      .track(async { pred.matches_in(&row, &ctx).map(|_| ()) })
      .await;
    assert_cpu_limit(outcome)
  })?;
  Ok(())
}

#[test]
fn sorted_and_large_inputs_sort_within_budget() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let sorted_row_li: Vec<DataRow> = (0..100_000i64).map(|value| vec![int(value)]).collect();
    let sorted = SortedExec::new(
      value_exec(vec![SqlType::Int8], sorted_row_li),
      vec![SqlType::Int8],
      vec![SortKeySpec::asc(0)],
    )
    .with_work_mem(64 * 1024 * 1024);
    let mut exec = PhysExec::Sort(Box::new(sorted));
    let mut ctx = context();
    let mut out = Vec::new();
    let mut budget = meter(1_000)?;
    let outcome = budget
      .track(async {
        while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
          out.extend(chunk.row_iter());
        }
        Ok::<(), ExecError>(())
      })
      .await;
    match outcome {
      Ok(Ok(())) => {}
      Ok(Err(err)) => return Err(format!("sorted input failed: {err:?}").into()),
      Err(err) => return Err(format!("sorted input exhausted budget: {err:?}").into()),
    }
    assert_eq!(out.len(), 100_000);
    assert!(sorted_i64(&out));

    let shuffled_row_li: Vec<DataRow> = (0..100_000i64)
      .map(|value| vec![int((value * 7_919) % 100_000)])
      .collect();
    let shuffled = SortedExec::new(
      value_exec(vec![SqlType::Int8], shuffled_row_li),
      vec![SqlType::Int8],
      vec![SortKeySpec::asc(0)],
    )
    .with_work_mem(64 * 1024 * 1024);
    let mut exec = PhysExec::Sort(Box::new(shuffled));
    let mut ctx = context();
    let mut out = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      out.extend(chunk.row_iter());
    }
    assert_eq!(out.len(), 100_000);
    assert!(sorted_i64(&out));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_exclusion_scan_and_deque_pops_observe_cpu_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let row_li: Vec<DataRow> = (0..2_000i64)
      .map(|value| vec![int(1), int(value)])
      .collect();
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::FirstValue(ScalarExpr::Col(1)),
      filter: None,
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::UnboundedPreceding,
        end: Some(FrameBound::UnboundedFollowing),
        exclusion: FrameExclusion::Group,
      }),
    };
    let window = WindowExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], row_li),
      vec![spec],
      2,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::Window(Box::new(window));
    let mut ctx = context();
    let mut budget = meter(5_000)?;
    let outcome = budget
      .track(async { drain(&mut exec, &mut ctx).await })
      .await;
    assert_cpu_limit(outcome)?;

    let row_li: Vec<DataRow> = (0..20_000i64)
      .rev()
      .map(|value| vec![int(1), int(value)])
      .collect();
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: Vec::new(),
      func: WindowFuncSpec::Aggregate(AggFunc::Min, 1),
      filter: None,
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::Preceding(100),
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let window = WindowExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], row_li),
      vec![spec],
      2,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::Window(Box::new(window));
    let mut ctx = context();
    let mut budget = meter(5_000)?;
    let outcome = budget
      .track(async { drain(&mut exec, &mut ctx).await })
      .await;
    assert_cpu_limit(outcome)
  })?;
  Ok(())
}

#[test]
fn array_table_functions_observe_cpu_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let elem_li: Vec<OwnedDatum> = (0..5_000i64).map(int).collect();
    let array = match SqlArray::from_owned_slice(SqlType::Int8, &elem_li) {
      Ok(array) => array,
      Err(err) => return Err(format!("array build failed: {err:?}").into()),
    };
    let arg_li = vec![OwnedDatum::Array(array.clone()), int(1)];
    let mut budget = meter(300_000)?;
    let outcome = budget
      .track(async { generate_subscripts(&arg_li).map(|_| ()) })
      .await;
    assert_cpu_limit(outcome)?;

    let mut budget = meter(300_000)?;
    let outcome = budget
      .track(async { datum_element_li(&OwnedDatum::Array(array)).map(|_| ()) })
      .await;
    assert_cpu_limit(outcome)
  })?;
  Ok(())
}

#[test]
fn spilled_aggregate_observes_cpu_limit() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let row_li: Vec<DataRow> = (0..40_000i64)
      .map(|value| vec![int(value), int(1)])
      .collect();
    let aggregate = AggregateExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], row_li),
      vec![0],
      Vec::new(),
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1)))],
      vec![SqlType::Int8, SqlType::Int8],
    )
    .with_work_mem(64 * 1024)
    .with_spill(hio_spill("aggregate")?);
    let mut exec = PhysExec::Aggregate(Box::new(aggregate));
    let mut ctx = context();
    let mut budget = meter(5_000)?;
    let outcome = budget
      .track(async { drain(&mut exec, &mut ctx).await })
      .await;
    assert_cpu_limit(outcome)
  })?;
  Ok(())
}

#[test]
fn small_window_frames_accumulate_ticks_across_calls() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for func in [
      WindowFuncSpec::FirstValue(ScalarExpr::Col(1)),
      WindowFuncSpec::Aggregate(AggFunc::Sum, 1),
    ] {
      let row_li: Vec<DataRow> = (0..500i64)
        .map(|value| vec![int(value), int(value)])
        .collect();
      let spec = WindowSpec {
        partition_col_li: Vec::new(),
        order_key_li: Vec::new(),
        func,
        filter: None,
        frame: Some(FrameSpec {
          unit: FrameUnit::Rows,
          start: FrameBound::Preceding(200),
          end: Some(FrameBound::CurrentRow),
          exclusion: FrameExclusion::Group,
        }),
      };
      let window = WindowExec::new(
        value_exec(vec![SqlType::Int8, SqlType::Int8], row_li),
        vec![spec],
        2,
        vec![SqlType::Int8, SqlType::Int8, SqlType::Float8],
      );
      let mut exec = PhysExec::Window(Box::new(window));
      let mut ctx = context();
      let mut budget = meter(50_000)?;
      let outcome = budget
        .track(async { drain(&mut exec, &mut ctx).await })
        .await;
      assert_cpu_limit(outcome)?;
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn small_hash_chains_accumulate_ticks_across_probes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let build_row_li: Vec<DataRow> = (0..700).map(|_| vec![int(1)]).collect();
    let probe_row_li: Vec<DataRow> = (0..700).map(|_| vec![int(1)]).collect();
    let join = HashJoinExec::new(
      value_exec(vec![SqlType::Int8], build_row_li),
      value_exec(vec![SqlType::Int8], probe_row_li),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::HashJoin(Box::new(join));
    let mut ctx = context();
    let mut budget = meter(20_000)?;
    let outcome = budget
      .track(async { drain(&mut exec, &mut ctx).await })
      .await;
    assert_cpu_limit(outcome)
  })?;
  Ok(())
}

#[test]
fn inactive_contexts_do_not_publish_ambient_checkpoints() -> TestResult {
  let source_a = AbortSource::new();
  let source_b = AbortSource::new();
  let ctx_a = context().with_abort(source_a.token());
  let ctx_b = context().with_abort(source_b.token());
  ctx_b.sync_ambient();
  ctx_a.sync_ambient();
  assert!(
    SyncCheckpoint::current().is_none(),
    "unstarted contexts must not publish ambient checkpoints"
  );
  let outcome = ctx_a.checkpoint_sync();
  assert!(outcome.is_ok());
  Ok(())
}
