//! Aggregate results honor the declared output type and PostgreSQL scales.
use std::error;

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, ExecContext, PhysExec, ScalarExpr, SortKeySpec, ValuesExec,
  WindowExec, WindowFuncSpec, WindowSpec,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::AggFunc;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

async fn collect(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut ExecContext<PgDialect, NoSysView, ScopedMemKvStore>,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

#[test]
fn window_sum_over_integer_returns_int8() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Int8],
      vec![vec![int(1), int(10)], vec![int(2), int(20)]],
    )));
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 1),
      filter: None,
      frame: None,
    };
    let mut exec = PhysExec::Window(Box::new(WindowExec::new(
      input,
      vec![spec],
      2,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    )));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li[0][2], OwnedDatum::Int8(10));
    assert_eq!(row_li[1][2], OwnedDatum::Int8(30));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn integer_avg_uses_postgresql_scale() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![vec![int(10)], vec![int(30)]],
    )));
    let exec = AggregateExec::new(
      input,
      Vec::new(),
      Vec::new(),
      vec![AggSpec::new(AggFunc::Avg, Some(ScalarExpr::Col(0)))],
      vec![SqlType::Numeric],
    );
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    match &row_li[0][0] {
      OwnedDatum::Numeric(value) => {
        assert_eq!(value.to_string(), "20.0000000000000000")
      }
      other => return Err(format!("unexpected avg datum: {other:?}").into()),
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn lag_negative_offset_out_of_range_returns_default() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Int8],
      vec![
        vec![int(1), int(10)],
        vec![int(2), int(20)],
        vec![int(3), int(30)],
      ],
    )));
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Lag {
        arg: 1,
        offset: -1,
        default: Some(int(99)),
      },
      filter: None,
      frame: None,
    };
    let mut exec = PhysExec::Window(Box::new(WindowExec::new(
      input,
      vec![spec],
      3,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    )));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    // `lag(value, -1)` reads the following row; the last row falls back to the
    // explicit default instead of NULL.
    assert_eq!(row_li[0][2], OwnedDatum::Int8(20));
    assert_eq!(row_li[1][2], OwnedDatum::Int8(30));
    assert_eq!(row_li[2][2], OwnedDatum::Int8(99));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
