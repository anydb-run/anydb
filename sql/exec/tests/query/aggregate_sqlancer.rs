//! SQLancer aggregate and comparison regressions.
use std::{cmp::Ordering, error::Error};

use anydb_base::{OwnedDatum, SqlDecimal, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, ExecContext, PhysExec, ScalarExpr, ValuesExec, cmp_datum,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::AggFunc;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;

type TestResult<T> = Result<T, Box<dyn Error>>;

fn int4(value: i32) -> OwnedDatum {
  OwnedDatum::Int4(value)
}

fn value_exec(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

async fn collect(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut ExecContext<PgDialect, NoSysView, ScopedMemKvStore>,
) -> TestResult<Vec<DataRow>> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

async fn bit_aggregate(func: AggFunc, out_ty: SqlType) -> TestResult<OwnedDatum> {
  let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
    value_exec(
      vec![SqlType::Int4],
      vec![vec![int4(1)], vec![int4(3)], vec![int4(-1)], vec![int4(2)]],
    ),
    Vec::new(),
    Vec::new(),
    vec![AggSpec::new(func, Some(ScalarExpr::col(0)))],
    vec![out_ty],
  )));
  let mut ctx = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
  let row_li = collect(&mut exec, &mut ctx).await?;
  Ok(
    row_li
      .first()
      .and_then(|row| row.first())
      .cloned()
      .unwrap_or(OwnedDatum::Null),
  )
}

#[test]
fn bit_and_bit_or_and_bit_xor_fold_integer_inputs() -> TestResult<()> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    assert_eq!(
      bit_aggregate(AggFunc::BitAnd, SqlType::Int4).await?,
      int4(0)
    );
    assert_eq!(
      bit_aggregate(AggFunc::BitOr, SqlType::Int4).await?,
      int4(-1)
    );
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      value_exec(
        vec![SqlType::Int4],
        vec![vec![int4(1)], vec![int4(3)], vec![int4(5)]],
      ),
      Vec::new(),
      Vec::new(),
      vec![AggSpec::new(AggFunc::BitXor, Some(ScalarExpr::col(0)))],
      vec![SqlType::Int4],
    )));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    assert_eq!(
      collect(&mut exec, &mut ctx).await?,
      vec![vec![int4(1 ^ 3 ^ 5)]]
    );
    Ok(())
  }))
}

#[test]
fn bit_aggregates_ignore_nulls_and_return_null_when_empty() -> TestResult<()> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      value_exec(
        vec![SqlType::Int4],
        vec![vec![int4(6)], vec![OwnedDatum::Null], vec![int4(3)]],
      ),
      Vec::new(),
      Vec::new(),
      vec![AggSpec::new(AggFunc::BitAnd, Some(ScalarExpr::col(0)))],
      vec![SqlType::Int4],
    )));
    assert_eq!(collect(&mut exec, &mut ctx).await?, vec![vec![int4(6 & 3)]]);

    let mut empty = PhysExec::Aggregate(Box::new(AggregateExec::new(
      value_exec(vec![SqlType::Int4], Vec::new()),
      Vec::new(),
      Vec::new(),
      vec![AggSpec::new(AggFunc::BitOr, Some(ScalarExpr::col(0)))],
      vec![SqlType::Int4],
    )));
    assert_eq!(
      collect(&mut empty, &mut ctx).await?,
      vec![vec![OwnedDatum::Null]]
    );

    let mut xor = PhysExec::Aggregate(Box::new(AggregateExec::new(
      value_exec(
        vec![SqlType::Int4],
        vec![vec![int4(6)], vec![OwnedDatum::Null], vec![int4(3)]],
      ),
      Vec::new(),
      Vec::new(),
      vec![AggSpec::new(AggFunc::BitXor, Some(ScalarExpr::col(0)))],
      vec![SqlType::Int4],
    )));
    assert_eq!(collect(&mut xor, &mut ctx).await?, vec![vec![int4(6 ^ 3)]]);
    Ok(())
  }))
}

#[test]
fn numeric_compares_by_value_against_integer_widths() {
  let numeric = OwnedDatum::Numeric(SqlDecimal::finite("2.5".parse().expect("decimal")));
  assert_eq!(cmp_datum(&numeric, &int4(2)), Ordering::Greater);
  assert_eq!(cmp_datum(&int4(2), &numeric), Ordering::Less);
  assert_eq!(cmp_datum(&numeric, &OwnedDatum::Int8(2)), Ordering::Greater);
  let exact = OwnedDatum::Numeric(SqlDecimal::finite("3.00".parse().expect("decimal")));
  assert_eq!(cmp_datum(&exact, &int4(3)), Ordering::Equal);
  assert_eq!(cmp_datum(&int4(3), &exact), Ordering::Equal);
  let float = OwnedDatum::Float8(2.0);
  assert_eq!(cmp_datum(&float, &int4(2)), Ordering::Equal);
  assert_eq!(cmp_datum(&int4(3), &float), Ordering::Greater);
}
