#![recursion_limit = "256"]

//! Public-API regressions moved out of inline `#[cfg(test)]` modules.

use std::error;

use anydb_base::{OwnedDatum, SqlDecimal, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, DataChunk, DataRow, Error, ExecContext, FrameBound, FrameSpec, PhysExec,
  ScalarExpr, SortKeySpec, SortedExec, ValuesExec, validate_frame,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::AggFunc;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{FrameExclusion, FrameUnit};
use bigdecimal::{BigDecimal, num_bigint::BigInt};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn context() -> ExecContext<PgDialect, NoSysView, ScopedMemKvStore> {
  ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
}

fn value_exec(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

async fn drain(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut ExecContext<PgDialect, NoSysView, ScopedMemKvStore>,
) -> Result<Vec<DataRow>, Error> {
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

#[test]
fn validate_frame_reports_postgres_type_names_for_range_offsets() -> TestResult {
  let frame = FrameSpec {
    unit: FrameUnit::Range,
    start: FrameBound::Preceding(1),
    end: Some(FrameBound::CurrentRow),
    exclusion: FrameExclusion::NoOthers,
  };
  let key_li = [SortKeySpec::asc(0)];
  let case_li = [
    (SqlType::Bool, "boolean"),
    (SqlType::Char, "\"char\""),
    (SqlType::Varchar, "character varying"),
    (SqlType::Bpchar, "character"),
    (SqlType::VarBit, "bit varying"),
    (SqlType::TimeTz, "time with time zone"),
    (SqlType::Text, "text"),
  ];
  for (ty, expected) in case_li {
    let err = validate_frame(frame, &key_li, &[ty]);
    assert!(
      matches!(err, Err(Error::WindowRangeOrderType(name)) if name == expected),
      "expected {expected} for {ty:?}, got {err:?}"
    );
  }
  Ok(())
}

#[test]
fn aggregate_sum_decimal_preserves_scale_and_spills_overflow() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Declared scale is preserved on inline decimal sums.
    let same_scale = vec![
      vec![OwnedDatum::Numeric(SqlDecimal::small(1700, 2))],
      vec![OwnedDatum::Numeric(SqlDecimal::small(3600, 2))],
    ];
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      value_exec(vec![SqlType::Numeric], same_scale),
      Vec::new(),
      Vec::new(),
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(0)))],
      vec![SqlType::Numeric],
    )));
    let mut ctx = context();
    let out = drain(&mut exec, &mut ctx).await?;
    let Some(OwnedDatum::Numeric(sum)) = out.first().and_then(|row| row.first()) else {
      return Err("expected numeric sum".into());
    };
    assert_eq!(sum.scale(), Some(2));
    assert_eq!(sum.to_string(), "53.00");

    // Mixed scales align to the wider fractional scale.
    let mixed_scale = vec![
      vec![OwnedDatum::Numeric(SqlDecimal::small(12, 1))],
      vec![OwnedDatum::Numeric(SqlDecimal::small(3, 2))],
    ];
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      value_exec(vec![SqlType::Numeric], mixed_scale),
      Vec::new(),
      Vec::new(),
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(0)))],
      vec![SqlType::Numeric],
    )));
    let mut ctx = context();
    let out = drain(&mut exec, &mut ctx).await?;
    let Some(OwnedDatum::Numeric(sum)) = out.first().and_then(|row| row.first()) else {
      return Err("expected mixed-scale numeric sum".into());
    };
    assert_eq!(sum.scale(), Some(2));
    assert_eq!(sum.to_string(), "1.23");

    // Overflow past i128::MAX spills to arbitrary precision without losing accuracy.
    let overflow = vec![
      vec![OwnedDatum::Numeric(SqlDecimal::small(i128::MAX, 0))],
      vec![OwnedDatum::Numeric(SqlDecimal::small(1, 0))],
    ];
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      value_exec(vec![SqlType::Numeric], overflow),
      Vec::new(),
      Vec::new(),
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(0)))],
      vec![SqlType::Numeric],
    )));
    let mut ctx = context();
    let out = drain(&mut exec, &mut ctx).await?;
    let Some(OwnedDatum::Numeric(sum)) = out.first().and_then(|row| row.first()) else {
      return Err("expected overflow numeric sum".into());
    };
    assert_eq!(sum.to_string(), "170141183460469231731687303715884105728");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn aggregate_avg_decimal_uses_exact_scale_16() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let row_li = vec![
      vec![OwnedDatum::Numeric(SqlDecimal::small(53, 1))],
      vec![OwnedDatum::Numeric(SqlDecimal::small(0, 1))],
      vec![OwnedDatum::Numeric(SqlDecimal::small(0, 1))],
      vec![OwnedDatum::Numeric(SqlDecimal::small(0, 1))],
    ];
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      value_exec(vec![SqlType::Numeric], row_li),
      Vec::new(),
      Vec::new(),
      vec![AggSpec::new(AggFunc::Avg, Some(ScalarExpr::Col(0)))],
      vec![SqlType::Numeric],
    )));
    let mut ctx = context();
    let out = drain(&mut exec, &mut ctx).await?;
    let Some(OwnedDatum::Numeric(avg)) = out.first().and_then(|row| row.first()) else {
      return Err("expected numeric avg".into());
    };
    assert_eq!(
      avg.to_big_decimal(),
      Some(BigDecimal::new(
        BigInt::from(13_250_000_000_000_000_i128),
        16
      ))
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn sorted_exec_keeps_equal_keys_stable() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let row_li: Vec<DataRow> = (0..1_024i64)
      .map(|index| vec![OwnedDatum::Int8((index * 31) % 97), OwnedDatum::Int8(index)])
      .collect();
    let mut exec = PhysExec::Sort(Box::new(
      SortedExec::new(
        value_exec(vec![SqlType::Int8, SqlType::Int8], row_li),
        vec![SqlType::Int8, SqlType::Int8],
        vec![SortKeySpec::asc(0)],
      )
      .with_work_mem(64 * 1024 * 1024),
    ));
    let mut ctx = context();
    let out = drain(&mut exec, &mut ctx).await?;
    assert_eq!(out.len(), 1_024);
    for pair in out.windows(2) {
      let (OwnedDatum::Int8(lk), OwnedDatum::Int8(li)) = (&pair[0][0], &pair[0][1]) else {
        return Err("expected int8 pair on left".into());
      };
      let (OwnedDatum::Int8(rk), OwnedDatum::Int8(ri)) = (&pair[1][0], &pair[1][1]) else {
        return Err("expected int8 pair on right".into());
      };
      assert!(
        lk < rk || (lk == rk && li < ri),
        "equal keys reversed: ({lk}, {li}) before ({rk}, {ri})"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn set_col_ty_reports_entry_and_column_mismatch_details() -> TestResult {
  let mut chunk = DataChunk::from_row_iter(
    vec![SqlType::Int4, SqlType::Text],
    vec![vec![OwnedDatum::Int4(7), OwnedDatum::Text("a".into())]],
  )?;
  let err = chunk
    .set_col_ty(vec![SqlType::Int4, SqlType::Int8])
    .expect_err("mismatched second column type must fail");
  assert_eq!(err.sqlstate(), "22000");
  match err {
    Error::ChunkSchemaMismatch(detail) => {
      assert!(detail.contains("set_col_ty:"), "detail={detail}");
      assert!(detail.contains("col=1"), "detail={detail}");
      assert!(detail.contains("declared=Int8"), "detail={detail}");
      assert!(detail.contains("actual=Text"), "detail={detail}");
      assert!(detail.contains("row_cnt=1"), "detail={detail}");
    }
    other => return Err(format!("unexpected error: {other:?}").into()),
  }
  Ok(())
}
