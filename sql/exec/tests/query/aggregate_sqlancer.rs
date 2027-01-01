//! SQLancer aggregate and comparison regressions.
use std::{cmp::Ordering, env, error::Error, fs, path::PathBuf, process};

use anydb_base::{OwnedDatum, SqlDecimal, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, ExecContext, FilterExec, HioSpillDevice, PhysExec, Predicate,
  ScalarExpr, SpillManager, ValuesExec, cmp_datum,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::AggFunc;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::{MockRuntime, Runtime};
use jiff::Timestamp;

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

struct TempSpillDir(PathBuf);

impl TempSpillDir {
  fn new(tag: &str) -> TestResult<Self> {
    let dir = env::temp_dir().join(format!("anydb-{tag}-{}", process::id()));
    if dir.exists() {
      fs::remove_dir_all(&dir)?;
    }
    fs::create_dir_all(&dir)?;
    Ok(Self(dir))
  }
}

impl Drop for TempSpillDir {
  fn drop(&mut self) {
    if self.0.exists() {
      let _ = fs::remove_dir_all(&self.0);
    }
  }
}

async fn assert_fast_parity(
  in_ty: Vec<SqlType>,
  rows: Vec<DataRow>,
  agg_li: Vec<AggSpec>,
  out_agg_ty: Vec<SqlType>,
  expected: Vec<DataRow>,
) -> TestResult<()> {
  let mut ctx = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());

  let mut fast_out_ty = vec![in_ty[0]];
  fast_out_ty.extend_from_slice(&out_agg_ty);
  let mut fast_exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
    value_exec(in_ty.clone(), rows.clone()),
    vec![0],
    Vec::new(),
    agg_li.clone(),
    fast_out_ty,
  )));
  let mut fast_rows = collect(&mut fast_exec, &mut ctx).await?;
  fast_rows.sort_by(|a, b| cmp_datum(&a[0], &b[0]));

  // Adding a constant second group column bypasses `IntFastPlan` (`set.len() == 2`),
  // forcing execution through generic `GroupTable` for direct parity verification.
  let dummy_col = in_ty.len();
  let mut gen_in_ty = in_ty.clone();
  gen_in_ty.push(SqlType::Int4);
  let gen_rows_in: Vec<DataRow> = rows
    .into_iter()
    .map(|mut r| {
      r.push(int4(0));
      r
    })
    .collect();
  let mut gen_out_ty = vec![in_ty[0], SqlType::Int4];
  gen_out_ty.extend_from_slice(&out_agg_ty);
  let mut gen_exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
    value_exec(gen_in_ty, gen_rows_in),
    vec![0, dummy_col],
    Vec::new(),
    agg_li,
    gen_out_ty,
  )));
  let mut gen_rows = collect(&mut gen_exec, &mut ctx)
    .await?
    .into_iter()
    .map(|mut r| {
      r.remove(1);
      r
    })
    .collect::<Vec<_>>();
  gen_rows.sort_by(|a, b| cmp_datum(&a[0], &b[0]));

  let mut sorted_expected = expected;
  sorted_expected.sort_by(|a, b| cmp_datum(&a[0], &b[0]));
  assert_eq!(fast_rows, gen_rows);
  assert_eq!(fast_rows, sorted_expected);
  Ok(())
}

#[test]
fn int_fast_int2_uint4_uint8_oid_keys_and_min_max_parity() -> TestResult<()> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Int2 keys + signed Int2 MIN/MAX + SUM + all-NULL group + NULL key.
    assert_fast_parity(
      vec![SqlType::Int2, SqlType::Int2],
      vec![
        vec![OwnedDatum::Int2(i16::MIN), OwnedDatum::Int2(32767)],
        vec![OwnedDatum::Int2(i16::MIN), OwnedDatum::Int2(-32768)],
        vec![OwnedDatum::Int2(-1), OwnedDatum::Null],
        vec![OwnedDatum::Int2(-1), OwnedDatum::Null],
        vec![OwnedDatum::Int2(0), OwnedDatum::Int2(-5)],
        vec![OwnedDatum::Int2(i16::MAX), OwnedDatum::Int2(12)],
        vec![OwnedDatum::Null, OwnedDatum::Int2(-100)],
        vec![OwnedDatum::Null, OwnedDatum::Int2(50)],
      ],
      vec![
        AggSpec::new(AggFunc::Min, Some(ScalarExpr::col(1))),
        AggSpec::new(AggFunc::Max, Some(ScalarExpr::col(1))),
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::col(1))),
        AggSpec::count_star(),
        AggSpec::new(AggFunc::Count, Some(ScalarExpr::col(1))),
      ],
      vec![
        SqlType::Int2,
        SqlType::Int2,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
      ],
      vec![
        vec![
          OwnedDatum::Int2(i16::MIN),
          OwnedDatum::Int2(i16::MIN),
          OwnedDatum::Int2(i16::MAX),
          OwnedDatum::Int8(-1),
          OwnedDatum::Int8(2),
          OwnedDatum::Int8(2),
        ],
        vec![
          OwnedDatum::Int2(-1),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Int8(2),
          OwnedDatum::Int8(0),
        ],
        vec![
          OwnedDatum::Int2(0),
          OwnedDatum::Int2(-5),
          OwnedDatum::Int2(-5),
          OwnedDatum::Int8(-5),
          OwnedDatum::Int8(1),
          OwnedDatum::Int8(1),
        ],
        vec![
          OwnedDatum::Int2(i16::MAX),
          OwnedDatum::Int2(12),
          OwnedDatum::Int2(12),
          OwnedDatum::Int8(12),
          OwnedDatum::Int8(1),
          OwnedDatum::Int8(1),
        ],
        vec![
          OwnedDatum::Null,
          OwnedDatum::Int2(-100),
          OwnedDatum::Int2(50),
          OwnedDatum::Int8(-50),
          OwnedDatum::Int8(2),
          OwnedDatum::Int8(2),
        ],
      ],
    )
    .await?;

    // Uint4 keys + unsigned Uint4 MIN/MAX + SUM.
    let u32_over = (i32::MAX as u32) + 1;
    assert_fast_parity(
      vec![SqlType::Uint4, SqlType::Uint4],
      vec![
        vec![OwnedDatum::Uint4(0), OwnedDatum::Uint4(u32::MAX)],
        vec![OwnedDatum::Uint4(0), OwnedDatum::Uint4(1)],
        vec![
          OwnedDatum::Uint4(u32_over),
          OwnedDatum::Uint4(i32::MAX as u32),
        ],
        vec![OwnedDatum::Uint4(u32_over), OwnedDatum::Uint4(u32_over)],
        vec![OwnedDatum::Uint4(u32::MAX), OwnedDatum::Null],
        vec![OwnedDatum::Null, OwnedDatum::Uint4(7)],
      ],
      vec![
        AggSpec::new(AggFunc::Min, Some(ScalarExpr::col(1))),
        AggSpec::new(AggFunc::Max, Some(ScalarExpr::col(1))),
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::col(1))),
        AggSpec::count_star(),
      ],
      vec![SqlType::Uint4, SqlType::Uint4, SqlType::Int8, SqlType::Int8],
      vec![
        vec![
          OwnedDatum::Uint4(0),
          OwnedDatum::Uint4(1),
          OwnedDatum::Uint4(u32::MAX),
          OwnedDatum::Int8(i64::from(u32::MAX) + 1),
          OwnedDatum::Int8(2),
        ],
        vec![
          OwnedDatum::Uint4(u32_over),
          OwnedDatum::Uint4(i32::MAX as u32),
          OwnedDatum::Uint4(u32_over),
          OwnedDatum::Int8(i64::from(i32::MAX) + i64::from(u32_over)),
          OwnedDatum::Int8(2),
        ],
        vec![
          OwnedDatum::Uint4(u32::MAX),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Int8(1),
        ],
        vec![
          OwnedDatum::Null,
          OwnedDatum::Uint4(7),
          OwnedDatum::Uint4(7),
          OwnedDatum::Int8(7),
          OwnedDatum::Int8(1),
        ],
      ],
    )
    .await?;

    // Uint8 keys > i64::MAX + unsigned MIN/MAX + exact i128 Numeric SUM/AVG.
    let u64_over = (i64::MAX as u64) + 1;
    let avg_zero = SqlDecimal::finite("9223372036854775808.0000000000000000".parse()?);
    let avg_over = SqlDecimal::finite("9223372036854775807.5000000000000000".parse()?);
    let avg_null = SqlDecimal::finite("18446744073709551615.0000000000000000".parse()?);
    assert_fast_parity(
      vec![SqlType::Uint8, SqlType::Uint8],
      vec![
        vec![OwnedDatum::Uint8(0), OwnedDatum::Uint8(u64::MAX)],
        vec![OwnedDatum::Uint8(0), OwnedDatum::Uint8(1)],
        vec![
          OwnedDatum::Uint8(u64_over),
          OwnedDatum::Uint8(i64::MAX as u64),
        ],
        vec![OwnedDatum::Uint8(u64_over), OwnedDatum::Uint8(u64_over)],
        vec![OwnedDatum::Uint8(u64::MAX), OwnedDatum::Null],
        vec![OwnedDatum::Null, OwnedDatum::Uint8(u64::MAX)],
      ],
      vec![
        AggSpec::new(AggFunc::Min, Some(ScalarExpr::col(1))),
        AggSpec::new(AggFunc::Max, Some(ScalarExpr::col(1))),
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::col(1))),
        AggSpec::new(AggFunc::Avg, Some(ScalarExpr::col(1))),
      ],
      vec![
        SqlType::Uint8,
        SqlType::Uint8,
        SqlType::Numeric,
        SqlType::Numeric,
      ],
      vec![
        vec![
          OwnedDatum::Uint8(0),
          OwnedDatum::Uint8(1),
          OwnedDatum::Uint8(u64::MAX),
          OwnedDatum::Numeric(SqlDecimal::from(i128::from(u64::MAX) + 1)),
          OwnedDatum::Numeric(avg_zero),
        ],
        vec![
          OwnedDatum::Uint8(u64_over),
          OwnedDatum::Uint8(i64::MAX as u64),
          OwnedDatum::Uint8(u64_over),
          OwnedDatum::Numeric(SqlDecimal::from(
            i128::from(i64::MAX) + i128::from(u64_over),
          )),
          OwnedDatum::Numeric(avg_over),
        ],
        vec![
          OwnedDatum::Uint8(u64::MAX),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
        ],
        vec![
          OwnedDatum::Null,
          OwnedDatum::Uint8(u64::MAX),
          OwnedDatum::Uint8(u64::MAX),
          OwnedDatum::Numeric(SqlDecimal::from(i128::from(u64::MAX))),
          OwnedDatum::Numeric(avg_null),
        ],
      ],
    )
    .await?;

    // Oid keys + MIN/MAX + SUM + NULL key.
    assert_fast_parity(
      vec![SqlType::Oid, SqlType::Oid],
      vec![
        vec![OwnedDatum::Oid(0), OwnedDatum::Oid(u32::MAX)],
        vec![OwnedDatum::Oid(0), OwnedDatum::Oid(42)],
        vec![OwnedDatum::Oid(u32::MAX), OwnedDatum::Null],
        vec![OwnedDatum::Null, OwnedDatum::Oid(9)],
      ],
      vec![
        AggSpec::new(AggFunc::Min, Some(ScalarExpr::col(1))),
        AggSpec::new(AggFunc::Max, Some(ScalarExpr::col(1))),
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::col(1))),
      ],
      vec![SqlType::Oid, SqlType::Oid, SqlType::Int8],
      vec![
        vec![
          OwnedDatum::Oid(0),
          OwnedDatum::Oid(42),
          OwnedDatum::Oid(u32::MAX),
          OwnedDatum::Int8(i64::from(u32::MAX) + 42),
        ],
        vec![
          OwnedDatum::Oid(u32::MAX),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
        ],
        vec![
          OwnedDatum::Null,
          OwnedDatum::Oid(9),
          OwnedDatum::Oid(9),
          OwnedDatum::Int8(9),
        ],
      ],
    )
    .await?;
    Ok(())
  }))
}

#[test]
fn int_fast_bool_time_timestamp_and_signed_extremes_parity() -> TestResult<()> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Bool keys: false, true, NULL remain distinct; MIN/MAX over bool.
    assert_fast_parity(
      vec![SqlType::Bool, SqlType::Bool],
      vec![
        vec![OwnedDatum::Bool(false), OwnedDatum::Bool(true)],
        vec![OwnedDatum::Bool(false), OwnedDatum::Bool(false)],
        vec![OwnedDatum::Bool(true), OwnedDatum::Null],
        vec![OwnedDatum::Null, OwnedDatum::Bool(true)],
        vec![OwnedDatum::Null, OwnedDatum::Null],
      ],
      vec![
        AggSpec::new(AggFunc::Min, Some(ScalarExpr::col(1))),
        AggSpec::new(AggFunc::Max, Some(ScalarExpr::col(1))),
        AggSpec::count_star(),
        AggSpec::new(AggFunc::Count, Some(ScalarExpr::col(1))),
      ],
      vec![SqlType::Bool, SqlType::Bool, SqlType::Int8, SqlType::Int8],
      vec![
        vec![
          OwnedDatum::Bool(false),
          OwnedDatum::Bool(false),
          OwnedDatum::Bool(true),
          OwnedDatum::Int8(2),
          OwnedDatum::Int8(2),
        ],
        vec![
          OwnedDatum::Bool(true),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Int8(1),
          OwnedDatum::Int8(0),
        ],
        vec![
          OwnedDatum::Null,
          OwnedDatum::Bool(true),
          OwnedDatum::Bool(true),
          OwnedDatum::Int8(2),
          OwnedDatum::Int8(1),
        ],
      ],
    )
    .await?;

    // Time keys + signed Time MIN/MAX.
    assert_fast_parity(
      vec![SqlType::Time, SqlType::Time],
      vec![
        vec![OwnedDatum::Time(-100), OwnedDatum::Time(86_399_999_999)],
        vec![OwnedDatum::Time(-100), OwnedDatum::Time(i64::MIN)],
        vec![OwnedDatum::Time(0), OwnedDatum::Null],
        vec![OwnedDatum::Null, OwnedDatum::Time(500)],
      ],
      vec![
        AggSpec::new(AggFunc::Min, Some(ScalarExpr::col(1))),
        AggSpec::new(AggFunc::Max, Some(ScalarExpr::col(1))),
        AggSpec::count_star(),
      ],
      vec![SqlType::Time, SqlType::Time, SqlType::Int8],
      vec![
        vec![
          OwnedDatum::Time(-100),
          OwnedDatum::Time(i64::MIN),
          OwnedDatum::Time(86_399_999_999),
          OwnedDatum::Int8(2),
        ],
        vec![
          OwnedDatum::Time(0),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Int8(1),
        ],
        vec![
          OwnedDatum::Null,
          OwnedDatum::Time(500),
          OwnedDatum::Time(500),
          OwnedDatum::Int8(1),
        ],
      ],
    )
    .await?;

    // Timestamp keys (negative, zero, positive) + sub-microsecond fallback parity.
    let ts_neg = Timestamp::from_microsecond(-1_000_000)?;
    let ts_zero = Timestamp::from_microsecond(0)?;
    let ts_pos = Timestamp::from_microsecond(1_700_000_000_123_456)?;
    assert_fast_parity(
      vec![SqlType::Timestamp, SqlType::Timestamp],
      vec![
        vec![OwnedDatum::Timestamp(ts_neg), OwnedDatum::Timestamp(ts_pos)],
        vec![OwnedDatum::Timestamp(ts_neg), OwnedDatum::Timestamp(ts_neg)],
        vec![OwnedDatum::Timestamp(ts_zero), OwnedDatum::Null],
        vec![OwnedDatum::Null, OwnedDatum::Timestamp(ts_zero)],
      ],
      vec![
        AggSpec::new(AggFunc::Min, Some(ScalarExpr::col(1))),
        AggSpec::new(AggFunc::Max, Some(ScalarExpr::col(1))),
        AggSpec::count_star(),
      ],
      vec![SqlType::Timestamp, SqlType::Timestamp, SqlType::Int8],
      vec![
        vec![
          OwnedDatum::Timestamp(ts_neg),
          OwnedDatum::Timestamp(ts_neg),
          OwnedDatum::Timestamp(ts_pos),
          OwnedDatum::Int8(2),
        ],
        vec![
          OwnedDatum::Timestamp(ts_zero),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Int8(1),
        ],
        vec![
          OwnedDatum::Null,
          OwnedDatum::Timestamp(ts_zero),
          OwnedDatum::Timestamp(ts_zero),
          OwnedDatum::Int8(1),
        ],
      ],
    )
    .await?;

    let ns1 = Timestamp::from_nanosecond(1_000_000_001)?;
    let ns2 = Timestamp::from_nanosecond(1_000_000_002)?;
    assert_fast_parity(
      vec![SqlType::Timestamp, SqlType::Int4],
      vec![
        vec![OwnedDatum::Timestamp(ns1), int4(1)],
        vec![OwnedDatum::Timestamp(ns2), int4(2)],
      ],
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::col(1)))],
      vec![SqlType::Int8],
      vec![
        vec![OwnedDatum::Timestamp(ns1), OwnedDatum::Int8(1)],
        vec![OwnedDatum::Timestamp(ns2), OwnedDatum::Int8(2)],
      ],
    )
    .await?;

    // Int4 / Int8 / Date negative extremes MIN/MAX parity.
    assert_fast_parity(
      vec![SqlType::Int8, SqlType::Int4, SqlType::Date],
      vec![
        vec![
          OwnedDatum::Int8(i64::MIN),
          int4(i32::MAX),
          OwnedDatum::Date(i32::MIN + 1),
        ],
        vec![
          OwnedDatum::Int8(i64::MIN),
          int4(i32::MIN),
          OwnedDatum::Date(i32::MAX - 1),
        ],
        vec![
          OwnedDatum::Int8(i64::MAX),
          OwnedDatum::Null,
          OwnedDatum::Null,
        ],
      ],
      vec![
        AggSpec::new(AggFunc::Min, Some(ScalarExpr::col(1))),
        AggSpec::new(AggFunc::Max, Some(ScalarExpr::col(1))),
        AggSpec::new(AggFunc::Min, Some(ScalarExpr::col(2))),
        AggSpec::new(AggFunc::Max, Some(ScalarExpr::col(2))),
      ],
      vec![SqlType::Int4, SqlType::Int4, SqlType::Date, SqlType::Date],
      vec![
        vec![
          OwnedDatum::Int8(i64::MIN),
          int4(i32::MIN),
          int4(i32::MAX),
          OwnedDatum::Date(i32::MIN + 1),
          OwnedDatum::Date(i32::MAX - 1),
        ],
        vec![
          OwnedDatum::Int8(i64::MAX),
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
        ],
      ],
    )
    .await?;
    Ok(())
  }))
}

#[test]
fn int_fast_min_max_sparse_and_spill_handoff() -> TestResult<()> {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let in_ty = vec![SqlType::Uint8, SqlType::Int2];
    let mut rows = Vec::new();
    for i in 0..48_u64 {
      let key = if i % 16 == 0 {
        OwnedDatum::Null
      } else {
        OwnedDatum::Uint8((i64::MAX as u64) + (i % 16))
      };
      rows.push(vec![key, OwnedDatum::Int2(-((i % 7) as i16) - 1)]);
    }
    rows.push(vec![OwnedDatum::Uint8(u64::MAX), OwnedDatum::Int2(100)]);

    // Sparse filter keeps negative `Int2` rows and drops positive sentinel `100`.
    let filtered = Box::new(PhysExec::Filter(FilterExec::new(
      value_exec(in_ty.clone(), rows.clone()),
      Predicate::Lt(ScalarExpr::col(1), ScalarExpr::Const(OwnedDatum::Int2(0))),
      in_ty.clone(),
    )));
    let agg_li = vec![
      AggSpec::new(AggFunc::Min, Some(ScalarExpr::col(1))),
      AggSpec::new(AggFunc::Max, Some(ScalarExpr::col(1))),
      AggSpec::count_star(),
    ];
    let out_ty = vec![SqlType::Uint8, SqlType::Int2, SqlType::Int2, SqlType::Int8];
    let mut fast_exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      filtered,
      vec![0],
      Vec::new(),
      agg_li.clone(),
      out_ty.clone(),
    )));
    let mut fast_out = collect(&mut fast_exec, &mut ctx).await?;
    fast_out.sort_by(|a, b| cmp_datum(&a[0], &b[0]));
    assert_eq!(fast_out.len(), 16);
    assert_eq!(fast_out[15][0], OwnedDatum::Null);
    assert_eq!(fast_out[15][3], OwnedDatum::Int8(3));

    // Tight work_mem forces `IntGroupTable::into_group_value_li` spill handoff.
    let dir = TempSpillDir::new("int-fast-minmax-spill")?;
    let mut spill_exec = PhysExec::Aggregate(Box::new(
      AggregateExec::new(value_exec(in_ty, rows), vec![0], Vec::new(), agg_li, out_ty)
        .with_work_mem(1)
        .with_spill(SpillManager::new(HioSpillDevice::new(dir.0.clone()), 1)),
    ));
    let mut spill_out = collect(&mut spill_exec, &mut ctx).await?;
    spill_out.sort_by(|a, b| cmp_datum(&a[0], &b[0]));
    assert_eq!(spill_out.len(), 17);
    assert_eq!(
      spill_out[15],
      vec![
        OwnedDatum::Uint8(u64::MAX),
        OwnedDatum::Int2(100),
        OwnedDatum::Int2(100),
        OwnedDatum::Int8(1),
      ]
    );
    Ok(())
  }))
}
