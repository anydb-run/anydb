fn window_range_preceding_frame() -> FrameSpec {
  FrameSpec {
    unit: FrameUnit::Range,
    start: FrameBound::Preceding(1),
    end: Some(FrameBound::CurrentRow),
    exclusion: FrameExclusion::NoOthers,
  }
}

fn window_range_end_only_frame() -> FrameSpec {
  FrameSpec {
    unit: FrameUnit::Range,
    start: FrameBound::CurrentRow,
    end: Some(FrameBound::Following(1)),
    exclusion: FrameExclusion::NoOthers,
  }
}

fn window_range_expected_sum() -> Vec<OwnedDatum> {
  vec![
    OwnedDatum::Float8(10.0),
    OwnedDatum::Float8(30.0),
    OwnedDatum::Float8(50.0),
  ]
}

fn window_range_keyed_row(key_li: [OwnedDatum; 3]) -> Vec<DataRow> {
  key_li
    .into_iter()
    .enumerate()
    .map(|(index, key)| vec![key, int((index as i64 + 1) * 10)])
    .collect()
}

fn window_range_micro_timestamp(micro: i64) -> Result<OwnedDatum, Box<dyn error::Error>> {
  Ok(OwnedDatum::Timestamp(Timestamp::from_microsecond(micro)?))
}

async fn window_range_assert_offset_sum(
  order_ty: SqlType,
  row_li: Vec<DataRow>,
  frame: FrameSpec,
) -> Result<Vec<OwnedDatum>, Box<dyn error::Error>> {
  let input = value_exec(vec![order_ty, SqlType::Int8], row_li);
  let spec = WindowSpec {
    partition_col_li: Vec::new(),
    order_key_li: vec![SortKeySpec::asc(0)],
    func: WindowFuncSpec::Aggregate(AggFunc::Sum, 1),
    filter: None,
    frame: Some(frame),
  };
  let exec = WindowExec::new(
    input,
    vec![spec],
    2,
    vec![order_ty, SqlType::Int8, SqlType::Float8],
  );
  let mut exec = PhysExec::Window(Box::new(exec));
  let mut ctx = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
  let row_li = collect(&mut exec, &mut ctx).await?;
  let out_li: Vec<OwnedDatum> = row_li
    .iter()
    .filter_map(|row| row.get(2).cloned())
    .collect();
  assert_eq!(out_li, window_range_expected_sum());
  Ok(out_li)
}

async fn window_range_single_key_error(
  order_ty: SqlType,
  key: OwnedDatum,
  frame: FrameSpec,
) -> Result<Error, Box<dyn error::Error>> {
  let input = value_exec(vec![order_ty], vec![vec![key]]);
  let spec = WindowSpec {
    partition_col_li: Vec::new(),
    order_key_li: vec![SortKeySpec::asc(0)],
    func: WindowFuncSpec::RowNumber,
    filter: None,
    frame: Some(frame),
  };
  let exec = WindowExec::new(input, vec![spec], 1, vec![order_ty, SqlType::Int8]);
  let mut exec = PhysExec::Window(Box::new(exec));
  let mut ctx = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
  let err = match collect(&mut exec, &mut ctx).await {
    Err(err) => err,
    Ok(_) => return Err("expected executor error".into()),
  };
  let err = err
    .downcast::<Error>()
    .map_err(|_| "expected executor error")?;
  Ok(*err)
}

#[test]
fn window_range_end_only_offset_reject_multi_key_and_text() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = value_exec(
      vec![SqlType::Int8, SqlType::Int8],
      vec![vec![int(1), int(2)]],
    );
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0), SortKeySpec::asc(1)],
      func: WindowFuncSpec::RowNumber,
      filter: None,
      frame: Some(window_range_end_only_frame()),
    };
    let exec = WindowExec::new(
      input,
      vec![spec],
      2,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::Window(Box::new(exec));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let err = collect(&mut exec, &mut ctx)
      .await
      .expect_err("multiple ORDER BY keys must be rejected");
    let err = err
      .downcast_ref::<Error>()
      .ok_or("expected executor error")?;
    assert!(matches!(err, Error::WindowRangeOrderBy));
    assert_eq!(err.sqlstate(), "42P20");

    let err = window_range_single_key_error(
      SqlType::Text,
      OwnedDatum::Text("a".into()),
      window_range_end_only_frame(),
    )
    .await?;
    assert!(matches!(&err, Error::WindowRangeOrderType("text")));
    assert_eq!(err.sqlstate(), "0A000");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn window_range_end_none_defaults_to_current_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let frame = FrameSpec {
      unit: FrameUnit::Range,
      start: FrameBound::Preceding(1),
      end: None,
      exclusion: FrameExclusion::NoOthers,
    };
    let out_li = window_range_assert_offset_sum(
      SqlType::Int8,
      window_range_keyed_row([int(1), int(2), int(3)]),
      frame,
    )
    .await?;
    assert_eq!(out_li, window_range_expected_sum());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn window_range_numeric_time_and_integer_offset() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let frame = window_range_preceding_frame();
    let expected = window_range_expected_sum();
    let num_out = window_range_assert_offset_sum(
      SqlType::Numeric,
      window_range_keyed_row([
        OwnedDatum::Numeric(SqlDecimal::small(1, 0)),
        OwnedDatum::Numeric(SqlDecimal::small(2, 0)),
        OwnedDatum::Numeric(SqlDecimal::small(3, 0)),
      ]),
      frame,
    )
    .await?;
    assert_eq!(num_out, expected);
    let time_out = window_range_assert_offset_sum(
      SqlType::Time,
      window_range_keyed_row([
        OwnedDatum::Time(1),
        OwnedDatum::Time(2),
        OwnedDatum::Time(3),
      ]),
      frame,
    )
    .await?;
    assert_eq!(time_out, expected);
    let u1_out = window_range_assert_offset_sum(
      SqlType::Uint1,
      window_range_keyed_row([
        OwnedDatum::Uint1(1),
        OwnedDatum::Uint1(2),
        OwnedDatum::Uint1(3),
      ]),
      frame,
    )
    .await?;
    assert_eq!(u1_out, expected);
    let u2_out = window_range_assert_offset_sum(
      SqlType::Uint2,
      window_range_keyed_row([
        OwnedDatum::Uint2(1),
        OwnedDatum::Uint2(2),
        OwnedDatum::Uint2(3),
      ]),
      frame,
    )
    .await?;
    assert_eq!(u2_out, expected);
    let u4_out = window_range_assert_offset_sum(
      SqlType::Uint4,
      window_range_keyed_row([
        OwnedDatum::Uint4(1),
        OwnedDatum::Uint4(2),
        OwnedDatum::Uint4(3),
      ]),
      frame,
    )
    .await?;
    assert_eq!(u4_out, expected);
    let u8_out = window_range_assert_offset_sum(
      SqlType::Uint8,
      window_range_keyed_row([
        OwnedDatum::Uint8(1),
        OwnedDatum::Uint8(2),
        OwnedDatum::Uint8(3),
      ]),
      frame,
    )
    .await?;
    assert_eq!(u8_out, expected);
    let u128_out = window_range_assert_offset_sum(
      SqlType::Uint128,
      window_range_keyed_row([
        OwnedDatum::Uint128(1u128.into()),
        OwnedDatum::Uint128(2u128.into()),
        OwnedDatum::Uint128(3u128.into()),
      ]),
      frame,
    )
    .await?;
    assert_eq!(u128_out, expected);
    let i128_out = window_range_assert_offset_sum(
      SqlType::Int128,
      window_range_keyed_row([
        OwnedDatum::Int128(1i128.into()),
        OwnedDatum::Int128(2i128.into()),
        OwnedDatum::Int128(3i128.into()),
      ]),
      frame,
    )
    .await?;
    assert_eq!(i128_out, expected);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn window_range_timestamp_and_alias_type_use_canonical_datum() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let frame = window_range_preceding_frame();
    let expected = window_range_expected_sum();
    let timestamp_row_li = window_range_keyed_row([
      window_range_micro_timestamp(1)?,
      window_range_micro_timestamp(2)?,
      window_range_micro_timestamp(3)?,
    ]);
    let ts_out =
      window_range_assert_offset_sum(SqlType::Timestamp, timestamp_row_li, frame).await?;
    assert_eq!(ts_out, expected);
    let timestamptz_row_li = window_range_keyed_row([
      window_range_micro_timestamp(1)?,
      window_range_micro_timestamp(2)?,
      window_range_micro_timestamp(3)?,
    ]);
    let tstz_out =
      window_range_assert_offset_sum(SqlType::TimestampTz, timestamptz_row_li, frame).await?;
    assert_eq!(tstz_out, expected);
    let f4_out = window_range_assert_offset_sum(
      SqlType::BinaryFloat,
      window_range_keyed_row([
        OwnedDatum::Float4(1.0),
        OwnedDatum::Float4(2.0),
        OwnedDatum::Float4(3.0),
      ]),
      frame,
    )
    .await?;
    assert_eq!(f4_out, expected);
    let f8_out = window_range_assert_offset_sum(
      SqlType::BinaryDouble,
      window_range_keyed_row([
        OwnedDatum::Float8(1.0),
        OwnedDatum::Float8(2.0),
        OwnedDatum::Float8(3.0),
      ]),
      frame,
    )
    .await?;
    assert_eq!(f8_out, expected);
    let yr_out = window_range_assert_offset_sum(
      SqlType::Year,
      window_range_keyed_row([
        OwnedDatum::Int2(1),
        OwnedDatum::Int2(2),
        OwnedDatum::Int2(3),
      ]),
      frame,
    )
    .await?;
    assert_eq!(yr_out, expected);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn window_range_type_error_uses_postgres_display_name() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let frame = window_range_end_only_frame();
    let err = window_range_single_key_error(SqlType::Bool, OwnedDatum::Bool(true), frame).await?;
    assert!(matches!(&err, Error::WindowRangeOrderType("boolean")));
    assert_eq!(
      err.to_string(),
      "RANGE with offset PRECEDING/FOLLOWING is not supported for column type boolean"
    );
    assert_eq!(err.sqlstate(), "0A000");

    let err =
      window_range_single_key_error(SqlType::TimeTz, OwnedDatum::TimeTz(1, 0), frame).await?;
    assert!(matches!(
      &err,
      Error::WindowRangeOrderType("time with time zone")
    ));
    let err =
      window_range_single_key_error(SqlType::Varchar, OwnedDatum::Text("a".into()), frame).await?;
    assert!(matches!(
      &err,
      Error::WindowRangeOrderType("character varying")
    ));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
