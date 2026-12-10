#[test]
fn window_range_desc_and_nulls_first_use_the_order_domain() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Int8],
      [5, 4, 3, 2, 1]
        .into_iter()
        .map(|value| vec![int(value)])
        .collect(),
    );
    let descending = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec {
        col: 0,
        dir: SortDir::Desc,
        null_order: NullOrder::Default,
      }],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 0),
      frame: Some(FrameSpec {
        unit: FrameUnit::Range,
        start: FrameBound::Preceding(2),
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(
      input,
      vec![descending],
      1,
      vec![SqlType::Int8, SqlType::Float8],
    );
    let mut exec = PhysExec::Window(Box::new(exec));
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    let value_of = |key: i64| {
      row_li
        .iter()
        .find(|row| row[0] == int(key))
        .map(|row| row[1].clone())
        .unwrap_or(OwnedDatum::Null)
    };
    assert_eq!(value_of(5), OwnedDatum::Float8(5.0));
    assert_eq!(value_of(4), OwnedDatum::Float8(9.0));
    assert_eq!(value_of(3), OwnedDatum::Float8(12.0));
    assert_eq!(value_of(2), OwnedDatum::Float8(9.0));
    assert_eq!(value_of(1), OwnedDatum::Float8(6.0));

    let input = value_exec(
      vec![SqlType::Int8],
      vec![
        vec![OwnedDatum::Null],
        vec![int(1)],
        vec![int(2)],
        vec![int(3)],
      ],
    );
    let nulls_first = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec {
        col: 0,
        dir: SortDir::Asc,
        null_order: NullOrder::First,
      }],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 0),
      frame: Some(FrameSpec {
        unit: FrameUnit::Range,
        start: FrameBound::Preceding(1),
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(
      input,
      vec![nulls_first],
      1,
      vec![SqlType::Int8, SqlType::Float8],
    );
    let mut exec = PhysExec::Window(Box::new(exec));
    let row_li = collect(&mut exec, &mut ctx).await?;
    let two = row_li
      .iter()
      .find(|row| row[0] == int(2))
      .map(|row| row[1].clone())
      .unwrap_or(OwnedDatum::Null);
    assert_eq!(two, OwnedDatum::Float8(3.0));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_range_offset_never_joins_nulls_first_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec {
        col: 0,
        dir: SortDir::Asc,
        null_order: NullOrder::First,
      }],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 1),
      frame: Some(FrameSpec {
        unit: FrameUnit::Range,
        start: FrameBound::Preceding(1),
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let input = value_exec(
      vec![SqlType::Int8, SqlType::Int8],
      vec![
        vec![OwnedDatum::Null, int(100)],
        vec![int(1), int(1)],
        vec![int(2), int(2)],
        vec![int(3), int(3)],
      ],
    );
    let exec = WindowExec::new(
      input,
      vec![spec],
      2,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Float8],
    );
    let mut exec = PhysExec::Window(Box::new(exec));
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    let sum_of = |key: &OwnedDatum| {
      row_li
        .iter()
        .find(|row| &row[0] == key)
        .map(|row| row[2].clone())
        .unwrap_or(OwnedDatum::Null)
    };
    assert_eq!(sum_of(&int(1)), OwnedDatum::Float8(1.0));
    assert_eq!(sum_of(&int(2)), OwnedDatum::Float8(3.0));
    assert_eq!(sum_of(&int(3)), OwnedDatum::Float8(5.0));
    assert_eq!(sum_of(&OwnedDatum::Null), OwnedDatum::Float8(100.0));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_range_desc_overflow_stays_inside_the_non_null_segment() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // Descending default order places `NULL` first.
    let leading_null = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec {
        col: 0,
        dir: SortDir::Desc,
        null_order: NullOrder::Default,
      }],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 1),
      frame: Some(FrameSpec {
        unit: FrameUnit::Range,
        start: FrameBound::Preceding(10),
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let input = value_exec(
      vec![SqlType::Int1, SqlType::Int8],
      vec![
        vec![OwnedDatum::Null, int(100)],
        vec![OwnedDatum::Int1(127), int(1)],
        vec![OwnedDatum::Int1(1), int(2)],
        vec![OwnedDatum::Int1(-128), int(4)],
      ],
    );
    let exec = WindowExec::new(
      input,
      vec![leading_null],
      2,
      vec![SqlType::Int1, SqlType::Int8, SqlType::Float8],
    );
    let mut exec = PhysExec::Window(Box::new(exec));
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    let sum_of = |key: OwnedDatum| {
      row_li
        .iter()
        .find(|row| row[0] == key)
        .map(|row| row[2].clone())
        .unwrap_or(OwnedDatum::Null)
    };
    // `127 + 10` overflows `int1` above the type range, which lands before the
    // non-NULL head under descending order and must skip the leading `NULL`.
    assert_eq!(sum_of(OwnedDatum::Int1(127)), OwnedDatum::Float8(1.0));
    assert_eq!(sum_of(OwnedDatum::Int1(1)), OwnedDatum::Float8(2.0));
    assert_eq!(sum_of(OwnedDatum::Int1(-128)), OwnedDatum::Float8(4.0));

    // Descending `NULLS LAST` with a following offset overflowing below the
    // type range: the tail boundary must stay before the trailing `NULL`.
    let trailing_null = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec {
        col: 0,
        dir: SortDir::Desc,
        null_order: NullOrder::Last,
      }],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 1),
      frame: Some(FrameSpec {
        unit: FrameUnit::Range,
        start: FrameBound::CurrentRow,
        end: Some(FrameBound::Following(10)),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let input = value_exec(
      vec![SqlType::Int1, SqlType::Int8],
      vec![
        vec![OwnedDatum::Int1(127), int(1)],
        vec![OwnedDatum::Int1(1), int(2)],
        vec![OwnedDatum::Int1(-128), int(4)],
        vec![OwnedDatum::Null, int(100)],
      ],
    );
    let exec = WindowExec::new(
      input,
      vec![trailing_null],
      2,
      vec![SqlType::Int1, SqlType::Int8, SqlType::Float8],
    );
    let mut exec = PhysExec::Window(Box::new(exec));
    let row_li = collect(&mut exec, &mut ctx).await?;
    let sum_of = |key: OwnedDatum| {
      row_li
        .iter()
        .find(|row| row[0] == key)
        .map(|row| row[2].clone())
        .unwrap_or(OwnedDatum::Null)
    };
    assert_eq!(sum_of(OwnedDatum::Int1(-128)), OwnedDatum::Float8(4.0));
    assert_eq!(sum_of(OwnedDatum::Int1(1)), OwnedDatum::Float8(2.0));
    assert_eq!(sum_of(OwnedDatum::Null), OwnedDatum::Float8(100.0));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_range_float_overflow_yields_an_empty_frame() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 1),
      frame: Some(FrameSpec {
        unit: FrameUnit::Range,
        start: FrameBound::CurrentRow,
        end: Some(FrameBound::Following(1)),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    // `f32::INFINITY + 1` is not representable; the offset must clamp to the
    // segment tail instead of emitting a `Float4(inf)` boundary value.
    let input = value_exec(
      vec![SqlType::Float4, SqlType::Int8],
      vec![
        vec![OwnedDatum::Float4(f32::INFINITY), int(7)],
        vec![OwnedDatum::Float4(1.0), int(3)],
      ],
    );
    let exec = WindowExec::new(
      input,
      vec![spec],
      2,
      vec![SqlType::Float4, SqlType::Int8, SqlType::Float8],
    );
    let mut exec = PhysExec::Window(Box::new(exec));
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    let sum_of = |key: f32| {
      row_li
        .iter()
        .find(|row| row[0] == OwnedDatum::Float4(key))
        .map(|row| row[2].clone())
        .unwrap_or(OwnedDatum::Null)
    };
    assert_eq!(sum_of(1.0), OwnedDatum::Float8(3.0));
    assert_eq!(sum_of(f32::INFINITY), OwnedDatum::Float8(7.0));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_huge_following_offset_does_not_panic() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(vec![SqlType::Int8], vec![vec![int(1)]]);
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 0),
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::Following(i64::MAX),
        end: Some(FrameBound::Following(i64::MAX)),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(input, vec![spec], 1, vec![SqlType::Int8, SqlType::Float8]);
    let mut exec = PhysExec::Window(Box::new(exec));
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li[0][1], OwnedDatum::Null);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

