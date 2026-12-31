#[test]
fn window_range_desc_and_nulls_first_use_the_order_domain() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
      filter: None,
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
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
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
      filter: None,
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
  }))?;
  Ok(())
}

#[test]
fn window_range_offset_never_joins_nulls_first_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec {
        col: 0,
        dir: SortDir::Asc,
        null_order: NullOrder::First,
      }],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 1),
      filter: None,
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
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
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
  }))?;
  Ok(())
}

#[test]
fn window_range_desc_overflow_stays_inside_the_non_null_segment() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Descending default order places `NULL` first.
    let leading_null = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec {
        col: 0,
        dir: SortDir::Desc,
        null_order: NullOrder::Default,
      }],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 1),
      filter: None,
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
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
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
      filter: None,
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
  }))?;
  Ok(())
}

#[test]
fn window_range_float_overflow_yields_an_empty_frame() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 1),
      filter: None,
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
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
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
  }))?;
  Ok(())
}

#[test]
fn window_huge_following_offset_does_not_panic() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = value_exec(vec![SqlType::Int8], vec![vec![int(1)]]);
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 0),
      filter: None,
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::Following(i64::MAX),
        end: Some(FrameBound::Following(i64::MAX)),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(input, vec![spec], 1, vec![SqlType::Int8, SqlType::Float8]);
    let mut exec = PhysExec::Window(Box::new(exec));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li[0][1], OwnedDatum::Null);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn window_range_offset_requires_single_order_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = value_exec(
      vec![SqlType::Int8, SqlType::Int8],
      vec![vec![int(1), int(1)]],
    );
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0), SortKeySpec::asc(1)],
      func: WindowFuncSpec::RowNumber,
      filter: None,
      frame: Some(FrameSpec {
        unit: FrameUnit::Range,
        start: FrameBound::Preceding(1),
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::NoOthers,
      }),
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
    assert_eq!(
      err.to_string(),
      "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn window_range_offset_rejects_text_ordering() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = value_exec(
      vec![SqlType::Text],
      vec![vec![OwnedDatum::Text("a".into())]],
    );
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::RowNumber,
      filter: None,
      frame: Some(FrameSpec {
        unit: FrameUnit::Range,
        start: FrameBound::Preceding(1),
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(input, vec![spec], 1, vec![SqlType::Text, SqlType::Int8]);
    let mut exec = PhysExec::Window(Box::new(exec));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let err = collect(&mut exec, &mut ctx)
      .await
      .expect_err("text ordering cannot be offset");
    let err = err
      .downcast_ref::<Error>()
      .ok_or("expected executor error")?;
    assert!(matches!(err, Error::WindowRangeOrderType("text")));
    assert_eq!(err.sqlstate(), "0A000");
    assert_eq!(
      err.to_string(),
      "RANGE with offset PRECEDING/FOLLOWING is not supported for column type text"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn compiler_rejects_invalid_range_offset_order_key() -> TestResult {
  let offset_frame = WindowFrame {
    unit: FrameUnit::Range,
    start: FrameBoundKind::Preceding(None),
    end: Some(FrameBoundKind::CurrentRow),
    exclusion: FrameExclusion::NoOthers,
  };
  let plan = range_window_plan(SqlType::Int8, 2, offset_frame)?;
  let leaf = Rc::new(RefCell::new(|_: &PlanRef<'_>, _: PlanId| {
    Ok::<Option<Box<PhysExec<ScopedMemKvStore>>>, Error>(None)
  }));
  let err = match compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(&plan, leaf) {
    Err(err) => err,
    Ok(_) => return Err("multiple ORDER BY keys must fail at compile".into()),
  };
  assert!(matches!(err, Error::WindowRangeOrderBy));
  assert_eq!(err.sqlstate(), "42P20");

  let plan = range_window_plan(SqlType::Text, 1, offset_frame)?;
  let leaf = Rc::new(RefCell::new(|_: &PlanRef<'_>, _: PlanId| {
    Ok::<Option<Box<PhysExec<ScopedMemKvStore>>>, Error>(None)
  }));
  let err = match compile::<PgDialect, NoSysView, ScopedMemKvStore, _>(&plan, leaf) {
    Err(err) => err,
    Ok(_) => return Err("text ordering type must fail at compile".into()),
  };
  assert!(matches!(err, Error::WindowRangeOrderType("text")));
  assert_eq!(err.sqlstate(), "0A000");
  Ok(())
}

#[test]
fn window_range_without_offset_allows_multiple_order_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = value_exec(
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      vec![
        vec![int(1), int(1), int(10)],
        vec![int(1), int(1), int(20)],
        vec![int(1), int(2), int(30)],
        vec![int(2), int(1), int(40)],
      ],
    );
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0), SortKeySpec::asc(1)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 2),
      filter: None,
      frame: Some(FrameSpec {
        unit: FrameUnit::Range,
        start: FrameBound::UnboundedPreceding,
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(
      input,
      vec![spec],
      3,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8, SqlType::Float8],
    );
    let mut exec = PhysExec::Window(Box::new(exec));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    let sum_of = |a: i64, b: i64| {
      row_li
        .iter()
        .find(|row| row[0] == int(a) && row[1] == int(b))
        .map_or(OwnedDatum::Null, |row| row[3].clone())
    };
    assert_eq!(sum_of(1, 1), OwnedDatum::Float8(30.0));
    assert_eq!(sum_of(1, 2), OwnedDatum::Float8(60.0));
    assert_eq!(sum_of(2, 1), OwnedDatum::Float8(100.0));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn window_range_single_date_order_key_offsets_in_days() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = value_exec(
      vec![SqlType::Date, SqlType::Int8],
      vec![
        vec![OwnedDatum::Date(1), int(10)],
        vec![OwnedDatum::Date(2), int(20)],
        vec![OwnedDatum::Date(3), int(30)],
      ],
    );
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 1),
      filter: None,
      frame: Some(FrameSpec {
        unit: FrameUnit::Range,
        start: FrameBound::Preceding(1),
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(
      input,
      vec![spec],
      2,
      vec![SqlType::Date, SqlType::Int8, SqlType::Float8],
    );
    let mut exec = PhysExec::Window(Box::new(exec));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    let sum_of = |day: i32| {
      row_li
        .iter()
        .find(|row| row[0] == OwnedDatum::Date(day))
        .map_or(OwnedDatum::Null, |row| row[2].clone())
    };
    assert_eq!(sum_of(1), OwnedDatum::Float8(10.0));
    assert_eq!(sum_of(2), OwnedDatum::Float8(30.0));
    assert_eq!(sum_of(3), OwnedDatum::Float8(50.0));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

fn range_window_plan(
  order_ty: SqlType,
  order_cnt: usize,
  frame: WindowFrame,
) -> Result<PlanIr, Box<dyn error::Error>> {
  let mut plan = PlanIr::new();
  let literal = plan.push_expr(
    ExprNode::Int8(1),
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  )?;
  let item_start = u32::try_from(plan.expr_ref_li.len())?;
  plan.push_expr_ref(literal)?;
  let item_end = u32::try_from(plan.expr_ref_li.len())?;
  let values = plan.push_node(PlanNode::Values(ValuesNode {
    item_li: item_start..item_end,
    col_len: 1,
  }))?;
  let key_expr = plan.push_expr(
    ExprNode::Column(0),
    ExprTy {
      sql_type: order_ty,
      nullable: true,
    },
  )?;
  let key_start = u32::try_from(plan.sort_key_li.len())?;
  for _ in 0..order_cnt {
    plan.push_sort_key(SortKey {
      expr: key_expr,
      dir: SortDir::Asc,
      null_order: NullOrder::Last,
    })?;
  }
  let key_end = u32::try_from(plan.sort_key_li.len())?;
  let item = plan.push_window_item(WindowItem {
    func: WindowFunc::Aggregate(AggFunc::Sum),
    arg: Some(key_expr),
    offset: None,
    default: None,
    filter: None,
    partition_li: 0..0,
    order_li: key_start..key_end,
    frame: Some(frame),
  })?;
  let ref_start = u32::try_from(plan.window_ref_li.len())?;
  plan.push_window_ref(item)?;
  let ref_end = u32::try_from(plan.window_ref_li.len())?;
  let root = plan.push_node(PlanNode::Window(WindowNode {
    input: values,
    window_li: ref_start..ref_end,
    input_col_len: 1,
    qualify: None,
  }))?;
  Ok(plan.with_root(root))
}
