#[test]
fn two_stage_avg_and_variance_null_semantics() {
  let mut avg = PartialAvg {
    count: 2,
    sum: 10.0,
  };
  avg.merge(PartialAvg {
    count: 2,
    sum: 20.0,
  });
  assert_eq!(avg.finalize(), Some(7.5));
  assert_eq!(PartialAvg::default().finalize(), None);

  let one = PartialVar::from_variance(1, 4.0, 0.0, true);
  assert_eq!(one.var_samp(), None);
  let two = PartialVar::from_variance(2, 7.0, 0.5, true);
  assert_eq!(two.var_samp(), Some(0.5));
}

#[test]
fn partial_variance_stays_exact_with_large_offset() {
  let mut var = PartialVar::default();
  for number in [1e9 + 1.0, 1e9 + 2.0, 1e9 + 3.0] {
    var.push(number);
  }
  assert_eq!(var.var_samp(), Some(1.0));
  assert!((var.var_pop().unwrap_or(f64::NAN) - 2.0 / 3.0).abs() < 1e-12);

  let mut merged = PartialVar::default();
  let mut left = PartialVar::default();
  left.push(1e9 + 1.0);
  left.push(1e9 + 2.0);
  let mut right = PartialVar::default();
  right.push(1e9 + 3.0);
  merged.merge(left);
  merged.merge(right);
  assert_eq!(merged.var_samp(), Some(1.0));
}

#[test]
fn grouping_sets_produce_rollup_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Int8, SqlType::Int8],
      vec![
        vec![int(1), int(10)],
        vec![int(1), int(20)],
        vec![int(2), int(5)],
      ],
    );
    let exec = AggregateExec::new(
      input,
      vec![0],
      rollup_set_li(1),
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1)))],
      vec![SqlType::Int8, SqlType::Float8],
    );
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li.len(), 3);
    let total = row_li
      .iter()
      .find(|row| row[0] == OwnedDatum::Null)
      .ok_or("missing rollup row")?;
    assert_eq!(total[1], OwnedDatum::Float8(35.0));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_groups_frame_excludes_current_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Int8, SqlType::Int8],
      vec![
        vec![int(2), int(30)],
        vec![int(1), int(10)],
        vec![int(1), int(20)],
      ],
    );
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 1),
      frame: Some(FrameSpec {
        unit: FrameUnit::Groups,
        start: FrameBound::UnboundedPreceding,
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::CurrentRow,
      }),
    };
    let exec = WindowExec::new(
      input,
      vec![spec],
      2,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Float8],
    );
    let mut exec = PhysExec::Window(Box::new(exec));
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li.len(), 3);
    // Sorted order: (1,10), (1,20), (2,30); peers of the first group are
    // excluded one row at a time.
    assert_eq!(row_li[0][2], OwnedDatum::Float8(20.0));
    assert_eq!(row_li[1][2], OwnedDatum::Float8(10.0));
    assert_eq!(row_li[2][2], OwnedDatum::Float8(30.0));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn recursive_cte_dedups_union_and_guards_depth() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut plan = PlanIr::default();
    let int_ty = || anydb_plan::ExprTy {
      sql_type: SqlType::Int8,
      nullable: true,
    };
    let col = plan.push_expr(ExprNode::Column(0), int_ty())?;
    let two = plan.push_expr(ExprNode::Int8(2), int_ty())?;
    let doubled = plan.push_expr(
      ExprNode::Binary {
        op: PlanBinaryOp::Mul,
        left: col,
        right: two,
      },
      int_ty(),
    )?;
    let plan = Rc::new(plan);
    let delta = Rc::new(RefCell::new(Vec::new()));
    let delta_exec = DeltaExec::new(Rc::clone(&delta), vec![SqlType::Int8]);
    let filter = FilterExec::new(
      Box::new(PhysExec::Delta(delta_exec)),
      Predicate::Lt(ScalarExpr::Col(0), ScalarExpr::Const(int(8))),
      vec![SqlType::Int8],
    );
    let project = ProjectExec::new(
      Box::new(PhysExec::Filter(filter)),
      vec![ScalarExpr::Bound {
        plan: Rc::clone(&plan),
        expr: doubled,
        slot: SlotValue::default(),
      }],
      vec![SqlType::Int8],
    );
    let step = Box::new(PhysExec::Project(project));
    let seed = value_exec(vec![SqlType::Int8], vec![vec![int(1)]]);
    let exec = RecursiveCteExec::new(seed, step, true, vec![SqlType::Int8], delta);
    let mut exec = PhysExec::RecursiveCte(Box::new(exec));
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li.len(), 4);

    let delta = Rc::new(RefCell::new(Vec::new()));
    let step = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![vec![int(1)]],
    )));
    let seed = value_exec(vec![SqlType::Int8], vec![vec![int(1)]]);
    let exec = RecursiveCteExec::new(seed, step, false, vec![SqlType::Int8], delta);
    let mut exec = PhysExec::RecursiveCte(Box::new(exec));
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li.len(), 1);

    let past = Instant::now() - Duration::from_millis(1);
    let mut timed = ExecContext::new(TimeoutBudget::new(Some(past), None, None));
    let delta = Rc::new(RefCell::new(Vec::new()));
    let step = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![vec![int(2)]],
    )));
    let seed = value_exec(vec![SqlType::Int8], vec![vec![int(1)]]);
    let exec = RecursiveCteExec::new(seed, step, true, vec![SqlType::Int8], delta);
    let mut exec = PhysExec::RecursiveCte(Box::new(exec));
    let error = exec.next_chunk(&mut timed).await.expect_err("timeout");
    assert_eq!(error.sqlstate(), "57014");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_keeps_every_partition_in_the_output_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Int8, SqlType::Int8],
      vec![
        vec![int(1), int(10)],
        vec![int(2), int(20)],
        vec![int(1), int(30)],
      ],
    );
    let spec = WindowSpec {
      partition_col_li: vec![0],
      order_key_li: vec![SortKeySpec::asc(1)],
      func: WindowFuncSpec::RowNumber,
      frame: None,
    };
    let exec = WindowExec::new(
      input,
      vec![spec],
      2,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::Window(Box::new(exec));
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li.len(), 3);
    assert_eq!(row_li[0], vec![int(1), int(10), int(1)]);
    assert_eq!(row_li[1], vec![int(1), int(30), int(2)]);
    assert_eq!(row_li[2], vec![int(2), int(20), int(1)]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_empty_frame_and_exclusion() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Int8],
      vec![vec![int(0)], vec![int(1)], vec![int(2)]],
    );
    let empty = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 0),
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::Preceding(5),
        end: Some(FrameBound::Preceding(5)),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(input, vec![empty], 1, vec![SqlType::Int8, SqlType::Float8]);
    let mut exec = PhysExec::Window(Box::new(exec));
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert!(row_li.iter().all(|row| row[1] == OwnedDatum::Null));

    let input = value_exec(
      vec![SqlType::Int8],
      vec![vec![int(0)], vec![int(1)], vec![int(2)]],
    );
    let exclude = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 0),
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::UnboundedPreceding,
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::CurrentRow,
      }),
    };
    let exec = WindowExec::new(
      input,
      vec![exclude],
      1,
      vec![SqlType::Int8, SqlType::Float8],
    );
    let mut exec = PhysExec::Window(Box::new(exec));
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li[0][1], OwnedDatum::Null);
    assert_eq!(row_li[1][1], OwnedDatum::Float8(0.0));
    assert_eq!(row_li[2][1], OwnedDatum::Float8(1.0));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn aggregate_count_string_and_array_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Int8, SqlType::Text],
      vec![
        vec![int(1), OwnedDatum::Text("a".into())],
        vec![OwnedDatum::Null, OwnedDatum::Null],
        vec![int(2), OwnedDatum::Text("b".into())],
      ],
    );
    let exec = AggregateExec::new(
      input,
      Vec::new(),
      Vec::new(),
      vec![
        AggSpec::new(AggFunc::Count, Some(ScalarExpr::Col(0))),
        AggSpec::count_star(),
        string_agg(1),
        AggSpec::new(AggFunc::ArrayAgg, Some(ScalarExpr::Col(0))),
      ],
      vec![SqlType::Int8, SqlType::Int8, SqlType::Text, SqlType::Text],
    );
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0][0], OwnedDatum::Int8(2));
    assert_eq!(row_li[0][1], OwnedDatum::Int8(3));
    assert_eq!(row_li[0][2], OwnedDatum::Text("a,b".into()));
    assert_eq!(row_li[0][3], OwnedDatum::Text("{1,NULL,2}".into()));

    let null_input = value_exec(vec![SqlType::Text], vec![vec![OwnedDatum::Null]]);
    let exec = AggregateExec::new(
      null_input,
      Vec::new(),
      Vec::new(),
      vec![string_agg(0)],
      vec![SqlType::Text],
    );
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li[0][0], OwnedDatum::Null);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn two_stage_partial_avg_and_variance_merge_locally() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    assert_eq!(
      PartialVar::from_variance(2, 7.0, 0.5, true).var_samp(),
      Some(0.5)
    );
    assert_eq!(
      PartialVar::from_variance(1, 4.0, 0.0, true).var_samp(),
      None
    );

    let input = value_exec(
      vec![SqlType::Int8, SqlType::Float8, SqlType::Float8],
      vec![vec![
        int(2),
        OwnedDatum::Float8(7.0),
        OwnedDatum::Float8(0.5),
      ]],
    );
    let exec = AggregateExec::new(
      input,
      Vec::new(),
      Vec::new(),
      vec![
        AggSpec::new(AggFunc::Avg, None).with_partial_state(PartialStateCol {
          count: 0,
          sum: 1,
          variance: None,
        }),
        AggSpec::new(AggFunc::VarSamp, None).with_partial_state(PartialStateCol {
          count: 0,
          sum: 1,
          variance: Some(2),
        }),
      ],
      vec![SqlType::Float8, SqlType::Float8],
    );
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li[0][0], OwnedDatum::Float8(3.5));
    assert_eq!(row_li[0][1], OwnedDatum::Float8(0.5));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn window_sliding_frame_starting_ahead_is_accumulated_correctly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Int8],
      (0..5).map(|value| vec![int(value)]).collect(),
    );
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 0),
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::Following(2),
        end: Some(FrameBound::Following(3)),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(input, vec![spec], 1, vec![SqlType::Int8, SqlType::Float8]);
    let mut exec = PhysExec::Window(Box::new(exec));
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li[0][1], OwnedDatum::Float8(5.0));
    assert_eq!(row_li[1][1], OwnedDatum::Float8(7.0));
    assert_eq!(row_li[2][1], OwnedDatum::Float8(4.0));
    assert_eq!(row_li[3][1], OwnedDatum::Null);
    assert_eq!(row_li[4][1], OwnedDatum::Null);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn string_agg_keeps_separator_after_an_empty_first_item() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Text],
      vec![
        vec![OwnedDatum::Text("".into())],
        vec![OwnedDatum::Text("a".into())],
      ],
    );
    let exec = AggregateExec::new(
      input,
      Vec::new(),
      Vec::new(),
      vec![string_agg(0)],
      vec![SqlType::Text],
    );
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li[0][0], OwnedDatum::Text(",a".into()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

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

#[test]
fn window_sliding_min_max_skips_null() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Int8],
      vec![vec![int(10)], vec![OwnedDatum::Null], vec![int(5)]],
    );
    let max_spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: Vec::new(),
      func: WindowFuncSpec::Aggregate(AggFunc::Max, 0),
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::UnboundedPreceding,
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let min_spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: Vec::new(),
      func: WindowFuncSpec::Aggregate(AggFunc::Min, 0),
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::UnboundedPreceding,
        end: Some(FrameBound::CurrentRow),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(
      input,
      vec![max_spec, min_spec],
      1,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::Window(Box::new(exec));
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(
      row_li,
      vec![
        vec![int(10), int(10), int(10)],
        vec![OwnedDatum::Null, int(10), int(10)],
        vec![int(5), int(10), int(5)],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

async fn run_partial(
  func: AggFunc,
  ty: SqlType,
  row_li: Vec<DataRow>,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let input = value_exec(vec![SqlType::Int8, ty], row_li);
  let spec = AggSpec::new(func, None).with_partial_state(PartialStateCol {
    count: 0,
    sum: 1,
    variance: None,
  });
  let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
    input,
    Vec::new(),
    Vec::new(),
    vec![spec],
    vec![ty],
  )));
  let mut ctx = ExecContext::new(TimeoutBudget::empty());
  collect(&mut exec, &mut ctx).await
}

#[test]
fn partial_min_max_support_non_numeric_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let case_li = [
      (
        SqlType::Text,
        vec![
          vec![int(1), OwnedDatum::Text("b".into())],
          vec![int(1), OwnedDatum::Text("a".into())],
        ],
        OwnedDatum::Text("a".into()),
        OwnedDatum::Text("b".into()),
      ),
      (
        SqlType::Date,
        vec![
          vec![int(1), OwnedDatum::Date(20)],
          vec![int(1), OwnedDatum::Date(10)],
        ],
        OwnedDatum::Date(10),
        OwnedDatum::Date(20),
      ),
      (
        SqlType::Uuid,
        vec![
          vec![
            int(1),
            OwnedDatum::Uuid("00000000-0000-0000-0000-000000000002".parse()?),
          ],
          vec![
            int(1),
            OwnedDatum::Uuid("00000000-0000-0000-0000-000000000001".parse()?),
          ],
        ],
        OwnedDatum::Uuid("00000000-0000-0000-0000-000000000001".parse()?),
        OwnedDatum::Uuid("00000000-0000-0000-0000-000000000002".parse()?),
      ),
    ];
    for (ty, row_li, min, max) in case_li {
      assert_eq!(
        run_partial(AggFunc::Min, ty, row_li.clone()).await?,
        vec![vec![min]]
      );
      assert_eq!(
        run_partial(AggFunc::Max, ty, row_li).await?,
        vec![vec![max]]
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn partial_avg_rejects_a_non_numeric_sum_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), OwnedDatum::Text("x".into())]],
    );
    let spec = AggSpec::new(AggFunc::Avg, None).with_partial_state(PartialStateCol {
      count: 0,
      sum: 1,
      variance: None,
    });
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      input,
      Vec::new(),
      Vec::new(),
      vec![spec],
      vec![SqlType::Float8],
    )));
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let err = collect(&mut exec, &mut ctx)
      .await
      .expect_err("a non-numeric avg sum column must fail");
    assert!(matches!(
      err.downcast_ref::<anydb_exec::Error>(),
      Some(anydb_exec::Error::Invalid(_))
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn partial_state_supports_every_two_stage_family() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    struct Case {
      func: AggFunc,
      row_li: Vec<DataRow>,
      expected: OwnedDatum,
    }
    let case_li = vec![
      Case {
        func: AggFunc::Count,
        row_li: vec![vec![int(2)], vec![int(3)]],
        expected: int(5),
      },
      Case {
        func: AggFunc::Sum,
        row_li: vec![vec![int(3)], vec![int(4)]],
        expected: int(7),
      },
      Case {
        func: AggFunc::Min,
        row_li: vec![vec![int(4)], vec![int(9)]],
        expected: int(4),
      },
      Case {
        func: AggFunc::Max,
        row_li: vec![vec![int(4)], vec![int(9)]],
        expected: int(9),
      },
      Case {
        func: AggFunc::BitAnd,
        row_li: vec![vec![int(7)], vec![int(3)]],
        expected: int(3),
      },
      Case {
        func: AggFunc::BitOr,
        row_li: vec![vec![int(4)], vec![int(1)]],
        expected: int(5),
      },
    ];
    for case in case_li {
      let input = value_exec(vec![SqlType::Int8], case.row_li);
      let spec = AggSpec::new(case.func, None).with_partial_state(PartialStateCol {
        count: 0,
        sum: 0,
        variance: None,
      });
      let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
        input,
        Vec::new(),
        Vec::new(),
        vec![spec],
        vec![SqlType::Int8],
      )));
      let mut ctx = ExecContext::new(TimeoutBudget::empty());
      let row_li = collect(&mut exec, &mut ctx).await?;
      assert_eq!(row_li, vec![vec![case.expected]], "{:?}", case.func);
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
