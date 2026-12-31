#[test]
fn grouping_sets_produce_rollup_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li.len(), 3);
    let total = row_li
      .iter()
      .find(|row| row[0] == OwnedDatum::Null)
      .ok_or("missing rollup row")?;
    assert_eq!(total[1], OwnedDatum::Float8(35.0));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn window_groups_frame_excludes_current_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
      filter: None,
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
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li.len(), 3);
    // Sorted order: (1,10), (1,20), (2,30); peers of the first group are
    // excluded one row at a time.
    assert_eq!(row_li[0][2], OwnedDatum::Float8(20.0));
    assert_eq!(row_li[1][2], OwnedDatum::Float8(10.0));
    assert_eq!(row_li[2][2], OwnedDatum::Float8(30.0));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn recursive_cte_dedups_union_and_guards_depth() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
      vec![ScalarExpr::Bound(Box::new(BoundScalar {
        plan: Rc::clone(&plan),
        expr: doubled,
        slot: Rc::new(SlotValue::default()),
      }))],
      vec![SqlType::Int8],
    );
    let step = Box::new(PhysExec::Project(project));
    let seed = value_exec(vec![SqlType::Int8], vec![vec![int(1)]]);
    let exec = RecursiveCteExec::new(seed, step, true, vec![SqlType::Int8], delta);
    let mut exec = PhysExec::RecursiveCte(Box::new(exec));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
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

    // Align the expired deadline with `now_instant()`, which `ExecContext`
    // checks inside `MockRuntime` instead of raw `Instant::now()`.
    let past = now_instant() - Duration::from_millis(1);
    let mut timed = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::new(
      Some(past),
      None,
      None,
    ));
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
  }))?;
  Ok(())
}

#[test]
fn window_keeps_every_partition_in_the_output_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
      filter: None,
      frame: None,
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
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li.len(), 3);
    assert_eq!(row_li[0], vec![int(1), int(10), int(1)]);
    assert_eq!(row_li[1], vec![int(1), int(30), int(2)]);
    assert_eq!(row_li[2], vec![int(2), int(20), int(1)]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn window_empty_frame_and_exclusion() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = value_exec(
      vec![SqlType::Int8],
      vec![vec![int(0)], vec![int(1)], vec![int(2)]],
    );
    let empty = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 0),
      filter: None,
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::Preceding(5),
        end: Some(FrameBound::Preceding(5)),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(input, vec![empty], 1, vec![SqlType::Int8, SqlType::Float8]);
    let mut exec = PhysExec::Window(Box::new(exec));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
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
      filter: None,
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
  }))?;
  Ok(())
}

#[test]
fn aggregate_count_string_and_array_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
      vec![
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Text,
        SqlType::Int8Array,
      ],
    );
    let mut exec = PhysExec::Aggregate(Box::new(exec));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0][0], OwnedDatum::Int8(2));
    assert_eq!(row_li[0][1], OwnedDatum::Int8(3));
    assert_eq!(row_li[0][2], OwnedDatum::Text("a,b".into()));
    assert_eq!(
      row_li[0][3],
      OwnedDatum::Array(
        SqlArray::from_owned_slice(SqlType::Int8, &[int(1), OwnedDatum::Null, int(2)])
          .expect("array_agg array")
      )
    );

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
  }))?;
  Ok(())
}

#[test]
fn two_stage_partial_avg_and_variance_merge_locally() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li[0][0], OwnedDatum::Float8(3.5));
    assert_eq!(row_li[0][1], OwnedDatum::Float8(0.5));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn window_sliding_frame_starting_ahead_is_accumulated_correctly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = value_exec(
      vec![SqlType::Int8],
      (0..5).map(|value| vec![int(value)]).collect(),
    );
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(0)],
      func: WindowFuncSpec::Aggregate(AggFunc::Sum, 0),
      filter: None,
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::Following(2),
        end: Some(FrameBound::Following(3)),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(input, vec![spec], 1, vec![SqlType::Int8, SqlType::Float8]);
    let mut exec = PhysExec::Window(Box::new(exec));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li[0][1], OwnedDatum::Float8(5.0));
    assert_eq!(row_li[1][1], OwnedDatum::Float8(7.0));
    assert_eq!(row_li[2][1], OwnedDatum::Float8(4.0));
    assert_eq!(row_li[3][1], OwnedDatum::Null);
    assert_eq!(row_li[4][1], OwnedDatum::Null);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn string_agg_keeps_separator_after_an_empty_first_item() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    assert_eq!(row_li[0][0], OwnedDatum::Text(",a".into()));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn window_sliding_min_max_skips_null() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = value_exec(
      vec![SqlType::Int8],
      vec![vec![int(10)], vec![OwnedDatum::Null], vec![int(5)]],
    );
    let max_spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: Vec::new(),
      func: WindowFuncSpec::Aggregate(AggFunc::Max, 0),
      filter: None,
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
      filter: None,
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
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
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
  }))?;
  Ok(())
}

#[test]
fn window_charges_real_row_heap_against_work_mem() -> TestResult {
  use core::mem::size_of;
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // The old stack-width estimate ignores payload heap bytes. Choose a
    // budget just above that estimate so only real per-row accounting fails.
    let row_cnt = 10usize;
    let wide = OwnedDatum::Text("y".repeat(100).into());
    let input = value_exec(
      vec![SqlType::Text, SqlType::Int8],
      (0..row_cnt as i64)
        .map(|value| vec![wide.clone(), int(value)])
        .collect(),
    );
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: vec![SortKeySpec::asc(1)],
      func: WindowFuncSpec::RowNumber,
      filter: None,
      frame: None,
    };
    let exec = WindowExec::new(
      input,
      vec![spec],
      2,
      vec![SqlType::Text, SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::Window(Box::new(exec));
    let old_estimate = row_cnt * 3 * size_of::<OwnedDatum>();
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty())
        .with_work_mem(old_estimate + 1);
    let err = exec
      .next_chunk(&mut ctx)
      .await
      .expect_err("window input must charge real row bytes");
    assert!(matches!(err, Error::WorkMemExceeded), "{err:?}");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
