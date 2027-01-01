#[test]
fn descending_default_null_order_places_nulls_first() {
  let key = [SortKeySpec {
    col: 0,
    dir: SortDir::Desc,
    null_order: NullOrder::Default,
  }];
  assert_eq!(
    cmp_row(&[OwnedDatum::Null], &[OwnedDatum::Int8(1)], &key),
    Ordering::Less
  );
}

#[test]
fn cross_width_integer_comparison_is_exact() {
  assert_eq!(
    cmp_datum(&OwnedDatum::Int2(-1), &OwnedDatum::Uint4(1)),
    Ordering::Less
  );
  assert_eq!(
    cmp_datum(&OwnedDatum::Uint8(u64::MAX), &OwnedDatum::Int8(i64::MAX)),
    Ordering::Greater
  );
  assert_eq!(
    cmp_datum(&OwnedDatum::Uint1(0), &OwnedDatum::Int8(-1)),
    Ordering::Greater
  );
}

#[test]
fn inet_comparison_uses_postgres_network_order() {
  let lower = OwnedDatum::Inet("10.0.0.1/8".parse().unwrap());
  let upper = OwnedDatum::Inet("10.0.0.0/32".parse().unwrap());
  assert_eq!(cmp_datum(&lower, &upper), Ordering::Less);
  assert_eq!(cmp_datum(&upper, &lower), Ordering::Greater);
  assert_eq!(cmp_datum(&lower, &lower), Ordering::Equal);
}

fn jsonb(raw: &str) -> OwnedDatum {
  OwnedDatum::Jsonb(JsonbDoc::from_json_str(raw).expect("jsonb"))
}

fn jsonb_text(value: &OwnedDatum) -> String {
  let OwnedDatum::Jsonb(raw) = value else {
    panic!("expected jsonb");
  };
  raw.to_json_string()
}

#[test]
fn jsonb_scalar_comparison_is_typed() {
  let pair_li = [
    ("1", "2"),
    (r#""a""#, r#""b""#),
    ("false", "true"),
    ("9007199254740992", "9007199254740993"),
  ];
  for (left, right) in pair_li {
    assert_eq!(cmp_datum(&jsonb(left), &jsonb(right)), Ordering::Less);
    assert_eq!(cmp_datum(&jsonb(right), &jsonb(left)), Ordering::Greater);
    assert_eq!(cmp_datum(&jsonb(left), &jsonb(left)), Ordering::Equal);
  }
}

#[test]
fn jsonb_order_by_sorts_scalars_and_large_integers() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let row_li = [
      "true",
      r#""b""#,
      "9007199254740993",
      "false",
      r#""a""#,
      "1",
      "9007199254740992",
      "2",
    ];
    let input = value_exec(
      vec![SqlType::Jsonb],
      row_li.iter().map(|raw| vec![jsonb(raw)]).collect(),
    );
    let mut sorted = PhysExec::Sort(Box::new(
      SortedExec::new(
        input,
        vec![SqlType::Jsonb],
        vec![SortKeySpec {
          col: 0,
          dir: SortDir::Asc,
          null_order: NullOrder::Last,
        }],
      )
      .with_work_mem(1)
      .with_spill(hio_spill(1)),
    ));
    let out_li = collect(&mut sorted).await?;
    let got_li: Vec<String> = out_li.iter().map(|row| jsonb_text(&row[0])).collect();
    assert_eq!(
      got_li,
      vec![
        r#""a""#,
        r#""b""#,
        "1",
        "2",
        "9007199254740992",
        "9007199254740993",
        "false",
        "true",
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn table_scan_default_backfill_and_decimal_roundtrip() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let mut meta = table_meta();
    meta.column_li = vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "label", SqlType::Text),
      ColumnMeta::new(ColId::new(3), "amount", SqlType::Numeric),
    ];
    meta.column_li[1].default_val = Some(OwnedDatum::Text("default".into()));
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    store.insert(
      &mut txn,
      &Handle::Int(7),
      &[
        (ColId::new(1), OwnedDatum::Int8(7)),
        (ColId::new(3), OwnedDatum::Numeric("-1.5".parse()?)),
      ],
    )?;
    let txn = SqlTxnOwner::new(txn);
    let exec = TableScanExec::new(
      store,
      txn.handle(),
      vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      vec![SqlType::Int8, SqlType::Text, SqlType::Numeric],
    );
    let mut phys = PhysExec::Scan(Box::new(ScanExec::Table(exec)));
    let row_li = collect(&mut phys).await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0][0], OwnedDatum::Int8(7));
    assert_eq!(row_li[0][2], OwnedDatum::Numeric("-1.5".parse()?));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn hash_join_anti_null_aware_ignores_null_probe_with_nonempty_build() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let exec = HashJoinExec::new(
      value_exec(vec![SqlType::Int8], vec![int(&[2])]),
      value_exec(vec![SqlType::Int8], vec![vec![OwnedDatum::Null]]),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::AntiNullAware,
      vec![SqlType::Int8],
    );
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    assert!(collect(&mut exec).await?.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn hash_join_matches_cross_width_integer_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let exec = HashJoinExec::new(
      value_exec(vec![SqlType::Int8], vec![int(&[1])]),
      value_exec(vec![SqlType::Uint4], vec![vec![OwnedDatum::Uint4(1)]]),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Uint4],
    );
    let mut exec = PhysExec::HashJoin(Box::new(exec));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0], vec![OwnedDatum::Uint4(1), OwnedDatum::Int8(1)]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn negative_decimal_orders_exact_values() -> TestResult {
  let neg_one: SqlDecimal = "-1".parse()?;
  let neg_one_half: SqlDecimal = "-1.5".parse()?;
  assert_eq!(neg_one.to_string(), "-1");
  assert_eq!(neg_one_half.to_string(), "-1.5");
  assert!(neg_one_half < neg_one);
  Ok(())
}

#[test]
fn col_offset_right_side_filter_evaluates_without_plan_mutation() -> TestResult {
  let pred = Predicate::Eq(
    ScalarExpr::col_offset(ScalarExpr::Col(3), 2),
    ScalarExpr::Const(OwnedDatum::Int8(42)),
  );
  assert!(pred.holds(&[OwnedDatum::Int8(10), OwnedDatum::Int8(42)])?);
  assert!(!pred.holds(&[OwnedDatum::Int8(10), OwnedDatum::Int8(99)])?);
  Ok(())
}

#[test]
fn external_sort_merges_many_multi_block_runs() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let input = value_exec(
      vec![SqlType::Int8],
      (0..3_000i64)
        .rev()
        .map(|value| vec![OwnedDatum::Int8(value)])
        .collect(),
    );
    let mut exec = PhysExec::Sort(Box::new(
      SortedExec::new(
        input,
        vec![SqlType::Int8],
        vec![SortKeySpec {
          col: 0,
          dir: SortDir::Asc,
          null_order: NullOrder::Last,
        }],
      )
      .with_work_mem(64)
      .with_spill(hio_spill(64)),
    ));
    let row_li = collect(&mut exec).await?;
    let expected: Vec<DataRow> = (0..3_000i64)
      .map(|value| vec![OwnedDatum::Int8(value)])
      .collect();
    assert_eq!(row_li, expected);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn scratch_owner_identity_rebuilds_across_plan_allocation() -> TestResult {
  use std::cell::RefCell;

  use anydb_exec::{EvalScratch, SlotValue, eval_expr_with};
  use anydb_expr::{ExprId, ExprNode};
  use anydb_plan::{BoundValue, ExprTy, PlanIr, Slot};

  fn literal_plan(text: &str) -> PlanIr {
    let mut plan = PlanIr::new();
    plan
      .slot_li
      .push(Slot::Literal(BoundValue::Text(text.to_owned())));
    plan.expr_node_li.push(ExprNode::Param(0));
    plan.expr_ty_li.push(ExprTy {
      sql_type: SqlType::Text,
      nullable: false,
    });
    plan
  }

  let scratch = {
    let first = literal_plan("alpha");
    let first_ref = PlanIr::as_ref(&first);
    let scratch = Rc::new(RefCell::new(EvalScratch::new(&first_ref)));
    let slot = SlotValue {
      scratch: Some(Rc::clone(&scratch)),
      plan_seq: 1,
      ..SlotValue::default()
    };
    let mut scratch_mut = scratch.borrow_mut();
    let value = eval_expr_with(&first_ref, ExprId(0), &[], &slot, &mut scratch_mut)?;
    assert_eq!(value, OwnedDatum::Text("alpha".into()));
    drop(scratch_mut);
    scratch
  };

  // The first arena is gone, so the allocator may hand its address to the
  // second plan. The monotonic owner sequence, not the heap pointer, decides
  // whether the cached literal table is still valid.
  let second = literal_plan("bravo");
  let second_ref = PlanIr::as_ref(&second);
  let slot = SlotValue {
    scratch: Some(Rc::clone(&scratch)),
    plan_seq: 2,
    ..SlotValue::default()
  };
  let mut scratch_mut = scratch.borrow_mut();
  let value = eval_expr_with(&second_ref, ExprId(0), &[], &slot, &mut scratch_mut)?;
  assert_eq!(value, OwnedDatum::Text("bravo".into()));
  Ok(())
}

#[test]
fn small_in_memory_operators_need_no_spill_dir() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Every operator below runs against the default context, which has no
    // spill directory; a data set under `work_mem` must never open one.
    let input = value_exec(vec![SqlType::Int8], vec![int(&[2]), int(&[1])]);
    let mut sorted = PhysExec::Sort(Box::new(SortedExec::new(
      input,
      vec![SqlType::Int8],
      vec![SortKeySpec {
        col: 0,
        dir: SortDir::Asc,
        null_order: NullOrder::Last,
      }],
    )));
    assert_eq!(collect(&mut sorted).await?, vec![int(&[1]), int(&[2])]);

    let input = value_exec(vec![SqlType::Int8], vec![int(&[1]), int(&[1]), int(&[2])]);
    let mut distinct = PhysExec::Distinct(Box::new(DistinctExec::new(
      input,
      vec![SqlType::Int8],
      vec![0],
    )));
    let mut rows = collect(&mut distinct).await?;
    rows.sort_by(|left, right| cmp_datum(&left[0], &right[0]));
    assert_eq!(rows, vec![int(&[1]), int(&[2])]);

    let build = value_exec(vec![SqlType::Int8], vec![int(&[1]), int(&[2])]);
    let probe = value_exec(vec![SqlType::Int8], vec![int(&[2]), int(&[3])]);
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8],
    )));
    assert_eq!(
      collect(&mut join).await?,
      vec![vec![OwnedDatum::Int8(2), OwnedDatum::Int8(2)]]
    );

    let input = value_exec(vec![SqlType::Int8], vec![int(&[1]), int(&[2]), int(&[3])]);
    let mut agg = PhysExec::Aggregate(Box::new(AggregateExec::new(
      input,
      Vec::new(),
      Vec::new(),
      vec![
        AggSpec::count_star(),
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(0))),
      ],
      vec![SqlType::Int8, SqlType::Int8],
    )));
    assert_eq!(
      collect(&mut agg).await?,
      vec![vec![OwnedDatum::Int8(3), OwnedDatum::Int8(6)]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

/// Executor datum comparison uses PostgreSQL query float order: every `NaN`
/// equals every other `NaN` whatever its sign or payload, `NaN` sorts above
/// `+Infinity`, and the two zeroes compare equal.
#[test]
fn float_comparison_follows_query_order() {
  let value_li = [
    f64::NEG_INFINITY,
    -1.5,
    -0.0,
    0.0,
    1.5,
    f64::INFINITY,
    f64::from_bits(0x7ff8_0000_0000_0000),
    -f64::NAN,
    f64::from_bits(0x7ff8_0000_0000_0001),
    f64::from_bits(0xfff0_0000_0000_0007),
  ];
  let cmp =
    |left: f64, right: f64| cmp_datum(&OwnedDatum::Float8(left), &OwnedDatum::Float8(right));
  let width = value_li.len();
  let order_li: Vec<Ordering> = value_li
    .iter()
    .flat_map(|&left| value_li.iter().map(move |&right| cmp(left, right)))
    .collect();
  let order_at = |row: usize, col: usize| order_li[row * width + col];
  for (row, &left) in value_li.iter().enumerate() {
    for (col, &right) in value_li.iter().enumerate() {
      let forward = order_at(row, col);
      if left.is_nan() && right.is_nan() {
        assert_eq!(
          forward,
          Ordering::Equal,
          "NaN {:016x} vs {:016x}",
          left.to_bits(),
          right.to_bits()
        );
      } else if left.is_nan() {
        assert_eq!(
          forward,
          Ordering::Greater,
          "NaN {:016x} vs {right}",
          left.to_bits()
        );
      } else if right.is_nan() {
        assert_eq!(
          forward,
          Ordering::Less,
          "{left} vs NaN {:016x}",
          right.to_bits()
        );
      }
      assert_eq!(
        forward.reverse(),
        order_at(col, row),
        "antisymmetry {left} {right}"
      );
      if forward == Ordering::Equal {
        for third in 0..width {
          assert_eq!(
            order_at(row, third),
            order_at(col, third),
            "equality class {left} {right} against row {third}"
          );
        }
      }
    }
  }
  for (left, right) in [(3, 2), (2, 3), (2, 2)] {
    assert_eq!(order_at(left, right), Ordering::Equal, "zero pair");
  }
  for a in 0..width {
    for b in 0..width {
      for c in 0..width {
        if order_at(a, b) != Ordering::Greater && order_at(b, c) != Ordering::Greater {
          assert_ne!(
            order_at(a, c),
            Ordering::Greater,
            "transitivity {:016x} {:016x} {:016x}",
            value_li[a].to_bits(),
            value_li[b].to_bits(),
            value_li[c].to_bits()
          );
        }
      }
    }
  }
}

/// Narrow and widened floats share the same order, including `NaN` and the
/// signed zeroes on the mixed-width path.
#[test]
fn mixed_width_float_comparison_follows_query_order() {
  let nan4 = OwnedDatum::Float4(f32::from_bits(0x7fc0_0001));
  let neg_nan8 = OwnedDatum::Float8(-f64::NAN);
  assert_eq!(cmp_datum(&nan4, &neg_nan8), Ordering::Equal);
  assert_eq!(cmp_datum(&neg_nan8, &nan4), Ordering::Equal);
  assert_eq!(
    cmp_datum(&OwnedDatum::Float8(f64::INFINITY), &nan4),
    Ordering::Less
  );
  assert_eq!(
    cmp_datum(
      &OwnedDatum::Float4(f32::NEG_INFINITY),
      &OwnedDatum::Float8(f64::NAN)
    ),
    Ordering::Less
  );
  assert_eq!(
    cmp_datum(&OwnedDatum::Float4(-0.0), &OwnedDatum::Float8(0.0)),
    Ordering::Equal
  );
  assert_eq!(
    cmp_datum(&OwnedDatum::Int8(2), &OwnedDatum::Float8(f64::NAN)),
    Ordering::Less
  );
}

#[test]
fn deep_expression_preserves_col_slot_and_sys_bounds() -> TestResult {
  use anydb_exec::{EvalScratch, SlotValue, eval_expr, eval_expr_with};
  use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
  use anydb_plan::{BoundValue, ExprTy, PlanIr, Slot};

  fn build_deep_plan(sys_at_top: bool) -> Result<(PlanIr, ExprId), Box<dyn error::Error>> {
    let mut plan = PlanIr::new();
    plan
      .slot_li
      .push(Slot::Literal(BoundValue::Numeric(String::from("1"))));
    plan
      .slot_li
      .push(Slot::Literal(BoundValue::Numeric(String::from("2"))));
    plan
      .slot_li
      .push(Slot::Literal(BoundValue::Numeric(String::from("3"))));
    plan.slot_li.push(Slot::Param(0));

    let bool_ty = ExprTy {
      sql_type: SqlType::Bool,
      nullable: false,
    };
    let int_ty = ExprTy {
      sql_type: SqlType::Int8,
      nullable: true,
    };
    let col = plan.push_expr(ExprNode::Column(4), int_ty)?;
    let param = plan.push_expr(ExprNode::Param(3), int_ty)?;
    let eq_node = plan.push_expr(
      ExprNode::IsDistinct {
        left: col,
        right: param,
        negated: true,
      },
      bool_ty,
    )?;

    let rand_node = plan.push_expr(
      ExprNode::FuncCall {
        id: FuncId::Random,
        arg_li: 0..0,
      },
      ExprTy {
        sql_type: SqlType::Float8,
        nullable: false,
      },
    )?;
    let zero = plan.push_expr(
      ExprNode::Float8(0.0),
      ExprTy {
        sql_type: SqlType::Float8,
        nullable: false,
      },
    )?;
    let rand_ok = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Ge,
        left: rand_node,
        right: zero,
      },
      bool_ty,
    )?;

    let mut cur = if sys_at_top {
      eq_node
    } else {
      plan.push_expr(ExprNode::And(eq_node, rand_ok), bool_ty)?
    };
    let true_node = plan.push_expr(ExprNode::Bool(true), bool_ty)?;
    let false_node = plan.push_expr(ExprNode::Bool(false), bool_ty)?;
    let null_bool = plan.push_expr(
      ExprNode::Null,
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: true,
      },
    )?;

    for depth in 0..530_usize {
      cur = match depth % 4 {
        0 => plan.push_expr(ExprNode::And(true_node, cur), bool_ty)?,
        1 => plan.push_expr(ExprNode::Or(false_node, cur), bool_ty)?,
        2 => {
          let arg_start = plan.push_expr_arg(null_bool)?;
          let arg_end = plan.push_expr_arg(cur)?.saturating_add(1);
          plan.push_expr(ExprNode::Coalesce(arg_start..arg_end), bool_ty)?
        }
        _ => {
          let when_start = plan.push_expr_arg(false_node)?;
          let when_end = plan.push_expr_arg(false_node)?.saturating_add(1);
          plan.push_expr(
            ExprNode::Case {
              when_li: when_start..when_end,
              default: cur,
            },
            bool_ty,
          )?
        }
      };
    }

    if sys_at_top {
      cur = plan.push_expr(ExprNode::And(rand_ok, cur), bool_ty)?;
    }
    Ok((plan, cur))
  }

  let row = vec![
    OwnedDatum::Int8(10),
    OwnedDatum::Int8(20),
    OwnedDatum::Int8(30),
    OwnedDatum::Int8(40),
    OwnedDatum::Int8(42),
  ];
  let matching_slot = SlotValue {
    param_li: vec![OwnedDatum::Int8(42)],
    ..SlotValue::default()
  };
  let mismatch_slot = SlotValue {
    param_li: vec![OwnedDatum::Int8(99)],
    ..SlotValue::default()
  };

  for sys_at_top in [false, true] {
    let (plan, root) = build_deep_plan(sys_at_top)?;
    let plan_ref = PlanIr::as_ref(&plan);
    let mut scratch = EvalScratch::new(&plan_ref);
    assert_eq!(
      eval_expr_with(&plan_ref, root, &row, &matching_slot, &mut scratch)?,
      OwnedDatum::Bool(true)
    );
    assert_eq!(
      eval_expr_with(&plan_ref, root, &row, &mismatch_slot, &mut scratch)?,
      OwnedDatum::Bool(false)
    );
    assert_eq!(
      eval_expr(&plan_ref, root, &row, &matching_slot)?,
      OwnedDatum::Bool(true)
    );
    assert_eq!(
      eval_expr(&plan_ref, root, &row, &mismatch_slot)?,
      OwnedDatum::Bool(false)
    );
  }
  Ok(())
}
