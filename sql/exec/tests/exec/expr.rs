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
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })?;
  Ok(())
}

#[test]
fn dag_default_backfill_and_decimal_conversion() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let field_li = vec![anydb_kv::field_type(SqlType::Int8)];
    let out_ty = vec![SqlType::Int8, SqlType::Text];
    let mut raw = Vec::new();
    datum_encode(7, &mut raw)?;
    let response = tipb::SelectResponse {
      encode_type: tipb::EncodeType::TypeDefault as i32,
      chunk_li: vec![tipb::Chunk {
        row_data: raw,
        row_meta_li: Vec::new(),
      }],
      ..Default::default()
    };
    let row_li = decode_response_with_default(
      &response.encode_to_vec(),
      &field_li,
      &out_ty,
      &[None, Some(OwnedDatum::Text("default".into()))],
    )?;
    assert_eq!(
      row_li,
      vec![vec![
        OwnedDatum::Int8(7),
        OwnedDatum::Text("default".into())
      ]]
    );

    let field_li = vec![anydb_kv::field_type(SqlType::Numeric)];
    let mut raw = Vec::new();
    anydb_tuple::encode_key(&KeyDatum::Decimal(&[2, 1, 0x81, 0x05]), &mut raw)?;
    let response = tipb::SelectResponse {
      encode_type: tipb::EncodeType::TypeDefault as i32,
      chunk_li: vec![tipb::Chunk {
        row_data: raw,
        row_meta_li: Vec::new(),
      }],
      ..Default::default()
    };
    let row_li = decode_response(&response.encode_to_vec(), &field_li, &[SqlType::Numeric])?;
    let OwnedDatum::Numeric(value) = &row_li[0][0] else {
      return Err("expected numeric".into());
    };
    assert_eq!(value.to_string(), "1.5");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn hash_join_anti_null_aware_ignores_null_probe_with_nonempty_build() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })?;
  Ok(())
}

#[test]
fn hash_join_matches_cross_width_integer_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })?;
  Ok(())
}

fn decode_decimal_text(raw: &[u8]) -> Result<String, Box<dyn error::Error>> {
  let field_li = vec![anydb_kv::field_type(SqlType::Numeric)];
  let mut data = Vec::new();
  anydb_tuple::encode_key(&KeyDatum::Decimal(raw), &mut data)?;
  let response = tipb::SelectResponse {
    encode_type: tipb::EncodeType::TypeDefault as i32,
    chunk_li: vec![tipb::Chunk {
      row_data: data,
      row_meta_li: Vec::new(),
    }],
    ..Default::default()
  };
  let row_li = decode_response(&response.encode_to_vec(), &field_li, &[SqlType::Numeric])?;
  let OwnedDatum::Numeric(value) = &row_li[0][0] else {
    return Err("expected numeric".into());
  };
  Ok(value.to_string())
}

#[test]
fn negative_my_decimal_decodes_exactly() -> TestResult {
  assert_eq!(decode_decimal_text(&[1, 0, 0x7E])?, "-1");
  assert_eq!(decode_decimal_text(&[2, 1, 0x7E, 0xFA])?, "-1.5");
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
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })?;
  Ok(())
}

#[test]
fn scratch_owner_identity_rebuilds_across_plan_allocation() -> TestResult {
  use anydb_exec::{EvalScratch, SlotValue, eval_expr_with};
  use anydb_expr::{ExprId, ExprNode};
  use anydb_plan::{BoundValue, ExprTy, PlanIr, Slot};
  use std::cell::RefCell;

  fn literal_plan(text: &str) -> PlanIr {
    let mut plan = PlanIr::new();
    plan.slot_li.push(Slot::Literal(BoundValue::Text(text.to_owned())));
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
  rt.block_on(async {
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

    let input = value_exec(
      vec![SqlType::Int8],
      vec![int(&[1]), int(&[1]), int(&[2])],
    );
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

    let input = value_exec(
      vec![SqlType::Int8],
      vec![int(&[1]), int(&[2]), int(&[3])],
    );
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
  })?;
  Ok(())
}
