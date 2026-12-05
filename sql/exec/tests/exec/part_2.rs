#[test]
fn pk_lookup_join_exec_handles_single_null_swap_and_residuals() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut meta = table_meta();
    meta.constraint_li = vec![ConstraintMeta {
      pg_oid: FIRST_USER_OID + 1,
      name: "pk_users".into(),
      kind: ConstraintKind::PrimaryKey,
      col_li: vec![ColId::new(1)],
      conenforced: true,
      conperiod: false,
      expr_raw: None,
    }];
    let store = TableStore::new(meta, ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for (id, name) in [(1_i64, "alice"), (2, "bob"), (3, "carol")] {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text(name.into())),
        ],
      )?;
    }
    txn.commit().await?;

    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let outer = values(
      vec![SqlType::Int8],
      vec![
        vec![OwnedDatum::Int8(2)],
        vec![OwnedDatum::Null],
        vec![OwnedDatum::Int8(999)],
        vec![OwnedDatum::Int8(1)],
      ],
    );
    let mut exec = PhysExec::PkLookupJoin(Box::new(PkLookupJoinExec::new(
      outer,
      store,
      txn,
      PkLookupJoinCfg {
        projection: vec![ColId::new(1), ColId::new(2)],
        pk_source_li: vec![PkKeySource::OuterCol(0)],
        inner_scan_residual: None,
        inner_right_residual: Some(Predicate::Ne(
          ScalarExpr::Col(0),
          ScalarExpr::Const(OwnedDatum::Int8(2)),
        )),
        join_residual: None,
        swap_output: true,
        out_ty: vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      },
    )));
    assert_eq!(exec.name(), "PkLookupJoin");
    let rows = collect(&mut exec).await?;
    assert_eq!(
      rows,
      vec![vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Text("alice".into()),
        OwnedDatum::Int8(1),
      ]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_scan_two_phase_late_materialization_and_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for (id, name) in [(1_i64, "keep_a"), (2, "drop"), (3, "keep_b"), (4, "keep_c")] {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text(name.into())),
        ],
      )?;
    }
    txn.commit().await?;

    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let scan = TableScanExec::new(
      store,
      txn,
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
    )
    .with_filter_slot_li(vec![0])
    .with_residual(Predicate::Ge(
      ScalarExpr::Col(0),
      ScalarExpr::Const(OwnedDatum::Int8(3)),
    ))
    .with_limit(1);
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Table(scan)));
    let rows = collect(&mut exec).await?;
    assert_eq!(
      rows,
      vec![vec![OwnedDatum::Int8(3), OwnedDatum::Text("keep_b".into())]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn hash_agg_single_key_int_text_composite_and_distinct_set() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // 1. Single-key Text GROUP BY (with NULL group key) + DistinctSet (Int + Text + NULL ArrayAgg).
    let text_rows = vec![
      vec![OwnedDatum::Text("g1".into()), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Text("g1".into()), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Text("g1".into()), OwnedDatum::Null],
      vec![OwnedDatum::Text("g1".into()), OwnedDatum::Null],
      vec![OwnedDatum::Null, OwnedDatum::Int8(5)],
    ];
    let mut distinct_cnt = AggSpec::new(AggFunc::Count, Some(ScalarExpr::Col(1)));
    distinct_cnt.distinct = true;
    let mut distinct_arr = AggSpec::new(AggFunc::ArrayAgg, Some(ScalarExpr::Col(1)));
    distinct_arr.distinct = true;
    let mut text_agg = PhysExec::Aggregate(AggregateExec::new(
      values(vec![SqlType::Text, SqlType::Int8], text_rows),
      vec![0],
      Vec::new(),
      vec![
        AggSpec::count_star(),
        distinct_cnt,
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1))),
        distinct_arr,
      ],
      vec![
        SqlType::Text,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Text,
      ],
    ));
    let out = collect(&mut text_agg).await?;
    assert_eq!(out.len(), 2);
    let g1 = out
      .iter()
      .find(|r| r[0] == OwnedDatum::Text("g1".into()))
      .expect("g1 group");
    assert_eq!(g1[1], OwnedDatum::Int8(4));
    assert_eq!(g1[2], OwnedDatum::Int8(1));
    assert_eq!(g1[3], OwnedDatum::Int8(20));
    assert_eq!(g1[4], OwnedDatum::Text("{10,NULL}".into()));

    // 2. Single-key Int GROUP BY + Composite GROUP BY.
    let int_rows = vec![
      vec![
        OwnedDatum::Int4(1),
        OwnedDatum::Text("x".into()),
        OwnedDatum::Int8(2),
      ],
      vec![
        OwnedDatum::Int4(1),
        OwnedDatum::Text("x".into()),
        OwnedDatum::Int8(3),
      ],
      vec![
        OwnedDatum::Null,
        OwnedDatum::Text("y".into()),
        OwnedDatum::Int8(7),
      ],
    ];
    let mut dist_txt = AggSpec::new(AggFunc::Count, Some(ScalarExpr::Col(1)));
    dist_txt.distinct = true;
    let mut int_agg = PhysExec::Aggregate(AggregateExec::new(
      values(
        vec![SqlType::Int4, SqlType::Text, SqlType::Int8],
        int_rows.clone(),
      ),
      vec![0],
      Vec::new(),
      vec![
        dist_txt,
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(2))),
      ],
      vec![SqlType::Int4, SqlType::Int8, SqlType::Int8],
    ));
    let int_out = collect(&mut int_agg).await?;
    assert_eq!(int_out.len(), 2);
    let k1 = int_out
      .iter()
      .find(|r| r[0] == OwnedDatum::Int4(1))
      .expect("k1");
    assert_eq!(k1[1], OwnedDatum::Int8(1));
    assert_eq!(k1[2], OwnedDatum::Int8(5));

    let mut comp_agg = PhysExec::Aggregate(AggregateExec::new(
      values(vec![SqlType::Int4, SqlType::Text, SqlType::Int8], int_rows),
      vec![0, 1],
      Vec::new(),
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(2)))],
      vec![SqlType::Int4, SqlType::Text, SqlType::Int8],
    ));
    let comp_out = collect(&mut comp_agg).await?;
    assert_eq!(comp_out.len(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
