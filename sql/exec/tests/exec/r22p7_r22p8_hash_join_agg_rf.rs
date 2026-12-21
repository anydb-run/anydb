fn count_sig(expr: &Expr, target: ScalarFuncSig) -> usize {
  let self_cnt = usize::from(expr.tp == ExprType::ScalarFunc as i32 && expr.sig == target as i32);
  expr
    .child_li
    .iter()
    .map(|child| count_sig(child, target))
    .fold(self_cnt, usize::saturating_add)
}

fn collect_column_slot(expr: &Expr, out: &mut Vec<i64>) {
  if expr.tp == ExprType::ColumnRef as i32
    && let Ok(slot) = decode_i64(&expr.val)
  {
    out.push(slot);
  }
  for child in &expr.child_li {
    collect_column_slot(child, out);
  }
}

/// Builds a DAG scan feeding `Aggregate(group, SUM(input col 0))`.
fn probe_agg_dag(
  client: RecordingKvClient,
  start_ts: u64,
  scan_plan: DagPlan,
  group_col_li: Vec<usize>,
  grouping_set_li: Vec<Vec<usize>>,
) -> Box<PhysExec<RecordingKvClient>> {
  let scan = PhysExec::Scan(Box::new(ScanExec::Dag(TiKvDagExec::new(
    client,
    scan_plan,
    Vec::new(),
    Vec::new(),
    start_ts,
    vec![SqlType::Int8, SqlType::Int8],
  ))));
  Box::new(PhysExec::Aggregate(Box::new(AggregateExec::new(
    Box::new(scan),
    group_col_li,
    grouping_set_li,
    vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(0)))],
    vec![SqlType::Int8, SqlType::Int8],
  ))))
}

#[test]
fn r25p5b_right_join_200_keys_inset_passes_through_aggregate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let rows: Vec<CoprRow> = (1..=300_i64)
      .map(|key| CoprRow::new(Vec::new(), vec![CoprValue::Int(10), CoprValue::Int(key)]))
      .collect();
    cluster.seed_table(1033, rows);
    let client = RecordingKvClient::new(MockTiKvClient::new(cluster.clone(), codec));
    let dag_li = Rc::clone(&client.dag_li);
    let plan = DagPlan::table_scan(
      1033,
      vec![col_info(1, SqlType::Int8), col_info(2, SqlType::Int8)],
    );
    // Group by the second input column so the injected predicate must map
    // `group_col_li[0] == 1` into scan slot 1.
    let probe = probe_agg_dag(client, cluster.tso_one(), plan, vec![1], Vec::new());
    let build_rows: Vec<DataRow> = (1..=200_i64).map(|key| int(&[key])).collect();
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      rec_values(vec![SqlType::Int8], build_rows),
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Right,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    )));
    let mut rows = collect_rec(&mut join).await?;
    rows.sort_by_key(|row| match row.first() {
      Some(OwnedDatum::Int8(val)) => *val,
      _ => i64::MIN,
    });
    assert_eq!(rows.len(), 200);
    for (index, row) in rows.iter().enumerate() {
      let key = 1 + index as i64;
      assert_eq!(row[0], OwnedDatum::Int8(key));
      assert_eq!(row[1], OwnedDatum::Int8(10));
      assert_eq!(row[2], OwnedDatum::Int8(key));
    }
    let sent = dag_li.borrow();
    assert_eq!(sent.len(), 1);
    let cond_li =
      find_selection_cond_li(&sent[0].root).expect("Selection injected below Aggregate");
    assert_eq!(cond_li.len(), 1);
    assert!(has_sig(&cond_li[0], ScalarFuncSig::LogicalOr));
    assert!(!has_sig(&cond_li[0], ScalarFuncSig::Geint));
    assert_eq!(count_sig(&cond_li[0], ScalarFuncSig::Eqint), 200);
    let mut slots = Vec::new();
    collect_column_slot(&cond_li[0], &mut slots);
    assert_eq!(slots.len(), 200);
    assert!(
      slots.iter().all(|&slot| slot == 1),
      "group key must map to input col 1"
    );
    let wire_byte: usize = cond_li.iter().map(Expr::encoded_len).sum();
    assert!(wire_byte <= 16 * 1024, "wire_byte={wire_byte}");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r25p5b_non_group_col_and_partial_grouping_set_do_not_push() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let rows: Vec<CoprRow> = (1..=300_i64)
      .map(|key| CoprRow::new(Vec::new(), vec![CoprValue::Int(key), CoprValue::Int(key)]))
      .collect();
    cluster.seed_table(1034, rows);
    let inner = MockTiKvClient::new(cluster.clone(), codec);
    let plan = DagPlan::table_scan(
      1034,
      vec![col_info(1, SqlType::Int8), col_info(2, SqlType::Int8)],
    );

    // Join key is `SUM(col1)`, the aggregate output column after the group key.
    let client = RecordingKvClient::new(inner.clone());
    let dag_li = Rc::clone(&client.dag_li);
    let probe = probe_agg_dag(client, cluster.tso_one(), plan.clone(), vec![0], Vec::new());
    let build_rows: Vec<DataRow> = (1..=200_i64).map(|key| int(&[key])).collect();
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      rec_values(vec![SqlType::Int8], build_rows.clone()),
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(1)],
      JoinKind::Right,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    )));
    let out = collect_rec(&mut join).await?;
    assert_eq!(out.len(), 200);
    assert!(
      find_selection_cond_li(&dag_li.borrow()[0].root).is_none(),
      "aggregate value column must not receive a pushed group-key filter"
    );

    // A partial grouping set may NULL-pad group keys, so no predicate crosses.
    let client = RecordingKvClient::new(inner.clone());
    let dag_li = Rc::clone(&client.dag_li);
    let probe = probe_agg_dag(
      client,
      cluster.tso_one(),
      plan.clone(),
      vec![1],
      vec![vec![]],
    );
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      rec_values(vec![SqlType::Int8], build_rows.clone()),
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Right,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    )));
    let _ = collect_rec(&mut join).await?;
    assert!(
      find_selection_cond_li(&dag_li.borrow()[0].root).is_none(),
      "partial grouping set must block RF pushdown"
    );

    // Multiple grouping sets also block pushdown.
    let client = RecordingKvClient::new(inner);
    let dag_li = Rc::clone(&client.dag_li);
    let probe = probe_agg_dag(
      client,
      cluster.tso_one(),
      plan,
      vec![0],
      vec![vec![0], vec![0]],
    );
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      rec_values(vec![SqlType::Int8], build_rows),
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Right,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    )));
    let out = collect_rec(&mut join).await?;
    assert_eq!(
      out.len(),
      400,
      "two grouping sets emit each matched group twice"
    );
    assert!(
      find_selection_cond_li(&dag_li.borrow()[0].root).is_none(),
      "multi-grouping-set aggregate must not receive pushed filters"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r25p5b_null_build_keys_right_join_filter_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let rows: Vec<CoprRow> = (1..=10_i64)
      .map(|key| CoprRow::new(Vec::new(), vec![CoprValue::Int(10), CoprValue::Int(key)]))
      .collect();
    cluster.seed_table(1035, rows);
    let inner = MockTiKvClient::new(cluster.clone(), codec);
    let plan = DagPlan::table_scan(
      1035,
      vec![col_info(1, SqlType::Int8), col_info(2, SqlType::Int8)],
    );

    // All-NULL build keys inject AlwaysFalse into the probe, while RIGHT
    // still emits the preserved unmatched build row.
    let client = RecordingKvClient::new(inner.clone());
    let dag_li = Rc::clone(&client.dag_li);
    let probe = probe_agg_dag(client, cluster.tso_one(), plan.clone(), vec![1], Vec::new());
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      rec_values(vec![SqlType::Int8], vec![vec![OwnedDatum::Null]]),
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Right,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    )));
    let out = collect_rec(&mut join).await?;
    assert_eq!(
      out,
      vec![vec![OwnedDatum::Null, OwnedDatum::Null, OwnedDatum::Null]]
    );
    let sent = dag_li.borrow().clone();
    let cond_li = find_selection_cond_li(&sent[0].root).expect("AlwaysFalse selection");
    assert_eq!(cond_li.len(), 1);
    assert!(has_sig(&cond_li[0], ScalarFuncSig::Eqint));
    assert!(!has_sig(&cond_li[0], ScalarFuncSig::LogicalOr));

    // A NULL build row mixed with non-NULL keys still emits the exact filter
    // for the non-NULL key and preserves the unmatched NULL build row.
    let client = RecordingKvClient::new(inner);
    let dag_li = Rc::clone(&client.dag_li);
    let probe = probe_agg_dag(client, cluster.tso_one(), plan, vec![1], Vec::new());
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      rec_values(
        vec![SqlType::Int8],
        vec![vec![OwnedDatum::Null], int(&[5])],
      ),
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Right,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    )));
    let mut out = collect_rec(&mut join).await?;
    sort_rows(&mut out);
    assert_eq!(out.len(), 2);
    assert!(out.contains(&vec![
      OwnedDatum::Int8(5),
      OwnedDatum::Int8(10),
      OwnedDatum::Int8(5)
    ]));
    assert!(out.contains(&vec![
      OwnedDatum::Null,
      OwnedDatum::Null,
      OwnedDatum::Null
    ]));
    assert!(
      find_selection_cond_li(&dag_li.borrow()[0].root).is_some(),
      "non-NULL build key must still produce a probe filter"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
