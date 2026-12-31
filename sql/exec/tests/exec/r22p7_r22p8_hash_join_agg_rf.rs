/// Builds a local `TableScanExec` feeding `Aggregate(group, SUM(input col 0))`.
async fn probe_agg_scan(
  client: RecordingKvStore,
  store: TableStore,
  group_col_li: Vec<usize>,
  grouping_set_li: Vec<Vec<usize>>,
) -> Result<Box<PhysExec<RecordingKvStore>>, Error> {
  let scan = probe_scan(
    client,
    store,
    vec![ColId::new(1), ColId::new(2)],
    vec![SqlType::Int8, SqlType::Int8],
  )
  .await?;
  Ok(Box::new(PhysExec::Aggregate(Box::new(AggregateExec::new(
    scan,
    group_col_li,
    grouping_set_li,
    vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(0)))],
    vec![SqlType::Int8, SqlType::Int8],
  )))))
}

#[test]
fn r25p5b_right_join_200_keys_inset_passes_through_aggregate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = rf_meta(
      4105,
      vec![
        ColumnMeta::new(ColId::new(1), "v", SqlType::Int8),
        ColumnMeta::new(ColId::new(2), "k", SqlType::Int8),
      ],
    );
    let store = seed_two_col(
      &cluster,
      meta,
      (1..=300_i64).map(|key| (key, OwnedDatum::Int8(10), OwnedDatum::Int8(key))),
    )
    .await?;
    let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
    let probe = probe_agg_scan(client, store, vec![1], Vec::new()).await?;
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
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r25p5b_non_group_col_and_partial_grouping_set_do_not_corrupt_aggregate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = rf_meta(
      4106,
      vec![
        ColumnMeta::new(ColId::new(1), "v", SqlType::Int8),
        ColumnMeta::new(ColId::new(2), "k", SqlType::Int8),
      ],
    );
    let store = seed_two_col(
      &cluster,
      meta,
      (1..=300_i64).map(|key| (key, OwnedDatum::Int8(key), OwnedDatum::Int8(key))),
    )
    .await?;

    // Join key is `SUM(col0)`, the aggregate output column after the group key.
    let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
    let probe = probe_agg_scan(client, clone_store(&store)?, vec![0], Vec::new()).await?;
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

    // A partial grouping set may NULL-pad group keys.
    let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
    let probe = probe_agg_scan(client, clone_store(&store)?, vec![1], vec![vec![]]).await?;
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      rec_values(vec![SqlType::Int8], build_rows.clone()),
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Right,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
    )));
    let _ = collect_rec(&mut join).await?;

    // Multiple grouping sets emit each matched group twice.
    let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
    let probe = probe_agg_scan(client, store, vec![0], vec![vec![0], vec![0]]).await?;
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
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r25p5b_null_build_keys_right_join_filter_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = rf_meta(
      4107,
      vec![
        ColumnMeta::new(ColId::new(1), "v", SqlType::Int8),
        ColumnMeta::new(ColId::new(2), "k", SqlType::Int8),
      ],
    );
    let store = seed_two_col(
      &cluster,
      meta,
      (1..=10_i64).map(|key| (key, OwnedDatum::Int8(10), OwnedDatum::Int8(key))),
    )
    .await?;

    // All-NULL build keys emit AlwaysFalse into the probe scan while RIGHT
    // still emits the preserved unmatched build row.
    let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
    let scan_cnt = Rc::clone(&client.scan_cnt);
    let probe = probe_agg_scan(client, clone_store(&store)?, vec![1], Vec::new()).await?;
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
    assert_eq!(
      *scan_cnt.borrow(),
      0,
      "AlwaysFalse must skip probe KV scans"
    );

    // A NULL build row mixed with non-NULL keys still preserves both matched
    // key rows and the unmatched NULL build row.
    let client = RecordingKvStore::new(cluster.scoped_by_name("anydb")?);
    let probe = probe_agg_scan(client, store, vec![1], Vec::new()).await?;
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      rec_values(vec![SqlType::Int8], vec![vec![OwnedDatum::Null], int(&[5])]),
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
    assert!(out.contains(&vec![OwnedDatum::Null, OwnedDatum::Null, OwnedDatum::Null]));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
