#[test]
fn index_lookup_streams_index_pages_and_applies_residual() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let index = IndexMeta::new(
      IndexId::new(1),
      "idx_name",
      FIRST_USER_OID + 1,
      vec![ColId::new(2)],
    );
    let mut meta = table_meta();
    meta.index_li = vec![index.clone()];
    let store = TableStore::new(meta, ColId::new(1))?;
    for (id, name) in [(1, "delta"), (2, "alpha"), (3, "charlie"), (4, "bravo")] {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text(name.into())),
        ],
      )?;
    }
    let txn = Rc::new(Mutex::new(txn));
    let exec = IndexLookUpExec::from_index(
      store,
      txn,
      index,
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
    )?
    .with_residual(Predicate::Ne(
      ScalarExpr::Col(1),
      ScalarExpr::Const(OwnedDatum::Text("charlie".into())),
    ))
    .with_batch_size(2)
    .with_index_page(1, 2);
    let mut exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(exec)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![
        vec![OwnedDatum::Int8(2), OwnedDatum::Text("alpha".into())],
        vec![OwnedDatum::Int8(4), OwnedDatum::Text("bravo".into())],
        vec![OwnedDatum::Int8(1), OwnedDatum::Text("delta".into())],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_sample_regions_reads_one_row_per_region() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    for id in 1..=3 {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text("row".into())),
        ],
      )?;
    }
    let split_two = codec.pack_key(&store.row_key(&Handle::Int(2)));
    let split_three = codec.pack_key(&store.row_key(&Handle::Int(3)));
    cluster.split_region(&split_two);
    cluster.split_region(&split_three);
    let mut cache = LocalRegionCache::default();
    cluster.fill_cache(&mut cache);
    let txn = Rc::new(Mutex::new(txn));
    let exec = TableSampleExec::new(
      store,
      txn,
      SampleMethod::Regions,
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
    )
    .with_region_cache(&cache, &codec)?;
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Sample(exec)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 3);
    assert_eq!(
      row_li[0],
      vec![OwnedDatum::Int8(1), OwnedDatum::Text("row".into())]
    );
    assert_eq!(
      row_li[1],
      vec![OwnedDatum::Int8(2), OwnedDatum::Text("row".into())]
    );
    assert_eq!(
      row_li[2],
      vec![OwnedDatum::Int8(3), OwnedDatum::Text("row".into())]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn portal_limit_is_root_only_above_project_and_filter() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Int8],
      (0..6).map(|value| int(&[value])).collect(),
    );
    let project = Box::new(PhysExec::Project(ProjectExec::new(
      input,
      vec![ScalarExpr::Col(0)],
      vec![SqlType::Int8],
    )));
    let filter = Box::new(PhysExec::Filter(FilterExec::new(
      project,
      Predicate::Ge(ScalarExpr::Col(0), ScalarExpr::Const(OwnedDatum::Int8(0))),
      vec![SqlType::Int8],
    )));
    let mut exec = PhysExec::Limit(LimitExec::new(filter, vec![SqlType::Int8], 6, 0));
    let mut context = ctx().with_max_row(Some(2));
    let mut row_li = Vec::new();
    while let Some(chunk) = exec.pull_portal(&mut context).await? {
      row_li.extend(chunk.into_row_li());
      if context.suspended {
        context.resume(Some(2));
      }
    }
    assert_eq!(row_li.len(), 6);
    assert_eq!(row_li[0], int(&[0]));
    assert_eq!(row_li[5], int(&[5]));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
