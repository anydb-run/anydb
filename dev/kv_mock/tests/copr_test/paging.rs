use super::*;

#[test]
fn copr_stream_fetch_page_on_demand_and_stop_early() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let row_li = (0..5)
      .map(|index| {
        CoprRow::new(
          format!("k{index}").into_bytes(),
          vec![CoprValue::Int(index)],
        )
      })
      .collect();
    cluster.seed_table(4096, row_li);
    let copr = CoprClient::new(client);
    let plan = DagPlan::table_scan(4096, Vec::new());
    let opt = CoprOpt {
      paging_size: 2,
      ..CoprOpt::new()
    };

    let mut stream = copr.open_stream(run(&plan, opt));
    let mut value_li = Vec::new();
    let mut page_cnt = 0;
    while let Some(page) = stream
      .next_page(TimeoutBudget::empty(), Instant::now())
      .await?
    {
      assert!(page.row_cnt() != 0, "a paged stream must make progress");
      if page.next_range.is_some() {
        assert_eq!(page.row_cnt(), 2);
      }
      value_li.extend(
        page
          .row_li_iter()
          .filter_map(|row| row.col_li.first().and_then(CoprValue::as_i64)),
      );
      page_cnt += 1;
    }
    assert_eq!(value_li, vec![0, 1, 2, 3, 4]);
    // The ramp doubles the page size after a continuation, so the first page
    // holds two rows and the second page drains the remaining three.
    assert_eq!(page_cnt, 2);
    assert_eq!(cluster.copr_call_li().len(), 2);

    // Pulling one page issues exactly one RPC, so an upstream LIMIT can stop
    // before the remaining pages are ever requested.
    let before = cluster.copr_call_li().len();
    let mut stream = copr.open_stream(run(&plan, opt));
    let page = stream
      .next_page(TimeoutBudget::empty(), Instant::now())
      .await?
      .ok_or(KvError::Coprocessor("missing first page"))?;
    assert_eq!(page.row_cnt(), 2);
    assert_eq!(cluster.copr_call_li().len() - before, 1);
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}

#[test]
fn paging_resumes_in_physical_key_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let row_cnt = 130;
    let row_li = (0..row_cnt)
      .map(|index| {
        CoprRow::new(
          format!("a{index}").into_bytes(),
          vec![CoprValue::Int(index as i64)],
        )
      })
      .collect();
    cluster.seed_table(4096, row_li);
    let copr = CoprClient::new(client);
    let plan = DagPlan::table_scan(4096, Vec::new());
    let opt = CoprOpt {
      paging_size: 64,
      ..CoprOpt::new()
    };
    let mut expected: Vec<Vec<u8>> = (0..row_cnt)
      .map(|index| format!("a{index}").into_bytes())
      .collect();
    expected.sort();
    // The lazy stream keeps caller-driven paging and resumes in physical key
    // order after every page boundary.
    let before = cluster.copr_call_li().len();
    let mut stream = copr.open_stream(run(&plan, opt));
    let mut page_handle_li = Vec::new();
    while let Some(page) = stream
      .next_page(TimeoutBudget::empty(), Instant::now())
      .await?
    {
      page_handle_li.extend(page.row_li_iter().map(|row| row.handle.to_vec()));
    }
    assert_eq!(page_handle_li, expected);
    assert!(cluster.copr_call_li().len() - before > 1);
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}

#[test]
fn field_type_maps_stage_one_extended_type() {
  let shape = |kind| {
    let field = anydb_kv::field_type(kind);
    (field.tp, field.flag, field.collate)
  };
  let int = shape(SqlType::Int8);
  assert_eq!(shape(SqlType::Year), int);
  let uint = shape(SqlType::Uint8);
  for kind in [SqlType::Oid, SqlType::Set64, SqlType::Xid, SqlType::Cid] {
    assert_eq!(shape(kind), uint);
  }
  assert_eq!(shape(SqlType::BinaryFloat), shape(SqlType::Float4));
  assert_eq!(shape(SqlType::BinaryDouble), shape(SqlType::Float8));
  let blob = shape(SqlType::Bytea);
  for kind in [SqlType::Raw, SqlType::Blob] {
    assert_eq!(shape(kind), blob);
  }
  assert_eq!(shape(SqlType::Clob), shape(SqlType::Text));
}
