#[test]
fn enum_dispatch_pipeline_filter_limit_and_portal() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = value_exec(
      vec![SqlType::Int8],
      (0..5).map(|value| int(&[value])).collect(),
    );
    let filtered = Box::new(PhysExec::Filter(FilterExec::new(
      input,
      Predicate::Ge(ScalarExpr::Col(0), ScalarExpr::Const(OwnedDatum::Int8(1))),
      vec![SqlType::Int8],
    )));
    let mut limited = PhysExec::Limit(LimitExec::new(filtered, vec![SqlType::Int8], 2, 1));
    assert_eq!(limited.name(), "Limit");
    assert_eq!(limited.schema(), &[SqlType::Int8]);
    let row_li = collect(&mut limited).await?;
    assert_eq!(row_li, vec![int(&[2]), int(&[3])]);

    let mut portal = PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      (0..5).map(|v| int(&[v])).collect(),
    ));
    let mut context = ctx().with_max_row(Some(1));
    let first = portal
      .pull_portal(&mut context)
      .await?
      .ok_or("missing portal batch")?;
    assert_eq!(first.row_len(), 1);
    assert!(context.suspended);
    assert_eq!(first.owned(0, 0), Some(OwnedDatum::Int8(0)));
    let exhausted = portal.pull_portal(&mut context).await?;
    assert!(exhausted.is_none());
    context.resume(Some(10));
    let second = portal
      .pull_portal(&mut context)
      .await?
      .ok_or("missing resumed batch")?;
    assert_eq!(second.owned(0, 0), Some(OwnedDatum::Int8(1)));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn limit_ties_rows(
  limit: usize,
  offset: usize,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let row_li: Vec<DataRow> = (0..2_500_i64)
    .map(|idx| vec![OwnedDatum::Int8(if idx < 1_300 { 0 } else { 1 })])
    .collect();
  let sorted = SortedExec::new(
    value_exec(vec![SqlType::Int8], row_li),
    vec![SqlType::Int8],
    vec![SortKeySpec::asc(0)],
  )
  .with_work_mem(1)
  .with_spill(hio_spill(64 * 1024));
  let limit_exec = LimitExec::new(
    Box::new(PhysExec::Sort(Box::new(sorted))),
    vec![SqlType::Int8],
    limit,
    offset,
  )
  .with_ties(vec![SortKeySpec::asc(0)]);
  let rt = MockRuntime::new()?;
  Ok(rt.block_on(collect(&mut PhysExec::Limit(limit_exec)))?)
}

#[test]
fn limit_with_ties_keeps_peers_across_spilled_chunks_and_offset() -> TestResult {
  let rows = limit_ties_rows(1_000, 0)?;
  assert_eq!(rows.len(), 1_300);
  assert!(rows.iter().all(|row| row[0] == OwnedDatum::Int8(0)));

  let rows = limit_ties_rows(1_000, 100)?;
  assert_eq!(rows.len(), 1_200);
  assert!(rows.iter().all(|row| row[0] == OwnedDatum::Int8(0)));

  let rows = limit_ties_rows(0, 0)?;
  assert!(rows.is_empty());
  Ok(())
}

#[test]
fn abort_token_and_failed_txn_state_map_to_sqlstate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let source = AbortSource::new();
    source.abort();
    let mut context = ctx().with_abort(source.token());
    let mut exec = PhysExec::Values(ValuesExec::new(vec![SqlType::Int8], vec![int(&[1])]));
    let error = exec.next_chunk(&mut context).await.expect_err("canceled");
    assert_eq!(error.sqlstate(), "57014");

    let past = Instant::now() - Duration::from_millis(1);
    let mut context = ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::new(Some(past), None, None));
    let mut exec = PhysExec::Values(ValuesExec::new(vec![SqlType::Int8], vec![int(&[1])]));
    let error = exec.next_chunk(&mut context).await.expect_err("timeout");
    assert_eq!(error.sqlstate(), "57014");

    let error = Error::ensure_active(TxnStateTag::Failed).expect_err("failed");
    assert_eq!(error.sqlstate(), "25P02");
    let error = Error::from_state_char('E').expect_err("failed");
    assert_eq!(error.sqlstate(), "25P02");
    assert!(Error::from_state_char('T').is_ok());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn point_get_reads_rows_and_applies_residual_selection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    store.insert(
      &mut txn,
      &Handle::Int(1),
      &[
        (ColId::new(1), OwnedDatum::Int8(1)),
        (ColId::new(2), OwnedDatum::Text("alpha".into())),
      ],
    )?;
    store.insert(
      &mut txn,
      &Handle::Int(2),
      &[
        (ColId::new(1), OwnedDatum::Int8(2)),
        (ColId::new(2), OwnedDatum::Text("beta".into())),
      ],
    )?;
    let txn = Rc::new(Mutex::new(txn));
    let exec = PointGetExec::new(
      store,
      Rc::clone(&txn),
      vec![Handle::Int(1), Handle::Int(2)],
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
    )
    .with_residual(Predicate::eq_col(1, OwnedDatum::Text("alpha".into())))
    .with_lock(LockStrength::Update, LockWait::Block);
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Point(exec)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0][0], OwnedDatum::Int8(1));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn tikv_dag_pull_returns_seeded_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    cluster.seed_table(
      1024,
      vec![
        CoprRow::new(
          Vec::new(),
          vec![CoprValue::Int(1), CoprValue::Text("a".into())],
        ),
        CoprRow::new(
          Vec::new(),
          vec![CoprValue::Int(2), CoprValue::Text("b".into())],
        ),
      ],
    );
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let plan = DagPlan::table_scan(1024, Vec::new());
    let exec = TiKvDagExec::new(
      client,
      plan,
      Vec::new(),
      Vec::new(),
      cluster.tso_one(),
      vec![SqlType::Int8, SqlType::Text],
    );
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Dag(exec)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 2);
    assert_eq!(row_li[1][1], OwnedDatum::Text("b".into()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn datum_encode(value: i64, out: &mut Vec<u8>) -> Result<(), Box<dyn error::Error>> {
  anydb_tuple::encode_key(&KeyDatum::Int(value), out)?;
  Ok(())
}

#[test]
fn tikv_scan_decodes_stage_one_extended_types() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    cluster.seed_table(
      1024,
      vec![CoprRow::new(
        Vec::new(),
        vec![
          CoprValue::Int(2024),
          CoprValue::Uint(7),
          CoprValue::Int(7),
          CoprValue::Uint(7),
          CoprValue::Int(7),
          CoprValue::Float(1.5),
          CoprValue::Float(2.5),
          CoprValue::Bytea(vec![1, 2].into()),
          CoprValue::Text("x".into()),
          CoprValue::Int(7),
        ],
      )],
    );
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let out_ty = vec![
      SqlType::Year,
      SqlType::Oid,
      SqlType::Set64,
      SqlType::Xid,
      SqlType::Cid,
      SqlType::BinaryFloat,
      SqlType::BinaryDouble,
      SqlType::Raw,
      SqlType::Blob,
      SqlType::Clob,
    ];
    let exec = TiKvDagExec::new(
      client,
      DagPlan::table_scan(1024, Vec::new()),
      Vec::new(),
      Vec::new(),
      cluster.tso_one(),
      out_ty,
    );
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Dag(exec)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![vec![
        OwnedDatum::Int2(2024),
        OwnedDatum::Oid(7),
        OwnedDatum::Uint8(7),
        OwnedDatum::Uint4(7),
        OwnedDatum::Uint4(7),
        OwnedDatum::Float4(1.5),
        OwnedDatum::Float8(2.5),
        OwnedDatum::Bytea(vec![1, 2].into()),
        OwnedDatum::Bytea(b"x".to_vec().into()),
        OwnedDatum::Text("7".into()),
      ]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn select_response_decodes_default_and_chunk_rows() -> TestResult {
  let field_li = vec![
    anydb_kv::field_type(SqlType::Int8),
    anydb_kv::field_type(SqlType::Int8),
  ];
  let out_ty = vec![SqlType::Int8, SqlType::Int8];

  let mut default_row = Vec::new();
  datum_encode(7, &mut default_row)?;
  datum_encode(8, &mut default_row)?;
  let response = tipb::SelectResponse {
    encode_type: tipb::EncodeType::TypeDefault as i32,
    chunk_li: vec![tipb::Chunk {
      row_data: default_row,
      row_meta_li: Vec::new(),
    }],
    ..Default::default()
  };
  let row_li = anydb_exec::decode_response(&response.encode_to_vec(), &field_li, &out_ty)?;
  assert_eq!(row_li, vec![int(&[7, 8])]);

  let mut chunk_row = Vec::new();
  for value in [11_i64, 12] {
    chunk_row.extend_from_slice(&1_u32.to_le_bytes());
    chunk_row.extend_from_slice(&0_u32.to_le_bytes());
    chunk_row.extend_from_slice(&value.to_le_bytes());
  }
  let response = tipb::SelectResponse {
    encode_type: tipb::EncodeType::TypeChunk as i32,
    chunk_li: vec![tipb::Chunk {
      row_data: chunk_row,
      row_meta_li: Vec::new(),
    }],
    ..Default::default()
  };
  let row_li = anydb_exec::decode_response(&response.encode_to_vec(), &field_li, &out_ty)?;
  assert_eq!(row_li, vec![int(&[11, 12])]);
  Ok(())
}

// Keep per-row values compact. Result must reuse the error's storage.
const _: () = {
  use core::mem::size_of;

  assert!(size_of::<ScalarExpr>() <= 40);
  assert!(size_of::<Error>() == 24);
  assert!(size_of::<anydb_exec::Result<()>>() == size_of::<Error>());
  assert!(size_of::<PhysExec<MockTiKvClient>>() <= 256);
};

#[test]
fn pull_future_stays_within_the_frame_budget() {
  use core::mem::size_of_val;

  let rt = MockRuntime::new().expect("runtime");
  rt.block_on(async {
    let mut exec = PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![int(&[1])],
    ));
    let mut context = ctx();
    let future = exec.next_chunk(&mut context);
    let future_byte = size_of_val(&future);
    assert!(
      future_byte <= 16 * 1024,
      "next_chunk future is {future_byte} bytes"
    );
    drop(future);
  });
}
