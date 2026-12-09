fn pk_bytes(value: &OwnedDatum, col_ty: SqlType) -> Vec<u8> {
  let mut buf = IndexKeyBuf::new();
  encode_pk_col_bytes(value, col_ty, &mut buf).expect("pk column is encodable");
  buf.into_vec()
}

fn key_bytes(datum: Datum<'_>) -> Vec<u8> {
  let mut buf = IndexKeyBuf::new();
  encode_key_col_into(datum, &mut buf).expect("key datum is encodable");
  buf.into_vec()
}

#[test]
fn encode_pk_col_bytes_widens_extended_types() {
  assert_eq!(
    pk_bytes(&OwnedDatum::Float4(1.5), SqlType::BinaryFloat),
    key_bytes(Datum::Float8(f64::from(1.5_f32)))
  );
  assert_eq!(
    pk_bytes(&OwnedDatum::Float8(2.5), SqlType::BinaryDouble),
    key_bytes(Datum::Float8(2.5))
  );
  assert_eq!(
    pk_bytes(&OwnedDatum::Uint8(7), SqlType::Set64),
    key_bytes(Datum::Uint8(7))
  );
  for kind in [SqlType::Xid, SqlType::Cid] {
    assert_eq!(
      pk_bytes(&OwnedDatum::Uint4(7), kind),
      key_bytes(Datum::Uint8(7))
    );
  }
}

/// Builds one default-encoded select response from binary cells.
fn blob_response(cell_li: &[Vec<u8>]) -> tipb::SelectResponse {
  let mut row = Vec::new();
  for cell in cell_li {
    anydb_tuple::encode_value(&KeyDatum::Bytea(cell.clone().into()), &mut row)
      .expect("binary cell is encodable");
  }
  tipb::SelectResponse {
    encode_type: tipb::EncodeType::TypeDefault as i32,
    chunk_li: vec![tipb::Chunk {
      row_data: row,
      row_meta_li: Vec::new(),
    }],
    ..Default::default()
  }
}

#[test]
fn select_response_decodes_blob_columns_by_target_type() -> TestResult {
  let uuid_text = "550e8400-e29b-41d4-a716-446655440000";
  let uuid_raw = [
    0x55_u8, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00,
    0x00,
  ];
  let jsonb_bin = JsonbDoc::from_json_str("{\"a\":1}").expect("jsonb");
  // `inet` travels as `TP_BLOB`; `SqlType::Inet` alone maps to a text field.
  let case_li = vec![
    (
      SqlType::Uuid,
      SqlType::Uuid,
      uuid_raw.to_vec(),
      OwnedDatum::Uuid(uuid_text.parse().expect("uuid")),
    ),
    (
      SqlType::Jsonb,
      SqlType::Jsonb,
      jsonb_bin.as_bytes().to_vec(),
      OwnedDatum::Jsonb(jsonb_bin.clone().into_bytes()),
    ),
    (
      SqlType::Jsonb,
      SqlType::Jsonb,
      b"{\"b\":[1,2]}".to_vec(),
      OwnedDatum::Jsonb(
        JsonbDoc::from_json_str("{\"b\":[1,2]}")
          .expect("jsonb")
          .into_bytes(),
      ),
    ),
    (
      SqlType::Json,
      SqlType::Json,
      b"{\"c\":true}".to_vec(),
      OwnedDatum::Text("{\"c\":true}".into()),
    ),
    (
      SqlType::Bytea,
      SqlType::Inet,
      b"192.168.0.0/16".to_vec(),
      OwnedDatum::Inet("192.168.0.0/16".parse().expect("inet")),
    ),
    (
      SqlType::Bytea,
      SqlType::Cidr,
      b"10.0.0.0/8".to_vec(),
      OwnedDatum::Inet("10.0.0.0/8".parse().expect("inet")),
    ),
    (
      SqlType::Bytea,
      SqlType::Bytea,
      vec![0, 1, 2],
      OwnedDatum::Bytea(vec![0, 1, 2].into()),
    ),
    (
      SqlType::Raw,
      SqlType::Raw,
      b"raw".to_vec(),
      OwnedDatum::Bytea(b"raw".to_vec().into()),
    ),
    (
      SqlType::Blob,
      SqlType::Blob,
      b"blob".to_vec(),
      OwnedDatum::Bytea(b"blob".to_vec().into()),
    ),
  ];
  let mut cell_li = Vec::with_capacity(case_li.len());
  let mut field_li = Vec::with_capacity(case_li.len());
  let mut ty_li = Vec::with_capacity(case_li.len());
  let mut expect_li = Vec::with_capacity(case_li.len());
  for (wire_ty, out_ty, cell, expect) in case_li {
    field_li.push(anydb_kv::field_type(wire_ty));
    ty_li.push(out_ty);
    cell_li.push(cell);
    expect_li.push(expect);
  }
  let row_li = decode_response(&blob_response(&cell_li).encode_to_vec(), &field_li, &ty_li)?;
  assert_eq!(row_li, vec![expect_li]);
  Ok(())
}

#[test]
fn select_response_keeps_undecodable_blob_payloads() -> TestResult {
  let case_li = vec![
    (
      SqlType::Uuid,
      SqlType::Uuid,
      vec![1, 2, 3],
      OwnedDatum::Bytea(vec![1, 2, 3].into()),
    ),
    (
      SqlType::Json,
      SqlType::Json,
      vec![0xff, 0xfe],
      OwnedDatum::Bytea(vec![0xff, 0xfe].into()),
    ),
    (
      SqlType::Bytea,
      SqlType::Inet,
      b"not-an-inet".to_vec(),
      OwnedDatum::Bytea(b"not-an-inet".to_vec().into()),
    ),
    (
      SqlType::Bytea,
      SqlType::Text,
      b"plain".to_vec(),
      OwnedDatum::Text("plain".into()),
    ),
    (
      SqlType::Bytea,
      SqlType::Text,
      vec![0xff],
      OwnedDatum::Bytea(vec![0xff].into()),
    ),
  ];
  let mut cell_li = Vec::with_capacity(case_li.len());
  let mut field_li = Vec::with_capacity(case_li.len());
  let mut ty_li = Vec::with_capacity(case_li.len());
  let mut expect_li = Vec::with_capacity(case_li.len());
  for (wire_ty, out_ty, cell, expect) in case_li {
    field_li.push(anydb_kv::field_type(wire_ty));
    ty_li.push(out_ty);
    cell_li.push(cell);
    expect_li.push(expect);
  }
  let row_li = decode_response(&blob_response(&cell_li).encode_to_vec(), &field_li, &ty_li)?;
  assert_eq!(row_li, vec![expect_li]);

  // An invalid JSONB payload is a storage/protocol fault, not SQL `NULL`: it
  // must surface instead of silently erasing the value.
  let response = blob_response(&[b"not json".to_vec()]);
  let error = decode_response(
    &response.encode_to_vec(),
    &[anydb_kv::field_type(SqlType::Jsonb)],
    &[SqlType::Jsonb],
  )
  .expect_err("invalid JSONB must be reported");
  assert!(matches!(error, Error::Invalid(_)));
  Ok(())
}

fn int_response(value: i64) -> tipb::SelectResponse {
  let mut row = Vec::new();
  anydb_tuple::encode_value(&KeyDatum::Int(value), &mut row).expect("integer cell is encodable");
  tipb::SelectResponse {
    encode_type: tipb::EncodeType::TypeDefault as i32,
    chunk_li: vec![tipb::Chunk {
      row_data: row,
      row_meta_li: Vec::new(),
    }],
    ..Default::default()
  }
}

#[test]
fn coprocessor_integers_never_truncate_silently() -> TestResult {
  let response = int_response(i64::from(i32::MAX));
  let out_ty = [SqlType::Int2];
  let error = decode_response(
    &response.encode_to_vec(),
    &[anydb_kv::field_type(SqlType::Int2)],
    &out_ty,
  )
  .expect_err("an int8 cell cannot narrow to int2");
  assert!(matches!(error, Error::Invalid(_)));

  let response = int_response(-1);
  let out_ty = [SqlType::Uint8];
  let error = decode_response(
    &response.encode_to_vec(),
    &[anydb_kv::field_type(SqlType::Uint8)],
    &out_ty,
  )
  .expect_err("a negative cell cannot become unsigned");
  assert!(matches!(error, Error::Invalid(_)));
  Ok(())
}

#[test]
fn tikv_dag_decodes_blob_cells_by_target_type() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let uuid_raw = [
      0x55_u8, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00,
      0x00,
    ];
    let jsonb = JsonbDoc::from_json_str("{\"k\":[1]}").expect("jsonb");
    cluster.seed_table(
      1024,
      vec![CoprRow::new(
        Vec::new(),
        vec![
          CoprValue::Bytea(uuid_raw.to_vec()),
          CoprValue::Bytea(jsonb.as_bytes().to_vec()),
          CoprValue::Bytea(b"{\"j\":0}".to_vec()),
          CoprValue::Bytea(b"10.0.0.0/8".to_vec()),
          CoprValue::Bytea(vec![7, 7]),
        ],
      )],
    );
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let out_ty = vec![
      SqlType::Uuid,
      SqlType::Jsonb,
      SqlType::Json,
      SqlType::Inet,
      SqlType::Raw,
    ];
    let exec = TiKvDagExec::new(
      KvBackend::Mock(client),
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
        OwnedDatum::Uuid(
          "550e8400-e29b-41d4-a716-446655440000"
            .parse()
            .expect("uuid")
        ),
        OwnedDatum::Jsonb(jsonb.into_bytes()),
        OwnedDatum::Text("{\"j\":0}".into()),
        OwnedDatum::Inet("10.0.0.0/8".parse().expect("inet")),
        OwnedDatum::Bytea(vec![7, 7].into()),
      ]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn tikv_dag_decodes_text_cell_by_target_type() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let jsonb = JsonbDoc::from_json_str("{\"k\":[1]}").expect("jsonb");
    cluster.seed_table(
      1024,
      vec![CoprRow::new(
        Vec::new(),
        vec![
          CoprValue::Text("{\"j\":0}".into()),
          CoprValue::Text("{\"k\":[1]}".into()),
          CoprValue::Text("plain".into()),
        ],
      )],
    );
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let exec = TiKvDagExec::new(
      KvBackend::Mock(client),
      DagPlan::table_scan(1024, Vec::new()),
      Vec::new(),
      Vec::new(),
      cluster.tso_one(),
      vec![SqlType::Json, SqlType::Jsonb, SqlType::Text],
    );
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Dag(exec)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![vec![
        OwnedDatum::Text("{\"j\":0}".into()),
        OwnedDatum::Jsonb(jsonb.into_bytes()),
        OwnedDatum::Text("plain".into()),
      ]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn tikv_dag_decodes_uint_cell_to_scalar_type() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let jsonb = JsonbDoc::from_json_str("6").expect("jsonb");
    cluster.seed_table(
      1024,
      vec![CoprRow::new(
        Vec::new(),
        vec![
          CoprValue::Uint(3),
          CoprValue::Uint(4),
          CoprValue::Uint(5),
          CoprValue::Uint(6),
          CoprValue::Uint(7),
          CoprValue::Uint(8),
        ],
      )],
    );
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let out_ty = vec![
      SqlType::Float4,
      SqlType::Float8,
      SqlType::Numeric,
      SqlType::Jsonb,
      SqlType::Json,
      SqlType::Text,
    ];
    let exec = TiKvDagExec::new(
      KvBackend::Mock(client),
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
        OwnedDatum::Float4(3.0),
        OwnedDatum::Float8(4.0),
        OwnedDatum::Numeric(SqlDecimal::from(5_i128)),
        OwnedDatum::Jsonb(jsonb.into_bytes()),
        OwnedDatum::Text("7".into()),
        OwnedDatum::Text("8".into()),
      ]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_scan_ctid_never_restarts_at_a_page_boundary() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let row_cnt = DEFAULT_CHUNK_ROW_CNT + 76;
    for id in 1..=row_cnt as i64 {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text("x".into())),
        ],
      )?;
    }
    let txn = Rc::new(Mutex::new(txn));
    let exec = TableScanExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      txn,
      vec![ColId::new(1)],
      vec![SqlType::Int8, SqlType::Text],
    )
    .with_sys_col_li(vec![SystemColumn::Ctid]);
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Table(exec)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), row_cnt);
    assert_eq!(
      row_li[DEFAULT_CHUNK_ROW_CNT - 1][1],
      OwnedDatum::Text("(0,1024)".into())
    );
    assert_eq!(
      row_li[DEFAULT_CHUNK_ROW_CNT][1],
      OwnedDatum::Text("(0,1025)".into())
    );
    assert_eq!(
      row_li[row_cnt - 1][1],
      OwnedDatum::Text(format!("(0,{row_cnt})").into())
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn locked_point_get_reports_the_same_one_based_ctid() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    store.insert(
      &mut txn,
      &Handle::Int(7),
      &[
        (ColId::new(1), OwnedDatum::Int8(7)),
        (ColId::new(2), OwnedDatum::Text("x".into())),
      ],
    )?;
    let txn = Rc::new(Mutex::new(txn));
    // `SKIP LOCKED` decodes the row through the locked path.
    let exec = PointGetExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      txn,
      vec![Handle::Int(7)],
      vec![ColId::new(1)],
      vec![SqlType::Int8, SqlType::Text],
    )
    .with_sys_col_li(vec![SystemColumn::Ctid])
    .with_lock(LockStrength::Update, LockWait::SkipLocked);
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Point(exec)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0][1], OwnedDatum::Text("(0,1)".into()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn tikv_dag_exec_truncates_field_li_for_unread_sys_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    cluster.seed_table(
      1024,
      vec![CoprRow::new(
        Vec::new(),
        vec![CoprValue::Int(7), CoprValue::Text("ok".into())],
      )],
    );
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let col_li = vec![
      tipb::ColumnInfo {
        column_id: 1,
        tp: 8,
        pk_handle: true,
        ..Default::default()
      },
      tipb::ColumnInfo {
        column_id: 2,
        tp: 253,
        ..Default::default()
      },
    ];
    let exec = TiKvDagExec::new(
      KvBackend::Mock(client),
      DagPlan::table_scan(1024, col_li),
      Vec::new(),
      Vec::new(),
      cluster.tso_one(),
      vec![SqlType::Int8, SqlType::Text, SqlType::Xid, SqlType::Oid],
    );
    assert_eq!(exec.out_field_li().len(), 2);
    let mut phys = PhysExec::Scan(Box::new(ScanExec::Dag(exec)));
    let row_li = collect(&mut phys).await?;
    assert_eq!(
      row_li,
      vec![vec![
        OwnedDatum::Int8(7),
        OwnedDatum::Text("ok".into()),
        OwnedDatum::Null,
        OwnedDatum::Null,
      ]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
