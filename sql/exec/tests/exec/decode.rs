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

#[test]
fn table_scan_decodes_blob_jsonb_uuid_inet_and_raw_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let mut meta = table_meta();
    meta.column_li = vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "u", SqlType::Uuid),
      ColumnMeta::new(ColId::new(3), "jb", SqlType::Jsonb),
      ColumnMeta::new(ColId::new(4), "j", SqlType::Json),
      ColumnMeta::new(ColId::new(5), "ip", SqlType::Inet),
      ColumnMeta::new(ColId::new(6), "raw", SqlType::Raw),
    ];
    let uuid = "550e8400-e29b-41d4-a716-446655440000"
      .parse()
      .expect("uuid");
    let jsonb = JsonbDoc::from_json_str("{\"k\":[1]}").expect("jsonb");
    let inet = "10.0.0.0/8".parse().expect("inet");
    let store = TableStore::new(meta, ColId::new(1))?;
    store.insert(
      &mut txn,
      &Handle::Int(1),
      &[
        (ColId::new(1), OwnedDatum::Int8(1)),
        (ColId::new(2), OwnedDatum::Uuid(uuid)),
        (ColId::new(3), OwnedDatum::Jsonb(jsonb.clone())),
        (ColId::new(4), OwnedDatum::Text("{\"j\":0}".into())),
        (ColId::new(5), OwnedDatum::Inet(inet)),
        (ColId::new(6), OwnedDatum::Bytea(vec![7, 7].into())),
      ],
    )?;
    let txn = Rc::new(Mutex::new(txn));
    let exec = TableScanExec::new(
      store,
      txn,
      vec![
        ColId::new(2),
        ColId::new(3),
        ColId::new(4),
        ColId::new(5),
        ColId::new(6),
      ],
      vec![
        SqlType::Uuid,
        SqlType::Jsonb,
        SqlType::Json,
        SqlType::Inet,
        SqlType::Raw,
      ],
    );
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Table(exec)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![vec![
        OwnedDatum::Uuid(uuid),
        OwnedDatum::Jsonb(jsonb),
        OwnedDatum::Text("{\"j\":0}".into()),
        OwnedDatum::Inet(inet),
        OwnedDatum::Bytea(vec![7, 7].into()),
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
    let cluster = MockKvCluster::new();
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
    let cluster = MockKvCluster::new();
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
