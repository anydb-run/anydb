fn composite_meta() -> TableMeta {
  let mut meta = table_meta();
  meta.constraint_li.push(ConstraintMeta {
    name: "t_pkey".into(),
    pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    col_li: vec![ColId::new(1), ColId::new(2)],
    expr_raw: None,
  });
  meta
}

#[test]
fn composite_primary_key_addresses_every_key_part() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![
        vec![int(1), text("a"), int(10)],
        vec![int(1), text("b"), int(11)],
        vec![int(2), text("a"), int(12)],
      ],
    )));
    let mut cfg = insert_cfg(Vec::new());
    cfg.col_li = vec![ColId::new(1), ColId::new(2), ColId::new(3)];
    cfg.table_col_li = vec![ColId::new(1), ColId::new(2), ColId::new(3)];
    cfg.pk_col_li = vec![ColId::new(1), ColId::new(2)];
    let mut exec = PhysExec::Insert(Box::new(InsertExec::new(
      TableStore::new(composite_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      cfg,
    )?));
    collect(&mut exec).await?;

    let meta = composite_meta();
    let pk_li = [ColId::new(1), ColId::new(2)];
    let first = encode_pk_handle_for_col_li(&meta, &pk_li, &[&int(1), &text("b")])
      .ok_or("composite handle")?;
    assert!(first.is_common());
    let read_store = TableStore::new(composite_meta(), ColId::new(1))?;
    let mut txn = txn.lock().await;
    let row = read_store
      .get(
        &mut txn,
        &first,
        &[ColId::new(1), ColId::new(2), ColId::new(3)],
      )
      .await?
      .ok_or("composite row missing")?;
    assert_eq!(row[2].1, int(11));

    let second = encode_pk_handle_for_col_li(&meta, &pk_li, &[&int(2), &text("a")])
      .ok_or("composite handle")?;
    assert_ne!(first, second);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn unsigned_primary_keys_never_share_the_signed_handle_space() -> TestResult {
  let below = pk_handle_of_value(&OwnedDatum::Uint8(i64::MAX as u64), SqlType::Uint8)?;
  let above = pk_handle_of_value(&OwnedDatum::Uint8(i64::MAX as u64 + 1), SqlType::Uint8)?;
  // Both use the memcomparable common-handle form so the numeric order matches
  // the byte order even across `i64::MAX`.
  assert!(below.is_common());
  assert!(above.is_common());
  let below_raw = match below {
    Handle::Common(raw) => raw,
    Handle::Int(_) => return Err("unsigned key must not be an int handle".into()),
  };
  let above_raw = match above {
    Handle::Common(raw) => raw,
    Handle::Int(_) => return Err("unsigned key must not be an int handle".into()),
  };
  assert!(below_raw < above_raw);
  let signed = pk_handle_of_value(&OwnedDatum::Int8(i64::MAX), SqlType::Int8)?;
  assert!(matches!(signed, Handle::Int(_)));
  Ok(())
}

#[test]
fn point_lookup_coerces_a_constant_to_the_column_type() -> TestResult {
  let col_ty = SqlType::Uint8;
  let from_int = pk_handle_of_value(&OwnedDatum::Uint4(7), col_ty)?;
  let from_uint = pk_handle_of_value(&OwnedDatum::Uint8(7), col_ty)?;
  assert_eq!(from_int, from_uint);
  let text = encode_pk_handle_for_col_li(&table_meta(), &[ColId::new(2)], &[&text("a")])
    .ok_or("text handle")?;
  assert!(matches!(text, Handle::Common(_)));
  Ok(())
}

#[test]
fn not_null_validation_aligns_after_a_dropped_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let mut meta = table_meta();
    meta.column_li[1] = ColumnMeta {
      dropped: true,
      ..meta.column_li[1].clone()
    };
    meta.column_li[2] = ColumnMeta {
      not_null: true,
      ..meta.column_li[2].clone()
    };
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Int8],
      vec![vec![int(1), OwnedDatum::Null]],
    )));
    let mut cfg = insert_cfg(Vec::new());
    cfg.col_li = vec![ColId::new(1), ColId::new(3)];
    cfg.table_col_li = vec![ColId::new(1), ColId::new(3)];
    let mut exec = PhysExec::Insert(Box::new(InsertExec::new(
      TableStore::new(meta, ColId::new(1))?,
      Rc::clone(&txn),
      input,
      cfg,
    )?));
    let error = pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty()),
    )
    .await
    .expect_err("not-null column after a dropped slot");
    assert!(error.to_string().contains("not-null"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn update_rechecks_where_on_the_locked_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alice", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("stale"), int(0)]],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: Some(Predicate::eq_col(1, text("alice"))),
      out_ty: Vec::new(),
    };
    let mut exec = PhysExec::Update(Box::new(
      UpdateExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        Rc::clone(&txn),
        input,
        cfg,
      )?
      .with_assignment_li(vec![(1, ScalarExpr::Const(text("bob")))]),
    ));
    pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty()),
    )
    .await?;
    let read_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut txn = txn.lock().await;
    let row = read_store
      .get(&mut txn, &Handle::Int(1), &[ColId::new(2)])
      .await?
      .ok_or("updated row missing")?;
    assert_eq!(row[0].1, text("bob"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn delete_rechecks_where_on_the_locked_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alice", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("stale"), int(0)]],
    )));
    let cfg = DeleteCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: Some(Predicate::eq_col(1, text("alice"))),
      out_ty: Vec::new(),
    };
    let mut exec = PhysExec::Delete(Box::new(DeleteExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      cfg,
    )));
    pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty()),
    )
    .await?;
    let read_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut txn = txn.lock().await;
    assert!(
      read_store
        .get(&mut txn, &Handle::Int(1), &[ColId::new(2)])
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_rechecks_the_clause_condition_on_the_locked_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    // The stored row already changed after the target scan: the stale target
    // still satisfies the clause, the locked row does not.
    seed_row(&store, &mut txn, 1, "carol", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("alice")]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("bob")]],
    )));
    let when_li = vec![MergeWhen {
      matched: MergeMatch::Matched,
      condition: Some(Predicate::eq_col(1, text("alice"))),
      using_filter: None,
      check: None,
      delete_where: None,
      action: MergeActionSpec::Update {
        set_li: vec![(1, ScalarExpr::Col(3))],
      },
    }];
    let mut exec = PhysExec::Merge(Box::new(
      MergeExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        Rc::clone(&txn),
        target,
        source,
        Predicate::eq_col(0, int(1)),
        merge_cfg(),
      )
      .with_when_li(when_li),
    ));
    collect(&mut exec).await?;
    let read_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut txn = txn.lock().await;
    let row = read_store
      .get(&mut txn, &Handle::Int(1), &[ColId::new(2)])
      .await?
      .ok_or("merged row missing")?;
    assert_eq!(row[0].1, text("carol"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn copy_keeps_json_text_and_decodes_jsonb() -> TestResult {
  let text_row = parse_copy(b"{\"a\": 1}\n", CopyFormat::Text, &[SqlType::Json])?;
  assert_eq!(text_row, vec![vec![text("{\"a\": 1}")]]);
  let jsonb_row = parse_copy(b"{\"a\": 1}\n", CopyFormat::Text, &[SqlType::Jsonb])?;
  assert!(matches!(jsonb_row[0][0], OwnedDatum::Jsonb(_)));
  Ok(())
}

#[test]
fn update_recomputes_assignments_from_the_locked_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alice", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("stale"), int(0)]],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
      out_ty: Vec::new(),
    };
    // `SET name = name` reads the slot of the locked row, not the stale input
    // row: the stored value must survive instead of reverting to "stale".
    let mut exec = PhysExec::Update(Box::new(
      UpdateExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        Rc::clone(&txn),
        input,
        cfg,
      )?
      .with_assignment_li(vec![(1, ScalarExpr::Col(1))]),
    ));
    pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty()),
    )
    .await?;
    let read_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut txn = txn.lock().await;
    let row = read_store
      .get(&mut txn, &Handle::Int(1), &[ColId::new(2)])
      .await?
      .ok_or("updated row missing")?;
    assert_eq!(row[0].1, text("alice"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

use anydb_exec::{ScanExec, TableScanExec};

/// Seeds `row_cnt` rows with `id`, a fixed text and `seq = id + seq_offset`,
/// keeping `seq` out of the handle space for tests that move primary keys.
fn seed_large_table(
  store: &TableStore,
  txn: &mut SqlTxn<MockTiKvClient>,
  row_cnt: i64,
  seq_offset: i64,
) -> TestResult {
  for id in 1..=row_cnt {
    let name = format!("row-{id}");
    store.insert(
      txn,
      &Handle::Int(id),
      &[
        (ColId::new(1), int(id)),
        (ColId::new(2), text(&name)),
        (ColId::new(3), int(id.saturating_add(seq_offset))),
      ],
    )?;
  }
  Ok(())
}

/// Builds a streaming table scan over `store` as a DML source input.
fn table_scan_input(
  store: TableStore,
  txn: &Rc<Mutex<SqlTxn<MockTiKvClient>>>,
  out_ty: Vec<SqlType>,
) -> Box<PhysExec<MockTiKvClient>> {
  let projection = store.full_projection();
  let scan = TableScanExec::new(store, Rc::clone(txn), projection, out_ty);
  Box::new(PhysExec::Scan(Box::new(ScanExec::Table(scan))))
}

#[test]
fn update_streams_source_batch_under_small_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    const ROW_CNT: i64 = 10_000;
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_large_table(&store, &mut txn, ROW_CNT, 0)?;
    let txn = Rc::new(Mutex::new(txn));
    let full = store.full_projection();
    let input = table_scan_input(
      TableStore::new(table_meta(), ColId::new(1))?,
      &txn,
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
    );
    let cfg = UpdateCfg {
      projection: full.clone(),
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let mut exec = UpdateExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      cfg,
    )?
    .with_assignment_li(vec![(2, ScalarExpr::Const(int(42)))]);
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut host = BaseHost::new(host_store.meta().clone());
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty())
        .with_work_mem(1_024);
    let before = cluster.lock_call_cnt();
    while exec
      .next_chunk_with_host(&mut ctx, &mut host)
      .await?
      .is_some()
    {}
    let calls = cluster.lock_call_cnt().saturating_sub(before);
    assert_eq!(exec.affected_cnt(), usize::try_from(ROW_CNT)?);
    assert!(
      calls > 0 && calls <= 20,
      "source row locks must be batched: {calls} calls for {ROW_CNT} rows"
    );
    let mut guard = txn.lock().await;
    let pair_li = store
      .scan(&mut guard, None, None, u32::try_from(ROW_CNT + 10)?, &full)
      .await?;
    assert_eq!(pair_li.len(), usize::try_from(ROW_CNT)?);
    assert!(pair_li.iter().all(|(_, row)| {
      row
        .iter()
        .any(|(col, value)| *col == ColId::new(3) && *value == int(42))
    }));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn delete_streams_source_batch_under_small_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    const ROW_CNT: i64 = 10_000;
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_large_table(&store, &mut txn, ROW_CNT, 0)?;
    let txn = Rc::new(Mutex::new(txn));
    let full = store.full_projection();
    let input = table_scan_input(
      TableStore::new(table_meta(), ColId::new(1))?,
      &txn,
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
    );
    let cfg = DeleteCfg {
      projection: full.clone(),
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let mut exec = DeleteExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      cfg,
    );
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut host = BaseHost::new(host_store.meta().clone());
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty())
        .with_work_mem(1_024);
    let before = cluster.lock_call_cnt();
    while exec
      .next_chunk_with_host(&mut ctx, &mut host)
      .await?
      .is_some()
    {}
    let calls = cluster.lock_call_cnt().saturating_sub(before);
    assert_eq!(exec.affected_cnt(), usize::try_from(ROW_CNT)?);
    assert!(
      calls > 0 && calls <= 20,
      "source row locks must be batched: {calls} calls for {ROW_CNT} rows"
    );
    let mut guard = txn.lock().await;
    let pair_li = store.scan(&mut guard, None, None, 16, &full).await?;
    assert!(pair_li.is_empty(), "every deleted row must be gone");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn update_primary_key_move_does_not_revisit_inserted_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    const ROW_CNT: i64 = 1_100;
    const SEQ_OFFSET: i64 = 10_000;
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_large_table(&store, &mut txn, ROW_CNT, SEQ_OFFSET)?;
    let txn = Rc::new(Mutex::new(txn));
    let full = store.full_projection();
    let input = table_scan_input(
      TableStore::new(table_meta(), ColId::new(1))?,
      &txn,
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
    );
    let cfg = UpdateCfg {
      projection: full.clone(),
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    // Moving every key beyond the scan frontier inserts overlay rows a later
    // scan page would otherwise visit a second time.
    let mut exec = UpdateExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      cfg,
    )?
    .with_assignment_li(vec![(0, ScalarExpr::Col(2))]);
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut host = BaseHost::new(host_store.meta().clone());
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty())
        .with_work_mem(1_024);
    while exec
      .next_chunk_with_host(&mut ctx, &mut host)
      .await?
      .is_some()
    {}
    assert_eq!(
      exec.affected_cnt(),
      usize::try_from(ROW_CNT)?,
      "a moved row must be rewritten exactly once"
    );
    let mut guard = txn.lock().await;
    let pair_li = store
      .scan(&mut guard, None, None, u32::try_from(ROW_CNT + 10)?, &full)
      .await?;
    assert_eq!(pair_li.len(), usize::try_from(ROW_CNT)?);
    let mut id_li: Vec<i64> = pair_li
      .iter()
      .map(|(_, row)| -> Result<i64, Box<dyn error::Error>> {
        let Some((_, OwnedDatum::Int8(id))) = row.iter().find(|(col, _)| *col == ColId::new(1))
        else {
          return Err("stored id must be an int8".into());
        };
        Ok(*id)
      })
      .collect::<Result<Vec<i64>, Box<dyn error::Error>>>()?;
    id_li.sort_unstable();
    let expected: Vec<i64> = (1..=ROW_CNT).map(|id| id + SEQ_OFFSET).collect();
    assert_eq!(id_li, expected);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn update_returning_resumes_mid_batch_in_source_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    const ROW_CNT: i64 = 1_500;
    const SKIP_CNT: i64 = 425;
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut input_row_li = Vec::with_capacity(usize::try_from(ROW_CNT)?);
    for id in 1..=ROW_CNT {
      let seq = if id <= SKIP_CNT { -1 } else { id };
      let name = format!("row-{id}");
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), int(id)),
          (ColId::new(2), text(&name)),
          (ColId::new(3), int(seq)),
        ],
      )?;
      input_row_li.push(vec![int(id), text(&name), int(seq)]);
    }
    let txn = Rc::new(Mutex::new(txn));
    let full = store.full_projection();
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      input_row_li,
    )));
    let cfg = UpdateCfg {
      projection: full,
      pk_col_li: vec![ColId::new(1)],
      out_ty: vec![SqlType::Int8],
      where_pred: Some(Predicate::Ge(ScalarExpr::Col(2), ScalarExpr::Const(int(0)))),
    };
    let mut exec = PhysExec::Update(Box::new(
      UpdateExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        Rc::clone(&txn),
        input,
        cfg,
      )?
      .with_assignment_li(vec![(1, ScalarExpr::Const(text("updated")))])
      .with_returning(ReturningSpec {
        item_li: vec![ScalarExpr::Col(0)],
        old_new: false,
        returning_into_li: Vec::new(),
        sys_col_li: Vec::new(),
      }),
    ));
    let row_li = collect(&mut exec).await?;
    let expected: Vec<DataRow> = ((SKIP_CNT + 1)..=ROW_CNT).map(|id| vec![int(id)]).collect();
    assert_eq!(row_li, expected);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn delete_skips_a_repeated_join_match() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alice", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![
        vec![int(1), text("alice"), int(0)],
        vec![int(1), text("alice"), int(0)],
      ],
    )));
    let cfg = DeleteCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let mut exec = PhysExec::Delete(Box::new(DeleteExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      cfg,
    )));
    pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty()),
    )
    .await?;
    let PhysExec::Delete(inner) = &exec else {
      return Err("wrong delete operator".into());
    };
    assert_eq!(inner.affected_cnt(), 1, "only one match deletes the row");
    let read = TableStore::new(table_meta(), ColId::new(1))?;
    let mut guard = txn.lock().await;
    assert!(
      read
        .get(&mut guard, &Handle::Int(1), &[ColId::new(2)])
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
