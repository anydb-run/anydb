fn composite_meta() -> TableMeta {
  let mut meta = table_meta();
  meta.constraint_li.push(ConstraintMeta {
    name: "t_pkey".into(),
    pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    conperiod: false,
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
    let first = encode_pk_handle_for_col_li(
      &meta,
      &pk_li,
      &[&int(1), &text("b")],
    )
    .ok_or("composite handle")?;
    assert!(first.is_common());
    let read_store = TableStore::new(composite_meta(), ColId::new(1))?;
    let mut txn = txn.lock().await;
    let row = read_store
      .get(&mut txn, &first, &[ColId::new(1), ColId::new(2), ColId::new(3)])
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
  let text = encode_pk_handle_for_col_li(
    &table_meta(),
    &[ColId::new(2)],
    &[&text("a")],
  )
  .ok_or("text handle")?;
  assert!(matches!(
    text,
    Handle::Common(_)
  ));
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
    let error = exec
      .next_chunk(&mut ExecContext::<PgDialect, NoSysViewProvider, MockTiKvClient>::new_in(TimeoutBudget::empty()))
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
    exec
      .next_chunk(&mut ExecContext::<PgDialect, NoSysViewProvider, MockTiKvClient>::new_in(TimeoutBudget::empty()))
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
    exec
      .next_chunk(&mut ExecContext::<PgDialect, NoSysViewProvider, MockTiKvClient>::new_in(TimeoutBudget::empty()))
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
    exec
      .next_chunk(&mut ExecContext::<PgDialect, NoSysViewProvider, MockTiKvClient>::new_in(TimeoutBudget::empty()))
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
