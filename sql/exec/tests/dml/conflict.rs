#[test]
fn merge_when_enforces_per_branch_using_and_check_rls() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "secret", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("secret")]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("public")]],
    )));
    let on = Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(2));
    let when = vec![MergeWhen {
      matched: MergeMatch::Matched,
      condition: None,
      using_filter: Some(Predicate::Eq(
        ScalarExpr::Col(1),
        ScalarExpr::Const(text("public")),
      )),
      check: None,
      delete_where: None,
      action: MergeActionSpec::Update {
        set_li: vec![(1, ScalarExpr::Col(3))],
      },
    }];
    let mut exec = PhysExec::Merge(Box::new(
      MergeExec::new(store, txn, target, source, on, merge_cfg()).with_when_li(when),
    ));
    let err = pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty()),
    )
    .await
    .expect_err("per-branch USING failure must return PolicyViolation");
    assert_eq!(err.sqlstate(), "42501");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn analyze_builds_internal_request_and_publishes_sys_stats() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let backend = AnalyzeBackend {
      inner: MockTiKvClient::new(cluster.clone(), codec),
      raw_li: vec![analyze_columns_raw(3, 0, &[("alpha", 2), ("beta", 1)])],
    };
    let mut txn = SqlTxn::begin(backend.clone(), SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    for (id, name) in [(1, "alpha"), (2, "beta"), (3, "alpha")] {
      seed_row(&store, &mut txn, id, name, 0).await?;
    }
    let txn = Rc::new(Mutex::new(txn));
    let plan = AnalyzePlan::column(
      1024,
      vec![ColId::new(2)],
      ColId::new(1),
      100,
      vec![SqlType::Text],
    );
    let copr = CoprClient::new(backend);
    let mut exec = PhysExec::Analyze(Box::new(AnalyzeExec::new(
      store,
      Rc::clone(&txn),
      copr,
      plan,
    )));
    let event_li = Rc::new(RefCell::new(Vec::new()));
    let sink_event_li = Rc::clone(&event_li);
    set_meta_usage_sink(Some(Rc::new(move |org_id, db_id, delta| {
      sink_event_li.borrow_mut().push((org_id, db_id, delta));
    })));
    let chunk = pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, AnalyzeBackend>::new_in(TimeoutBudget::empty()),
    )
    .await?;
    set_meta_usage_sink(None);
    assert!(chunk.is_none());

    let PhysExec::Analyze(analyze) = &exec else {
      return Err("wrong operator".into());
    };
    assert_eq!(analyze.request_source(), "internal_stats");
    assert_eq!(analyze.req_type(), 104);
    assert!(analyze.not_fill_cache());
    let request = analyze.last_request().ok_or("missing request")?;
    assert!(request.start_ts_fallback > 0);
    assert_eq!(request.tp, 1);
    let col_req = request.col_req.as_ref().ok_or("missing column request")?;
    assert_eq!(col_req.column_info_li.len(), 1);
    assert_eq!(col_req.column_info_li[0].column_id, 2);
    assert_eq!(col_req.primary_column_id_li, vec![1]);
    assert_eq!(col_req.sample_size, 100);
    let resp = analyze.last_resp().ok_or("missing response")?;
    assert_eq!(resp.row_cnt, 3);
    assert_eq!(resp.column_li[0].ndv, 2);
    assert!(resp.column_li[0].sketch.is_some());

    let org_id = OrgId::new(1);
    let db_id = DatabaseId::new(2);
    let key = stats_key(org_id, db_id, 1024, 2);
    let table_key = stats_key(org_id, db_id, 1024, TABLE_STAT_COL);
    let mut expected_byte = 0_i64;
    let raw = {
      let mut txn = txn.lock().await;
      for stat_key in [&table_key, &key] {
        let raw = txn.get(stat_key).await?.ok_or("missing SYS_STATS row")?;
        expected_byte =
          expected_byte.saturating_add(i64::try_from(stat_key.len().saturating_add(raw.len()))?);
      }
      txn.get(&key).await?
    }
    .ok_or("missing SYS_STATS row")?;
    {
      let events = event_li.borrow();
      assert!(!events.is_empty());
      assert!(
        events
          .iter()
          .all(|event| event.0 == org_id && event.1 == db_id)
      );
      let total = events
        .iter()
        .map(|event| event.2.meta_byte_delta)
        .fold(0_i64, i64::saturating_add);
      assert_eq!(total, expected_byte);
    }
    let decoded = decode_analyze_resp(&raw)?;
    assert_eq!(decoded.table_id, 1024);
    assert_eq!(decoded.column_li[0].column_id, 2);
    assert_eq!(decoded.column_li[0].row_cnt, 3);
    assert_eq!(decoded.column_li[0].null_cnt, 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn insert_fills_omitted_columns_from_the_catalog_default() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let mut meta = table_meta();
    meta.column_li[2] = ColumnMeta {
      default_val: Some(int(42)),
      ..meta.column_li[2].clone()
    };
    let store = TableStore::new(meta, ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(
        store,
        Rc::clone(&txn),
        input,
        insert_cfg(vec![SqlType::Int8]),
      )?
      .with_returning(ReturningSpec {
        item_li: vec![ScalarExpr::Col(2)],
        old_new: false,
        returning_into_li: Vec::new(),
        sys_col_li: Vec::new(),
      }),
    ));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li, vec![vec![int(42)]]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn insert_detects_secondary_unique_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let mut index = IndexMeta::new(
      IndexId::new(1),
      "uq_name",
      FIRST_USER_OID + 1,
      vec![ColId::new(2)],
    );
    index.unique = true;
    let mut meta = table_meta();
    meta.index_li = vec![index];
    let store = TableStore::new(meta, ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "x", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(2), text("x")]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(
        TableStore::new(meta_from(1), ColId::new(1))?,
        Rc::clone(&txn),
        input,
        insert_cfg(Vec::new()),
      )?
      .with_conflict(ConflictSpec {
        action: ConflictActionSpec::Nothing,
        using_filter: None,
        check: None,
        skip_unchanged_update: false,
        allow_repeat_update: false,
      }),
    ));
    assert!(
      pull(
        &mut exec,
        &mut ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty())
      )
      .await?
      .is_none()
    );

    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(3), text("x")]],
    )));
    let mut exec = PhysExec::Insert(Box::new(InsertExec::new(
      TableStore::new(meta_with_unique(), ColId::new(1))?,
      txn,
      input,
      insert_cfg(Vec::new()),
    )?));
    let error = pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty()),
    )
    .await
    .expect_err("unique conflict");
    assert_eq!(error.sqlstate(), "23505");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn read_committed_insert_detects_a_late_unique_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = SqlTxnCfg::new()
      .pessimistic()
      .with_isolation(IsolationLevel::ReadCommitted);
    let mut reader = begin(&cluster, cfg).await?;
    // Pin the statement snapshot before the competing insert commits, so a
    // snapshot probe would miss the row a lock at `for_update_ts` recovers.
    reader.begin_stmt_snapshot().await?;

    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    TableStore::new(meta_with_unique(), ColId::new(1))?.insert(
      &mut writer,
      &Handle::Int(1),
      &[
        (ColId::new(1), int(1)),
        (ColId::new(2), text("x")),
        (ColId::new(3), int(0)),
      ],
    )?;
    writer.commit().await?;

    let txn = Rc::new(Mutex::new(reader));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(2), text("x")]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(
        TableStore::new(meta_with_unique(), ColId::new(1))?,
        Rc::clone(&txn),
        input,
        insert_cfg(Vec::new()),
      )?
      .with_conflict(ConflictSpec {
        action: ConflictActionSpec::Nothing,
        using_filter: None,
        check: None,
        skip_unchanged_update: false,
        allow_repeat_update: false,
      }),
    ));
    let chunk = pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty()),
    )
    .await?;
    assert!(chunk.is_none(), "the late commit must be absorbed");
    // Absorbing the conflict leaves no buffered insert; a missed conflict
    // would stage a second `x` entry and fail the commit's unique assertion.
    txn.lock().await.commit().await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn meta_from(_id: i64) -> TableMeta {
  let mut index = IndexMeta::new(
    IndexId::new(1),
    "uq_name",
    FIRST_USER_OID + 1,
    vec![ColId::new(2)],
  );
  index.unique = true;
  let mut meta = table_meta();
  meta.index_li = vec![index];
  meta
}

fn meta_with_unique() -> TableMeta {
  meta_from(0)
}

#[test]
fn on_conflict_do_select_supports_share_lock() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let seed_store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&seed_store, &mut txn, 1, "a", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("b")]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(store, txn, input, insert_cfg(vec![SqlType::Int8]))?
        .with_conflict(ConflictSpec {
          action: ConflictActionSpec::Select {
            lock: Some(LockStrength::Share),
            where_clause: None,
          },
          using_filter: None,
          check: None,
          skip_unchanged_update: false,
          allow_repeat_update: false,
        })
        .with_returning(ReturningSpec {
          item_li: vec![ScalarExpr::Col(0)],
          old_new: false,
          returning_into_li: Vec::new(),
          sys_col_li: Vec::new(),
        }),
    ));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0], vec![int(1)]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn copy_csv_handles_multiline_and_doubled_quote() -> TestResult {
  let data = b"1,\"hello\nworld\"\n2,\"a\"\"b\"\n";
  let row_li = parse_copy(data, CopyFormat::Csv, &[SqlType::Int8, SqlType::Text])?;
  assert_eq!(row_li.len(), 2);
  assert_eq!(row_li[0][1], text("hello\nworld"));
  assert_eq!(row_li[1][1], text("a\"b"));
  Ok(())
}

#[test]
fn copy_to_text_escapes_and_formats_datums() {
  use anydb_base::SqlDecimal;
  let row_li = vec![vec![
    int(1),
    OwnedDatum::Null,
    text("a\tb\\c"),
    OwnedDatum::Numeric(SqlDecimal::finite("1.5".parse().expect("decimal"))),
    OwnedDatum::Bool(true),
  ]];
  let text = copy_to_text(&row_li, '\t');
  assert_eq!(text, "1\t\\N\ta\\tb\\\\c\t1.5\tt\n");
}

#[test]
fn copy_rejects_invalid_utf8_instead_of_truncating() {
  let error = parse_copy(
    b"1,\xff\n",
    CopyFormat::Csv,
    &[SqlType::Int8, SqlType::Text],
  )
  .expect_err("invalid utf-8");
  assert!(error.to_string().contains("UTF-8"));
}

#[test]
fn deferred_autoid_rebase_uses_the_explicit_identifier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cache = auto_id_cache(&cluster)?;
    let auto_id = deferred_auto_id(
      cache,
      AutoIdKey::column(1, 2, 0, 4),
      AutoIdKind::Int4,
      2,
      false,
    );
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![
        vec![int(1), text("a"), int(10)],
        vec![int(2), text("b"), OwnedDatum::Null],
      ],
    )));
    let cfg = InsertCfg {
      col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
      out_ty: Vec::new(),
    };
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(store, Rc::clone(&txn), input, cfg)?.with_auto_id(auto_id),
    ));
    pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty()),
    )
    .await?;
    let mut txn_guard = txn.lock().await;
    let row = TableStore::new(table_meta(), ColId::new(1))?
      .get(&mut txn_guard, &Handle::Int(2), &[ColId::new(3)])
      .await
      .map_err(|err| format!("{err:?}"))?
      .ok_or("missing second row")?;
    let Some((_, OwnedDatum::Int8(seq))) = row.first() else {
      return Err("missing sequence value".into());
    };
    assert_eq!(
      *seq, 11,
      "the explicit 10 advances the watermark exactly once"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn explicit_int4_maximum_does_not_overflow_the_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cache = auto_id_cache(&cluster)?;
    let auto_id = deferred_auto_id(
      cache,
      AutoIdKey::column(1, 2, 0, 4),
      AutoIdKind::Int4,
      2,
      false,
    );
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(i64::from(i32::MAX))]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(store, txn, input, insert_cfg(Vec::new()))?.with_auto_id(auto_id),
    ));
    pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty()),
    )
    .await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn on_conflict_do_update_reads_the_excluded_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut seed = begin(&cluster, SqlTxnCfg::new()).await?;
    let seed_store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&seed_store, &mut seed, 1, "a", 0).await?;
    let txn = Rc::new(Mutex::new(seed));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("b")]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(
        store,
        Rc::clone(&txn),
        input,
        insert_cfg(vec![SqlType::Text]),
      )?
      .with_conflict(ConflictSpec {
        action: ConflictActionSpec::Update {
          // `excluded.name` sits one target width after the existing row.
          set_li: vec![(1, ScalarExpr::Col(4))],
          where_clause: None,
        },
        using_filter: None,
        check: None,
        skip_unchanged_update: false,
        allow_repeat_update: false,
      })
      .with_returning(ReturningSpec {
        item_li: vec![ScalarExpr::Col(1)],
        old_new: false,
        returning_into_li: Vec::new(),
        sys_col_li: Vec::new(),
      }),
    ));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li, vec![vec![text("b")]]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn update_detects_secondary_unique_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(meta_with_unique(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "x", 0).await?;
    seed_row(&store, &mut txn, 2, "y", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("x"), int(0)]],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
      out_ty: Vec::new(),
    };
    let mut exec = PhysExec::Update(Box::new(
      UpdateExec::new(
        TableStore::new(meta_with_unique(), ColId::new(1))?,
        txn,
        input,
        cfg,
      )?
      .with_assignment_li(vec![(1, ScalarExpr::Const(text("y")))]),
    ));
    let error = pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty()),
    )
    .await
    .expect_err("secondary unique conflict");
    assert_eq!(error.sqlstate(), "23505");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn on_conflict_do_update_enforces_with_check() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut seed = begin(&cluster, SqlTxnCfg::new()).await?;
    let seed_store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&seed_store, &mut seed, 1, "a", 0).await?;
    let txn = Rc::new(Mutex::new(seed));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("b")]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(store, txn, input, insert_cfg(Vec::new()))?.with_conflict(ConflictSpec {
        action: ConflictActionSpec::Update {
          set_li: vec![(1, ScalarExpr::Col(4))],
          where_clause: None,
        },
        using_filter: None,
        check: Some(Predicate::eq_col(1, text("allowed"))),
        skip_unchanged_update: false,
        allow_repeat_update: false,
      }),
    ));
    let error = pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty()),
    )
    .await
    .expect_err("WITH CHECK rejects the new row");
    assert_eq!(error.sqlstate(), "42501");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn analyze_index_samples_the_index_prefix() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let backend = AnalyzeBackend {
      inner: MockTiKvClient::new(cluster.clone(), codec),
      raw_li: vec![analyze_index_raw(3, 0, &[("x", 2), ("y", 1)])],
    };
    let mut txn = SqlTxn::begin(backend.clone(), SqlTxnCfg::new()).await?;
    txn.set_write_xid(FIRST_NORMAL_TXID)?;
    let mut index = IndexMeta::new(
      IndexId::new(1),
      "idx_name",
      FIRST_USER_OID + 1,
      vec![ColId::new(2)],
    );
    index.unique = false;
    let mut meta = table_meta();
    meta.index_li = vec![index];
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "x", 0).await?;
    seed_row(&store, &mut txn, 2, "y", 0).await?;
    seed_row(&store, &mut txn, 3, "x", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let plan = AnalyzePlan::index(1024, 1, vec![ColId::new(2)], 100, vec![SqlType::Text]);
    let copr = CoprClient::new(backend);
    let mut exec = PhysExec::Analyze(Box::new(AnalyzeExec::new(
      TableStore::new(meta, ColId::new(1))?,
      Rc::clone(&txn),
      copr,
      plan,
    )));
    pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, AnalyzeBackend>::new_in(TimeoutBudget::empty()),
    )
    .await?;
    let PhysExec::Analyze(analyze) = &exec else {
      return Err("wrong operator".into());
    };
    let resp = analyze.last_resp().ok_or("missing response")?;
    assert_eq!(resp.row_cnt, 3);
    assert_eq!(resp.column_li[0].ndv, 2);
    assert_eq!(
      resp.column_li[0].mcv_li.first().map(|item| item.0.as_str()),
      Some("x")
    );
    assert_eq!(resp.column_li[0].mcv_li.first().map(|item| item.1), Some(2));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn deferred_autoid_stays_safe_outside_probe_keys() -> TestResult {
  let store = TableStore::new(table_meta(), ColId::new(1))?;
  let cluster = MockCluster::new();
  let auto = deferred_auto_id(
    auto_id_cache(&cluster)?,
    AutoIdKey::column(1, 2, 0, 3),
    AutoIdKind::Int8,
    2,
    true,
  );
  let projection = vec![ColId::new(1), ColId::new(2), ColId::new(3)];
  let arbiter = [ColId::new(1)];
  let free = ConflictSpec {
    action: ConflictActionSpec::Update {
      set_li: vec![(1, ScalarExpr::Const(text("x")))],
      where_clause: None,
    },
    using_filter: None,
    check: None,
    skip_unchanged_update: false,
    allow_repeat_update: false,
  };
  let host = BaseHost::new(store.meta().clone());
  assert!(
    !host.defer_auto_id(&auto, Some(&free), None, &projection, &[ColId::new(1)]),
    "deferral needs an explicit conflict clause"
  );
  assert!(
    !host.defer_auto_id(&auto, Some(&free), Some(&[]), &projection, &[ColId::new(1)]),
    "deferral needs a non-empty arbiter"
  );
  assert!(
    host.defer_auto_id(
      &auto,
      Some(&free),
      Some(&arbiter),
      &projection,
      &[ColId::new(1)]
    ),
    "an unrelated update may wait for the probe"
  );
  assert!(
    !host.defer_auto_id(
      &auto,
      Some(&free),
      Some(&arbiter),
      &projection,
      &[ColId::new(3)]
    ),
    "a primary-key identity value is needed before the probe"
  );
  assert!(
    !host.defer_auto_id(
      &auto,
      Some(&free),
      Some(&[ColId::new(3)]),
      &projection,
      &[ColId::new(1)]
    ),
    "an arbiter naming the identity column is value-dependent"
  );
  let writes_auto = ConflictSpec {
    action: ConflictActionSpec::Update {
      set_li: vec![(2, ScalarExpr::Col(5))],
      where_clause: None,
    },
    ..free.clone()
  };
  assert!(
    !host.defer_auto_id(
      &auto,
      Some(&writes_auto),
      Some(&arbiter),
      &projection,
      &[ColId::new(1)]
    ),
    "EXCLUDED.<id> must exist before the conflict probe"
  );
  let filters_auto = ConflictSpec {
    action: ConflictActionSpec::Nothing,
    using_filter: Some(Predicate::Eq(ScalarExpr::Col(5), ScalarExpr::Const(int(1)))),
    check: None,
    skip_unchanged_update: false,
    allow_repeat_update: false,
  };
  assert!(
    !host.defer_auto_id(
      &auto,
      Some(&filters_auto),
      Some(&arbiter),
      &projection,
      &[ColId::new(1)]
    ),
    "an EXCLUDED read in the conflict filter must allocate first"
  );
  let checks_auto = ConflictSpec {
    check: Some(Predicate::Ge(ScalarExpr::Col(5), ScalarExpr::Const(int(0)))),
    ..free.clone()
  };
  assert!(
    !host.defer_auto_id(
      &auto,
      Some(&checks_auto),
      Some(&arbiter),
      &projection,
      &[ColId::new(1)]
    ),
    "a conflict WITH CHECK observes the identity value"
  );
  let mut checked = table_meta();
  checked.constraint_li.push(ConstraintMeta {
    name: "c_positive".into(),
    pg_oid: NonZeroU32::MIN,
    kind: ConstraintKind::Check,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    col_li: vec![ColId::new(3)],
    expr_raw: None,
  });
  let checked = TableStore::new(checked, ColId::new(1))?;
  assert!(
    !BaseHost::new(checked.meta().clone()).defer_auto_id(
      &auto,
      Some(&free),
      Some(&arbiter),
      &projection,
      &[ColId::new(1)]
    ),
    "a table CHECK constraint may read the identity column"
  );

  let mut meta = table_meta();
  meta.column_li[2].attgenerated = GeneratedKind::Stored;
  let generated = TableStore::new(meta, ColId::new(1))?;
  assert!(
    !BaseHost::new(generated.meta().clone()).defer_auto_id(
      &auto,
      Some(&free),
      Some(&arbiter),
      &projection,
      &[ColId::new(1)],
    ),
    "a generated column is never allocated by the identity path"
  );
  Ok(())
}

include!("conflict/default_nextval.rs");
