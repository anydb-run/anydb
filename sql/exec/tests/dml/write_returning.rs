#[test]
fn on_conflict_do_update_returning_old_and_new() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")], vec![int(1), text("b")]],
    )));
    let conflict = ConflictSpec {
      action: ConflictActionSpec::Update {
        set_li: vec![(1, ScalarExpr::Const(text("b")))],
        where_clause: None,
      },
      using_filter: None,
      check: None,
      skip_unchanged_update: false,
      allow_repeat_update: false,
    };
    let returning = ReturningSpec {
      item_li: vec![
        ScalarExpr::Col(1),
        ScalarExpr::Col(1),
        ScalarExpr::Col(4),
        ScalarExpr::Col(4),
      ],
      old_new: true,
    };
    let mut exec = PhysExec::Insert(
      InsertExec::new(
        store,
        Rc::clone(&txn),
        input,
        insert_cfg(vec![
          SqlType::Text,
          SqlType::Text,
          SqlType::Text,
          SqlType::Text,
        ]),
      )?
      .with_conflict(conflict)
      .with_returning(returning),
    );
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let chunk = exec
      .next_chunk(&mut ctx)
      .await?
      .ok_or("missing returning")?;
    let row_li = chunk.into_row_li();
    assert_eq!(row_li.len(), 2);
    assert_eq!(row_li[0][0], OwnedDatum::Null);
    assert_eq!(row_li[0][1], OwnedDatum::Null);
    assert_eq!(row_li[0][2], text("a"));
    assert_eq!(row_li[0][3], text("a"));
    assert_eq!(row_li[1][0], text("a"));
    assert_eq!(row_li[1][1], text("a"));
    assert_eq!(row_li[1][2], text("b"));
    assert_eq!(row_li[1][3], text("b"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn on_conflict_do_select_touches_a_row_twice() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![
        vec![int(1), text("a")],
        vec![int(1), text("b")],
        vec![int(1), text("c")],
      ],
    )));
    let conflict = ConflictSpec {
      action: ConflictActionSpec::Select {
        lock: Some(LockStrength::Update),
        // The filter hides the row but the lock is still taken first.
        where_clause: Some(Predicate::eq_col(1, text("never"))),
      },
      using_filter: None,
      check: None,
      skip_unchanged_update: false,
      allow_repeat_update: false,
    };
    let mut exec = PhysExec::Insert(
      InsertExec::new(store, Rc::clone(&txn), input, insert_cfg(Vec::new()))?
        .with_conflict(conflict),
    );
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let error = exec.next_chunk(&mut ctx).await.expect_err("second touch");
    assert_eq!(error.sqlstate(), "21000");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn deferred_autoid_consumes_no_identifier_on_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![
        vec![int(1), text("a")],
        vec![int(1), text("b")],
        vec![int(1), text("c")],
      ],
    )));
    let cache = auto_id_cache(&cluster)?;
    let auto_id = deferred_auto_id(
      cache,
      AutoIdKey::column(1, 2, 0, 4).expect("column key"),
      AutoIdKind::Int8,
      2,
      true,
    );
    let conflict = ConflictSpec {
      action: ConflictActionSpec::Nothing,
      using_filter: None,
      check: None,
      skip_unchanged_update: false,
      allow_repeat_update: false,
    };
    let exec = InsertExec::new(store, Rc::clone(&txn), input, insert_cfg(Vec::new()))?
      .with_conflict(conflict)
      .with_auto_id(auto_id);
    let fetch_cnt = exec.auto_id_fetch_cnt();
    let _ = fetch_cnt;
    let mut exec = PhysExec::Insert(exec);
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    exec.next_chunk(&mut ctx).await?;
    let deferred_cnt = match &exec {
      PhysExec::Insert(inner) => inner.auto_id_fetch_cnt(),
      _ => 0,
    };
    assert_eq!(deferred_cnt, 1, "only the inserted row reserves a window");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn copy_from_uses_pipelined_path_only_for_optimistic_txn() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = CopyCfg {
      col_li: vec![ColId::new(1), ColId::new(2)],
      col_ty: vec![SqlType::Int8, SqlType::Text],
      table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
    };
    let data = b"1\talpha\n2\tbeta\n";
    let mut exec = CopyFromExec::new(store, Rc::clone(&txn), cfg.clone(), CopyFormat::Text);
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let report = exec.run(data, &mut ctx).await?;
    assert!(report.pipelined);
    assert_eq!(report.row_cnt, 2);
    assert!(report.flush_cnt >= 1);

    let mut kv = TxnCfg::new();
    kv.mode = TxnMode::Pessimistic;
    let pessimistic = SqlTxnCfg {
      kv,
      ..SqlTxnCfg::new()
    };
    let txn = Rc::new(Mutex::new(begin(&cluster, pessimistic).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut exec = CopyFromExec::new(store, Rc::clone(&txn), cfg, CopyFormat::Text);
    let report = exec.run(b"3\tgamma\n", &mut ctx).await?;
    assert!(!report.pipelined);
    assert_eq!(report.row_cnt, 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Dialect-neutral identifier of the read-only system view exposed by the mock.
const SYS_READONLY_VIEW_ID: u32 = 9_005;

/// Dialect-neutral name of the read-only system view exposed by the mock.
const SYS_READONLY_VIEW_NAME: &str = "sys_readonly_view";

/// Provider that classifies tenant metering objects as read-only.
struct SystemIdProvider;

impl SysViewProviderSpi for SystemIdProvider {
  fn is_system_schema(_schema: &str) -> bool {
    false
  }

  fn implicit_system_schema() -> Option<&'static str> {
    None
  }

  fn system_schema_id() -> SchemaId {
    SchemaId::new(0)
  }

  fn system_schema_name() -> &'static str {
    ""
  }

  fn is_system_relation(_schema: &str, _name: &str) -> bool {
    false
  }

  fn is_billing_view(_view_id: u32) -> bool {
    false
  }

  fn is_tenant_scope_view(_view_id: u32) -> bool {
    false
  }

  fn is_readonly_system_id(id: u32) -> bool {
    id < 16_384 || id == SYS_READONLY_VIEW_ID
  }
}

impl SysViewHostSpi for SystemIdProvider {
  fn eval_builtin(&self, _name: &str, _arg_li: &[OwnedDatum]) -> ExecResult<OwnedDatum> {
    Err(Error::Invalid("system context is missing"))
  }

  fn resolve_relation_id(&self, text: &str) -> ExecResult<u32> {
    Err(Error::UnknownRelation(text.to_owned()))
  }

  fn setting(&self, _name: &str) -> Option<String> {
    None
  }

  fn scan_row_li(&self, view_id: u32) -> ExecResult<Vec<DataRow>> {
    Err(Error::UnknownRelation(view_id.to_string()))
  }

  fn eval_typeof(&self, _value: &OwnedDatum, _fallback_ty: SqlType) -> ExecResult<OwnedDatum> {
    Err(Error::Invalid("system context is missing"))
  }
}

#[test]
fn tenant_ceiling_rejects_child_set() {
  let mut tenant = TenantMeta::default();
  tenant.timeout_ceiling.statement_ms = 1_000;
  assert!(validate_timeout_set(TimeoutKind::Statement, 500, &tenant).is_ok());
  let error = validate_timeout_set(TimeoutKind::Statement, 2_000, &tenant).expect_err("ceiling");
  assert_eq!(error.sqlstate(), "42501");
  let zero = validate_timeout_set(TimeoutKind::Statement, 0, &tenant).expect_err("zero");
  assert_eq!(zero.sqlstate(), "42501");

  let error =
    reject_copy_from_system::<SystemIdProvider>(SYS_READONLY_VIEW_ID, SYS_READONLY_VIEW_NAME, |_| {
      Err(Error::SysView {
        sqlstate: "42501",
        message: String::from("virtual system relations are read-only"),
      })
    })
    .expect_err("read-only");
  assert_eq!(error.sqlstate(), "42501");
}

fn table_meta_with(policy: TierPolicy) -> TableMeta {
  TableMeta {
    tier_policy: policy,
    ..table_meta()
  }
}

async fn collect(exec: &mut PhysExec) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let mut ctx = ExecContext::new(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.into_row_li());
  }
  Ok(out)
}

async fn seed_row(
  store: &TableStore,
  txn: &mut SqlTxn,
  id: i64,
  name: &str,
  seq: i64,
) -> Result<(), Box<dyn error::Error>> {
  store.insert(
    txn,
    &Handle::Int(id),
    &[
      (ColId::new(1), int(id)),
      (ColId::new(2), text(name)),
      (ColId::new(3), int(seq)),
    ],
  )?;
  Ok(())
}

#[test]
fn update_streams_returning_with_old_and_new() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alpha", 0).await?;
    seed_row(&store, &mut txn, 2, "beta", 0).await?;
    let txn = Rc::new(Mutex::new(txn));

    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![
        vec![int(1), text("alpha"), int(0)],
        vec![int(2), text("beta"), int(0)],
      ],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
      out_ty: vec![SqlType::Int8, SqlType::Text, SqlType::Int8, SqlType::Text],
    };
    let exec = UpdateExec::new(store, Rc::clone(&txn), input, cfg)?
      .with_assignment_li(vec![(1, ScalarExpr::Const(text("updated")))])
      .with_returning(ReturningSpec {
        item_li: vec![
          ScalarExpr::Col(0),
          ScalarExpr::Col(1),
          ScalarExpr::Col(3),
          ScalarExpr::Col(4),
        ],
        old_new: true,
      });
    let mut exec = PhysExec::Update(exec);
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 2);
    assert_eq!(
      row_li[0],
      vec![int(1), text("alpha"), int(1), text("updated")]
    );
    assert_eq!(
      row_li[1],
      vec![int(2), text("beta"), int(2), text("updated")]
    );

    let read_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut txn = txn.lock().await;
    let value_row = read_store
      .get(
        &mut txn,
        &Handle::Int(1),
        &[ColId::new(1), ColId::new(2), ColId::new(3)],
      )
      .await?
      .ok_or("updated row missing")?;
    assert_eq!(value_row[1].1, text("updated"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn update_rejects_duplicate_target_and_existing_handle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alpha", 0).await?;
    seed_row(&store, &mut txn, 2, "beta", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let cfg = || UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
      out_ty: Vec::new(),
    };

    let duplicate = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![
        vec![int(1), text("alpha"), int(0)],
        vec![int(1), text("alpha"), int(0)],
      ],
    )));
    let mut exec = PhysExec::Update(
      UpdateExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        Rc::clone(&txn),
        duplicate,
        cfg(),
      )?
      .with_assignment_li(vec![(2, ScalarExpr::Const(int(1)))]),
    );
    let error = exec
      .next_chunk(&mut ExecContext::<PgDialect, NoSysViewProvider>::new(TimeoutBudget::empty()))
      .await
      .expect_err("duplicate target");
    assert_eq!(error.sqlstate(), "21000");

    let move_handle = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("alpha"), int(0)]],
    )));
    let mut exec = PhysExec::Update(
      UpdateExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        txn,
        move_handle,
        cfg(),
      )?
      .with_assignment_li(vec![(0, ScalarExpr::Const(int(2)))]),
    );
    let error = exec
      .next_chunk(&mut ExecContext::<PgDialect, NoSysViewProvider>::new(TimeoutBudget::empty()))
      .await
      .expect_err("existing handle");
    assert_eq!(error.sqlstate(), "23505");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn update_partial_projection_keeps_unprojected_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alpha", 7).await?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("alpha")]],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
      out_ty: Vec::new(),
    };
    let mut exec = PhysExec::Update(
      UpdateExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        Rc::clone(&txn),
        input,
        cfg,
      )?
      .with_assignment_li(vec![(1, ScalarExpr::Const(text("updated")))]),
    );
    exec
      .next_chunk(&mut ExecContext::<PgDialect, NoSysViewProvider>::new(TimeoutBudget::empty()))
      .await?;
    let read_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut txn = txn.lock().await;
    let value_row = read_store
      .get(
        &mut txn,
        &Handle::Int(1),
        &[ColId::new(1), ColId::new(2), ColId::new(3)],
      )
      .await?
      .ok_or("updated row missing")?;
    assert_eq!(value_row[1].1, text("updated"));
    assert_eq!(value_row[2].1, int(7));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn delete_streams_returning_and_rejects_read_only_tier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alpha", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("alpha"), int(0)]],
    )));
    let cfg = DeleteCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
      out_ty: vec![SqlType::Int8, SqlType::Text, SqlType::Int8, SqlType::Text],
    };
    let exec = DeleteExec::new(store, Rc::clone(&txn), input, cfg).with_returning(ReturningSpec {
      item_li: vec![
        ScalarExpr::Col(0),
        ScalarExpr::Col(1),
        ScalarExpr::Col(3),
        ScalarExpr::Col(4),
      ],
      old_new: true,
    });
    let mut exec = PhysExec::Delete(exec);
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(
      row_li[0],
      vec![int(1), text("alpha"), OwnedDatum::Null, OwnedDatum::Null]
    );
    {
      let read_store = TableStore::new(table_meta(), ColId::new(1))?;
      let mut txn = txn.lock().await;
      let value_row = read_store
        .get(
          &mut txn,
          &Handle::Int(1),
          &[ColId::new(1), ColId::new(2), ColId::new(3)],
        )
        .await?;
      assert!(value_row.is_none());
    }

    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let read_only = table_meta_with(TierPolicy {
      tier: StorageTier::Cold,
      ..TierPolicy::HOT_ONLY
    });
    let store = TableStore::new(read_only, ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("alpha"), int(0)]],
    )));
    let cfg = DeleteCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
      out_ty: Vec::new(),
    };
    let mut exec = PhysExec::Delete(DeleteExec::new(store, txn, input, cfg));
    let error = exec
      .next_chunk(&mut ExecContext::<PgDialect, NoSysViewProvider>::new(TimeoutBudget::empty()))
      .await
      .expect_err("read-only tier");
    assert_eq!(error.sqlstate(), "25006");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn merge_cfg() -> MergeCfg {
  MergeCfg {
    target_projection: vec![ColId::new(1), ColId::new(2)],
    pk_col_li: vec![ColId::new(1)],
    where_pred: None,
    out_ty: vec![SqlType::Int8, SqlType::Text, SqlType::Int8, SqlType::Text],
  }
}

fn merge_when_update_insert() -> Vec<MergeWhen> {
  vec![
    MergeWhen {
      matched: MergeMatch::Matched,
      condition: None,
      using_filter: None,
      check: None,
      delete_where: None,
      action: MergeActionSpec::Update {
        set_li: vec![(1, ScalarExpr::Col(3))],
      },
    },
    MergeWhen {
      matched: MergeMatch::NotMatchedByTarget,
      condition: None,
      using_filter: None,
      check: None,
      delete_where: None,
      action: MergeActionSpec::Insert {
        col_li: vec![0, 1],
        // Insert values were bound against `target ++ source`, so the source
        // columns start after the two target columns.
        value_li: vec![ScalarExpr::Col(2), ScalarExpr::Col(3)],
      },
    },
  ]
}

#[test]
fn merge_updates_inserts_and_reports_cardinality() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alpha", 0).await?;
    seed_row(&store, &mut txn, 2, "beta", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("alpha")], vec![int(2), text("beta")]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![
        vec![int(1), text("A")],
        vec![int(2), text("B")],
        vec![int(3), text("C")],
      ],
    )));
    let on = Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(2));
    let exec = MergeExec::new(store, Rc::clone(&txn), target, source, on, merge_cfg())
      .with_when_li(merge_when_update_insert())
      .with_returning(ReturningSpec {
        item_li: vec![
          ScalarExpr::Col(0),
          ScalarExpr::Col(1),
          ScalarExpr::Col(2),
          ScalarExpr::Col(3),
        ],
        old_new: true,
      });
    let mut exec = PhysExec::Merge(Box::new(exec));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 3);
    assert_eq!(row_li[0], vec![int(1), text("alpha"), int(1), text("A")]);
    assert_eq!(row_li[1], vec![int(2), text("beta"), int(2), text("B")]);
    assert_eq!(
      row_li[2],
      vec![OwnedDatum::Null, OwnedDatum::Null, int(3), text("C")]
    );
    {
      let read_store = TableStore::new(table_meta(), ColId::new(1))?;
      let mut txn = txn.lock().await;
      let value_row = read_store
        .get(
          &mut txn,
          &Handle::Int(3),
          &[ColId::new(1), ColId::new(2), ColId::new(3)],
        )
        .await?
        .ok_or("merged row missing")?;
      assert_eq!(value_row[1].1, text("C"));
    }

    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("alpha")]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("A")], vec![int(1), text("B")]],
    )));
    let on = Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(2));
    let mut exec = PhysExec::Merge(Box::new(
      MergeExec::new(store, txn, target, source, on, merge_cfg())
        .with_when_li(merge_when_update_insert()),
    ));
    let error = exec
      .next_chunk(&mut ExecContext::<PgDialect, NoSysViewProvider>::new(TimeoutBudget::empty()))
      .await
      .expect_err("cardinality violation");
    assert_eq!(error.sqlstate(), "21000");
    assert_eq!(
      error.to_string(),
      "MERGE command cannot affect row a second time"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_matched_delete_returns_the_old_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alpha", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("alpha")]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![vec![int(1)]],
    )));
    let on = Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(2));
    let when = vec![MergeWhen {
      matched: MergeMatch::Matched,
      condition: None,
      using_filter: None,
      check: None,
      delete_where: None,
      action: MergeActionSpec::Delete,
    }];
    let mut exec = PhysExec::Merge(Box::new(
      MergeExec::new(store, Rc::clone(&txn), target, source, on, merge_cfg())
        .with_when_li(when)
        .with_returning(ReturningSpec {
          item_li: vec![
            ScalarExpr::Col(0),
            ScalarExpr::Col(1),
            ScalarExpr::Col(2),
            ScalarExpr::Col(3),
          ],
          old_new: true,
        }),
    ));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(
      row_li[0],
      vec![int(1), text("alpha"), OwnedDatum::Null, OwnedDatum::Null]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
