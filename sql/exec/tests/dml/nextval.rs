#[test]
fn default_nextval_waits_for_the_conflict_probe() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let mut meta = meta_from(0);
    let mut seq_col = ColumnMeta::new(ColId::new(4), "dseq", SqlType::Int8);
    seq_col.default_val = Some(OwnedDatum::Text("nextval('s')".into()));
    meta.column_li.push(seq_col);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    store.insert(
      &mut txn,
      &Handle::Int(1),
      &[
        (ColId::new(1), int(1)),
        (ColId::new(2), text("a")),
        (ColId::new(3), int(0)),
        (ColId::new(4), int(0)),
      ],
    )?;
    let txn = Rc::new(Mutex::new(txn));
    let projection = vec![
      ColId::new(1),
      ColId::new(2),
      ColId::new(3),
      ColId::new(4),
    ];
    let cfg = InsertCfg {
      col_li: vec![ColId::new(1), ColId::new(2)],
      table_col_li: projection.clone(),
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let seq = Rc::new(Cell::new(0));
    let host_store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut ctx = ExecContext::<PgDialect, NoSysViewProvider, MockTiKvClient>::new_in(TimeoutBudget::empty());

    let conflict = ConflictSpec {
      action: ConflictActionSpec::Update {
        set_li: vec![(1, ScalarExpr::Const(text("a")))],
        where_clause: None,
      },
      using_filter: None,
      check: None,
      skip_unchanged_update: false,
      allow_repeat_update: false,
    };
    let first_input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(2), text("a")]],
    )));
    let auto = deferred_auto_id(
      auto_id_cache(&cluster)?,
      AutoIdKey::column(1, 2, 0, 3).expect("column key"),
      AutoIdKind::Int8,
      2,
      true,
    );
    let mut first = InsertExec::new(
      TableStore::new(meta.clone(), ColId::new(1))?,
      Rc::clone(&txn),
      first_input,
      cfg.clone(),
    )?
      .with_conflict(conflict)
      .with_conflict_target(vec![ColId::new(2)])
      .with_auto_id(auto);
    let mut host = RecordHost {
      inner: DmlHost::<MockTiKvClient>::with_backend(&host_store),
      log: Rc::new(RefCell::new(Vec::new())),
      before_trigger: false,
      partition_key: false,
      default_seq: Rc::clone(&seq),
    };
    first.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(seq.get(), 0, "a conflicting row must not consume nextval");

    let second_input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(3), text("b")]],
    )));
    let auto = deferred_auto_id(
      auto_id_cache(&cluster)?,
      AutoIdKey::column(1, 2, 0, 3).expect("column key"),
      AutoIdKind::Int8,
      2,
      true,
    );
    let mut second = InsertExec::new(
      TableStore::new(meta.clone(), ColId::new(1))?,
      Rc::clone(&txn),
      second_input,
      cfg,
    )?
      .with_conflict_target(vec![ColId::new(2)])
      .with_auto_id(auto);
    second.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(seq.get(), 1, "an inserted row consumes exactly one nextval");

    let mut guard = txn.lock().await;
    let row = store
      .get_projected_row(&mut guard, &Handle::Int(3), &projection)
      .await?
      .ok_or("inserted row is missing")?;
    assert_eq!(row[3], int(1));
    assert_eq!(row[2], int(1));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
